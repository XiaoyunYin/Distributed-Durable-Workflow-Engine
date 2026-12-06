package j6witness

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"sync"
	"time"
	"unicode/utf8"

	"durable-agent-execution-engine/internal/j6"
	"github.com/google/uuid"
)

const PermitPath = "/v1/j6/permit"
const maxBindingBytes = 8192

// permitBudget is the registered witness budget for one permit request.
// relistInterval paces the identity re-list inside it (Amendment 3).
const (
	permitBudget   = 900 * time.Millisecond
	relistInterval = 25 * time.Millisecond
)

// MaxRefusalReason bounds the reason text of a refusal, and MaxRefusals bounds
// how many refusals are reported, so the journal and log stay bounded.
// MaxQueuedRefusals bounds the refusals waiting for the background writer; a
// refusal that finds the queue full is dropped and counted, never waited for.
const (
	MaxRefusalReason  = 256
	MaxRefusals       = 1024
	MaxQueuedRefusals = 64
)

// Refusal records why a permit was not issued. It carries no secret: no token,
// no claim token and no proof row, only the delivery's public identity. The
// request-supplied worker ID is reported only once the slot's observed owner
// has proved it (stages after identity). Dropped counts the earlier refusals
// that found the writer queue full.
type Refusal struct {
	Sequence    int       `json:"sequence"`
	Stage       string    `json:"stage"`
	Status      int       `json:"status"`
	Reason      string    `json:"reason"`
	DeliveryID  string    `json:"delivery_id,omitempty"`
	EventID     string    `json:"event_id,omitempty"`
	Slot        *int      `json:"slot,omitempty"`
	WorkerID    string    `json:"worker_id,omitempty"`
	Disposition string    `json:"disposition,omitempty"`
	Dropped     int       `json:"dropped,omitempty"`
	At          time.Time `json:"at"`
}

type Claim struct {
	j6.Attempt
	RequestID   string    `json:"claim_request_id"`
	TokenSHA256 string    `json:"claim_token_sha256"`
	WorkerID    string    `json:"worker_id"`
	Lower       time.Time `json:"lower_bound"`
}

type Proof struct {
	Attempt j6.Attempt `json:"attempt"`
	Current int64      `json:"current_attempt_number"`
	State   string     `json:"state"`
	Claim   *Claim     `json:"claim,omitempty"`
	Lower   time.Time  `json:"read_lower"`
	Upper   time.Time  `json:"read_upper"`
}

type PermitRecord struct {
	j6.Permit
	Proof  Proof  `json:"proof"`
	PodUID string `json:"pod_uid"`
}

type Authority struct {
	Arm          string
	Token        string
	LocateWorker func(context.Context, int) (worker, podUID string, err error)
	ReadKafka    func(context.Context, j6.Notice) (Record, error)
	ReadState    func(context.Context, j6.Notice) (Proof, error)
	Journal      func(PermitRecord) error
	// Redact, when set, removes secrets from a refusal reason before it is bounded.
	Redact func(string) string
	// Refused, when set, receives each of the first MaxRefusals refusals after an
	// authenticated request (log and journal; an error there changes no response).
	// It runs on one background writer, off the request path; Close drains it.
	Refused func(Refusal)

	mu       sync.Mutex
	issued   map[string]struct{}
	refusals int
	queue    chan Refusal
	dropped  int
	closed   bool
	writer   sync.WaitGroup
}

// boundReason cuts a reason to MaxRefusalReason bytes on a rune boundary.
func boundReason(reason string) string {
	if len(reason) <= MaxRefusalReason {
		return reason
	}
	cut := MaxRefusalReason
	for cut > 0 && !utf8.RuneStart(reason[cut]) {
		cut--
	}
	return reason[:cut]
}

func (a *Authority) refuse(w http.ResponseWriter, stage string, status int, public, reason string, b *j6.PermitBinding) {
	http.Error(w, public, status)
	if a.Refused == nil {
		return
	}
	a.mu.Lock()
	a.refusals++
	sequence := a.refusals
	a.mu.Unlock()
	if sequence > MaxRefusals {
		return
	}
	if a.Redact != nil {
		reason = a.Redact(reason)
	}
	r := Refusal{Sequence: sequence, Stage: stage, Status: status, Reason: boundReason(reason), At: time.Now().UTC()}
	if b != nil {
		slot := b.Slot
		r.DeliveryID, r.EventID, r.Slot, r.Disposition = b.DeliveryID, b.EventID, &slot, b.Disposition
		if stage != "identity" {
			// Past the identity stage the observed slot owner equals the worker ID.
			r.WorkerID = b.WorkerID
		}
	}
	a.enqueue(r)
}

// enqueue hands a refusal to the background writer without waiting. A full
// queue, or a closed authority, drops the refusal and counts it.
func (a *Authority) enqueue(r Refusal) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		a.dropped++
		return
	}
	if a.queue == nil {
		a.queue = make(chan Refusal, MaxQueuedRefusals)
		a.writer.Add(1)
		go func(queue <-chan Refusal, report func(Refusal)) {
			defer a.writer.Done()
			for r := range queue {
				report(r)
			}
		}(a.queue, a.Refused)
	}
	r.Dropped = a.dropped
	select {
	case a.queue <- r:
	default:
		a.dropped++
	}
}

// Close writes every queued refusal, stops the background writer and returns
// how many refusals were dropped. Later refusals are dropped.
func (a *Authority) Close() int {
	a.mu.Lock()
	if !a.closed {
		a.closed = true
		if a.queue != nil {
			close(a.queue)
		}
	}
	a.mu.Unlock()
	a.writer.Wait()
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.dropped
}

// Definitive identity failures of a slot without a running container.
var (
	errRequesterRestarted = errors.New("requesting worker's container restarted")
	errRequesterExited    = errors.New("requesting worker's container is not running")
	errRequesterAbsent    = errors.New("slot candidate pods do not include the requesting worker")
)

// locate proves the slot's worker. It lists again until the request budget ends
// only while the requesting worker's container is genuinely not yet observed:
// its pod is pending, or no pod of the slot is listed yet. A restarted or exited
// container of the requester, slot candidates that exclude the requester,
// ambiguous ownership, an incomplete pod and a list error are returned at once.
func (a *Authority) locate(ctx context.Context, slot int, want string) (string, string, error) {
	for {
		worker, podUID, err := a.LocateWorker(ctx, slot)
		if !errors.Is(err, ErrNoObservedContainer) {
			return worker, podUID, err
		}
		var pending *NotObservedError
		if errors.As(err, &pending) && len(pending.Candidates) > 0 {
			switch pending.Candidates[want] {
			case CandidatePending:
			case CandidateRestarted:
				return "", "", errRequesterRestarted
			case CandidateExited:
				return "", "", errRequesterExited
			default:
				return "", "", errRequesterAbsent
			}
		}
		timer := time.NewTimer(relistInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return "", "", err
		case <-timer.C:
		}
	}
}

func errText(err error, otherwise string) string {
	if err != nil {
		return err.Error()
	}
	return otherwise
}

func exactBinding(raw []byte) (j6.PermitBinding, error) {
	var binding j6.PermitBinding
	// Compare the actual field set and typed values, including the zero values
	// which are required for lane, slot, iteration and Kafka offset.
	if err := json.Unmarshal(raw, &binding); err != nil {
		return binding, err
	}
	canonical, err := json.Marshal(binding)
	if err != nil {
		return binding, err
	}
	var want map[string]json.RawMessage
	if err := json.Unmarshal(canonical, &want); err != nil {
		return binding, err
	}
	decode := json.NewDecoder(bytes.NewReader(raw))
	if start, err := decode.Token(); err != nil || start != json.Delim('{') {
		return binding, errors.New("invalid J6 binding object")
	}
	for decode.More() {
		key, err := decode.Token()
		if err != nil {
			return binding, err
		}
		name, ok := key.(string)
		var value json.RawMessage
		if !ok || decode.Decode(&value) != nil || !sameJSONValue(value, want[name]) {
			return binding, errors.New("invalid J6 binding field")
		}
		delete(want, name)
	}
	if len(want) != 0 {
		return binding, errors.New("missing J6 binding field")
	}
	return binding, nil
}

func sameJSONValue(a, b json.RawMessage) bool {
	if len(a) > 0 && len(b) > 0 && a[0] == '"' && b[0] == '"' {
		var left, right string
		return json.Unmarshal(a, &left) == nil && json.Unmarshal(b, &right) == nil && left == right
	}
	return bytes.Equal(a, b)
}

func validBinding(b j6.PermitBinding) bool {
	deliveryID, deliveryErr := uuid.Parse(b.DeliveryID)
	eventID, eventErr := uuid.Parse(b.EventID)
	if deliveryErr != nil || eventErr != nil || deliveryID.String() != b.DeliveryID ||
		eventID.String() != b.EventID || b.Notice.Validate() != nil ||
		b.WorkflowID == "" || b.NodeID != "pure.echo" || b.Iteration < 0 || b.AttemptNumber < 1 || b.WorkerID == "" {
		return false
	}
	if b.Transport == "pg" && b.DeliveryID != j6.DirectDeliveryID(b.EventID, b.RelayOwner, b.RelayAttempt) {
		return false
	}
	switch b.Disposition {
	case j6.Claimed:
		hash, err := hex.DecodeString(b.TokenSHA256)
		return b.RequestID != "" && err == nil && len(hash) == 32 && hex.EncodeToString(hash) == b.TokenSHA256
	case j6.Duplicate, j6.Stale:
		return b.RequestID == "" && b.TokenSHA256 == ""
	default:
		return false
	}
}

func supports(b j6.PermitBinding, p Proof) bool {
	if b.Attempt != p.Attempt || p.Lower.IsZero() || p.Upper.Before(p.Lower) {
		return false
	}
	switch b.Disposition {
	case j6.Claimed:
		c := p.Claim
		return c != nil && c.Attempt == b.Attempt && c.WorkerID == b.WorkerID &&
			c.RequestID == b.RequestID && c.TokenSHA256 == b.TokenSHA256 &&
			!c.Lower.IsZero() && !c.Lower.After(p.Upper)
	case j6.Stale:
		return p.Current > b.AttemptNumber
	case j6.Duplicate:
		switch p.State {
		case "CLAIMED":
			return p.Current == b.AttemptNumber
		case "SUCCEEDED", "FAILED_RETRYABLE", "FAILED_FINAL", "TIMED_OUT", "REPLACED", "OUTCOME_UNKNOWN", "CANCELED":
			return p.Current == 0 || p.Current == b.AttemptNumber
		}
	}
	return false
}

func (a *Authority) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != PermitPath || r.Method != http.MethodPost {
		http.NotFound(w, r)
		return
	}
	if a.Token == "" || subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+a.Token)) != 1 {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBindingBytes))
	b, decodeErr := exactBinding(raw)
	if err != nil || decodeErr != nil || !validBinding(b) || b.Transport != a.Arm {
		reason := errText(err, errText(decodeErr, "binding is not valid for this arm"))
		a.refuse(w, "binding", http.StatusBadRequest, "invalid J6 permit binding", reason, nil)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), permitBudget)
	defer cancel()
	worker, podUID, err := a.locate(ctx, b.Slot, b.WorkerID)
	if err != nil || podUID == "" || worker != b.WorkerID {
		reason := errText(err, "observed slot owner "+worker+" without the delivering worker")
		a.refuse(w, "identity", http.StatusConflict, "worker identity is unproved", reason, &b)
		return
	}
	if b.Transport == "kafka" {
		record, err := a.ReadKafka(ctx, b.Notice)
		if err != nil || record.EventID != b.EventID || record.EventType != b.EventType ||
			record.Attempt != b.Attempt || record.Lane != b.Lane || record.Offset != *b.Offset {
			reason := errText(err, "record at the delivered offset differs from the notice")
			a.refuse(w, "kafka", http.StatusConflict, "Kafka position is unproved", reason, &b)
			return
		}
	}
	proof, err := a.ReadState(ctx, b.Notice)
	if err != nil || !supports(b, proof) {
		reason := errText(err, "durable state "+proof.State+" does not support the disposition")
		a.refuse(w, "state", http.StatusConflict, "durable disposition is unproved", reason, &b)
		return
	}
	record := PermitRecord{Permit: j6.Permit{PermitID: uuid.NewString(), Binding: b}, Proof: proof, PodUID: podUID}
	if err := a.persist(ctx, record); err != nil {
		a.refuse(w, "journal", http.StatusServiceUnavailable, "permit journal unavailable", err.Error(), &b)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(record.Permit)
}

func (a *Authority) persist(ctx context.Context, record PermitRecord) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	id := record.Binding.DeliveryID
	if _, exists := a.issued[id]; exists {
		return errors.New("J6 delivery identity already permitted")
	}
	if err := a.Journal(record); err != nil {
		return err
	}
	if a.issued == nil {
		a.issued = make(map[string]struct{})
	}
	a.issued[id] = struct{}{}
	return ctx.Err()
}

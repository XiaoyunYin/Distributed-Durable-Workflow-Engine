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

	"durable-agent-execution-engine/internal/j6"
	"github.com/google/uuid"
)

const PermitPath = "/v1/j6/permit"
const maxBindingBytes = 8192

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

	mu     sync.Mutex
	issued map[string]struct{}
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
		http.Error(w, "invalid J6 permit binding", http.StatusBadRequest)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 900*time.Millisecond)
	defer cancel()
	worker, podUID, err := a.LocateWorker(ctx, b.Slot)
	if err != nil || podUID == "" || worker != b.WorkerID {
		http.Error(w, "worker identity is unproved", http.StatusConflict)
		return
	}
	if b.Transport == "kafka" {
		record, err := a.ReadKafka(ctx, b.Notice)
		if err != nil || record.EventID != b.EventID || record.EventType != b.EventType ||
			record.Attempt != b.Attempt || record.Lane != b.Lane || record.Offset != *b.Offset {
			http.Error(w, "Kafka position is unproved", http.StatusConflict)
			return
		}
	}
	proof, err := a.ReadState(ctx, b.Notice)
	if err != nil || !supports(b, proof) {
		http.Error(w, "durable disposition is unproved", http.StatusConflict)
		return
	}
	record := PermitRecord{Permit: j6.Permit{PermitID: uuid.NewString(), Binding: b}, Proof: proof, PodUID: podUID}
	if err := a.persist(ctx, record); err != nil {
		http.Error(w, "permit journal unavailable", http.StatusServiceUnavailable)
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

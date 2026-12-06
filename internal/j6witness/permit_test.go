package j6witness

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"durable-agent-execution-engine/internal/j6"
)

func fixturePermit(t *testing.T) (j6.PermitBinding, Proof, *Authority, *[]PermitRecord) {
	t.Helper()
	event := "00000000-0000-0000-0000-000000000001"
	lane, err := j6.Lane(event)
	if err != nil {
		t.Fatal(err)
	}
	b := j6.PermitBinding{
		Notice: j6.Notice{DeliveryID: j6.DirectDeliveryID(event, "00000000-0000-0000-0000-000000000003", 2), Transport: "pg", EventID: event,
			EventType: "attempt.dispatch", Lane: lane, Slot: lane / 2, RelayOwner: "00000000-0000-0000-0000-000000000003", RelayAttempt: 2},
		Attempt:     j6.Attempt{WorkflowID: "fixture", NodeID: "pure.echo", AttemptNumber: 1},
		Disposition: j6.Claimed, WorkerID: "consumer-abc:0", RequestID: "request-1", TokenSHA256: strings.Repeat("a", 64)}
	now := time.Now()
	p := Proof{Attempt: b.Attempt, State: "CLAIMED", Current: 1, Lower: now, Upper: now.Add(time.Millisecond),
		Claim: &Claim{b.Attempt, b.RequestID, b.TokenSHA256, b.WorkerID, now.Add(-time.Millisecond)}}
	records := []PermitRecord{}
	a := &Authority{Arm: "pg", Token: "test-permit",
		LocateWorker: func(ctx context.Context, slot int) (string, string, error) { return "consumer-abc:0", "pod-uid", nil },
		ReadState: func(ctx context.Context, n j6.Notice) (Proof, error) {
			if n != b.Notice {
				return Proof{}, errors.New("wrong source")
			}
			return p, nil
		},
		Journal: func(record PermitRecord) error { records = append(records, record); return nil }}
	return b, p, a, &records
}

func postPermit(a *Authority, payload []byte, bearer string) *httptest.ResponseRecorder {
	r := httptest.NewRequest(http.MethodPost, PermitPath, bytes.NewReader(payload))
	r.Header.Set("Authorization", "Bearer "+bearer)
	w := httptest.NewRecorder()
	a.ServeHTTP(w, r)
	return w
}

func postBinding(t *testing.T, a *Authority, b j6.PermitBinding) *httptest.ResponseRecorder {
	t.Helper()
	raw, err := json.Marshal(b)
	if err != nil {
		t.Fatal(err)
	}
	return postPermit(a, raw, a.Token)
}

func TestJ6PermitWireAndJournal(t *testing.T) {
	b, _, a, rows := fixturePermit(t)
	w := postBinding(t, a, b)
	var permit j6.Permit
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &permit) != nil || permit.Binding != b ||
		permit.PermitID == "" || len(*rows) != 1 || (*rows)[0].Permit != permit {
		t.Fatalf("permit must echo the exact binding and journal first: %d %s %+v", w.Code, w.Body, rows)
	}
	if got := postBinding(t, a, b); got.Code == 200 || len(*rows) != 1 {
		t.Fatal("delivery identity replay issued another permit")
	}
}

func TestJ6PermitRejectsUnprovedBinding(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*j6.PermitBinding, *Proof, *Authority)
	}{
		{"attempt", func(b *j6.PermitBinding, p *Proof, a *Authority) { p.Attempt.AttemptNumber++ }},
		{"worker", func(b *j6.PermitBinding, p *Proof, a *Authority) {
			b.WorkerID = "other:0"
			p.Claim.WorkerID = b.WorkerID
		}},
		{"claim_worker", func(b *j6.PermitBinding, p *Proof, a *Authority) { p.Claim.WorkerID = "other:0" }},
		{"claim_request", func(b *j6.PermitBinding, p *Proof, a *Authority) { b.RequestID = "other" }},
		{"token_hash", func(b *j6.PermitBinding, p *Proof, a *Authority) { b.TokenSHA256 = strings.Repeat("b", 64) }},
		{"wrong_try", func(b *j6.PermitBinding, p *Proof, a *Authority) {
			b.RelayAttempt++
			b.DeliveryID = j6.DirectDeliveryID(b.EventID, b.RelayOwner, b.RelayAttempt)
			a.ReadState = func(context.Context, j6.Notice) (Proof, error) { return *p, errors.New("no claimed try") }
		}},
		{"delivery_id", func(b *j6.PermitBinding, p *Proof, a *Authority) {
			b.DeliveryID = "00000000-0000-0000-0000-000000000009"
		}},
		{"no_claim", func(b *j6.PermitBinding, p *Proof, a *Authority) { p.Claim = nil }},
		{"reversed_clock", func(b *j6.PermitBinding, p *Proof, a *Authority) { p.Upper = p.Lower.Add(-500 * time.Microsecond) }},
		{"duplicate_dispatchable", func(b *j6.PermitBinding, p *Proof, a *Authority) {
			b.Disposition, b.RequestID, b.TokenSHA256 = j6.Duplicate, "", ""
			p.State = "DISPATCHABLE"
		}},
		{"duplicate_newer", func(b *j6.PermitBinding, p *Proof, a *Authority) {
			b.Disposition, b.RequestID, b.TokenSHA256 = j6.Duplicate, "", ""
			p.Current, p.State = 2, "SUCCEEDED"
		}},
		{"stale_current", func(b *j6.PermitBinding, p *Proof, a *Authority) {
			b.Disposition, b.RequestID, b.TokenSHA256 = j6.Stale, "", ""
		}},
		{"unknown_disposition", func(b *j6.PermitBinding, p *Proof, a *Authority) { b.Disposition = "other" }},
		{"arm", func(b *j6.PermitBinding, p *Proof, a *Authority) { a.Arm = "kafka" }},
		{"journal", func(b *j6.PermitBinding, p *Proof, a *Authority) {
			a.Journal = func(PermitRecord) error { return errors.New("sync failed") }
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, p, a, rows := fixturePermit(t)
			a.ReadState = func(context.Context, j6.Notice) (Proof, error) { return p, nil }
			tc.change(&b, &p, a)
			w := postBinding(t, a, b)
			if w.Code == 200 || len(*rows) != 0 {
				t.Fatalf("unproved binding issued a permit: %s", tc.name)
			}
		})
	}
}

func TestJ6PermitDuplicateAndStale(t *testing.T) {
	for _, tc := range []struct {
		disposition, state string
		current            int64
	}{
		{j6.Duplicate, "CLAIMED", 1}, {j6.Duplicate, "SUCCEEDED", 0}, {j6.Stale, "TIMED_OUT", 2},
	} {
		b, p, a, _ := fixturePermit(t)
		b.Disposition, b.RequestID, b.TokenSHA256 = tc.disposition, "", ""
		p.State, p.Current = tc.state, tc.current
		a.ReadState = func(context.Context, j6.Notice) (Proof, error) { return p, nil }
		if w := postBinding(t, a, b); w.Code != http.StatusOK {
			t.Fatalf("durable %s was refused: %s", tc.disposition, w.Body)
		}
	}
}

func TestJ6PermitWireRejectsMissingOrAddedFields(t *testing.T) {
	for _, tc := range []string{"missing", "duplicate", "unknown", "null", "unauthorized"} {
		t.Run(tc, func(t *testing.T) {
			b, _, a, rows := fixturePermit(t)
			raw, _ := json.Marshal(b)
			body := string(raw)
			token := a.Token
			switch tc {
			case "missing":
				body = strings.Replace(body, `,"iteration":0`, "", 1)
			case "duplicate":
				body = strings.Replace(body, `"iteration":0`, `"iteration":0,"iteration":0`, 1)
			case "unknown":
				body = strings.Replace(body, `"iteration":0`, `"iteration":0,"extra":0`, 1)
			case "null":
				body = strings.Replace(body, `"iteration":0`, `"iteration":null`, 1)
			case "unauthorized":
				token = "other"
			}
			if got := postPermit(a, []byte(body), token); got.Code == 200 || len(*rows) != 0 {
				t.Fatalf("invalid wire binding issued permit: %s", tc)
			}
		})
	}
}

func TestJ6PermitKafkaPosition(t *testing.T) {
	b, p, a, _ := fixturePermit(t)
	offset := int64(0)
	b.Transport, b.Offset, b.RelayOwner, b.RelayAttempt = "kafka", &offset, "", 0
	a.Arm = "kafka"
	a.ReadState = func(context.Context, j6.Notice) (Proof, error) { return p, nil }
	found := Record{Attempt: b.Attempt, EventID: b.EventID, EventType: b.EventType, Lane: b.Lane, Offset: 1}
	a.ReadKafka = func(context.Context, j6.Notice) (Record, error) { return found, nil }
	if got := postBinding(t, a, b); got.Code == 200 {
		t.Fatal("wrong Kafka position issued a permit")
	}
	found.Offset = 0
	if got := postBinding(t, a, b); got.Code != 200 {
		t.Fatalf("Kafka offset zero did not round trip: %s", got.Body)
	}
}

func TestJ6PermitRelistsUntilTheContainerIsObserved(t *testing.T) {
	b, _, a, rows := fixturePermit(t)
	calls := 0
	a.LocateWorker = func(ctx context.Context, slot int) (string, string, error) {
		calls++
		if calls < 3 {
			return "", "", ErrNoObservedContainer
		}
		return b.WorkerID, "pod-uid", nil
	}
	if w := postBinding(t, a, b); w.Code != http.StatusOK || len(*rows) != 1 || calls != 3 {
		t.Fatalf("lagging pod status refused a live worker: %d %s calls=%d", w.Code, w.Body, calls)
	}
}

func TestJ6PermitNeverObservedContainerIsRefusedWithinTheBudget(t *testing.T) {
	b, _, a, rows := fixturePermit(t)
	calls := 0
	var refusals []Refusal
	a.Refused = func(r Refusal) { refusals = append(refusals, r) }
	a.LocateWorker = func(ctx context.Context, slot int) (string, string, error) {
		calls++
		return "", "", ErrNoObservedContainer
	}
	start := time.Now()
	w := postBinding(t, a, b)
	elapsed := time.Since(start)
	a.Close()
	if w.Code != http.StatusConflict || len(*rows) != 0 {
		t.Fatalf("unobserved worker was not refused: %d %s", w.Code, w.Body)
	}
	if elapsed < permitBudget-50*time.Millisecond || elapsed > permitBudget+400*time.Millisecond || calls < 3 {
		t.Fatalf("identity re-list did not end with the request budget: %s calls=%d", elapsed, calls)
	}
	if len(refusals) != 1 || refusals[0].Stage != "identity" || refusals[0].Reason != ErrNoObservedContainer.Error() {
		t.Fatalf("refusal stage and reason were not recorded: %+v", refusals)
	}
}

func TestJ6PermitAmbiguousOwnerIsRefusedWithoutWaiting(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{{"ambiguous", ErrAmbiguousOwner}, {"list", errors.New("incomplete pod inventory")}} {
		t.Run(tc.name, func(t *testing.T) {
			b, _, a, rows := fixturePermit(t)
			calls := 0
			a.LocateWorker = func(ctx context.Context, slot int) (string, string, error) {
				calls++
				return "", "", tc.err
			}
			start := time.Now()
			w := postBinding(t, a, b)
			if w.Code != http.StatusConflict || len(*rows) != 0 || calls != 1 || time.Since(start) >= relistInterval {
				t.Fatalf("identity failure %s waited or was accepted: %d calls=%d", tc.name, w.Code, calls)
			}
		})
	}
	b, _, a, _ := fixturePermit(t)
	calls := 0
	a.LocateWorker = func(ctx context.Context, slot int) (string, string, error) {
		calls++
		return "other:0", "pod-uid", nil
	}
	if w := postBinding(t, a, b); w.Code != http.StatusConflict || calls != 1 {
		t.Fatalf("a different slot owner was retried or accepted: %d calls=%d", w.Code, calls)
	}
}

func TestJ6WitnessFindWorkerNamesTheRetryableCase(t *testing.T) {
	var waiting, running Pod
	meta := `"metadata":{"name":"pod","uid":"uid","annotations":{"` + SlotAnnotation + `":"0,1"}}`
	if json.Unmarshal([]byte(`{`+meta+`,"status":{"containerStatuses":[{"name":"worker","state":{"waiting":{}}}]}}`), &waiting) != nil ||
		json.Unmarshal([]byte(`{`+meta+`,"status":{"containerStatuses":[{"name":"worker","containerID":"containerd://1","state":{"running":{}}}]}}`), &running) != nil {
		t.Fatal("pod fixture")
	}
	if _, _, err := findWorker([]Pod{waiting}, "worker", 0); !errors.Is(err, ErrNoObservedContainer) {
		t.Fatalf("a pod without a running container must be retryable: %v", err)
	}
	if worker, _, err := findWorker([]Pod{waiting, running}, "worker", 1); err != nil || worker != "pod:1" {
		t.Fatalf("the running container was not found: %q %v", worker, err)
	}
	if _, _, err := findWorker([]Pod{running, running}, "worker", 0); !errors.Is(err, ErrAmbiguousOwner) {
		t.Fatalf("two running owners must be ambiguous: %v", err)
	}
	// R566: each candidate's state is classified, so a definitive failure is not retried.
	var restarted, exited, nameless, bare Pod
	if json.Unmarshal([]byte(`{`+meta+`,"status":{"containerStatuses":[{"name":"worker","containerID":"containerd://1","restartCount":1,"state":{"running":{}}}]}}`), &restarted) != nil ||
		json.Unmarshal([]byte(`{`+meta+`,"status":{"containerStatuses":[{"name":"worker","containerID":"containerd://1","state":{"terminated":{"exitCode":137}}}]}}`), &exited) != nil ||
		json.Unmarshal([]byte(`{"metadata":{"name":"pod","annotations":{"`+SlotAnnotation+`":"0,1"}},"status":{}}`), &nameless) != nil ||
		json.Unmarshal([]byte(`{`+meta+`,"status":{}}`), &bare) != nil {
		t.Fatal("pod fixture")
	}
	for want, pods := range map[string][]Pod{CandidateRestarted: {restarted}, CandidateExited: {exited}, CandidatePending: {bare}} {
		var pending *NotObservedError
		if _, _, err := findWorker(pods, "worker", 0); !errors.As(err, &pending) || pending.Candidates["pod:0"] != want {
			t.Fatalf("candidate state %s was not classified: %v", want, err)
		}
	}
	if _, _, err := findWorker([]Pod{nameless}, "worker", 0); !errors.Is(err, ErrIncompletePod) {
		t.Fatalf("a slot pod without a UID must be refused at once: %v", err)
	}
}

func TestJ6PermitRefusalsAreRecordedBoundedAndRedacted(t *testing.T) {
	for _, tc := range []struct {
		stage  string
		status int
		change func(*j6.PermitBinding, *Authority)
	}{
		{"binding", http.StatusBadRequest, func(b *j6.PermitBinding, a *Authority) { a.Arm = "kafka" }},
		{"identity", http.StatusConflict, func(b *j6.PermitBinding, a *Authority) {
			a.LocateWorker = func(context.Context, int) (string, string, error) {
				return "", "", errors.New("list failed token=s3cr3t-value " + strings.Repeat("é", 300))
			}
		}},
		{"kafka", http.StatusConflict, func(b *j6.PermitBinding, a *Authority) {
			offset := int64(0)
			b.Transport, b.Offset, b.RelayOwner, b.RelayAttempt = "kafka", &offset, "", 0
			a.Arm = "kafka"
			a.ReadKafka = func(context.Context, j6.Notice) (Record, error) { return Record{}, nil }
		}},
		{"state", http.StatusConflict, func(b *j6.PermitBinding, a *Authority) {
			a.ReadState = func(context.Context, j6.Notice) (Proof, error) { return Proof{}, nil }
		}},
		{"journal", http.StatusServiceUnavailable, func(b *j6.PermitBinding, a *Authority) {
			a.Journal = func(PermitRecord) error { return errors.New("sync failed") }
		}},
	} {
		t.Run(tc.stage, func(t *testing.T) {
			b, _, a, _ := fixturePermit(t)
			var got []Refusal
			a.Refused = func(r Refusal) { got = append(got, r) }
			a.Redact = func(s string) string { return strings.ReplaceAll(s, "s3cr3t-value", "<redacted>") }
			tc.change(&b, a)
			w := postBinding(t, a, b)
			a.Close()
			if w.Code != tc.status || len(got) != 1 {
				t.Fatalf("refusal was not reported once: %d %+v", w.Code, got)
			}
			r := got[0]
			if r.Sequence != 1 || r.Stage != tc.stage || r.Status != tc.status || r.Reason == "" ||
				len(r.Reason) > MaxRefusalReason || !utf8.ValidString(r.Reason) || strings.Contains(r.Reason, "s3cr3t") || r.At.IsZero() {
				t.Fatalf("refusal record is not bounded, redacted and typed: %+v", r)
			}
			if (tc.stage == "binding") != (r.DeliveryID == "" && r.Slot == nil) {
				t.Fatalf("refusal identity fields drift: %+v", r)
			}
			if tc.stage != "binding" && (r.DeliveryID != b.DeliveryID || *r.Slot != b.Slot || r.Disposition != b.Disposition) {
				t.Fatalf("refusal lost the delivery identity: %+v", r)
			}
			// R567: the request-supplied worker ID is reported only once it is proved.
			if proved := tc.stage == "kafka" || tc.stage == "state" || tc.stage == "journal"; (r.WorkerID == b.WorkerID) != proved || (!proved && r.WorkerID != "") {
				t.Fatalf("an unproved worker ID was reported, or a proved one lost: %+v", r)
			}
		})
	}
}

func TestJ6PermitRefusalReportsStopAtTheCap(t *testing.T) {
	b, _, a, _ := fixturePermit(t)
	var got []Refusal
	a.Refused = func(r Refusal) { got = append(got, r) }
	a.Arm = "kafka"
	a.refusals = MaxRefusals - 1
	for i := 0; i < 3; i++ {
		if w := postBinding(t, a, b); w.Code != http.StatusBadRequest {
			t.Fatalf("refusal past the report cap changed the response: %d", w.Code)
		}
	}
	unauthorized := postPermit(a, []byte("{}"), "other")
	a.Close()
	if len(got) != 1 || got[0].Sequence != MaxRefusals {
		t.Fatalf("refusal reports must stop at the cap: %+v", got)
	}
	if unauthorized.Code != http.StatusUnauthorized || a.refusals != MaxRefusals+2 {
		t.Fatal("an unauthenticated request must not reach the refusal journal")
	}
}

// R566: a slow refusal writer never delays a permit response, and a full queue
// drops and counts refusals instead of waiting.
func TestJ6PermitRefusalWriterIsOffTheRequestPath(t *testing.T) {
	b, _, a, _ := fixturePermit(t)
	release := make(chan struct{})
	var got []Refusal
	a.Refused = func(r Refusal) { <-release; got = append(got, r) }
	a.Arm = "kafka"
	start := time.Now()
	for i := 0; i < MaxQueuedRefusals+5; i++ {
		if w := postBinding(t, a, b); w.Code != http.StatusBadRequest {
			t.Fatalf("refusal response changed: %d", w.Code)
		}
	}
	if elapsed := time.Since(start); elapsed > permitBudget {
		t.Fatalf("a blocked refusal writer delayed the responses: %s", elapsed)
	}
	close(release)
	dropped := a.Close()
	if dropped < 4 || len(got)+dropped != MaxQueuedRefusals+5 || got[len(got)-1].Dropped != 0 {
		t.Fatalf("a full refusal queue must drop and count: got=%d dropped=%d", len(got), dropped)
	}
	if w := postBinding(t, a, b); w.Code != http.StatusBadRequest || a.Close() != dropped+1 {
		t.Fatal("a refusal after Close must be dropped, not written or waited for")
	}
}

// R566: definitive identity failures are refused at once; only a requester whose
// container is genuinely not yet observed is listed again.
func TestJ6PermitDefinitiveIdentityFailuresAreNotRelisted(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"restarted", &NotObservedError{Candidates: map[string]string{"consumer-abc:0": CandidateRestarted}}},
		{"exited", &NotObservedError{Candidates: map[string]string{"consumer-abc:0": CandidateExited}}},
		{"wrong-pending", &NotObservedError{Candidates: map[string]string{"consumer-other:0": CandidatePending}}},
		{"incomplete", ErrIncompletePod},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, _, a, rows := fixturePermit(t)
			var refusals []Refusal
			a.Refused = func(r Refusal) { refusals = append(refusals, r) }
			calls := 0
			a.LocateWorker = func(context.Context, int) (string, string, error) { calls++; return "", "", tc.err }
			start := time.Now()
			w := postBinding(t, a, b)
			a.Close()
			if w.Code != http.StatusConflict || len(*rows) != 0 || calls != 1 || time.Since(start) >= relistInterval {
				t.Fatalf("definitive identity failure %s waited or was accepted: %d calls=%d", tc.name, w.Code, calls)
			}
			if len(refusals) != 1 || refusals[0].Stage != "identity" || strings.Contains(refusals[0].Reason, b.WorkerID) || refusals[0].WorkerID != "" {
				t.Fatalf("identity refusal journaled request text: %+v", refusals)
			}
		})
	}
	for _, pending := range []error{&NotObservedError{Candidates: map[string]string{"consumer-abc:0": CandidatePending}}, &NotObservedError{Candidates: map[string]string{}}} {
		b, _, a, rows := fixturePermit(t)
		calls := 0
		a.LocateWorker = func(context.Context, int) (string, string, error) {
			calls++
			if calls < 3 {
				return "", "", pending
			}
			return b.WorkerID, "pod-uid", nil
		}
		if w := postBinding(t, a, b); w.Code != http.StatusOK || len(*rows) != 1 || calls != 3 {
			t.Fatalf("a requester not yet observed was not listed again: %d calls=%d", w.Code, calls)
		}
	}
}

func TestJ6WitnessBoundReasonKeepsRunes(t *testing.T) {
	text := strings.Repeat("a", MaxRefusalReason-1) + "é"
	if got := boundReason(text); got != strings.Repeat("a", MaxRefusalReason-1) || !utf8.ValidString(got) {
		t.Fatalf("reason cut inside a rune: %q", got[len(got)-3:])
	}
	if boundReason("short") != "short" {
		t.Fatal("a short reason was changed")
	}
}

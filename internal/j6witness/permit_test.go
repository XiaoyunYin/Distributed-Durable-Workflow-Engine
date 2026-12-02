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

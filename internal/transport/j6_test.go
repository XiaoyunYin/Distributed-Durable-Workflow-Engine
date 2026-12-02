package transport

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
	"time"

	"durable-agent-execution-engine/internal/j6"
	"durable-agent-execution-engine/internal/state"
)

func TestJ6DirectBroker(t *testing.T) {
	event := state.OutboxEvent{
		EventID: "427840e5-4796-41a8-8de3-88a51dafe69a", WorkflowID: "workflow",
		EventType: "attempt.redispatch", Topic: state.TaskTopic, ClaimOwner: state.NewID(), RelayAttempts: 2,
		Payload: json.RawMessage(`{"workflow_id":"workflow","node_id":"pure.echo","iteration":0,"attempt_number":1}`),
	}
	lane, err := j6.Lane(event.EventID)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		ok   bool
	}{
		{"claimed", true}, {"duplicate", true}, {"wrong_try", false},
		{"missing_permit", false}, {"missing_claim", false}, {"wrong_attempt", false},
		{"unknown_disposition", false}, {"busy", false}, {"timeout", false}, {"non_task", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var slots [4]string
			for i := range slots {
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if i != lane/2 || r.URL.Path != "/j6/deliver" || r.Header.Get("Authorization") != "Bearer test" ||
						tc.name == "non_task" {
						t.Errorf("J6 direct request reached the wrong endpoint")
						w.WriteHeader(400)
						return
					}
					var notice j6.Notice
					if err := json.NewDecoder(r.Body).Decode(&notice); err != nil || notice.Lane != lane ||
						notice.RelayAttempt != event.RelayAttempts || notice.EventType != event.EventType {
						t.Errorf("invalid J6 notice: %+v (%v)", notice, err)
						w.WriteHeader(400)
						return
					}
					if notice.DeliveryID != j6.DirectDeliveryID(event.EventID, event.ClaimOwner, event.RelayAttempts) {
						t.Error("J6 direct delivery identity did not bind the durable try")
					}
					switch tc.name {
					case "busy":
						w.WriteHeader(409)
					case "timeout":
						select {
						case <-r.Context().Done():
						case <-time.After(1300 * time.Millisecond):
						}
					}
					binding := j6.PermitBinding{
						Notice: notice, Attempt: j6.Attempt{WorkflowID: "workflow", NodeID: "pure.echo", AttemptNumber: 1},
						Disposition: j6.Claimed, WorkerID: "worker", RequestID: "request", TokenSHA256: fmt.Sprintf("%064x", 1),
					}
					permit := j6.Permit{PermitID: "permit", Binding: binding}
					switch tc.name {
					case "duplicate":
						permit.Binding.Disposition = j6.Duplicate
						permit.Binding.RequestID, permit.Binding.TokenSHA256 = "", ""
					case "wrong_try":
						permit.Binding.RelayAttempt--
					case "missing_permit":
						permit.PermitID = ""
					case "missing_claim":
						permit.Binding.TokenSHA256 = ""
					case "wrong_attempt":
						permit.Binding.AttemptNumber++
					case "unknown_disposition":
						permit.Binding.Disposition = "unproved"
					}
					_ = json.NewEncoder(w).Encode(permit)
				}))
				t.Cleanup(server.Close)
				slots[i] = server.URL
			}
			broker, err := NewJ6TaskBroker(slots, "test")
			if err != nil {
				t.Fatal(err)
			}
			defer broker.Close()
			input := event
			if tc.name == "non_task" {
				input.Topic = state.EventTopic
			}
			err = broker.Publish(t.Context(), input)
			if (err == nil) != tc.ok {
				t.Fatalf("J6 Publish outcome %v, want success=%t", err, tc.ok)
			}
		})
	}
	t.Run("canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			t.Error("canceled J6 delivery reached slot")
			w.WriteHeader(409)
		}))
		defer server.Close()
		broker, err := NewJ6TaskBroker([4]string{server.URL, server.URL, server.URL, server.URL}, "test")
		if err != nil {
			t.Fatal(err)
		}
		defer broker.Close()
		if err := broker.Publish(ctx, event); err == nil {
			t.Fatal("J6 canceled delivery was authorized")
		}
	})
}

func TestJ6RelayBatchOrderingAndTrace(t *testing.T) {
	at := time.Unix(10, 0)
	input := []state.OutboxEvent{
		{EventID: "b", CreatedAt: at, RelayAttempts: 2},
		{EventID: "a", CreatedAt: at, RelayAttempts: 1},
		{EventID: "z", CreatedAt: at.Add(-time.Second), RelayAttempts: 4},
	}
	for _, tc := range []struct {
		topic string
		order []string
	}{
		{"", []string{"b", "a", "z"}},
		{state.EventTopic, []string{"b", "a", "z"}},
		{state.TaskTopic, []string{"z", "a", "b"}},
	} {
		events := append([]state.OutboxEvent(nil), input...)
		var trace []ScopedRelayTrace
		r := NewRelay(nil, nil, RelayConfig{
			OwnerID: "owner", TopicScope: tc.topic,
			TraceScopedPass: func(row ScopedRelayTrace) { trace = append(trace, row) },
		})
		var pass *scopedRelayPass
		if tc.topic != "" {
			pass = r.startScopedPass()
		}
		pass.orderBatch(events)
		var order []string
		for _, event := range events {
			order = append(order, event.EventID)
		}
		if !reflect.DeepEqual(order, tc.order) {
			t.Fatalf("J6 batch order for %q: %v, want %v", tc.topic, order, tc.order)
		}
		if tc.topic == "" {
			if len(trace) != 0 {
				t.Fatalf("unset J6 relay emitted trace: %v", trace)
			}
			continue
		}
		if len(trace) != 4 || trace[0].Stage != "pass_start" || trace[0].PassID == "" {
			t.Fatalf("J6 missing pass or batch trace: %+v", trace)
		}
		for i, row := range trace[1:] {
			if row.Stage != "batch_member" || row.EventID != tc.order[i] || row.BatchIndex != i ||
				row.RelayAttempt != events[i].RelayAttempts || row.CreatedAt == nil ||
				row.PassID != trace[0].PassID || row.Topic != tc.topic || row.RelayOwner != "owner" {
				t.Fatalf("J6 trace did not preserve batch member: %+v", row)
			}
		}
	}
}

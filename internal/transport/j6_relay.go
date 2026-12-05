package transport

import (
	"sort"
	"time"

	"durable-agent-execution-engine/internal/state"
)

type ScopedRelayTrace struct {
	PassID       string     `json:"pass_id"`
	RelayOwner   string     `json:"relay_owner"`
	Topic        string     `json:"topic"`
	Stage        string     `json:"stage"`
	At           time.Time  `json:"at"`
	EventID      string     `json:"event_id,omitempty"`
	EventType    string     `json:"event_type,omitempty"`
	RelayAttempt int        `json:"relay_attempt,omitempty"`
	CreatedAt    *time.Time `json:"created_at,omitempty"`
	BatchIndex   int        `json:"batch_index"`
	Error        string     `json:"error,omitempty"`
}

// J6Settings describes the constructed relay and its concrete writer, after
// NewRelay has applied defaults. The witness associates this log with a pod.
func (r *Relay) J6Settings() map[string]any {
	c := r.Config
	settings := map[string]any{
		"topic": c.TopicScope, "partition_id": c.PartitionID, "batch_size": c.BatchSize,
		"poll_ms": c.PollInterval.Milliseconds(), "retry_ms": c.RetryBackoff.Milliseconds(),
		"claim_lease_ms": c.ClaimLease.Milliseconds(), "full_batch_loop": c.FullBatchLoop,
		"selection": "created_at,event_id", "wake_sources": []string{"postgres_notify:" + outboxNotifyChannel, "ticker"},
		"continue": "err_nil_and_full_batch_and_zero_failures", "serial": true,
		"trace": c.TraceScopedPass != nil, "task_sort": c.TopicScope == state.TaskTopic,
	}
	switch broker := r.Broker.(type) {
	case *KafkaBroker:
		settings["broker"] = "kafka"
		settings["acks"] = int(broker.writer.RequiredAcks)
		settings["write_attempts"] = broker.writer.MaxAttempts
		settings["batch_timeout_ms"] = broker.writer.BatchTimeout.Milliseconds()
		settings["async"] = broker.writer.Async
	case *J6TaskBroker:
		settings["broker"] = "pg"
		settings["delivery_timeout_ms"] = j6DeliveryTimeout.Milliseconds()
		settings["slots"] = len(broker.slots)
	}
	return settings
}

type scopedRelayPass struct {
	id, owner, topic string
	trace            func(ScopedRelayTrace)
}

func (r *Relay) startScopedPass() *scopedRelayPass {
	p := &scopedRelayPass{state.NewID(), r.Config.OwnerID, r.Config.TopicScope, r.Config.TraceScopedPass}
	p.emit("pass_start", nil, -1, nil)
	return p
}

func (p *scopedRelayPass) orderBatch(events []state.OutboxEvent) {
	if p == nil {
		return
	}
	if p.topic == state.TaskTopic {
		sort.Slice(events, func(i, j int) bool {
			if events[i].CreatedAt.Equal(events[j].CreatedAt) {
				return events[i].EventID < events[j].EventID
			}
			return events[i].CreatedAt.Before(events[j].CreatedAt)
		})
	}
	for i := range events {
		p.emit("batch_member", &events[i], i, nil)
	}
}

func (p *scopedRelayPass) emit(stage string, event *state.OutboxEvent, index int, err error) {
	if p == nil || p.trace == nil {
		return
	}
	row := ScopedRelayTrace{PassID: p.id, RelayOwner: p.owner, Topic: p.topic, Stage: stage, At: time.Now().UTC(), BatchIndex: index}
	if event != nil {
		row.EventID, row.EventType, row.RelayAttempt = event.EventID, event.EventType, event.RelayAttempts
		created := event.CreatedAt
		row.CreatedAt = &created
	}
	if err != nil {
		row.Error = err.Error()
	}
	p.trace(row)
}

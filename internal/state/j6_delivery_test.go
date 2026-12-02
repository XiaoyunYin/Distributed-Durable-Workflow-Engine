package state

import (
	"strings"
	"testing"
	"time"

	"durable-agent-execution-engine/internal/j6"
)

func TestPostgresJ6ScopedClaimAndPublication(t *testing.T) {
	ctx, _, dsn := openJ6TestDatabase(t)
	t.Setenv(j6ClaimBeforeAckEnv, "1")
	store, err := NewFromURL(ctx, dsn)
	requireJ6Test(t, err)
	defer store.Close()

	fixture := newJ6ClaimFixture(t, ctx, store)
	workflow, err := store.GetWorkflow(ctx, fixture.WorkflowID)
	requireJ6Test(t, err)
	owner := NewID()
	eventRows, err := store.ClaimOutboxForTopic(ctx, owner, 10, time.Minute, EventTopic)
	requireJ6Test(t, err)
	if len(eventRows) == 0 {
		t.Fatal("J6 event relay found no event notices")
	}
	for _, row := range eventRows {
		if row.Topic != EventTopic {
			t.Fatalf("J6 event relay claimed task row: %s", row.EventID)
		}
	}
	taskRows, err := store.ClaimOutboxForTopic(ctx, owner, 10, time.Minute, TaskTopic)
	requireJ6Test(t, err)
	if len(taskRows) != 1 || taskRows[0].Topic != TaskTopic || taskRows[0].WorkflowID != fixture.WorkflowID {
		t.Fatalf("J6 task relay scope: %+v", taskRows)
	}
	event := taskRows[0]
	lane, err := j6.Lane(event.EventID)
	requireJ6Test(t, err)
	initial := j6.Notice{DeliveryID: NewID(), Transport: "pg", EventID: event.EventID,
		EventType: event.EventType, Lane: lane, Slot: lane / 2, RelayOwner: owner, RelayAttempt: event.RelayAttempts}
	check := func(notice j6.Notice, want string) {
		t.Helper()
		status, err := store.J6PublicationStatus(ctx, workflow.Namespace, notice)
		if err != nil || status != want {
			t.Fatalf("J6 publication confirmation for try %d: %s (%v), want %s", notice.RelayAttempt, status, err, want)
		}
	}
	check(initial, "pending")
	requireJ6Test(t, store.FinalizeOutboxPublication(ctx, event.EventID, owner, event.RelayAttempts, false, "retry", time.Millisecond))
	check(initial, "failed")
	_, err = store.Pool().Exec(ctx, `UPDATE engine.outbox SET next_attempt_at = clock_timestamp() WHERE event_id = $1`, event.EventID)
	requireJ6Test(t, err)
	retryOwner := NewID()
	retry, err := store.ClaimOutboxForTopic(ctx, retryOwner, 10, time.Minute, TaskTopic)
	requireJ6Test(t, err)
	if len(retry) != 1 || retry[0].EventID != event.EventID || retry[0].RelayAttempts != event.RelayAttempts+1 {
		t.Fatalf("J6 task was not reclaimed after failure: %+v", retry)
	}
	final := initial
	final.RelayOwner, final.RelayAttempt = retryOwner, retry[0].RelayAttempts
	requireJ6Test(t, store.FinalizeOutboxPublication(ctx, event.EventID, final.RelayOwner, final.RelayAttempt, true, "", 0))
	check(final, "published")
	check(initial, "failed")
}

func TestJ6TopicClaimSelection(t *testing.T) {
	legacy, args := outboxClaimQuery("")
	if strings.Contains(legacy, "$5") || len(args) != 0 {
		t.Fatal("unset J6 scope changed the legacy SQL arguments")
	}
	for _, topic := range []string{TaskTopic, EventTopic} {
		scoped, args := outboxClaimQuery(topic)
		if len(args) != 1 || args[0] != topic {
			t.Fatalf("J6 topic predicate must constrain candidate selection for %q: expected one topic binding", topic)
		}
		predicate := strings.Index(scoped, "AND topic = $5")
		if predicate < 0 {
			t.Fatalf("J6 topic predicate must constrain candidate selection for %q: topic predicate is missing", topic)
		}
		if predicate > strings.Index(scoped, "ORDER BY created_at, event_id") {
			t.Fatalf("J6 topic predicate must constrain candidate selection for %q: topic predicate must precede candidate ordering", topic)
		}
	}
}

func TestJ6PublicationConfirmationSelection(t *testing.T) {
	ack := "WHEN o.publish_state = 'PUBLISHED' AND p.broker_acknowledged THEN 'published'"
	publication := "LEFT JOIN engine.outbox_publications p ON p.event_id = o.event_id\n\t\t  AND p.relay_owner::text = $4 AND p.relay_attempt = $5"
	if !strings.Contains(j6PublicationStatusQuery, ack) || !strings.Contains(j6PublicationStatusQuery, publication) {
		t.Fatal("J6 publication confirmation must require the acknowledged exact relay try")
	}
}

func TestJ6Disposition(t *testing.T) {
	later, same := int64(2), int64(1)
	for _, tc := range []struct {
		name    string
		current *int64
		state   AttemptState
		want    string
	}{
		{"claimed", &same, AttemptClaimed, j6.Duplicate},
		{"terminal", nil, AttemptCanceled, j6.Duplicate},
		{"superseded", &later, AttemptTimedOut, j6.Stale},
		{"dispatchable", &same, AttemptDispatchable, ""},
		{"unresolved", &same, AttemptCreated, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := j6Disposition(1, tc.current, tc.state); got != tc.want {
				t.Fatalf("J6 durable disposition was %q, want %q", got, tc.want)
			}
		})
	}
}

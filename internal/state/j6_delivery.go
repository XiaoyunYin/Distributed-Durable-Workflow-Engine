package state

import (
	"context"
	"encoding/json"
	"errors"

	"durable-agent-execution-engine/internal/j6"
	"github.com/jackc/pgx/v5"
)

type J6DeliveryState struct {
	j6.Attempt
	Disposition string           `json:"disposition"`
	Task        *RuntimeActivity `json:"task,omitempty"`
}

func (s *Store) J6DeliveryEnabled() bool { return s != nil && s.j6ClaimWitness }

func j6Disposition(number int64, current *int64, state AttemptState) string {
	if current != nil && *current > number {
		return j6.Stale
	}
	switch state {
	case AttemptClaimed, AttemptSucceeded, AttemptFailedRetryable, AttemptFailedFinal,
		AttemptTimedOut, AttemptReplaced, AttemptOutcomeUnknown, AttemptCanceled:
		return j6.Duplicate
	}
	return ""
}

func (s *Store) ReadJ6Delivery(ctx context.Context, namespace string, notice j6.Notice) (J6DeliveryState, error) {
	if !s.J6DeliveryEnabled() {
		return J6DeliveryState{}, errors.New("J6 claim witness is required")
	}
	var payload json.RawMessage
	err := s.pool.QueryRow(ctx, `
		SELECT o.payload FROM engine.outbox o JOIN engine.workflow_executions w USING (workflow_id)
		WHERE o.event_id = $1 AND o.topic = $2 AND o.event_type = $3 AND o.schema_version = 1
		  AND w.namespace = $4 AND ($5 <> 'pg' OR
		    (o.publish_state = 'CLAIMED' AND o.claim_owner::text = $6 AND o.relay_attempts = $7
		      AND o.claim_expires_at > clock_timestamp()))`,
		notice.EventID, TaskTopic, notice.EventType, namespace, notice.Transport, notice.RelayOwner, notice.RelayAttempt).Scan(&payload)
	if errors.Is(err, pgx.ErrNoRows) {
		return J6DeliveryState{}, ErrOutboxNotFound
	}
	if err != nil {
		return J6DeliveryState{}, err
	}
	var result J6DeliveryState
	if err := json.Unmarshal(payload, &result.Attempt); err != nil {
		return result, err
	}
	if result.WorkflowID == "" || result.NodeID != "pure.echo" || result.Iteration < 0 || result.AttemptNumber <= 0 {
		return result, ErrInvalidEvent
	}
	var current *int64
	var attemptState AttemptState
	err = s.pool.QueryRow(ctx, `
		SELECT n.current_attempt_number, a.state
		FROM engine.activity_attempts a JOIN engine.node_instances n USING (workflow_id, node_id, iteration)
		WHERE a.workflow_id = $1 AND a.node_id = $2 AND a.iteration = $3 AND a.attempt_number = $4`,
		result.WorkflowID, result.NodeID, result.Iteration, result.AttemptNumber).Scan(&current, &attemptState)
	if errors.Is(err, pgx.ErrNoRows) {
		return result, ErrAttemptNotCurrent
	}
	if err != nil {
		return result, err
	}
	result.Disposition = j6Disposition(result.AttemptNumber, current, attemptState)
	if result.Disposition != "" {
		return result, nil
	}
	if current == nil || *current != result.AttemptNumber || attemptState != AttemptDispatchable {
		return result, ErrAttemptNotCurrent
	}
	result.Task, err = s.RuntimeActivity(ctx, namespace, payload)
	return result, err
}

const j6PublicationStatusQuery = `
		SELECT CASE
			WHEN o.publish_state = 'PUBLISHED' AND p.broker_acknowledged THEN 'published'
			WHEN o.publish_state = 'CLAIMED' AND o.claim_owner::text = $4 AND o.relay_attempts = $5
			  AND o.claim_expires_at > clock_timestamp() THEN 'pending'
			ELSE 'failed' END
		FROM engine.outbox o JOIN engine.workflow_executions w USING (workflow_id)
		LEFT JOIN engine.outbox_publications p ON p.event_id = o.event_id
		  AND p.relay_owner::text = $4 AND p.relay_attempt = $5
		WHERE o.event_id = $1 AND o.topic = $2 AND o.event_type = $3 AND w.namespace = $6`

// J6PublicationStatus joins the successful publication to the exact delivery
// try. A later successful retry cannot release an earlier slot execution.
func (s *Store) J6PublicationStatus(ctx context.Context, namespace string, notice j6.Notice) (string, error) {
	if !s.J6DeliveryEnabled() {
		return "", errors.New("J6 claim witness is required")
	}
	var status string
	err := s.pool.QueryRow(ctx, j6PublicationStatusQuery,
		notice.EventID, TaskTopic, notice.EventType, notice.RelayOwner, notice.RelayAttempt, namespace).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return "failed", nil
	}
	return status, err
}

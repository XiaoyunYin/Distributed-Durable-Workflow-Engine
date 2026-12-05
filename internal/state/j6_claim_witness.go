package state

import (
	"context"
	"crypto/sha256"
	"fmt"
	"os"

	"github.com/jackc/pgx/v5"
)

const j6ClaimBeforeAckEnv = "RUNTIME_J6_CLAIM_BEFORE_ACK"

func j6ClaimWitnessFromEnvironment() (bool, error) {
	switch value := os.Getenv(j6ClaimBeforeAckEnv); value {
	case "", "0":
		return false, nil
	case "1":
		return true, nil
	default:
		return false, fmt.Errorf("%s must be 0 or 1, got %q", j6ClaimBeforeAckEnv, value)
	}
}

// The database samples the lower bound in a separate statement after the
// attempt update. ClaimAttempt owns the transaction and commits both writes.
func appendJ6ClaimWitness(ctx context.Context, tx pgx.Tx, input ClaimInput, attemptNumber int64, token string) error {
	digest := sha256.Sum256([]byte(token))
	_, err := tx.Exec(ctx, `
		INSERT INTO engine.j6_claim_witnesses
			(workflow_id, node_id, iteration, attempt_number, claim_request_id, claim_token_sha256, worker_id, lower_bound)
		VALUES ($1, $2, $3, $4, $5, $6, $7, pg_catalog.clock_timestamp())`,
		input.WorkflowID, input.NodeID, input.Iteration, attemptNumber, input.RequestID, digest[:], input.WorkerID)
	if err != nil {
		return fmt.Errorf("append J6 claim witness: %w", err)
	}
	return nil
}

// A replay matches the original worker and token on the locked attempt.
// The independent W7 read remains the authority for issuing an ack permit.
func checkJ6ClaimWitness(ctx context.Context, tx pgx.Tx, input ClaimInput, attemptNumber int64, token string) error {
	digest := sha256.Sum256([]byte(token))
	var present bool
	err := tx.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM engine.j6_claim_witnesses
			WHERE workflow_id = $1 AND node_id = $2 AND iteration = $3 AND attempt_number = $4
				AND claim_request_id = $5 AND claim_token_sha256 = $6 AND worker_id = $7
		)`, input.WorkflowID, input.NodeID, input.Iteration, attemptNumber, input.RequestID, digest[:], input.WorkerID).Scan(&present)
	if err != nil {
		return fmt.Errorf("read original J6 claim witness: %w", err)
	}
	if !present {
		return fmt.Errorf("original J6 claim witness missing or mismatched for %s/%s/%d/%d",
			input.WorkflowID, input.NodeID, input.Iteration, attemptNumber)
	}
	return nil
}

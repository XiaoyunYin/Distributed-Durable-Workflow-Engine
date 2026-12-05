package state

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"durable-agent-execution-engine/migrations"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestJ6ClaimWitnessMode(t *testing.T) {
	for _, value := range []string{"", "0", "1", "true"} {
		t.Run("value="+value, func(t *testing.T) {
			t.Setenv(j6ClaimBeforeAckEnv, value)
			enabled, err := j6ClaimWitnessFromEnvironment()
			if enabled != (value == "1") || (err != nil) != (value == "true") {
				t.Fatalf("mode %q: enabled=%v, err=%v", value, enabled, err)
			}
		})
	}
}

func TestPostgresJ6ClaimWitnessUnsetLegacyEquivalence(t *testing.T) {
	ctx, admin, dsn := openJ6TestDatabase(t)
	t.Setenv(j6ClaimBeforeAckEnv, "")
	requireJ6Test(t, os.Unsetenv(j6ClaimBeforeAckEnv))
	store, err := NewFromURL(ctx, dsn)
	requireJ6Test(t, err)
	defer store.Close()

	legacy := newJ6ClaimFixture(t, ctx, store)
	first, err := store.ClaimAttempt(ctx, legacy)
	requireJ6Test(t, err)
	assertJ6Claim(t, ctx, admin, legacy, first)
	legacyResponse, err := json.Marshal(first)
	requireJ6Test(t, err)
	legacyRow := j6TestAttemptBytes(t, ctx, admin, legacy.WorkflowID)

	applyJ6TestMigration(t, ctx, admin, "up")
	replayed, err := store.ClaimAttempt(ctx, legacy)
	requireJ6Test(t, err)
	replayResponse, err := json.Marshal(replayed)
	requireJ6Test(t, err)
	if !bytes.Equal(legacyResponse, replayResponse) ||
		!bytes.Equal(legacyRow, j6TestAttemptBytes(t, ctx, admin, legacy.WorkflowID)) {
		t.Fatal("installing the J6 migration changed the unset claim replay bytes")
	}

	// A fresh claim after installation also uses the legacy contract and
	// leaves the J6 table empty, including when its request is replayed.
	fresh := newJ6ClaimFixture(t, ctx, store)
	claimed, err := store.ClaimAttempt(ctx, fresh)
	requireJ6Test(t, err)
	assertJ6Claim(t, ctx, admin, fresh, claimed)
	replayed, err = store.ClaimAttempt(ctx, fresh)
	requireJ6Test(t, err)
	if replayed != claimed {
		t.Fatal("unset replay changed the claim response")
	}
	var count int
	requireJ6Test(t, admin.QueryRow(ctx, `SELECT count(*) FROM engine.j6_claim_witnesses`).Scan(&count))
	if count != 0 {
		t.Fatalf("unset mode wrote %d J6 claim witnesses", count)
	}

	t.Setenv(j6ClaimBeforeAckEnv, "1")
	enabled, err := NewFromURL(ctx, dsn)
	requireJ6Test(t, err)
	defer enabled.Close()
	if _, err := enabled.ClaimAttempt(ctx, legacy); err == nil || !strings.Contains(err.Error(), "original J6 claim witness missing") {
		t.Fatalf("enabled replay did not require the original witness: %v", err)
	}
	requireJ6Test(t, admin.QueryRow(ctx, `SELECT count(*) FROM engine.j6_claim_witnesses`).Scan(&count))
	if count != 0 {
		t.Fatalf("enabled replay fabricated %d historical claim witnesses", count)
	}
}

func TestPostgresJ6ClaimWitnessAtomicAndImmutable(t *testing.T) {
	ctx, admin, dsn := openJ6TestDatabase(t)
	applyJ6TestMigration(t, ctx, admin, "up")
	t.Setenv(j6ClaimBeforeAckEnv, "1")
	store, err := NewFromURL(ctx, dsn)
	requireJ6Test(t, err)
	defer store.Close()
	reader, err := pgx.Connect(ctx, dsn)
	requireJ6Test(t, err)
	defer reader.Close(context.Background())
	_, err = reader.Exec(ctx, `SET default_transaction_read_only = on`)
	requireJ6Test(t, err)

	input := newJ6ClaimFixture(t, ctx, store)
	before := j6TestAttemptBytes(t, ctx, admin, input.WorkflowID)
	_, err = admin.Exec(ctx, `ALTER TABLE engine.j6_claim_witnesses
		ADD CONSTRAINT test_reject_witness CHECK (false) NOT VALID`)
	requireJ6Test(t, err)
	result, err := store.ClaimAttempt(ctx, input)
	var pgErr *pgconn.PgError
	if result != (ClaimResult{}) || !errors.As(err, &pgErr) || pgErr.ConstraintName != "test_reject_witness" {
		t.Fatalf("claim did not propagate witness failure: %+v, err=%v", result, err)
	}
	if after := j6TestAttemptBytes(t, ctx, admin, input.WorkflowID); !bytes.Equal(before, after) {
		t.Fatal("attempt changed despite witness insertion failure")
	}
	var count int
	requireJ6Test(t, reader.QueryRow(ctx, `SELECT count(*) FROM engine.j6_claim_witnesses`).Scan(&count))
	if count != 0 {
		t.Fatalf("reader found %d witnesses after rollback", count)
	}
	_, err = admin.Exec(ctx, `ALTER TABLE engine.j6_claim_witnesses DROP CONSTRAINT test_reject_witness`)
	requireJ6Test(t, err)

	claim, err := store.ClaimAttempt(ctx, input)
	requireJ6Test(t, err)
	assertJ6Claim(t, ctx, admin, input, claim)
	var requestID, workerID string
	var digest []byte
	var lower, updated time.Time
	requireJ6Test(t, reader.QueryRow(ctx, `
		SELECT w.claim_request_id, w.worker_id, w.claim_token_sha256, w.lower_bound, a.updated_at
		FROM engine.j6_claim_witnesses w
		JOIN engine.activity_attempts a USING (workflow_id, node_id, iteration, attempt_number)
		WHERE w.workflow_id=$1 AND w.node_id=$2 AND w.iteration=$3 AND w.attempt_number=$4`,
		input.WorkflowID, input.NodeID, input.Iteration, input.ExpectedAttempt).
		Scan(&requestID, &workerID, &digest, &lower, &updated))
	var upper time.Time
	requireJ6Test(t, reader.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&upper))
	hash := sha256.Sum256([]byte(claim.ClaimToken))
	if requestID != input.RequestID || workerID != input.WorkerID || !bytes.Equal(digest, hash[:]) ||
		lower.Before(updated) || lower.After(upper) {
		t.Fatal("committed witness did not match the claim identity, token hash or database clock bounds")
	}

	replayed, err := store.ClaimAttempt(ctx, input)
	requireJ6Test(t, err)
	if claim != replayed {
		t.Fatal("idempotent claim replay returned a different claim")
	}
	otherWorker := input
	otherWorker.WorkerID = "different-worker"
	if _, err := store.ClaimAttempt(ctx, otherWorker); !errors.Is(err, ErrStaleClaim) {
		t.Fatalf("replay by a different worker: %v", err)
	}
	duplicate := input
	duplicate.RequestID = NewID()
	if _, err := store.ClaimAttempt(ctx, duplicate); !errors.Is(err, ErrAttemptNotCurrent) {
		t.Fatalf("duplicate claim with new request ID: %v", err)
	}
	for _, sql := range []string{
		`UPDATE engine.j6_claim_witnesses SET lower_bound = clock_timestamp()`,
		`DELETE FROM engine.j6_claim_witnesses`,
		`TRUNCATE engine.j6_claim_witnesses`,
	} {
		_, err := admin.Exec(ctx, sql)
		if !errors.As(err, &pgErr) || pgErr.Code != "55000" {
			t.Fatalf("mutation %q was not rejected: %v", sql, err)
		}
	}
	var retainedLower time.Time
	requireJ6Test(t, reader.QueryRow(ctx, `SELECT lower_bound FROM engine.j6_claim_witnesses`).Scan(&retainedLower))
	if !retainedLower.Equal(lower) {
		t.Fatal("the original witness clock bound changed")
	}

	t.Run("concurrent requests commit one claim and witness", func(t *testing.T) {
		first := newJ6ClaimFixture(t, ctx, store)
		second := first
		second.RequestID, second.WorkerID = NewID(), "competing-worker"
		type outcome struct {
			input ClaimInput
			claim ClaimResult
			err   error
		}
		start := make(chan struct{})
		outcomes := make(chan outcome, 2)
		for _, contender := range []ClaimInput{first, second} {
			go func() {
				<-start
				result, err := store.ClaimAttempt(ctx, contender)
				outcomes <- outcome{contender, result, err}
			}()
		}
		close(start)
		results := []outcome{<-outcomes, <-outcomes}
		var winner *outcome
		for i := range results {
			result := &results[i]
			if result.err == nil {
				if winner != nil {
					t.Fatal("both claim requests were accepted")
				}
				winner = result
			} else if !errors.Is(result.err, ErrAttemptNotCurrent) {
				t.Fatal(result.err)
			}
		}
		if winner == nil {
			t.Fatal("neither claim request was accepted")
		}
		assertJ6Claim(t, ctx, admin, winner.input, winner.claim)
		var request string
		requireJ6Test(t, reader.QueryRow(ctx, `
			SELECT claim_request_id FROM engine.j6_claim_witnesses WHERE workflow_id=$1`, first.WorkflowID).Scan(&request))
		if request != winner.input.RequestID {
			t.Fatal("the durable witness did not identify the accepted request")
		}
	})

	applyJ6TestMigration(t, ctx, admin, "down")
	// Losing the J6 migration fails closed on both new claims and replays.
	if _, err := store.ClaimAttempt(ctx, input); !errors.As(err, &pgErr) || pgErr.Code != "42P01" {
		t.Fatalf("replay did not require the witness table: %v", err)
	}
	missingTable := newJ6ClaimFixture(t, ctx, store)
	unclaimed := j6TestAttemptBytes(t, ctx, admin, missingTable.WorkflowID)
	if _, err := store.ClaimAttempt(ctx, missingTable); !errors.As(err, &pgErr) || pgErr.Code != "42P01" {
		t.Fatalf("new claim did not require the witness table: %v", err)
	}
	if !bytes.Equal(unclaimed, j6TestAttemptBytes(t, ctx, admin, missingTable.WorkflowID)) {
		t.Fatal("attempt advanced without the witness table")
	}
}

func openJ6TestDatabase(t *testing.T) (context.Context, *pgx.Conn, string) {
	t.Helper()
	dsn := integrationDatabaseURL(t)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	t.Cleanup(cancel)
	admin, err := pgx.Connect(ctx, dsn)
	requireJ6Test(t, err)
	t.Cleanup(func() { _ = admin.Close(context.Background()) })
	name := "j6_" + strings.ReplaceAll(NewID(), "-", "")
	db := pgx.Identifier{name}.Sanitize()
	_, err = admin.Exec(ctx, "CREATE DATABASE "+db)
	requireJ6Test(t, err)
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		if _, err := admin.Exec(cleanup, "DROP DATABASE "+db+" WITH (FORCE)"); err != nil {
			t.Error(err)
		}
	})
	target, err := url.Parse(dsn)
	requireJ6Test(t, err)
	target.Path, target.RawPath = "/"+name, ""
	conn, err := pgx.Connect(ctx, target.String())
	requireJ6Test(t, err)
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	if conn.Config().Database != name {
		t.Fatalf("expected isolated test database %q", name)
	}
	files, err := migrations.SQL.ReadDir(".")
	requireJ6Test(t, err)
	for _, file := range files {
		sql, err := migrations.SQL.ReadFile(file.Name())
		requireJ6Test(t, err)
		_, err = conn.Exec(ctx, string(sql), pgx.QueryExecModeSimpleProtocol)
		if err != nil {
			t.Fatalf("migration %s: %v", file.Name(), err)
		}
	}
	return ctx, conn, target.String()
}

func applyJ6TestMigration(t *testing.T, ctx context.Context, conn *pgx.Conn, direction string) {
	t.Helper()
	file := filepath.Join("..", "..", "migrations", "j6", "000059_j6_claim_witnesses."+direction+".sql")
	sql, err := os.ReadFile(file)
	requireJ6Test(t, err)
	_, err = conn.Exec(ctx, string(sql), pgx.QueryExecModeSimpleProtocol)
	requireJ6Test(t, err)
}

func newJ6ClaimFixture(t *testing.T, ctx context.Context, store *Store) ClaimInput {
	t.Helper()
	id, _, lease := createM4Fixture(t, ctx, store, EffectPure)
	ref := leaseRef(lease)
	requireJ6Test(t, store.ApplyOwnerTransition(ctx, OwnerTransitionInput{
		Lease: ref, WorkflowID: id, ExpectedRevision: 1, NewState: StateWaitingActivity,
		ActorID: "j6-test-owner", Reason: "SCHEDULE_ACTIVITY", NodeID: "root", NodeState: ptrState(StateWaitingActivity),
	}))
	attempt, err := store.CreateAttempt(ctx, AttemptInput{
		Lease: ref, WorkflowID: id, NodeID: "root", ExpectedRevision: 2, EffectClass: EffectPure, ActorID: "j6-test-owner",
	})
	requireJ6Test(t, err)
	return ClaimInput{
		WorkflowID: id, NodeID: "root", ExpectedAttempt: attempt.AttemptNumber,
		WorkerID: "j6-test-worker", RequestID: NewID(), AttemptLease: time.Minute,
	}
}

func assertJ6Claim(t *testing.T, ctx context.Context, conn *pgx.Conn, input ClaimInput, claim ClaimResult) {
	t.Helper()
	var state, token, worker, request string
	var deadline time.Time
	requireJ6Test(t, conn.QueryRow(ctx, `
		SELECT state, claim_token::text, worker_id, worker_request_id, heartbeat_deadline
		FROM engine.activity_attempts WHERE workflow_id=$1 AND node_id=$2 AND iteration=$3 AND attempt_number=$4`,
		input.WorkflowID, input.NodeID, input.Iteration, input.ExpectedAttempt).Scan(&state, &token, &worker, &request, &deadline))
	if claim.AttemptNumber != input.ExpectedAttempt || claim.EffectClass != EffectPure || claim.ClaimToken == "" ||
		state != "CLAIMED" || worker != input.WorkerID || request != input.RequestID ||
		token != claim.ClaimToken || !deadline.Equal(claim.HeartbeatDeadline) {
		t.Fatal("claim response and committed attempt do not match the legacy claim contract")
	}
}

func j6TestAttemptBytes(t *testing.T, ctx context.Context, conn *pgx.Conn, workflowID string) []byte {
	t.Helper()
	var raw []byte
	requireJ6Test(t, conn.QueryRow(ctx, `
		SELECT to_jsonb(a) FROM engine.activity_attempts a WHERE workflow_id=$1`, workflowID).Scan(&raw))
	return raw
}

func requireJ6Test(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

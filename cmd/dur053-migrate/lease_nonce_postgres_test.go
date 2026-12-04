package main

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"durable-agent-execution-engine/internal/state"
	"durable-agent-execution-engine/migrations"
)

func TestR511MigrationCutoverPostgres(t *testing.T) {
	ctx, conn, dsn := migrationDatabase(t)
	entries, err := migrations.SQL.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), "000027_") {
			continue
		}
		raw, err := migrations.SQL.ReadFile(entry.Name())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := conn.Exec(ctx, string(raw)); err != nil {
			t.Fatalf("legacy schema %s: %v", entry.Name(), err)
		}
	}
	if old, err := state.NewFromURL(ctx, dsn); err == nil {
		old.Close()
		t.Fatal("writer startup admitted an older restored schema")
	} else if !strings.Contains(err.Error(), "lease nonce migration 27 is required") {
		t.Fatalf("unexpected old-schema refusal: %v", err)
	}
	if _, err := conn.Exec(ctx, `
        UPDATE engine.partition_leases SET owner_id=gen_random_uuid(), epoch=6,
            lease_expires_at=clock_timestamp()+interval '1 minute' WHERE partition_id=2;
        INSERT INTO engine.workflow_definitions (definition_id,version,definition_hash,graph)
            VALUES ('r511',1,'definition','{}');
        INSERT INTO engine.workflow_executions
            (workflow_id,submission_key,submission_payload_hash,definition_id,definition_version,partition_id,state,revision)
            VALUES ('r511','r511','input','r511',1,2,'WAITING_ACTIVITY',2);
        INSERT INTO engine.node_instances (workflow_id,node_id,state,current_attempt_number)
            VALUES ('r511','pure.echo','WAITING_ACTIVITY',1);
        INSERT INTO engine.activity_attempts
            (workflow_id,node_id,iteration,attempt_number,state,effect_class,claim_token,worker_id,worker_request_id,heartbeat_deadline)
            VALUES ('r511','pure.echo',0,1,'CLAIMED','PURE_ACTIVITY',gen_random_uuid(),'worker','same-request',clock_timestamp()+interval '3 minutes');
        INSERT INTO engine.outbox (event_id,workflow_id,aggregate_revision,event_type,payload)
            SELECT gen_random_uuid(),'r511',i,'fixture','{}' FROM generate_series(0,2) i;
        INSERT INTO engine.scheduler_wakeups
            (wakeup_id,workflow_id,partition_id,event_id,reason,state,claim_owner,claim_epoch,claim_expires_at,consumed_at)
            SELECT gen_random_uuid(),'r511',2,event_id,'fixture',
                CASE aggregate_revision WHEN 0 THEN 'PENDING' WHEN 1 THEN 'CLAIMED' ELSE 'CONSUMED' END,
                CASE WHEN aggregate_revision=1 THEN owner_id END,
                CASE WHEN aggregate_revision=1 THEN epoch END,
                CASE WHEN aggregate_revision=1 THEN lease_expires_at END,
                CASE WHEN aggregate_revision=2 THEN clock_timestamp() END
            FROM engine.outbox CROSS JOIN engine.partition_leases WHERE workflow_id='r511' AND partition_id=2;
    `); err != nil {
		t.Fatal(err)
	}
	// Exercise an existing optional capture deployment as well as the base schema.
	capture, err := os.ReadFile("../../migrations/k6_capture/000024_k6_capture.up.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, string(capture)); err != nil {
		t.Fatal(err)
	}
	var token string
	if err := conn.QueryRow(ctx, `SELECT claim_token::text FROM engine.activity_attempts WHERE workflow_id='r511'`).Scan(&token); err != nil {
		t.Fatal(err)
	}
	if err := run(); err != nil {
		t.Fatal(err)
	}
	if err := run(); err != nil {
		t.Fatalf("repeating the migration changed its ledger: %v", err)
	}
	var cutover bool
	if err := conn.QueryRow(ctx, `
        SELECT (SELECT owner_id IS NULL AND lease_nonce IS NULL AND lease_expires_at IS NULL AND epoch=6
                  FROM engine.partition_leases WHERE partition_id=2)
           AND EXISTS (SELECT 1 FROM engine.schema_migrations WHERE version=24)
		   AND EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid='engine.k6_owner_write_transactions'::regclass
		               AND attname='lease_nonce' AND NOT attisdropped)
		   AND (SELECT count(*)=2 FROM engine.scheduler_wakeups WHERE state='PENDING')
           AND (SELECT count(*)=1 FROM engine.scheduler_wakeups WHERE state='CONSUMED' AND consumed_at IS NOT NULL)
           AND (SELECT bool_and(claim_owner IS NULL AND claim_epoch IS NULL AND claim_nonce IS NULL AND claim_expires_at IS NULL)
                  FROM engine.scheduler_wakeups)`).Scan(&cutover); err != nil || !cutover {
		t.Fatalf("legacy leases or wakeups were not invalidated: %t %v", cutover, err)
	}
	if _, err := conn.Exec(ctx, `UPDATE engine.partition_leases SET owner_id=gen_random_uuid(),
        lease_expires_at=clock_timestamp()+interval '1 minute' WHERE partition_id=2`); err == nil {
		t.Fatal("legacy writer created a held lease without a nonce")
	}
	db, err := state.NewFromURL(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	lease, acquired, err := db.AcquireLease(ctx, 2, state.NewID(), time.Minute)
	if err != nil || !acquired || lease.Epoch != 7 || !state.ValidLeaseNonce(lease.LeaseNonce) {
		t.Fatalf("fresh acquisition after cutover: %+v %v", lease, err)
	}
	if _, err := db.HeartbeatAttempt(ctx, state.HeartbeatInput{WorkflowID: "r511", NodeID: "pure.echo",
		AttemptNumber: 1, ClaimToken: token, Extension: time.Minute}); err != nil {
		t.Fatalf("surviving worker claim lost authority: %v", err)
	}
	input := state.ResultInput{WorkflowID: "r511", NodeID: "pure.echo", AttemptNumber: 1, ClaimToken: token,
		AttemptState: state.AttemptSucceeded, Payload: json.RawMessage(`{"done":true}`)}
	for i := 0; i < 2; i++ {
		receipt, err := db.RecordResultReceipt(ctx, input)
		if err != nil || receipt.Disposition != state.ResultAccepted {
			t.Fatalf("surviving worker result or retry: %+v %v", receipt, err)
		}
	}
	var revision, results int64
	if err := conn.QueryRow(ctx, `SELECT revision,
        (SELECT count(*) FROM engine.transition_history WHERE workflow_id='r511' AND reason='ATTEMPT_RESULT_RECORDED')
        FROM engine.workflow_executions WHERE workflow_id='r511'`).Scan(&revision, &results); err != nil || revision != 3 || results != 1 {
		t.Fatalf("expected one durable result, rev=%d rows=%d: %v", revision, results, err)
	}
}

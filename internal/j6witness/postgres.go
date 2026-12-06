package j6witness

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"durable-agent-execution-engine/internal/j6"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const ReaderRole = "j6_witness"

// ErrInvalidDSN marks a witness DSN that cannot be parsed. It is a configuration
// error: retrying cannot fix it.
var ErrInvalidDSN = errors.New("invalid witness DSN")

type Postgres struct {
	Pool      *pgxpool.Pool
	Namespace string
}

func OpenPostgres(ctx context.Context, dsn, namespace string) (*Postgres, error) {
	config, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, ErrInvalidDSN
	}
	config.MaxConns, config.MinConns, config.MinIdleConns = 1, 0, 0
	config.ConnConfig.RuntimeParams["default_transaction_read_only"] = "on"
	config.ConnConfig.RuntimeParams["statement_timeout"] = "2000"
	config.AfterConnect = func(ctx context.Context, c *pgx.Conn) error {
		var readOnly bool
		err := c.QueryRow(ctx, `SELECT session_user = 'j6_witness' AND current_user = session_user
    AND current_setting('transaction_read_only') = 'on'
    AND NOT (SELECT rolsuper OR rolcreaterole OR rolcreatedb OR rolreplication OR rolbypassrls
             FROM pg_roles WHERE rolname = current_user)
    AND NOT EXISTS (SELECT FROM pg_auth_members m JOIN pg_roles r ON r.oid = m.member
                    WHERE r.rolname = current_user)
    AND NOT has_schema_privilege('engine', 'CREATE')
    AND NOT EXISTS (SELECT FROM pg_tables WHERE schemaname = 'engine' AND
       (tableowner = current_user OR has_table_privilege(format('%I.%I',schemaname,tablename),
         'INSERT, UPDATE, DELETE, TRUNCATE, TRIGGER') OR
        has_any_column_privilege(format('%I.%I',schemaname,tablename), 'INSERT, UPDATE')))`).Scan(&readOnly)
		if err != nil || !readOnly {
			return errors.New("witness requires the dedicated read-only PostgreSQL role")
		}
		return nil
	}
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return &Postgres{Pool: pool, Namespace: namespace}, nil
}

func (p *Postgres) Clock(ctx context.Context) (stamp time.Time, err error) {
	err = p.Pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&stamp)
	return
}

const claimRows = `SELECT c.workflow_id,c.node_id,c.iteration,c.attempt_number,c.claim_request_id,
      encode(c.claim_token_sha256,'hex') AS claim_token_sha256,c.worker_id,c.lower_bound
   FROM engine.j6_claim_witnesses c JOIN engine.workflow_executions w USING (workflow_id) WHERE w.namespace=$1
   ORDER BY c.workflow_id,c.node_id,c.iteration,c.attempt_number`

func (p *Postgres) Claims(ctx context.Context) (json.RawMessage, error) {
	var rows json.RawMessage
	err := p.Pool.QueryRow(ctx, "SELECT COALESCE(json_agg(t),'[]'::json) FROM ("+claimRows+") t",
		p.Namespace).Scan(&rows)
	return rows, err
}

const deliveryProofQuery = `
 SELECT a.workflow_id, a.node_id, a.iteration, a.attempt_number, a.state,
   COALESCE(n.current_attempt_number, 0),
   c.claim_request_id, encode(c.claim_token_sha256, 'hex'), c.worker_id, c.lower_bound
 FROM engine.outbox o JOIN engine.workflow_executions w USING (workflow_id)
 JOIN engine.activity_attempts a ON a.workflow_id = o.workflow_id
   AND o.payload->>'workflow_id' = a.workflow_id AND o.payload->>'node_id' = a.node_id
   AND o.payload->>'iteration' = a.iteration::text AND o.payload->>'attempt_number' = a.attempt_number::text
 JOIN engine.node_instances n ON (n.workflow_id,n.node_id,n.iteration)=(a.workflow_id,a.node_id,a.iteration)
 LEFT JOIN engine.j6_claim_witnesses c ON (c.workflow_id,c.node_id,c.iteration,c.attempt_number)=
   (a.workflow_id,a.node_id,a.iteration,a.attempt_number)
   AND c.worker_id=a.worker_id AND c.claim_request_id=a.worker_request_id
   AND c.claim_token_sha256=sha256(convert_to(a.claim_token::text,'UTF8'))
 WHERE w.namespace = $1 AND o.event_id = $2 AND o.event_type = $3
   AND o.topic = 'durable-agent.tasks.v1' AND o.schema_version = 1
   AND ($4 = 'kafka' OR (o.publish_state = 'CLAIMED' AND o.claim_owner::text = $5
           AND o.relay_attempts = $6 AND o.claim_expires_at > clock_timestamp()))`

func (p *Postgres) Delivery(ctx context.Context, notice j6.Notice) (Proof, error) {
	var proof Proof
	tx, err := p.Pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted, AccessMode: pgx.ReadOnly})
	if err != nil {
		return proof, err
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	if err := tx.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&proof.Lower); err != nil {
		return proof, err
	}
	var request, hash, worker *string
	var lower *time.Time
	err = tx.QueryRow(ctx, deliveryProofQuery, p.Namespace, notice.EventID, notice.EventType, notice.Transport,
		notice.RelayOwner, notice.RelayAttempt).Scan(&proof.Attempt.WorkflowID, &proof.Attempt.NodeID, &proof.Attempt.Iteration,
		&proof.Attempt.AttemptNumber, &proof.State, &proof.Current, &request, &hash, &worker, &lower)
	if err != nil {
		return proof, err
	}
	if request != nil && hash != nil && worker != nil && lower != nil {
		proof.Claim = &Claim{proof.Attempt, *request, *hash, *worker, *lower}
	}
	if err := tx.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&proof.Upper); err != nil {
		return proof, err
	}
	return proof, tx.Commit(ctx)
}

type Snapshot struct {
	ID     string                     `json:"snapshot_id"`
	Lower  time.Time                  `json:"db_lower"`
	Upper  time.Time                  `json:"db_upper"`
	Tables map[string]json.RawMessage `json:"tables"`
}

var snapshotQueries = []struct{ name, query string }{
	{"workflows", `SELECT w.workflow_id,w.submission_key,w.submission_payload_hash,w.definition_id,w.definition_version,w.state,w.revision
   FROM engine.workflow_executions w WHERE w.namespace=$1 ORDER BY w.workflow_id`},
	{"attempts", `SELECT a.workflow_id,a.node_id,a.iteration,a.attempt_number,a.state,a.is_current,a.worker_id,a.worker_request_id,
      a.result,a.claim_token IS NOT NULL AS has_claim,
      encode(sha256(convert_to(a.claim_token::text,'UTF8')),'hex') AS claim_token_sha256
   FROM engine.activity_attempts a JOIN engine.workflow_executions w USING (workflow_id) WHERE w.namespace=$1
   ORDER BY a.workflow_id,a.node_id,a.iteration,a.attempt_number`},
	{"claims", claimRows},
	{"outbox", `SELECT o.event_id,o.workflow_id,o.event_type,o.topic,o.publish_state,o.relay_attempts,o.payload,
     o.created_at,o.published_at,o.aggregate_revision
   FROM engine.outbox o JOIN engine.workflow_executions w USING (workflow_id) WHERE w.namespace=$1
   ORDER BY o.event_id`},
	{"outbox_inventory", `SELECT o.event_id FROM engine.outbox o
   JOIN engine.workflow_executions w USING (workflow_id) WHERE w.namespace=$1 ORDER BY o.event_id`},
	{"publications", `SELECT p.* FROM engine.outbox_publications p JOIN engine.outbox o USING (event_id)
   JOIN engine.workflow_executions w USING (workflow_id) WHERE w.namespace=$1 ORDER BY p.event_id,p.relay_attempt`},
	{"history", `SELECT h.workflow_id,h.node_id,h.iteration,h.attempt_number,h.revision,h.reason,h.new_state
   FROM engine.transition_history h JOIN engine.workflow_executions w USING (workflow_id) WHERE w.namespace=$1
   ORDER BY h.workflow_id,h.revision`},
	{"receipts", `SELECT h.workflow_id,h.node_id,h.iteration,h.attempt_number,h.revision,a.result
   FROM engine.transition_history h JOIN engine.workflow_executions w USING (workflow_id)
   JOIN engine.activity_attempts a ON (a.workflow_id,a.node_id,a.iteration,a.attempt_number)=
      (h.workflow_id,h.node_id,h.iteration,h.attempt_number)
   WHERE w.namespace=$1 AND h.reason='ATTEMPT_RESULT_RECORDED' AND a.result IS NOT NULL
   ORDER BY h.workflow_id,h.revision`},
}

func (p *Postgres) Snapshot(ctx context.Context) (Snapshot, error) {
	s := Snapshot{Tables: make(map[string]json.RawMessage)}
	// Reserve one connection across the clock sample and snapshot acquisition.
	conn, err := p.Pool.Acquire(ctx)
	if err != nil {
		return s, err
	}
	defer conn.Release()
	if err := conn.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&s.Lower); err != nil {
		return s, err
	}
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return s, err
	}
	defer tx.Rollback(context.WithoutCancel(ctx))
	if err := tx.QueryRow(ctx, "SELECT pg_current_snapshot()::text, clock_timestamp()").Scan(&s.ID, &s.Upper); err != nil {
		return s, err
	}
	for _, table := range snapshotQueries {
		var rows json.RawMessage
		err := tx.QueryRow(ctx, "SELECT COALESCE(json_agg(t),'[]'::json) FROM ("+table.query+") t", p.Namespace).Scan(&rows)
		if err != nil {
			return s, err
		}
		s.Tables[table.name] = rows
	}
	return s, tx.Commit(ctx)
}

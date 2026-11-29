package j9aharness

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5"
)

// RestoreFixture only accepts a pristine, migrated disposable database.
// Definitions and terminal workflow parent rows provide the original FK
// identities. No original publication, consumer, or scheduler state is copied.
func RestoreFixture(ctx context.Context, conn *pgx.Conn, fixture Fixture) error {
	if fixture.SourceSHA != GridArchiveSHA || len(fixture.Workflows) != FixtureWorkflows ||
		len(fixture.Events) != FixtureRows || len(fixture.Manifest) != FixtureRows {
		return errors.New("invalid sealed J9a fixture")
	}
	tx, err := conn.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	var empty bool
	err = tx.QueryRow(ctx, `SELECT NOT (
		EXISTS (SELECT 1 FROM engine.workflow_executions)
		OR EXISTS (SELECT 1 FROM engine.workflow_definitions)
		OR EXISTS (SELECT 1 FROM engine.outbox)
		OR EXISTS (SELECT 1 FROM engine.outbox_publications)
		OR EXISTS (SELECT 1 FROM engine.event_inbox)
		OR EXISTS (SELECT 1 FROM engine.consumer_offsets)
		OR EXISTS (SELECT 1 FROM engine.scheduler_wakeups))`).Scan(&empty)
	if err != nil || !empty {
		return fmt.Errorf("restore requires clean migrated J9a database: clean=%t: %w", empty, err)
	}
	for _, batch := range []struct {
		statement string
		values    any
	}{
		{`INSERT INTO engine.workflow_definitions
			(definition_id, version, definition_hash, graph, activity_versions, effect_classes, created_at)
			SELECT definition_id, version, definition_hash, graph, activity_versions, effect_classes, created_at
			FROM jsonb_populate_recordset(NULL::engine.workflow_definitions, $1)`, fixture.Definitions},
		{`INSERT INTO engine.workflow_executions
			(workflow_id, namespace, submission_key, submission_payload_hash, definition_id, definition_version,
			 partition_id, state, revision, created_at, updated_at, traceparent)
			SELECT workflow_id, namespace, submission_key, submission_payload_hash, definition_id, definition_version,
			 partition_id, state, revision, created_at, updated_at, traceparent
			FROM jsonb_populate_recordset(NULL::engine.workflow_executions, $1)`, fixture.Workflows},
		{`INSERT INTO engine.outbox
			(event_id, workflow_id, aggregate_revision, event_type, payload, publish_state, relay_attempts,
			 created_at, next_attempt_at, topic, schema_version, traceparent)
			SELECT event_id, workflow_id, aggregate_revision, event_type, payload, 'PENDING', 0,
			 created_at, created_at, topic, schema_version, traceparent
			FROM jsonb_populate_recordset(NULL::engine.outbox, $1)
			ORDER BY created_at, event_id`, fixture.Events},
	} {
		raw, err := json.Marshal(batch.values)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, batch.statement, string(raw)); err != nil {
			return err
		}
	}
	rows, err := initialClaimable(ctx, tx)
	if err != nil {
		return err
	}
	if !slices.Equal(rows, fixture.Manifest) {
		return errors.New("restored claimable rows differ from the sealed manifest")
	}
	return tx.Commit(ctx)
}

type queryer interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

func initialClaimable(ctx context.Context, db queryer) ([]ManifestRow, error) {
	rows, err := db.Query(ctx, `SELECT event_id::text, event_type, topic, aggregate_revision, payload, created_at
		FROM engine.outbox WHERE publish_state='PENDING' AND relay_attempts=0 AND claim_owner IS NULL
		AND published_at IS NULL AND next_attempt_at <= clock_timestamp()
		ORDER BY created_at, event_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var output []ManifestRow
	for rows.Next() {
		var row ManifestRow
		var payload []byte
		if err := rows.Scan(&row.ID, &row.Type, &row.Topic, &row.Revision, &payload, &row.CreatedAt); err != nil {
			return nil, err
		}
		row.CreatedAt = row.CreatedAt.UTC()
		row.PayloadSHA, err = payloadDigest(payload)
		if err != nil {
			return nil, err
		}
		output = append(output, row)
	}
	return output, rows.Err()
}

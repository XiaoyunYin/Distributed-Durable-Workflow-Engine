package main

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"time"

	j10 "durable-agent-execution-engine/internal/j10promotion"
	"durable-agent-execution-engine/internal/state"
)

type markerDeliverySummary struct {
	Phase        string           `json:"phase"`
	Authority    string           `json:"database_authority"`
	Markers      []markerDelivery `json:"markers"`
	WorkerErrors []string         `json:"worker_log_errors,omitempty"`
	BrokerError  string           `json:"broker_error,omitempty"`
}

type markerDelivery struct {
	ID                   string         `json:"workflow_id"`
	DBError              *markerFailure `json:"database_error,omitempty"`
	LatestState          string         `json:"latest_transition_state,omitempty"`
	LatestRevision       int64          `json:"latest_transition_revision,omitempty"`
	LatestTransitionAt   *time.Time     `json:"latest_transition_at,omitempty"`
	LatestTransitionKind string         `json:"latest_transition_kind,omitempty"`
	Attempt              string         `json:"attempt_state,omitempty"`
	Claim                *bool          `json:"claim_present,omitempty"`
	Result               *bool          `json:"result_present,omitempty"`
	Outbox               string         `json:"outbox_publication_state,omitempty"`
	OutboxPublishedAt    *time.Time     `json:"outbox_published_at,omitempty"`
	TaskEvent            string         `json:"task_event_id,omitempty"`
	Inbox                string         `json:"worker_inbox_disposition,omitempty"`
	WorkerReply          string         `json:"worker_reply_disposition,omitempty"`
	KafkaPartition       *int           `json:"kafka_partition,omitempty"`
	KafkaOffset          *int64         `json:"kafka_offset,omitempty"`
	DurableNextOffset    *int64         `json:"durable_next_offset,omitempty"`
	TaskReturned         *bool          `json:"task_returned,omitempty"`
	WorkerCommitted      *bool          `json:"worker_offset_commit,omitempty"`
	BrokerCommitted      *bool          `json:"broker_offset_commit,omitempty"`
}

func readMarkerDelivery(ctx context.Context, db j10.WALConnection, namespace, id string) (markerDelivery, error) {
	row := markerDelivery{ID: id}
	err := db.QueryRow(ctx, `SELECT
		COALESCE(h.new_state, ''), COALESCE(h.revision, 0), h.created_at,
		CASE WHEN h.reason IN ('WORKFLOW_CREATED', 'ATTEMPT_CREATED', 'ATTEMPT_RESULT_RECORDED',
			'RESULT_CONSUMED') THEN h.reason WHEN h.reason IS NOT NULL THEN 'other' ELSE '' END,
		COALESCE(a.state, ''), a.claim_present, a.result_present,
		COALESCE(o.publish_state, ''), o.published_at, CASE WHEN o.topic=$3 THEN o.event_id::text ELSE '' END,
		COALESCE(i.disposition, ''), i.kafka_partition, i.kafka_offset, c.next_offset
		FROM engine.workflow_executions w
		LEFT JOIN LATERAL (
			SELECT new_state, revision, created_at, reason FROM engine.transition_history
			WHERE workflow_id=w.workflow_id ORDER BY revision DESC LIMIT 1
		) h ON true
		LEFT JOIN LATERAL (
			SELECT state, claim_token IS NOT NULL AS claim_present, result IS NOT NULL AS result_present
			FROM engine.activity_attempts WHERE workflow_id=w.workflow_id AND node_id='pure.echo' AND iteration=0
			ORDER BY attempt_number DESC LIMIT 1
		) a ON true
		LEFT JOIN LATERAL (
			SELECT event_id, topic, publish_state, published_at FROM engine.outbox WHERE workflow_id=w.workflow_id
			ORDER BY (topic=$3) DESC, aggregate_revision DESC, event_id DESC LIMIT 1
		) o ON true
		LEFT JOIN engine.event_inbox i ON i.event_id=o.event_id AND i.consumer_id=$4 AND i.topic=$3
		LEFT JOIN engine.consumer_offsets c ON c.consumer_id=$4 AND c.topic=$3 AND c.kafka_partition=i.kafka_partition
		WHERE w.namespace=$1 AND w.workflow_id=$2`, namespace, id, state.TaskTopic, promotionGroups()[state.TaskTopic]).Scan(
		&row.LatestState, &row.LatestRevision, &row.LatestTransitionAt, &row.LatestTransitionKind, &row.Attempt, &row.Claim, &row.Result,
		&row.Outbox, &row.OutboxPublishedAt, &row.TaskEvent, &row.Inbox, &row.KafkaPartition, &row.KafkaOffset, &row.DurableNextOffset)
	switch state.WorkflowState(row.LatestState) {
	case "", state.StateRunnable, state.StateWaitingActivity, state.StateWaitingTimer, state.StateWaitingApproval,
		state.StatePausedUnsupportedVersion, state.StateReconciliationRequired, state.StateSucceeded,
		state.StateFailed, state.StateRejected, state.StateCanceled, state.StateAbandoned:
	default:
		row.LatestState = "other"
	}
	return row, err
}

func safeWorkerDisposition(disposition state.InboxDisposition) string {
	switch disposition {
	case state.InboxAccepted, state.InboxAlreadyHandled, state.InboxStale, state.InboxQuarantined:
		return string(disposition)
	default:
		return "unknown"
	}
}

// Only the fixed worker witness and the exact latest task event can annotate a marker.
func recordWorkerDeliveries(raw []byte, rows []markerDelivery) {
	for _, line := range strings.Split(string(raw), "\n") {
		f := strings.Fields(line)
		if len(f) != 5 || f[0] != "j10-delivery" || (f[3] != "true" && f[3] != "false") || (f[4] != "true" && f[4] != "false") {
			continue
		}
		for i := range rows {
			row := &rows[i]
			if row.TaskEvent == "" || f[1] != row.TaskEvent {
				continue
			}
			task, _ := strconv.ParseBool(f[3])
			commit, _ := strconv.ParseBool(f[4])
			if row.TaskReturned == nil || task {
				row.TaskReturned = &task
				row.WorkerReply = safeWorkerDisposition(state.InboxDisposition(f[2]))
			}
			if row.WorkerCommitted == nil || commit {
				row.WorkerCommitted = &commit
			}
		}
	}
}

func (d *promotionCell) captureStopDelivery(parent context.Context) {
	if len(d.work.markers.Markers) < 8 || d.apps.ns == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), 5*time.Second)
	defer cancel()
	summary := &markerDeliverySummary{Phase: "source", Authority: "source"}
	d.markers.Delivery = summary
	var db j10.WALConnection
	switch {
	case d.targetStore != nil:
		summary.Phase, summary.Authority, db = "target", "target", d.targetStore.Pool()
	case d.sourceStore != nil:
		db = d.sourceStore.Pool()
	case d.standby != nil && d.newDB.SystemID != 0:
		summary.Phase, summary.Authority, db = "target", "target", d.standby
	case d.standby != nil && d.resourceProbe.sourceKillRequestedNS.Load() != 0:
		summary.Authority, db = "standby", d.standby
	case d.primary != nil:
		db = d.primary
	}
	query, stopQuery := context.WithTimeout(ctx, time.Second)
	for _, id := range d.markerIDs(8) {
		row := markerDelivery{ID: id}
		var err error
		if db != nil {
			row, err = readMarkerDelivery(query, db, d.work.markers.Fixture.Namespace, id)
		} else {
			err = errors.New("marker authority unavailable")
		}
		if err != nil {
			row = markerDelivery{ID: id, DBError: markerError(query, ctx, "delivery-query", err)}
		}
		summary.Markers = append(summary.Markers, row)
	}
	stopQuery()
	for _, worker := range []string{"worker-1", "worker-2"} {
		name := summary.Phase + "-" + worker
		logCtx, stopLogs := context.WithTimeout(ctx, time.Second)
		raw, err := d.h.kubectl(logCtx, "-n", d.apps.ns, "logs", name, "--tail=128", "--limit-bytes=16384")
		stopLogs()
		if err != nil {
			summary.WorkerErrors = append(summary.WorkerErrors, j10.FailureMessage("observe "+name+" delivery witnesses", err))
			continue
		}
		recordWorkerDeliveries(raw, summary.Markers)
	}
	if d.broker.Source.Cluster != "" {
		if err := d.captureStopBroker(ctx, summary.Markers); err != nil {
			summary.BrokerError = j10.FailureMessage("observe stop-time broker positions", err)
		}
	}
}

func (d *promotionCell) captureStopBroker(ctx context.Context, rows []markerDelivery) error {
	b, err := d.openBroker()
	if err != nil {
		return err
	}
	defer b.ids.Close()
	snapshot, err := b.snapshot(ctx, d.h.now, false)
	if err != nil {
		return err
	}
	if !sameBroker(d.broker.Source, snapshot) {
		return errors.New("stop-time broker identity drifted")
	}
	groups := promotionGroups()
	snapshot.Groups = slices.DeleteFunc(snapshot.Groups, func(group string) bool {
		return group != groups[state.TaskTopic] && group != groups[state.EventTopic]
	})
	d.broker.Stop = &snapshot
	offsets, err := groupOffsets(ctx, b, groups[state.TaskTopic], state.TaskTopic)
	if err != nil {
		return err
	}
	for i := range rows {
		row := &rows[i]
		if row.KafkaPartition != nil && row.KafkaOffset != nil {
			if offset, ok := offsets[*row.KafkaPartition]; ok {
				committed := offset > *row.KafkaOffset
				row.BrokerCommitted = &committed
			}
		}
	}
	return nil
}

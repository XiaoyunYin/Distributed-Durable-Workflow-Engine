package j10promotion

import (
	"context"
	"errors"
	"regexp"
	"time"

	"durable-agent-execution-engine/internal/restoreledger"
	"github.com/jackc/pgx/v5"
)

// ObservationDB lets the controller use a dedicated observer pool. A
// repeatable-read export brackets database identity and the entire population.
type ObservationDB interface {
	BeginTx(context.Context, pgx.TxOptions) (pgx.Tx, error)
}

func ReadPrewrite(ctx context.Context, now restoreledger.Clock, db ObservationDB, namespace string, promoted PromotedObservation) (Visibility, error) {
	var out Visibility
	if namespace == "" || promoted.Policy != PromotedPolicy() || promoted.InRecovery || promoted.SystemID == 0 || promoted.Timeline == 0 {
		return out, errors.New("pre-write export lacks a promoted authority and scoped namespace")
	}
	tx, err := db.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return out, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	sampled, err := ObservePromoted(ctx, now, tx)
	if err != nil {
		return out, err
	}
	if sampled.SystemID != promoted.SystemID || sampled.Timeline != promoted.Timeline || sampled.StartedNS < promoted.CompletedNS {
		return out, errors.New("pre-write export connected to a different database or clock")
	}
	rows, err := tx.Query(ctx, `SELECT workflow_id,namespace,submission_key,submission_payload_hash,definition_id,definition_version
  FROM engine.workflow_executions WHERE namespace=$1 ORDER BY workflow_id LIMIT 8`, namespace)
	if err != nil {
		return out, err
	}
	exported, err := pgx.CollectRows(rows, pgx.RowToStructByPos[Row])
	if err != nil {
		return out, err
	}
	if len(exported) > 7 {
		return out, errors.New("pre-write population exceeds the sealed source offers")
	}
	if err = tx.Commit(ctx); err != nil {
		return out, err
	}
	at, err := now()
	if err != nil {
		return out, err
	}
	if at < sampled.CompletedNS {
		return out, errors.New("pre-write clock moved backwards")
	}
	return Visibility{Schema: "j10.visibility.v1", SystemID: sampled.SystemID, Timeline: sampled.Timeline, AtNS: at, Rows: exported}, nil
}

// WaitSession is the single dedicated writer pool reserved for M07 during the
// held control. The hosted controller must route just the registered request
// to this pool, then correlate the wait with its outstanding HTTP offer.
type WaitSession struct {
	Application string
	RequestID   string
}

var waitApplication = regexp.MustCompile(`^durable-j10-cut-[a-f0-9]{16}$`)

func CutWaitSession(request string) WaitSession {
	return WaitSession{Application: "durable-j10-cut-" + restoreledger.SHA256([]byte(request))[:16], RequestID: request}
}

type SyncWaitObservation struct {
	RequestID   string
	BackendPID  int
	StartedNS   int64
	CompletedNS int64
}

func ObserveSyncWait(ctx context.Context, now restoreledger.Clock, primary WALConnection, session WaitSession) (SyncWaitObservation, error) {
	var out SyncWaitObservation
	if session.RequestID == "" || !waitApplication.MatchString(session.Application) || session != CutWaitSession(session.RequestID) {
		return out, errors.New("SyncRep probe requires the sealed dedicated cut writer")
	}
	var err error
	out.StartedNS, err = now()
	if err != nil {
		return out, err
	}
	err = primary.QueryRow(ctx, `SELECT pid FROM pg_stat_activity
  WHERE application_name=$1 AND backend_type='client backend' AND wait_event_type='IPC' AND wait_event='SyncRep'
  AND (SELECT count(*) FROM pg_stat_activity WHERE application_name=$1 AND backend_type='client backend')=1
  AND NOT pg_is_in_recovery()`, session.Application).Scan(&out.BackendPID)
	if err != nil {
		return out, err
	}
	out.RequestID = session.RequestID
	out.CompletedNS, err = now()
	if err != nil {
		return out, err
	}
	if out.BackendPID <= 0 || out.StartedNS <= 0 || out.CompletedNS < out.StartedNS || out.CompletedNS-out.StartedNS > int64(ClockBound) {
		return out, errors.New("unbounded or unscoped SyncRep observation")
	}
	return out, nil
}

// BindClock maps lease expiry in database UTC onto the same runner monotonic
// clock used for the kill and endpoint timeline.
func BindClock(now restoreledger.Clock) (PromotionClock, error) {
	var out PromotionClock
	begin, err := now()
	if err != nil {
		return out, err
	}
	utc := time.Now().UTC()
	end, err := now()
	if err != nil {
		return out, err
	}
	if begin <= 0 || end < begin || end-begin > int64(time.Millisecond) {
		return out, errors.New("could not bind runner wall and monotonic clocks")
	}
	return PromotionClock{AtNS: begin + (end-begin)/2, UTC: utc}, nil
}

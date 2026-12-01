package j10promotion

import (
	"context"
	"errors"
	"time"

	"durable-agent-execution-engine/internal/restoreledger"
)

type Phases struct {
	Schema                string         `json:"schema"`
	Clock                 PromotionClock `json:"clock"`
	CutRequestOutstanding bool           `json:"cut_request_outstanding"`
	CutRequestObservedNS  int64          `json:"cut_request_observed_ns,omitempty"`
	BootID                string         `json:"boot_id"`
	SystemID              uint64         `json:"system_identifier"`
	OldTimeline           uint32         `json:"old_timeline"`
	Timeline              uint32         `json:"promoted_timeline"`
	PrimaryID             string         `json:"primary_id"`
	StandbyID             string         `json:"standby_id"`
	OldEndpoint           string         `json:"old_endpoint"`
	NewEndpoint           string         `json:"new_endpoint"`
	RestartPolicy         string         `json:"restart_policy"`
	ExitCode              int            `json:"exit_code"`
	OldDetached           bool           `json:"old_detached"`
	NoOldFallback         bool           `json:"no_old_fallback"`
	PromotionInRecovery   bool           `json:"still_in_recovery"`
	PromotedCommit        CommitPolicy   `json:"promoted_server_settings"`
	WriterCommit          CommitPolicy   `json:"promoted_writer_settings"`
	KillNS                int64          `json:"kill_requested_ns"`
	ExitNS                int64          `json:"primary_exit_observed_ns"`
	OldDownNS             int64          `json:"old_endpoint_down_ns"`
	OutageNS              int64          `json:"outage_ns"`
	IsolatedNS            int64          `json:"isolation_verified_ns"`
	PromotedNS            int64          `json:"promotion_verified_ns"`
	OldWriterDeniedNS     int64          `json:"old_writer_denied_ns"`
	PrewriteNS            int64          `json:"prewrite_export_ns"`
	SwitchNS              int64          `json:"endpoint_switch_ns"`
	WriteNS               int64          `json:"first_write_verified_ns"`
	ReconcileNS           int64          `json:"reconciliation_ns"`
}

func (p Phases) Validate(t Topology) error {
	if p.Schema != "j10.phases.v1" || p.OldTimeline == 0 || p.Clock.AtNS <= 0 || p.Clock.AtNS >= p.KillNS || p.Clock.UTC.IsZero() || p.Clock.UTC.Location() != time.UTC ||
		p.ExitNS < p.KillNS || p.OldDownNS < p.KillNS || p.OutageNS != max(p.ExitNS, p.OldDownNS) ||
		p.OutageNS-p.KillNS > int64(2*time.Second) || p.IsolatedNS < p.OutageNS ||
		p.PromotedNS < p.IsolatedNS || p.PromotedNS-p.OutageNS > int64(60*time.Second) || p.PromotionInRecovery ||
		p.SwitchNS-p.OutageNS > int64(120*time.Second) || p.WriterCommit != PromotedPolicy() ||
		p.WriteNS <= p.SwitchNS || p.WriteNS-p.OutageNS > int64(180*time.Second) ||
		p.ReconcileNS < p.WriteNS || p.ReconcileNS-p.OutageNS > int64(600*time.Second) {
		return errors.New("J10 phase clocks, writer settings, or promotion deadline failed")
	}
	_, err := EndpointSwitch(t, p)
	return err
}

func (p Phases) wall(at int64) time.Time { return p.Clock.UTC.Add(time.Duration(at - p.Clock.AtNS)) }

type PromotedObservation struct {
	StartedNS   int64
	CompletedNS int64
	SystemID    uint64
	Timeline    uint32
	InRecovery  bool
	Policy      CommitPolicy
}

// ObservePromoted reads SQL after checkpoint on the new authority. Apply it
// to the admin service and actual application writer service independently.
func ObservePromoted(ctx context.Context, now restoreledger.Clock, db WALConnection) (PromotedObservation, error) {
	var out PromotedObservation
	var checkpoint uint32
	var walFile string
	var err error
	out.StartedNS, err = now()
	if err != nil {
		return out, err
	}
	err = db.QueryRow(ctx, `SELECT (SELECT system_identifier FROM pg_control_system()), pg_is_in_recovery(),
		(SELECT timeline_id FROM pg_control_checkpoint()),
		CASE WHEN NOT pg_is_in_recovery() THEN pg_walfile_name(pg_current_wal_insert_lsn()) END,
		current_setting('synchronous_standby_names'), current_setting('synchronous_commit')`).
		Scan(&out.SystemID, &out.InRecovery, &checkpoint, &walFile, &out.Policy.StandbyNames, &out.Policy.Commit)
	if err != nil {
		return out, err
	}
	out.Timeline, err = timelineFromWAL(walFile)
	if err != nil {
		return out, err
	}
	out.CompletedNS, err = now()
	if err != nil {
		return out, err
	}
	if out.SystemID == 0 || out.InRecovery || out.Timeline == 0 || out.Timeline != checkpoint || out.Policy != PromotedPolicy() ||
		out.StartedNS <= 0 || out.CompletedNS < out.StartedNS || out.CompletedNS-out.StartedNS > int64(ClockBound) {
		return out, errors.New("promoted checkpoint, clock or effective commit policy is not proved")
	}
	return out, nil
}

type Row struct {
	ID         string `json:"workflow_id"`
	Namespace  string `json:"namespace"`
	Key        string `json:"submission_key"`
	Hash       string `json:"submission_payload_hash"`
	Definition string `json:"definition_id"`
	Version    int    `json:"definition_version"`
}

type Visibility struct {
	Schema   string `json:"schema"`
	SystemID uint64 `json:"system_identifier"`
	Timeline uint32 `json:"timeline"`
	AtNS     int64  `json:"observed_ns"`
	Rows     []Row  `json:"rows"`
	First    Row    `json:"first_new_write"`
}

// ReadNewWrite checks the acknowledged row and database identity in the
// same query through the reopened writer service.
func ReadNewWrite(ctx context.Context, db WALConnection, namespace, id string, target PromotedObservation) (Row, error) {
	var r Row
	var sys uint64
	var timeline uint32
	err := db.QueryRow(ctx, `SELECT workflow_id,namespace,submission_key,submission_payload_hash,definition_id,definition_version,
  (SELECT system_identifier FROM pg_control_system()), (SELECT timeline_id FROM pg_control_checkpoint())
  FROM engine.workflow_executions WHERE namespace=$1 AND workflow_id=$2 AND NOT pg_is_in_recovery()
  AND current_setting('synchronous_standby_names')='' AND current_setting('synchronous_commit')='on'`, namespace, id).
		Scan(&r.ID, &r.Namespace, &r.Key, &r.Hash, &r.Definition, &r.Version, &sys, &timeline)
	if err != nil {
		return r, err
	}
	if sys != target.SystemID || timeline != target.Timeline || target.InRecovery || target.Policy != PromotedPolicy() {
		return Row{}, errors.New("new write readback used a different writer authority")
	}
	return r, nil
}

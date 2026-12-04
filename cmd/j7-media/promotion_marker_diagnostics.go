package main

import (
	"context"
	"errors"
	"regexp"
	"strings"
	"time"

	j10 "durable-agent-execution-engine/internal/j10promotion"
	"durable-agent-execution-engine/internal/state"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

const baselineMarkerCount = 6
const sourceTerminalLimit = 3 * time.Second

type markerDiagnostics struct {
	Schema          string                 `json:"schema"`
	BootID          string                 `json:"boot_id"`
	Namespaces      []markerNamespaces     `json:"namespaces"`
	Acknowledgment  markerStepTiming       `json:"acknowledgment"`
	SourceTerminal  markerStepTiming       `json:"source_terminal"`
	HealthyWAL      markerWALDiagnostic    `json:"healthy_wal"`
	Replay          markerReplayDiagnostic `json:"replay"`
	SourcePolls     []markerPoll           `json:"source_polls"`
	LastSource      *markerPoll            `json:"last_successful_source_poll,omitempty"`
	LastSourceError *markerFailure         `json:"last_source_query_error,omitempty"`
	OmittedPolls    int                    `json:"omitted_source_polls,omitempty"`
	Delivery        *markerDeliverySummary `json:"stop_delivery,omitempty"`
}

type markerStepTiming struct {
	Entered    bool           `json:"entered"`
	StartedNS  int64          `json:"started_ns,omitempty"`
	DeadlineNS int64          `json:"effective_deadline_ns,omitempty"`
	EndedNS    int64          `json:"ended_ns,omitempty"`
	ExitReason string         `json:"exit_reason,omitempty"`
	Error      *markerFailure `json:"error,omitempty"`
	ClockError string         `json:"clock_error,omitempty"`
}

type markerFailure struct {
	Class  string `json:"class"`
	Cause  string `json:"cause"`
	Child  string `json:"child_context"`
	Parent string `json:"parent_context"`
}

type markerWALDiagnostic struct {
	markerStepTiming
	SampleStartNS int64  `json:"sample_started_ns,omitempty"`
	SampleEndNS   int64  `json:"sample_completed_ns,omitempty"`
	TargetFlush   string `json:"target_flush_lsn,omitempty"`
	Receive       string `json:"standby_receive_lsn,omitempty"`
	Flush         string `json:"standby_flush_lsn,omitempty"`
	Replay        string `json:"standby_replay_lsn,omitempty"`
}

type markerReplayDiagnostic struct {
	markerStepTiming
	TargetFlush string         `json:"target_flush_lsn,omitempty"`
	LastReplay  string         `json:"last_observed_replay_lsn,omitempty"`
	LastError   *markerFailure `json:"last_query_error,omitempty"`
}

type markerNamespaces struct {
	Phase      string               `json:"phase"`
	Plan       string               `json:"marker_plan_namespace"`
	ObservedNS int64                `json:"observed_ns,omitempty"`
	Pods       []markerPodNamespace `json:"pods"`
}

type markerPodNamespace struct {
	Name     string `json:"name"`
	UID      string `json:"uid,omitempty"`
	Pod      string `json:"pod_namespace,omitempty"`
	Workflow string `json:"runtime_namespace,omitempty"`
	Error    string `json:"error,omitempty"`
}

type markerPoll struct {
	StartedNS int64          `json:"query_started_ns,omitempty"`
	EndedNS   int64          `json:"query_ended_ns,omitempty"`
	Succeeded *int           `json:"succeeded_count,omitempty"`
	Markers   []markerState  `json:"markers,omitempty"`
	Error     *markerFailure `json:"error,omitempty"`
}

type markerState struct {
	ID       string `json:"workflow_id"`
	State    string `json:"state"`
	Revision int64  `json:"revision,omitempty"`
}

var markerDNSName = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$`)
var markerLSN = regexp.MustCompile(`^[0-9A-F]{1,8}/[0-9A-F]{1,8}$`)

func safeMarkerLSN(s string) string {
	if markerLSN.MatchString(s) {
		return s
	}
	return ""
}

func contextStatus(err error) string {
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline-exceeded"
	case errors.Is(err, context.Canceled):
		return "canceled"
	default:
		return "active"
	}
}

func markerError(ctx, parent context.Context, class string, err error) *markerFailure {
	if err == nil {
		return nil
	}
	var pg *pgconn.PgError
	switch {
	case errors.As(err, &pg):
		switch pg.Code {
		case "08000", "08003", "08006", "25006", "40001", "42501", "42P01", "42703", "55P03", "57014", "57P01", "57P03":
			class += "/" + pg.Code
		default:
			class += "/postgres"
		}
	case errors.Is(err, pgx.ErrNoRows):
		class += "/no-rows"
	case contextStatus(err) != "active":
		class += "/" + contextStatus(err)
	case pgconn.Timeout(err):
		class += "/timeout"
	}
	return &markerFailure{Class: class, Cause: j10.FailureMessage("marker diagnostic "+class, err),
		Child: contextStatus(ctx.Err()), Parent: contextStatus(parent.Err())}
}

func (d *promotionCell) captureMarkerNamespaces(parent context.Context, phase string) {
	ctx, cancel := context.WithTimeout(parent, 2*time.Second)
	defer cancel()
	witness := markerNamespaces{Phase: phase, Plan: d.work.markers.Fixture.Namespace}
	for _, role := range []string{"scheduler", "worker-control"} {
		name := phase + "-" + role
		pod := markerPodNamespace{Name: name}
		raw, err := d.h.kubectl(ctx, "-n", d.apps.ns, "get", "pod", name, "-o",
			`jsonpath={.metadata.uid}{" "}{.metadata.namespace}{" "}{.spec.containers[0].env[?(@.name=="RUNTIME_NAMESPACE")].value}`)
		if err == nil {
			fields := strings.Fields(string(raw))
			if len(fields) >= 2 && len(fields) <= 3 {
				id, parseErr := uuid.Parse(fields[0])
				if parseErr == nil && fields[1] == d.apps.ns {
					pod.UID, pod.Pod = id.String(), fields[1]
					// The runtime falls back to local-runtime when the variable is unset.
					if len(fields) == 2 {
						pod.Workflow = "local-runtime"
					} else if markerDNSName.MatchString(fields[2]) {
						pod.Workflow = fields[2]
					}
				}
			}
			if pod.Workflow == "" {
				err = errors.New("invalid marker pod namespace observation")
			}
		}
		if err != nil {
			pod.Error = j10.FailureMessage("observe "+role+" marker namespace in the running pod", err)
		}
		witness.Pods = append(witness.Pods, pod)
	}
	witness.ObservedNS, _ = d.h.now()
	d.markers.Namespaces = append(d.markers.Namespaces, witness)
}

func (d *promotionCell) markerStep(parent, ctx context.Context, name j10.CellStep, step *markerStepTiming, run func() error) error {
	d.subStep = name
	step.Entered = true
	var err error
	step.StartedNS, err = d.h.now()
	if err != nil {
		step.ClockError = j10.FailureMessage("read marker step start clock", err)
	} else if deadline, ok := ctx.Deadline(); ok {
		step.DeadlineNS = step.StartedNS + int64(time.Until(deadline))
	}
	cause := run()
	step.EndedNS, err = d.h.now()
	if err != nil {
		step.ClockError = j10.FailureMessage("read marker step end clock", err)
	}
	step.Error = markerError(ctx, parent, "operation", cause)
	step.ExitReason = "complete"
	if cause != nil {
		step.ExitReason = contextStatus(cause)
		if step.ExitReason == "active" {
			step.ExitReason = "error"
		}
	}
	return cause
}

func (d *promotionCell) markerIDs(n int) []string {
	ids := make([]string, 0, n)
	for _, m := range d.work.markers.Markers[:n] {
		ids = append(ids, m.WorkflowID)
	}
	return ids
}

func (d *promotionCell) waitStableSource(ctx context.Context) error {
	ids := d.markerIDs(baselineMarkerCount)
	return d.pollSourceTerminal(ctx, sourceTerminalLimit, func(ctx context.Context) ([]markerState, error) {
		rows, err := d.primary.Query(ctx, `SELECT p.id, COALESCE(w.state, 'absent'), COALESCE(w.revision, 0)
			FROM unnest($2::text[]) WITH ORDINALITY AS p(id, ord)
			LEFT JOIN engine.workflow_executions w ON w.namespace=$1 AND w.workflow_id=p.id
			ORDER BY p.ord`, d.work.markers.Fixture.Namespace, ids)
		if err != nil {
			return nil, err
		}
		return pgx.CollectRows(rows, pgx.RowToStructByPos[markerState])
	})
}

func (d *promotionCell) pollSourceTerminal(parent context.Context, limit time.Duration, query func(context.Context) ([]markerState, error)) error {
	ctx, cancel := context.WithTimeout(parent, limit)
	defer cancel()
	step := &d.markers.SourceTerminal
	err := d.markerStep(parent, ctx, j10.CellSourceTerminal, step, func() error {
		return pollFixtureContext(ctx, func(ctx context.Context) (bool, error) {
			var sample markerPoll
			sample.StartedNS, _ = d.h.now()
			markers, err := query(ctx)
			sample.EndedNS, _ = d.h.now()
			if err != nil {
				sample.Error = markerError(ctx, parent, "source-query", err)
				d.markers.LastSourceError = sample.Error
			} else {
				count := 0
				for _, marker := range markers {
					if marker.State == string(state.StateSucceeded) {
						count++
					}
				}
				sample.Succeeded, sample.Markers = &count, markers
				d.markers.LastSource = &sample
			}
			// 3 s at the existing 50 ms cadence fits in 64 brackets.
			if len(d.markers.SourcePolls) < 64 {
				d.markers.SourcePolls = append(d.markers.SourcePolls, sample)
			} else {
				d.markers.OmittedPolls++
			}
			return sample.Succeeded != nil && *sample.Succeeded == baselineMarkerCount, err
		})
	})
	if d.markers.LastSourceError != nil {
		step.Error, step.ExitReason = d.markers.LastSourceError, "query-error"
	}
	return err
}

func (d *promotionCell) readHealthyWAL(ctx context.Context, primary, standby j10.WALConnection) error {
	d.wal.Schema = "j10.wal.v1"
	w := &d.markers.HealthyWAL
	var sample j10.WALSample
	err := d.markerStep(ctx, ctx, j10.CellHealthyWAL, &w.markerStepTiming, func() error {
		var err error
		sample, err = j10.ReadWAL(ctx, d.h.now, d.h.boot, primary, standby)
		if err == nil {
			d.wal.Healthy = sample
		}
		return err
	})
	if err != nil {
		w.Error = markerError(ctx, ctx, j10.WALReadFailure(err), err)
	}
	w.SampleStartNS, w.SampleEndNS = sample.StartedNS, sample.CompletedNS
	w.TargetFlush, w.Receive, w.Flush, w.Replay = safeMarkerLSN(sample.PrimaryFlush), safeMarkerLSN(sample.Receive),
		safeMarkerLSN(sample.Flush), safeMarkerLSN(sample.Replay)
	return err
}

func (d *promotionCell) waitMarkerReplay(parent context.Context, standby j10.WALConnection, target string) error {
	ctx, cancel := context.WithTimeout(parent, replayCatchupLimit)
	defer cancel()
	r := &d.markers.Replay
	r.TargetFlush = safeMarkerLSN(target)
	err := d.markerStep(parent, ctx, j10.CellMarkerReplay, &r.markerStepTiming, func() error {
		return pollFixtureContext(ctx, func(ctx context.Context) (bool, error) {
			var lsn string
			var reached bool
			err := standby.QueryRow(ctx, `WITH position AS MATERIALIZED (SELECT pg_last_wal_replay_lsn() AS lsn)
				SELECT lsn::text, lsn >= $1::pg_lsn FROM position`, target).Scan(&lsn, &reached)
			if err == nil {
				r.LastReplay = safeMarkerLSN(lsn)
			} else {
				r.LastError = markerError(ctx, parent, "replay-query", err)
			}
			return reached, err
		})
	})
	if r.LastError != nil {
		r.Error, r.ExitReason = r.LastError, "query-error"
	}
	return err
}

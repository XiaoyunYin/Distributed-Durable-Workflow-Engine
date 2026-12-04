package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"syscall"
	"time"

	"durable-agent-execution-engine/internal/engine"
	"durable-agent-execution-engine/internal/invariants"
	j10 "durable-agent-execution-engine/internal/j10promotion"
	"durable-agent-execution-engine/internal/j7fences"
	"durable-agent-execution-engine/internal/restoreledger"
	"durable-agent-execution-engine/internal/state"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func (d *promotionCell) KillPrimary(ctx context.Context, n j10.Node) error {
	d.stage = "kill-primary"
	if n != d.topo.Primary || d.cell.Cut != j10.Plain && !d.gate.held() {
		return errors.New("primary identity or replication gate changed")
	}
	requested, err := d.h.now()
	if err != nil {
		return err
	}
	d.resourceProbe.promotionPrimaryID.Store(&n.ID)
	d.resourceProbe.sourceKillRequestedNS.Store(requested)
	raw, err := d.h.docker(ctx, "container", "kill", "--signal=KILL", n.ID)
	if err != nil || stringTrim(raw) != n.ID {
		return errors.New("owned primary SIGKILL was not acknowledged")
	}
	return nil
}
func (d *promotionCell) ConfirmPrimaryExit(ctx context.Context, n j10.Node) (int, string, error) {
	var code int
	var restart string
	err := pollFixture(ctx, 2*time.Second, func(ctx context.Context) (bool, error) {
		raw, err := d.h.docker(ctx, "container", "inspect", "--format", "{{.State.Running}} {{.State.ExitCode}} {{.HostConfig.RestartPolicy.Name}} {{.State.OOMKilled}}", n.ID)
		fields := strings.Fields(string(raw))
		if err != nil || len(fields) != 4 {
			return false, errors.New("primary exit inventory unavailable")
		}
		if fields[0] == "true" {
			return false, nil
		}
		code, err = strconv.Atoi(fields[1])
		restart = fields[2]
		return fields[3] == "false" && err == nil, err
	})
	return code, restart, err
}
func (d *promotionCell) ConfirmOldRouteDown(ctx context.Context, n j10.Node) error {
	d.stage = "confirm-isolation"
	if n != d.topo.Primary {
		return errors.New("unexpected outage endpoint")
	}
	route := net.JoinHostPort("127.0.0.1", strconv.Itoa(d.db.source.HostPort))
	return pollFixture(ctx, time.Second, func(ctx context.Context) (bool, error) {
		c, err := (&net.Dialer{Timeout: 100 * time.Millisecond}).DialContext(ctx, "tcp", route)
		if err == nil {
			_ = c.Close()
			return false, nil
		}
		return errors.Is(err, syscall.ECONNREFUSED), nil
	})
}
func (d *promotionCell) DetachPrimary(ctx context.Context, n j10.Node) error {
	if d.cell.Cut != j10.Plain {
		if !d.gate.held() {
			return errors.New("WAL gate did not remain closed through confirmed outage")
		}
		var err error
		d.wal.GateObservedThroughNS, err = d.h.now()
		if err != nil {
			return err
		}
	}
	d.gate.close()
	if err := d.sampler.take(ctx, "cut"); err != nil {
		return err
	}
	if err := d.finishHeld(); err != nil {
		return err
	}
	if d.sourceStore != nil {
		d.sourceStore.Close()
		d.sourceStore = nil
	}
	d.apps.stopForwards()
	if d.cutForward != nil {
		d.cutForward.stop()
		d.cutForward = nil
	}
	if _, err := d.h.docker(ctx, "network", "disconnect", "--force", "kind", n.ID); err != nil {
		return err
	}
	raw, err := d.h.docker(ctx, "container", "inspect", "--format", "{{json .NetworkSettings.Networks}}", n.ID)
	var networks map[string]json.RawMessage
	if err != nil || json.Unmarshal(raw, &networks) != nil || len(networks) != 0 {
		return errors.New("old primary network attachment remains")
	}
	return nil
}

func (d *promotionCell) Promote(ctx context.Context, n j10.Node) (j10.PromotedObservation, error) {
	var p j10.PromotedObservation
	d.stage = "promote-standby"
	if n != d.topo.Standby {
		return p, errors.New("unregistered target promotion")
	}
	if _, err := d.h.docker(ctx, "container", "exec", n.ID, "pg_ctl", "-D", promotionData, "promote", "-w", "-t", "45"); err != nil {
		return p, err
	}
	if err := d.setPolicy(ctx, d.standby, j10.PromotedPolicy()); err != nil {
		return p, err
	}
	if _, err := d.standby.Exec(ctx, "CHECKPOINT"); err != nil {
		return p, err
	}
	if err := checkEngineMigrations(ctx, d.standby); err != nil {
		return p, err
	}
	var err error
	p, err = j10.ObservePromoted(ctx, d.h.now, d.standby)
	if err == nil {
		d.newDB = j7fences.Database{SystemID: p.SystemID, Timeline: p.Timeline}
		err = d.sampler.take(ctx, "promotion")
	}
	return p, err
}
func (d *promotionCell) DenyOldWriter(ctx context.Context, old, target j10.Node) error {
	if old != d.topo.Primary || target != d.topo.Standby {
		return errors.New("old-credential check targeted a different authority")
	}
	conn, err := pgx.Connect(ctx, d.db.sourceWriter.local(d.db.target, engineDatabase, d.db.ca, false))
	if err == nil {
		_ = conn.Close(ctx)
		return errors.New("promoted PostgreSQL admitted the old writer")
	}
	var rejected *pgconn.PgError
	if !errors.As(err, &rejected) || rejected.Code != "28000" {
		return errors.New("old writer did not receive a typed pg_hba denial")
	}
	return nil
}

func (d *promotionCell) ExportBeforeWrites(ctx context.Context, promoted j10.PromotedObservation) (j10.Visibility, error) {
	d.stage = "snapshot-before-writes"
	obs, err := state.NewDemandFromURL(ctx, d.db.observer.local(d.db.target, engineDatabase, d.db.ca, true))
	if err != nil {
		return j10.Visibility{}, err
	}
	defer obs.Close()
	p, err := d.probe(obs)
	if err != nil {
		return j10.Visibility{}, err
	}
	d.fences.Promoted, err = p.ObservePromotion(ctx, d.scope, d.newDB)
	if err != nil {
		return j10.Visibility{}, err
	}
	return j10.ReadPrewrite(ctx, d.h.now, obs.Pool(), d.apps.markerNamespace, promoted)
}

func (d *promotionCell) retireOldApps(ctx context.Context) error {
	names := []string{"source-api", "source-worker-control", "source-scheduler", "source-relay", "source-worker-1", "source-worker-2"}
	if d.cell.Arm == j10.Sync && d.cell.Cut == j10.Stall {
		names = append(names, "cut-api")
	}
	d.resourceProbe.freezing.Store(true)
	d.resourceProbe.sourceAPIRetiring.Store(true)
	args := []string{"-n", d.apps.ns, "delete", "pod", "--wait=true", "--timeout=35s"}
	if _, err := d.h.kubectl(ctx, append(args, names...)...); err != nil {
		return err
	}
	out, err := d.h.kubectl(ctx, "-n", d.apps.ns, "get", "pods", "-o", "name")
	if err != nil {
		return err
	}
	for _, name := range strings.Fields(string(out)) {
		if strings.HasPrefix(name, "pod/source-") || strings.HasPrefix(name, "pod/cut-") {
			return errors.New("old writer pool process remains")
		}
	}
	return nil
}
func (d *promotionCell) SwitchWriter(ctx context.Context, n j10.Node) (j10.PromotedObservation, bool, error) {
	var p j10.PromotedObservation
	d.stage = "switch-endpoint"
	if n != d.topo.Standby || d.sourceStore != nil {
		return p, false, errors.New("endpoint switch has an old writer handle or wrong target")
	}
	if err := d.retireOldApps(ctx); err != nil {
		return p, false, err
	}
	if err := d.checkBrokerAndRewind(ctx); err != nil {
		return p, false, err
	}
	if err := d.apps.startSink(ctx, true, func(uid string) { d.resourceProbe.retiringSinkPod.Store(&uid) }); err != nil {
		return p, false, err
	}
	if err := d.apps.startRuntime(ctx, true); err != nil {
		return p, false, err
	}
	d.captureMarkerNamespaces(ctx, "target")
	var err error
	d.targetStore, err = d.store(ctx, true)
	if err != nil {
		return p, false, err
	}
	p, err = j10.ObservePromoted(ctx, d.h.now, d.targetStore.Pool())
	return p, err == nil, err
}
func (d *promotionCell) VerifyFirstWrite(ctx context.Context, p j10.PromotedObservation) (j10.Row, error) {
	d.stage = "verify-first-write"
	now, err := d.h.now()
	if err != nil {
		return j10.Row{}, err
	}
	if err = d.ackMarker(ctx, 8, true, now+int64(30*time.Millisecond)); err != nil {
		return j10.Row{}, err
	}
	m := d.work.markers.Markers[7]
	return j10.ReadNewWrite(ctx, d.targetStore.Pool(), d.apps.markerNamespace, m.WorkflowID, p)
}
func (d *promotionCell) VerifyTerminal(ctx context.Context) error {
	d.stage, d.subStep = "challenge-old-owner", j10.CellExecute
	if err := d.challengeOwner(ctx); err != nil {
		return err
	}
	if d.isLost() {
		d.stage, d.subStep = "challenge-old-worker", j10.CellExecute
		if err := d.challengeWorker(ctx); err != nil {
			return err
		}
	} else if err := d.completeProbe(ctx); err != nil {
		return err
	}
	if d.effects.Trial != nil {
		d.stage, d.subStep = "check-effect-admission", j10.CellExecute
		if err := d.reconcileEffect(ctx); err != nil {
			return err
		}
	}
	d.stage, d.subStep = "reconcile-terminal", j10.CellExecute
	if err := d.advanceProbe(ctx); err != nil {
		return err
	}
	if err := pollFixture(ctx, 150*time.Second, d.drained); err != nil {
		return err
	}
	if err := d.readEngineEvidence(ctx); err != nil {
		return err
	}
	// The terminal mark includes the checker run. The sealed verdict below
	// recomputes it from the retained projections and raw rows.
	d.markerCheck = invariants.Check(d.engine.Markers)
	d.probeCheck = invariants.Check(d.engine.Probe)
	return nil
}
func (d *promotionCell) challengeOwner(ctx context.Context) error {
	if err := d.waitLeaseExpiry(ctx, d.standby, d.baseLease.LeaseExpiresAt); err != nil {
		return err
	}
	p, err := d.probe(d.targetStore)
	if err != nil {
		return err
	}
	old := restoreledger.LeaseRef(d.baseLease.Ref())
	d.fences.Reissue = "reissue-owner"
	if d.isLost() {
		old = restoreledger.LeaseRef(d.lostLease.Ref())
		a := d.agent
		if d.cell.Cut == j10.LostDifferent {
			a, err = startSchedulerAgent(d.runContext)
			if err != nil {
				return err
			}
			defer a.close()
		}
		d.fences.Lost.ReissuedProcess = a.id.Process
		dsn := d.db.targetWriter.local(d.db.target, engineDatabase, d.db.ca, false)
		d.freshLease, err = p.AcquirePromotionLeaseUsing(ctx, d.scope, d.topo.Standby.Name, d.fences.Reissue, a.id.Owner, time.Minute,
			func(_ context.Context, i int16, owner string, ttl time.Duration) (state.Lease, bool, error) {
				return a.acquire(dsn, i, owner, ttl)
			})
	} else {
		d.freshLease, err = p.AcquirePromotionLease(ctx, d.scope, d.topo.Standby.Name, d.fences.Reissue, state.NewID(), time.Minute)
	}
	if err != nil {
		return err
	}
	return d.challengeOwnerWrites(ctx, p, old)
}

type promotionOwnerChallenger interface {
	ChallengePromotionOwner(context.Context, j7fences.Scope, j7fences.Database, restoreledger.LeaseRef, string, func(string)) (j7fences.PromotionMutation, error)
}

func (d *promotionCell) challengeOwnerWrites(ctx context.Context, p promotionOwnerChallenger, old restoreledger.LeaseRef) error {
	var err error
	d.fences.Stale, err = p.ChallengePromotionOwner(ctx, d.scope, d.newDB, old, "stale-owner", func(step string) {
		d.subStep = j10.CellStep("stale-" + step)
	})
	if err != nil {
		return j10.OperationError("held probe owner challenge failed at "+string(d.subStep), err)
	}
	live := restoreledger.LeaseRef(d.freshLease.Ref())
	d.fences.Fresh, err = p.ChallengePromotionOwner(ctx, d.scope, d.newDB, live, "fresh-owner", func(step string) {
		d.subStep = j10.CellStep("fresh-" + step)
	})
	return j10.OperationError("held probe owner challenge failed at "+string(d.subStep), err)
}
func (d *promotionCell) challengeWorker(ctx context.Context) error {
	if err := d.createProbeAttempt(ctx, d.targetStore, d.freshLease); err != nil {
		return err
	}
	p, err := d.probe(d.targetStore)
	if err != nil {
		return err
	}
	l := d.fences.Lost
	l.Replacement = "replacement-claim"
	d.subStep = j10.CellClaim
	c, err := p.ClaimPromotionWorker(ctx, d.scope, d.workerControl(), d.topo.Standby.Name, l.Replacement, 1)
	if err != nil {
		return promotionWorkerError("claim the replacement L1 attempt", err)
	}
	if err = j7fences.RetainPromotionTokens(d.p.secret, d.lostClaim, c); err != nil {
		return err
	}
	d.subStep = j10.CellResultSubmission
	l.Stale, err = p.ChallengePromotionWorker(ctx, d.scope, d.newDB, d.workerControl(), d.lostClaim, json.RawMessage(`{"result":"old"}`), "stale-worker")
	if err != nil {
		return promotionWorkerError("observe the lost worker result", err)
	}
	l.Fresh, err = p.ChallengePromotionWorker(ctx, d.scope, d.newDB, d.workerControl(), c, json.RawMessage(`{"result":"fresh"}`), "fresh-worker")
	return promotionWorkerError("observe the replacement worker result", err)
}

func promotionWorkerError(message string, err error) error {
	var failure *j7fences.PromotionWorkerError
	if errors.As(err, &failure) {
		message = failure.Error()
	}
	return j10.OperationError(message, err)
}
func (d *promotionCell) completeProbe(ctx context.Context) error {
	return d.completeProbeUsing(ctx, d.targetStore)
}

func (d *promotionCell) completeProbeUsing(ctx context.Context, store promotionProbeStore) error {
	d.stage = stageCompleteProbe
	if err := d.createProbeAttempt(ctx, store, d.freshLease); err != nil {
		return err
	}
	d.subStep = j10.CellClaim
	c, _, err := claimFixture(ctx, d.apps.control, d.scope.Workflow, d.scope.Node, d.scope.Iteration, 1)
	if err != nil {
		return err
	}
	d.subStep = j10.CellResultSubmission
	scope := d.scope
	status, response, err := submitFixtureResult(ctx, d.apps.control, scope.Workflow, scope.Node, scope.Iteration, c, d.work.submission("l1").Input)
	if err != nil {
		return err
	}
	var receipt state.ResultReceipt
	if err = json.Unmarshal(response, &receipt); err != nil {
		return fixtureWorkerError("result", status, "MALFORMED_SUCCESS", "", err)
	}
	if receipt.WorkflowID != scope.Workflow || receipt.NodeID != scope.Node || receipt.Iteration != scope.Iteration ||
		receipt.AttemptState != state.AttemptSucceeded || receipt.Disposition != state.ResultAccepted {
		return fixtureWorkerError("result", status, "MALFORMED_SUCCESS", "", nil)
	}
	if receipt.AttemptNumber != c.Attempt {
		return fixtureWorkerError("result", status, "WRONG_ATTEMPT", "", nil)
	}
	return nil
}
func (d *promotionCell) advanceProbe(ctx context.Context) error {
	if err := d.targetStore.ReleaseLease(ctx, leaseRef(d.freshLease)); err != nil {
		return err
	}
	e := engine.New(d.targetStore, nil)
	e.ExternalActivities = true
	return pollFixture(ctx, 12*time.Second, func(ctx context.Context) (bool, error) {
		v, err := e.Run(ctx, d.scope.Workflow)
		if errors.Is(err, state.ErrLeaseNotOwned) || errors.Is(err, state.ErrRevisionConflict) {
			return false, nil
		}
		return v.Workflow.State == state.StateSucceeded, err
	})
}
func (d *promotionCell) drained(ctx context.Context) (bool, error) {
	var outstanding int
	err := d.targetStore.Pool().QueryRow(ctx, `SELECT
  (SELECT count(*) FROM engine.workflow_executions WHERE namespace IN($1,$2) AND state <> 'SUCCEEDED')
  +(SELECT count(*) FROM engine.outbox WHERE publish_state<>'PUBLISHED')`, d.apps.markerNamespace, d.apps.ns).Scan(&outstanding)
	if err != nil || outstanding != 0 {
		return false, err
	}
	return d.brokerDrained(ctx)
}
func (d *promotionCell) readEngineEvidence(ctx context.Context) error {
	d.engine = j10.Engine{Schema: "j10.engine.v1"}
	for _, item := range []struct {
		ns   string
		dest *invariants.Trace
	}{{d.apps.markerNamespace, &d.engine.Markers}, {d.apps.ns, &d.engine.Probe}} {
		raw, err := invariants.LoadNamespace(ctx, d.targetStore, item.ns)
		if err != nil {
			return err
		}
		*item.dest, err = j10.PublishTrace(raw)
		if err != nil {
			return err
		}
	}
	return nil
}
func (d *promotionCell) verifyTopologyBinding(ctx context.Context) error {
	for _, row := range []struct {
		n    j10.Node
		role string
	}{{d.topo.Primary, sourceRole}, {d.topo.Standby, targetRole}} {
		docker := localDocker{run: d.h.run}
		c, err := docker.container(ctx, row.n.ID)
		if err != nil {
			return j10.OperationError("inspect the exact "+row.role+" topology container", err)
		}
		if c.ID != row.n.ID || c.Image != d.pgImage || c.RestartCount != 0 || !runningSource(c.State) ||
			!matchesLabels(c.Config.Labels, d.h.dependencyLabels(d.cell.ID, row.role)) {
			const message = "observed container state, image or ownership differs from the registered topology"
			return j10.OperationError(message, fmt.Errorf("the exact %s topology identity drifted", row.role))
		}
		ids, err := docker.refs(ctx, row.n.Volume)
		if err != nil {
			return j10.OperationError("list holders of the owned "+row.role+" volume", err)
		}
		if len(ids) != 1 || ids[0] != row.n.ID {
			const message = "database volume has an unregistered holder"
			return j10.OperationError(message, errors.New(message))
		}
	}
	return nil
}

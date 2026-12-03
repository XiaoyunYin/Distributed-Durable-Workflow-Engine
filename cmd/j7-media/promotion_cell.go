package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"time"

	"durable-agent-execution-engine/internal/invariants"
	j10 "durable-agent-execution-engine/internal/j10promotion"
	"durable-agent-execution-engine/internal/j7fences"
	"durable-agent-execution-engine/internal/restoreledger"
	"durable-agent-execution-engine/internal/state"
	"github.com/jackc/pgx/v5"
)

type promotionCell struct {
	h                                *promotionHost
	cell                             j10.Cell
	p                                drillPaths
	db                               *drillDatabases
	work                             fixtureWorkload
	stamp                            orphanClock
	ca                               controllerCA
	primary, standby                 *pgx.Conn
	gate                             *walRoute
	ledger                           *restoreledger.Writer
	sampler                          controllerSampler
	topo                             j10.Topology
	wal                              j10.WAL
	markers                          markerDiagnostics
	initial                          j10.WALSample
	clock                            j10.PromotionClock
	stage                            string
	subStep                          j10.CellStep
	kube                             bool
	runContext                       context.Context
	stop                             context.CancelCauseFunc
	ready, workloadReady             atomic.Bool
	resourceProbe                    liveDrill
	pgImage                          string
	apps                             liveApps
	broker                           retainedBroker
	cutAPI                           fixtureHTTP
	cutForward                       *heldProcess
	origin                           int64
	pending                          chan heldOffer
	old, newDB                       j7fences.Database
	scope                            j7fences.Scope
	fences                           j10.Fences
	phases                           j10.Phases
	visible                          j10.Visibility
	engine                           j10.Engine
	markerCheck, probeCheck          invariants.Verdict
	sourceStore, targetStore         *state.Store
	baseLease, lostLease, freshLease state.Lease
	lostClaim                        j7fences.PromotionClaim
	agent                            *schedulerAgent
	effects                          j10.Effects
	effect                           liveEffect
	heldEffect                       fixtureClaim
}

func (h *promotionHost) newCell(c j10.Cell) (*promotionCell, error) {
	p, err := ownedDrillPaths(h.fixtureHost, c.ID, filepath.Join(h.private, c.ID))
	if err != nil {
		return nil, j10.OperationError("resolve owned cell paths", err)
	}
	if err = os.Mkdir(p.evidence, 0700); err != nil {
		return nil, j10.OperationError("create private cell evidence directory", err)
	}
	if err = os.Mkdir(p.secret, 0700); err != nil {
		return nil, j10.OperationError("create private cell configuration directory", err)
	}
	db := initDrillDB(h.fixtureHost, c.ID, p)
	return &promotionCell{h: h, cell: c, p: p, db: &db, markers: markerDiagnostics{Schema: "j10.marker-diagnostics.v1", BootID: h.boot},
		resourceProbe: liveDrill{h: h.fixtureHost, id: c.ID}}, nil
}

func (h *promotionHost) Cell(ctx context.Context, c j10.Cell) (j10.CellResult, j10.Verdict, error) {
	return h.runCell(ctx, c, (*promotionCell).run)
}

func (h *promotionHost) runCell(ctx context.Context, c j10.Cell, execute func(*promotionCell, context.Context) error) (result j10.CellResult, verdict j10.Verdict, err error) {
	result = j10.CellResult{ID: c.ID, Status: "STOPPED", Stage: "setup", SubStep: j10.CellCreatePaths}
	if !c.Valid() || !h.validCell(c.ID) {
		const message = "J10 cell is not registered"
		err = j10.OperationError(message, errors.New(message))
		result.Reason = message
		return result, verdict, err
	}
	d, setupErr := h.newCell(c)
	out := filepath.Join(h.retained, c.ID)
	if err = os.Mkdir(out, 0700); err != nil {
		result.SubStep = j10.CellRetainDirectory
		err = j10.OperationError("create retained cell directory", err)
		result.Reason = err.Error()
		return result, verdict, err
	}
	if setupErr != nil {
		result.Reason = setupErr.Error()
		return result, verdict, errors.Join(setupErr, retainPromotionStop(out, c, result, j10.WAL{}, j10.Phases{}))
	}
	run, stop := context.WithCancelCause(ctx)
	d.runContext, d.stop = run, stop
	err = execute(d, run)
	if err == nil && context.Cause(run) != nil {
		err = context.Cause(run)
	}
	if err == nil {
		d.stage = "reconcile-and-seal"
		d.subStep = j10.CellSampler
		err = d.sampler.take(run, "export")
		if err == nil {
			d.subStep = j10.CellFinalize
			var seal string
			verdict, seal, err = j10.Finalize(d.p.evidence, d.ledger, j10.Inputs{Policy: j10.CellPolicy(c), Topology: d.topo, Plan: d.work.markers,
				WAL: d.wal, Phases: d.phases, Visible: d.visible, Fences: d.fences, Effects: d.effects, Engine: d.engine})
			err = j10.OperationError("finalize and verify the promotion evidence", err)
			if verdict.Status == "PASS" && (!reflect.DeepEqual(verdict.MarkerCheck, d.markerCheck) || !reflect.DeepEqual(verdict.ProbeCheck, d.probeCheck)) {
				const message = "independent replay differs from live terminal checks"
				err = errors.Join(err, j10.OperationError(message, errors.New(message)))
			}
			if seal != "" {
				publishErr := j10.RetainBundle(d.p.evidence, filepath.Join(out, "bundle"), seal)
				if publishErr == nil {
					result.IndexSHA = seal
					result.VerdictSHA, publishErr = promotionReceipt(filepath.Join(out, "verdict.json"), verdict)
				}
				if err == nil && publishErr != nil {
					d.subStep = j10.CellRetainBundle
				}
				err = errors.Join(err, j10.OperationError("retain the sealed bundle and verdict", publishErr))
			}
		}
	}
	// Join the periodic sampler before classifying its cancellation. The
	// teardown sample below is synchronous.
	d.sampler.stop()
	if cause := context.Cause(run); cause != nil {
		var sampleErr *promotionSampleError
		if errors.As(cause, &sampleErr) {
			d.subStep = j10.CellSampler
			err = errors.Join(sampleErr, err)
		} else {
			err = errors.Join(err, cause)
		}
	}
	runErr := err
	if err == nil {
		if err = d.sampler.take(run, "teardown"); err != nil {
			d.stage = "capacity-at-teardown"
			d.subStep = j10.CellSampler
		}
	}
	failure := j10.OperationError("could not complete "+d.stage, err)
	stop(nil)
	result.Stage, result.SubStep = d.stage, d.subStep
	heldErr := j10.OperationError("finish the outstanding cut marker", d.finishHeld())
	err = errors.Join(err, heldErr)
	if err != nil {
		d.captureStopDelivery(ctx)
	}
	d.close()

	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 8*time.Minute)
	defer cancel()
	var namespaceErr error
	if d.kube {
		namespaceErr = h.teardownNamespace(cleanup, c.ID)
	}
	w, obs := h.observeTeardown(cleanup, c.ID)
	if heldErr != nil {
		h.recordCleanupCause(&w, "held-request", "finish the outstanding cut marker", heldErr)
	}
	if namespaceErr != nil {
		w.Verified = false
		w.Residuals = append(w.Residuals, "kubernetes-namespace-or-rbac")
		h.recordCleanupCause(&w, "namespace", "remove and verify owned Kubernetes namespace and RBAC", namespaceErr)
	}
	teardownErr := errors.Join(namespaceErr, obs)
	result.Cleanup = teardownErr == nil && w.Verified
	cleanupSHA, savedCleanup := promotionReceipt(filepath.Join(out, "cleanup.json"), w)
	result.CleanupSHA = cleanupSHA
	resourceSHA, resErr := d.retainResources(filepath.Join(out, "resources.json"))
	result.ResourceSHA = resourceSHA
	var brokerErr error
	if d.broker.Source.Cluster != "" || d.broker.Stop != nil {
		result.BrokerSHA, brokerErr = promotionReceipt(filepath.Join(out, "broker.json"), d.broker)
	}
	markerSHA, markerErr := promotionReceipt(filepath.Join(out, "marker-diagnostics.json"), d.markers)
	result.MarkerDiagnosticsSHA = markerSHA
	err = errors.Join(err, teardownErr, savedCleanup, resErr, brokerErr, markerErr)
	if err == nil && verdict.Status == "PASS" && result.Cleanup && result.BrokerSHA != "" && result.ResourceSHA != "" {
		result.Status, result.Stage = "PASS", "complete"
		result.SubStep = ""
		return result, verdict, nil
	}
	if err == nil {
		err = errors.New("J10 cell has an incomplete verdict or evidence receipt")
	}
	if runErr == nil && teardownErr != nil {
		result.Stage = "owned-teardown"
		result.SubStep = j10.CellInventory
		failure = j10.OperationError("verify removal of owned fixtures", obs)
		if namespaceErr != nil {
			result.SubStep = j10.CellNamespace
			failure = j10.OperationError("remove and verify owned Kubernetes namespace and RBAC", namespaceErr)
		}
	} else if failure == nil {
		switch {
		case heldErr != nil:
			result.SubStep, failure = j10.CellHeldRequest, heldErr
		case savedCleanup != nil:
			result.SubStep, failure = j10.CellRetainCleanup, j10.OperationError("retain cell cleanup receipt", savedCleanup)
		case resErr != nil:
			result.SubStep, failure = j10.CellRetainResources, j10.OperationError("retain cell resource samples", resErr)
		case brokerErr != nil:
			result.SubStep, failure = j10.CellRetainBroker, j10.OperationError("retain the broker receipt", brokerErr)
		case markerErr != nil:
			result.SubStep, failure = j10.CellRetainMarkers, j10.OperationError("retain marker diagnostics", markerErr)
		default:
			result.SubStep, failure = j10.CellEvidence, j10.OperationError("cell verdict or evidence receipt was incomplete", err)
		}
	}
	if verdict.Status == "UNSAFE" && result.IndexSHA != "" && result.VerdictSHA != "" {
		result.Status = "UNSAFE"
	}
	if result.IndexSHA == "" {
		verdict = j10.Verdict{}
	}
	result.Reason = failure.Error()
	retainedErr := retainPromotionStop(out, c, result, d.wal, d.phases)
	if result.IndexSHA == "" && d.ledger != nil {
		retainedErr = errors.Join(retainedErr, j10.RetainLedgerPrefix(d.p.raw("ack.jsonl"), filepath.Join(out, "ack-prefix")))
	}
	return result, verdict, j10.OperationError("cell did not complete", errors.Join(failure, err, retainedErr))
}

func promotionReceipt[T any](path string, value T) (string, error) {
	if err := writeControllerJSON(path, value); err != nil {
		return "", err
	}
	raw, err := evidenceFile(filepath.Dir(path), filepath.Base(path))
	if err != nil {
		return "", err
	}
	return restoreledger.SHA256(raw), nil
}

// Stage and SubStep retain the controller's current operation, including
// StageCompleteProbe and its scheduling, claim and result steps.
type stopRecord struct {
	Schema  string       `json:"schema"`
	Cell    j10.Cell     `json:"cell"`
	Stage   string       `json:"stage"`
	SubStep j10.CellStep `json:"sub_step"`
	Reason  string       `json:"reason"`
	Cleanup bool         `json:"cleanup_verified"`
	WAL     j10.WAL      `json:"observed_wal"`
	Phases  j10.Phases   `json:"observed_phases"`
}

func retainPromotionStop(out string, c j10.Cell, result j10.CellResult, wal j10.WAL, phases j10.Phases) error {
	record := stopRecord{Schema: "j10.cell-stop.v1", Cell: c, Stage: result.Stage, SubStep: result.SubStep,
		Reason: result.Reason, Cleanup: result.Cleanup, WAL: wal, Phases: phases}
	return writeControllerJSON(filepath.Join(out, "stop.json"), record)
}

func (d *promotionCell) close() {
	d.apps.close()
	d.cutForward.stop()
	d.effect.close()
	d.agent.close()
	for _, s := range []*state.Store{d.sourceStore, d.targetStore} {
		if s != nil {
			s.Close()
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, c := range []*pgx.Conn{d.primary, d.standby} {
		if c != nil {
			_ = c.Close(ctx)
		}
	}
	d.gate.close()
	if d.ledger != nil {
		_ = d.ledger.Close()
	}
}

func (d *promotionCell) run(ctx context.Context) error {
	type liveStep struct {
		name  string
		apply func(context.Context) error
	}
	steps := []liveStep{
		{"admit-j9a", func(context.Context) error { return j10.CheckAdmission(d.h.root) }},
		{"qualify-owned-topology", d.qualifyTopology},
		{"seed-streaming", d.verifyStreaming},
		{"await-replay", d.awaitReplay},
		{"hold-baseline", d.startWorkload},
		{"acknowledged-markers", d.baselineMarkers},
	}
	if d.cell.Cut != j10.Plain {
		steps = append(steps, liveStep{"close-wal-delivery", d.closeWAL},
			liveStep{"observe-stall", d.observeBefore})
	}
	if d.isLost() {
		steps = append(steps, liveStep{"acknowledge-unreplicated-takeover", d.loseTakeover},
			liveStep{"capture-lost-worker-claim", d.captureLostClaim})
	}
	steps = append(steps, liveStep{"offer-cut-marker", d.offerCut},
		liveStep{"freeze-old-admission", d.cutover})
	for _, s := range steps {
		d.stage, d.subStep = s.name, j10.CellExecute
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := s.apply(ctx); err != nil {
			return err
		}
	}
	return nil
}

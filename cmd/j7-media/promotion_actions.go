package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"durable-agent-execution-engine/internal/effects/k6sink"
	"durable-agent-execution-engine/internal/engine"
	j10 "durable-agent-execution-engine/internal/j10promotion"
	"durable-agent-execution-engine/internal/j7fences"
	"durable-agent-execution-engine/internal/j7markers"
	"durable-agent-execution-engine/internal/k6receipt"
	"durable-agent-execution-engine/internal/partition"
	"durable-agent-execution-engine/internal/restoreledger"
	"durable-agent-execution-engine/internal/state"
	"github.com/jackc/pgx/v5"
)

func (d *promotionCell) startWorkload(ctx context.Context) error {
	var err error
	d.clock, err = j10.BindClock(d.h.now)
	if err != nil {
		return err
	}
	ns := kubeNamespace(d.cell.ID)
	f := d.work.markers.Fixture
	f.Namespace = ns + "-markers"
	d.work.markers, err = j7markers.NewPlan(f)
	if err != nil {
		return err
	}
	_, key, err := ed25519.GenerateKey(nil)
	if err != nil {
		return err
	}
	d.apps = liveApps{h: d.h.fixtureHost, p: d.p, ns: ns, markerNamespace: f.Namespace, ca: d.ca, db: d.db, work: &d.work, receiptKey: key,
		processContext: d.runContext, promotionHeld: []string{d.work.submission("e1").ID, d.work.submission("l1").ID}}
	d.kube = true
	if err = d.apps.init(ctx); err != nil {
		return err
	}
	if err = d.apps.startSink(ctx, false, nil); err != nil {
		return err
	}
	if err = d.apps.startRuntime(ctx, false); err != nil {
		return err
	}
	d.workloadReady.Store(true)
	d.captureMarkerNamespaces(ctx, "source")
	if err = d.witnessSourceBroker(ctx); err != nil {
		return err
	}
	d.sourceStore, err = d.store(ctx, false)
	if err != nil {
		return err
	}
	if err = d.checkWriterPolicy(ctx, d.sourceStore, d.cell.PrimaryPolicy()); err != nil {
		return err
	}
	run, _ := strconv.ParseUint(d.h.runID, 10, 64)
	d.ledger, err = j10.StartLedger(d.p.evidence, restoreledger.Header{Schema: restoreledger.NonceSchema, Campaign: d.h.campaign, Drill: d.cell.ID,
		RunID: run, RunAttempt: 1, BootID: d.h.boot, Revision: d.h.id.Revision, Source: d.topo.Primary.Name, Target: d.topo.Standby.Name},
		j10.CellPolicy(d.cell), d.topo, d.work.markers)
	if err != nil {
		return err
	}
	d.old = j7fences.Database{SystemID: d.initial.SystemID, Timeline: d.initial.Timeline}
	submit := d.work.submission("l1")
	part, _ := partition.ID(submit.ID)
	d.scope = j7fences.Scope{Namespace: ns, Workflow: submit.ID, Node: submit.InitialNode, Partition: int16(part)}
	d.effects = j10.Effects{Schema: "j10.effects.v1"}
	if d.cell.NeedsEffect() {
		if err = d.prepareEffect(ctx); err != nil {
			return err
		}
	}
	if err = d.submitProbe(ctx, "l1"); err != nil {
		return err
	}
	if err = d.waitPublished(ctx, d.sourceStore, submit.ID); err != nil {
		return err
	}
	if d.cell.Cut != j10.Plain {
		if d.cell.Arm == j10.Sync {
			if err = d.startCutWriter(ctx); err != nil {
				return err
			}
		}
		if d.isLost() {
			d.agent, err = startSchedulerAgent(ctx)
			if err != nil {
				return err
			}
		}
	}
	return d.holdBaseline(ctx)
}

func (d *promotionCell) checkWriterPolicy(ctx context.Context, db *state.Store, expected j10.CommitPolicy) error {
	var p j10.CommitPolicy
	err := db.Pool().QueryRow(ctx, "SELECT current_setting('synchronous_standby_names'), current_setting('synchronous_commit')").
		Scan(&p.StandbyNames, &p.Commit)
	if err != nil || p != expected {
		return errors.New("actual writer role has unexpected commit settings")
	}
	return nil
}
func (d *promotionCell) isLost() bool {
	return d.cell.Cut == j10.LostSame || d.cell.Cut == j10.LostDifferent
}
func (d *promotionCell) submitProbe(ctx context.Context, role string) error {
	s := d.work.submission(role)
	status, raw, err := d.apps.api.post(ctx, "/v1/workflows", s.RequestID, d.work.requests[role])
	var reply struct {
		Created  bool
		Workflow struct {
			ID string `json:"workflow_id"`
		}
	}
	if err != nil || status != http.StatusCreated || json.Unmarshal(raw, &reply) != nil || !reply.Created || reply.Workflow.ID != s.ID {
		return errors.New("held workflow submission was not acknowledged")
	}
	return nil
}
func (d *promotionCell) waitPublished(ctx context.Context, db *state.Store, id string) error {
	return pollFixture(ctx, 12*time.Second, func(ctx context.Context) (bool, error) {
		var n int
		err := db.Pool().QueryRow(ctx, `SELECT count(*) FROM engine.outbox WHERE workflow_id=$1 AND publish_state<>'PUBLISHED'`, id).Scan(&n)
		return n == 0, err
	})
}
func (d *promotionCell) probe(store *state.Store) (*j7fences.Probe, error) {
	return j7fences.New(store, d.ledger, func(name string, raw []byte) error { return saveFixtureBytes(d.p.cfg(name), raw) })
}
func (d *promotionCell) holdBaseline(ctx context.Context) error {
	lease, ok, err := d.sourceStore.AcquireLease(ctx, d.scope.Partition, state.NewID(), 35*time.Second)
	if err != nil || !ok {
		return errors.New("could not hold the replicated baseline lease")
	}
	d.baseLease = lease
	src, err := d.probe(d.sourceStore)
	if err != nil {
		return err
	}
	d.fences = j10.Fences{Schema: j10.NonceFencesSchema}
	d.fences.Source, err = src.ObservePromotion(ctx, d.scope, d.old)
	if err != nil {
		return err
	}
	if err = d.primary.QueryRow(ctx, "SELECT pg_current_wal_flush_lsn()::text").Scan(&d.fences.ReplayBarrier); err != nil {
		return err
	}
	if err = d.waitReplay(ctx, d.fences.ReplayBarrier); err != nil {
		return err
	}
	obs, err := state.NewDemandFromURL(ctx, d.db.observer.local(d.db.target, engineDatabase, d.db.ca, true))
	if err != nil {
		return err
	}
	defer obs.Close()
	follower, err := d.probe(obs)
	if err != nil {
		return err
	}
	d.fences.Replayed, err = follower.ObservePromotion(ctx, d.scope, d.old)
	if err != nil {
		return err
	}
	if d.fences.Replayed.RowsSHA != d.fences.Source.RowsSHA {
		return errors.New("baseline rows differ after replay")
	}
	return nil
}

func (d *promotionCell) startCutWriter(ctx context.Context) error {
	aliases, err := d.apps.ownedAliases(ctx, false)
	if err != nil {
		return err
	}
	s := d.apps.runtimeSpec("api", "api", "cut", d.db.source, d.db.broker, aliases, d.db.sourceWriter)
	configureFixtureAuth(&s, fixtureSubmitSA, submitAudience)
	delete(s.env, "DUR053_K6_ACTIVITY")
	session := j10.CutWaitSession(d.work.markers.Markers[6].RequestID)
	s.env["RUNTIME_ROLE"] = strings.TrimPrefix(session.Application, "durable-")
	s.env["RUNTIME_DB_MAX_CONNS"] = "1"
	if err = d.h.applyFixture(ctx, d.p, fixturePod(fixtureImage(d.h.fixtureHost), s)...); err != nil {
		return err
	}
	if err = d.h.waitPod(ctx, d.apps.ns, s.name); err != nil {
		return err
	}
	d.cutForward, err = d.apps.forward(ctx, s.name, 18081, 8080)
	if err != nil {
		return err
	}
	d.cutAPI = newFixtureHTTP("http://127.0.0.1:18081", d.apps.api.token, nil)
	return nil
}

func (d *promotionCell) marker(ctx context.Context, seq int, target bool, at int64) (*j7markers.Offer, error) {
	if err := waitControllerUntil(ctx, d.h.now, at); err != nil {
		return nil, err
	}
	api, authority := d.apps.api, d.topo.Primary.Name
	if target {
		authority = d.topo.Standby.Name
	}
	if seq == 7 && d.cell.Cut != j10.Plain && d.cell.Arm == j10.Sync {
		api = d.cutAPI
	}
	sender := j7markers.Sender{SourceURL: api.origin, Client: api.client, BearerToken: func(context.Context) (string, error) { return api.token, nil }}
	return sender.PrepareOffer(ctx, d.ledger, d.work.markers, seq, authority, at)
}
func (d *promotionCell) ackMarker(ctx context.Context, seq int, target bool, at int64) error {
	offer, err := d.marker(ctx, seq, target, at)
	if err != nil {
		return err
	}
	out, err := offer.Execute(ctx)
	if err != nil {
		return err
	}
	if _, err = d.ledger.RecordOutcome(out); err != nil {
		return err
	}
	if out.Disposition != restoreledger.Acknowledged {
		return errors.New("marker response was not durably acknowledged")
	}
	return nil
}
func (d *promotionCell) baselineMarkers(ctx context.Context) error {
	if err := d.markerStep(ctx, ctx, j10.CellMarkerAck, &d.markers.Acknowledgment, func() error {
		at, err := d.h.now()
		if err != nil {
			return err
		}
		d.origin = at + int64(time.Second)
		for i := range baselineMarkerCount {
			if err := d.ackMarker(ctx, i+1, false, d.origin+d.work.markers.Markers[i].OffsetNS); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if err := d.waitStableSource(ctx); err != nil {
		return err
	}
	if err := d.readHealthyWAL(ctx, d.primary, d.standby); err != nil {
		return err
	}
	return d.waitMarkerReplay(ctx, d.standby, d.wal.Healthy.PrimaryFlush)
}
func (d *promotionCell) waitReplay(ctx context.Context, lsn string) error {
	return pollFixture(ctx, replayCatchupLimit, func(ctx context.Context) (bool, error) {
		var reached bool
		err := d.standby.QueryRow(ctx, "SELECT pg_last_wal_replay_lsn()>=$1::pg_lsn", lsn).Scan(&reached)
		return reached, err
	})
}
func (d *promotionCell) closeWAL(ctx context.Context) error {
	if err := d.gate.pause(); err != nil {
		return err
	}
	var err error
	d.wal.GateClosedNS, err = d.h.now()
	if err != nil {
		return err
	}
	// Let the receiver drain bytes already sent before the forwarding gate.
	return waitControllerUntil(ctx, d.h.now, d.wal.GateClosedNS+int64(100*time.Millisecond))
}
func (d *promotionCell) observeBefore(ctx context.Context) error {
	var err error
	d.wal.Before, err = j10.ReadWAL(ctx, d.h.now, d.h.boot, d.primary, d.standby)
	return err
}
func (d *promotionCell) waitLeaseExpiry(ctx context.Context, c *pgx.Conn, when time.Time) error {
	return pollFixture(ctx, 40*time.Second, func(ctx context.Context) (bool, error) {
		var due bool
		err := c.QueryRow(ctx, "SELECT clock_timestamp()>=$1", when).Scan(&due)
		return due, err
	})
}
func (d *promotionCell) loseTakeover(ctx context.Context) error {
	if err := d.waitLeaseExpiry(ctx, d.primary, d.baseLease.LeaseExpiresAt); err != nil {
		return err
	}
	l := &j10.LostTakeover{Acquire: "lost-acquire", Claim: "lost-claim", Process: d.agent.id.Process}
	d.fences.Lost = l
	if err := d.primary.QueryRow(ctx, "SELECT pg_current_wal_flush_lsn()::text").Scan(&l.BeforeLSN); err != nil {
		return err
	}
	p, err := d.probe(d.sourceStore)
	if err != nil {
		return err
	}
	dsn := d.db.sourceWriter.local(d.db.source, engineDatabase, d.db.ca, false)
	lease, err := p.AcquirePromotionLeaseUsing(ctx, d.scope, d.topo.Primary.Name, l.Acquire, d.agent.id.Owner, time.Minute,
		func(_ context.Context, part int16, owner string, ttl time.Duration) (state.Lease, bool, error) {
			return d.agent.acquire(dsn, part, owner, ttl)
		})
	if err != nil {
		return err
	}
	d.lostLease = lease
	return d.createProbeAttempt(ctx, d.sourceStore, lease)
}
func leaseRef(l state.Lease) state.LeaseRef {
	return l.Ref()
}

func (d *promotionCell) captureLostClaim(ctx context.Context) error {
	p, err := d.probe(d.sourceStore)
	if err != nil {
		return err
	}
	l := d.fences.Lost
	d.subStep = j10.CellClaim
	d.lostClaim, err = p.ClaimPromotionWorker(ctx, d.scope, d.workerControl(), d.topo.Primary.Name, l.Claim, 1)
	if err != nil {
		return promotionWorkerError("claim the source L1 attempt", err)
	}
	if err = saveFixtureBytes(d.p.cfg("lost-claim-token"), []byte(d.lostClaim.Token)); err != nil {
		return err
	}
	l.Source, err = p.ObservePromotion(ctx, d.scope, d.old)
	if err != nil {
		return err
	}
	if l.Source.Lease != restoreledger.LeaseRef(d.lostLease.Ref()) {
		return errors.New("captured source state differs from the acknowledged lost lease")
	}
	return d.primary.QueryRow(ctx, "SELECT pg_current_wal_flush_lsn()::text").Scan(&l.AfterLSN)
}
func (d *promotionCell) workerControl() j7fences.WorkerControl {
	return j7fences.WorkerControl{Origin: d.apps.control.origin, Client: d.apps.control.client, Identity: d.apps.workerIdentity,
		Bearer: func(context.Context) (string, error) { return d.apps.workerToken, nil }}
}

type heldOffer struct {
	result restoreledger.Outcome
	err    error
}

func (d *promotionCell) offerCut(ctx context.Context) error {
	at := d.origin + d.work.markers.Markers[6].OffsetNS
	if d.cell.Cut != j10.Plain {
		if err := waitControllerUntil(ctx, d.h.now, d.wal.Before.CompletedNS+int64(j10.StallWindow)); err != nil {
			return err
		}
		if d.cell.NeedsEffect() {
			if err := d.applySourceEffect(ctx); err != nil {
				return err
			}
		}
		now, err := d.h.now()
		if err != nil {
			return err
		}
		at = now + int64(30*time.Millisecond)
	}
	if d.cell.Cut == j10.Plain {
		if err := d.observeBefore(ctx); err != nil {
			return err
		}
	}
	if d.cell.Arm != j10.Sync || d.cell.Cut == j10.Plain {
		if err := d.ackMarker(ctx, 7, false, at); err != nil {
			return err
		}
	} else {
		offer, err := d.marker(ctx, 7, false, at)
		if err != nil {
			return err
		}
		d.pending = make(chan heldOffer, 1)
		go func(channel chan<- heldOffer) { out, e := offer.Execute(ctx); channel <- heldOffer{out, e} }(d.pending)
		session := j10.CutWaitSession(d.work.markers.Markers[6].RequestID)
		err = pollFixture(ctx, 500*time.Millisecond, func(ctx context.Context) (bool, error) {
			select {
			case observed := <-d.pending:
				d.pending = nil
				if observed.err == nil {
					_, _ = d.ledger.RecordOutcome(observed.result)
				}
				return false, errors.New("sync cut marker completed before the scoped wait")
			default:
			}
			got, err := j10.ObserveSyncWait(ctx, d.h.now, d.primary, session)
			d.wal.SyncWait, d.wal.SyncWaitNS = got.RequestID, got.CompletedNS
			return err == nil, nil
		})
		if err != nil {
			return err
		}
	}
	var err error
	d.wal.Cut, err = j10.ReadWAL(ctx, d.h.now, d.h.boot, d.primary, d.standby)
	return err
}
func (d *promotionCell) finishHeld() error {
	if d.pending == nil {
		return nil
	}
	observed := <-d.pending
	d.pending = nil
	if observed.err != nil {
		return observed.err
	}
	_, err := d.ledger.RecordOutcome(observed.result)
	return err
}
func (d *promotionCell) cutover(ctx context.Context) error {
	raw, err := os.ReadFile(d.p.raw("ack.jsonl"))
	if err != nil {
		return err
	}
	prefix, err := restoreledger.Read(bytes.NewReader(raw), "", true)
	if err != nil {
		return err
	}
	var held int64
	if d.pending != nil {
		select {
		case v := <-d.pending:
			d.pending = nil
			if v.err == nil {
				_, _ = d.ledger.RecordOutcome(v.result)
			}
			return errors.New("sync cut marker was no longer in flight")
		default:
		}
		held, err = d.h.now()
		if err != nil {
			return err
		}
	}
	d.phases, d.visible, err = j10.CollectCutover(ctx, d.h.now, j10.CutPreparation{Root: d.h.root, Topology: d.topo, Cell: d.cell, WAL: d.wal,
		Clock: d.clock, CutRequestObservedNS: held, Markers: d.work.markers, LedgerPrefix: prefix}, d)
	return errors.Join(err, d.finishHeld())
}

func (d *promotionCell) effectScheduler(ctx context.Context, target bool) error {
	phase, dep, login := "source", d.db.source, d.db.sourceWriter
	if target {
		phase, dep, login = "target", d.db.target, d.db.targetWriter
	}
	aliases, err := d.apps.ownedAliases(ctx, target)
	if err != nil {
		return err
	}
	s := d.apps.runtimeSpec("scheduler", "scheduler", phase, dep, d.db.broker, aliases, login)
	s.name = phase + "-effect"
	plan, err := json.Marshal(struct {
		Namespace  string               `json:"namespace"`
		Operations []engine.K6Operation `json:"operations"`
	}{d.apps.ns, []engine.K6Operation{d.work.effect}})
	if err != nil {
		return err
	}
	s.private["plan.json"] = string(plan)
	s.env["DUR053_K6_PLAN_FILE"] = "/private/plan.json"
	s.env["DUR053_K6_PLAN_SHA256"] = restoreledger.SHA256(plan)
	if err = d.h.applyFixture(ctx, d.p, fixturePod(fixtureImage(d.h.fixtureHost), s)...); err != nil {
		return err
	}
	return d.h.waitPod(ctx, d.apps.ns, s.name)
}

func (d *promotionCell) prepareEffect(ctx context.Context) error {
	var err error
	d.effect, err = openLiveEffect(ctx, d.ca, d.p.cfg("effect-ingress.jsonl"))
	if err != nil {
		return err
	}
	if err = d.effectScheduler(ctx, false); err != nil {
		return err
	}
	if err = d.submitProbe(ctx, "e1"); err != nil {
		return err
	}
	helper := liveDrill{h: d.h.fixtureHost, apps: d.apps, work: d.work, db: *d.db, stamp: d.stamp}
	if err = helper.approveEffect(ctx, d.sourceStore); err != nil {
		return err
	}
	if err = helper.waitDispatch(ctx, d.sourceStore, "e1", 1, 12*time.Second); err != nil {
		return err
	}
	s := d.work.submission("e1")
	d.subStep = j10.CellClaim
	d.heldEffect, _, err = claimFixture(ctx, d.apps.control, s.ID, s.InitialNode, 0, 1)
	if err != nil {
		return err
	}
	return d.retireSourceEffect(ctx)
}

func (d *promotionCell) retireSourceEffect(ctx context.Context) error {
	raw, err := d.h.kubectl(ctx, "-n", d.apps.ns, "get", "pod", "source-effect", "-o", "jsonpath={.metadata.uid}")
	if err != nil {
		return err
	}
	uid := strings.TrimSpace(string(raw))
	if uid == "" || strings.ContainsAny(uid, " \r\n\t") {
		return errors.New("could not identify the retiring source effect pod")
	}
	// Keep this UID for the cell so a sample that listed the pod before
	// deletion can still recognize it after the delete has returned.
	d.resourceProbe.retiringEffectPod.Store(&uid)
	_, err = d.h.kubectl(ctx, "-n", d.apps.ns, "delete", "pod/source-effect", "--wait=true", "--timeout=20s")
	return err
}

func (d *promotionCell) applySourceEffect(ctx context.Context) error {
	if d.heldEffect.Dispatch == nil {
		return errors.New("source has no held cooperating claim")
	}
	pub := d.apps.receiptKey.Public().(ed25519.PublicKey)
	p, err := d.effect.perform(ctx, pub, d.apps.sinkToken, "apply", d.heldEffect)
	if err != nil {
		return err
	}
	snap, err := k6sink.Export(ctx, d.db.sinkExport.local(d.db.sink, sinkDatabase, d.db.ca, true))
	if err != nil {
		return err
	}
	d.effects.Trial = &j10.EffectTrial{PublicKey: hex.EncodeToString(pub), Original: p, OriginalClaim: receiptClaim(d.heldEffect), Before: snap}
	return nil
}
func receiptClaim(c fixtureClaim) k6receipt.Claim {
	return k6receipt.Claim{NodeID: c.Dispatch.NodeID, Iteration: c.Dispatch.Iteration, Attempt: c.Dispatch.Attempt, Fence: c.Dispatch.Fence}
}
func (d *promotionCell) reconcileEffect(ctx context.Context) error {
	if d.effects.Trial == nil {
		return nil
	}
	if err := d.effectScheduler(ctx, true); err != nil {
		return err
	}
	helper := liveDrill{h: d.h.fixtureHost, apps: d.apps, work: d.work, db: *d.db, stamp: d.stamp}
	if err := helper.waitDispatch(ctx, d.targetStore, "e1", 2, 120*time.Second); err != nil {
		return err
	}
	s := d.work.submission("e1")
	d.subStep = j10.CellClaim
	c, _, err := claimFixture(ctx, d.apps.control, s.ID, s.InitialNode, 0, 2)
	if err != nil {
		return err
	}
	v, err := d.effect.perform(ctx, d.apps.receiptKey.Public().(ed25519.PublicKey), d.apps.sinkToken, "lookup", c)
	if err != nil {
		return err
	}
	d.effects.Trial.Lookup, d.effects.Trial.LookupClaim = v, receiptClaim(c)
	body, err := json.Marshal(v)
	if err != nil {
		return err
	}
	d.subStep = j10.CellResultSubmission
	if err = resultFixture(ctx, d.apps.control, s.ID, s.InitialNode, 0, c, body); err != nil {
		return err
	}
	d.effects.Trial.After, err = k6sink.Export(ctx, d.db.sinkExport.local(d.db.sink, sinkDatabase, d.db.ca, true))
	return err
}

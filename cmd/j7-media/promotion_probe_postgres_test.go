package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"durable-agent-execution-engine/internal/api"
	"durable-agent-execution-engine/internal/engine"
	"durable-agent-execution-engine/internal/invariants"
	j10 "durable-agent-execution-engine/internal/j10promotion"
	"durable-agent-execution-engine/internal/j7fences"
	"durable-agent-execution-engine/internal/partition"
	"durable-agent-execution-engine/internal/restoreledger"
	"durable-agent-execution-engine/internal/state"
	"durable-agent-execution-engine/migrations"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func promotionPostgresURL(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv("DURABLE_DATABASE_URL")
	if dsn == "" {
		t.Skip("DURABLE_DATABASE_URL is required for migrated PostgreSQL promotion tests")
	}
	return dsn
}

func TestPromotionHeldL1CompletionPostgres(t *testing.T) {
	dsn := promotionPostgresURL(t)
	ctx := t.Context()
	db := openPromotionTestStore(t, dsn)
	scope, lease := seedPromotionL1(t, db, "", "", "", 250*time.Millisecond)
	ledger, journal := promotionTestLedger(t)
	d := promotionCell{cell: j10.Cells(true)[0], scope: scope, targetStore: db, baseLease: lease,
		newDB: promotionTestDatabase(t, db), ledger: ledger, stage: "challenge-old-owner"}
	d.topo.Standby.Name = d.ledger.Header().Target
	conn, err := db.Pool().Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	d.standby = conn.Conn()
	probe, err := d.probe(db)
	if err != nil {
		t.Fatal(err)
	}
	d.fences.Source, err = probe.ObservePromotion(ctx, scope, d.newDB)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.ReleaseLease(context.Background(), leaseRef(d.freshLease)) })
	if err := d.challengeOwner(ctx); err != nil {
		t.Fatal(err)
	}
	assertPromotionExchange(t, journal, "stale-owner", restoreledger.Rejected, "LEASE_NOT_OWNED", 0)
	assertPromotionExchange(t, journal, "fresh-owner", restoreledger.Acknowledged, "", 0)
	if d.fences.Stale.Before.RowsSHA != d.fences.Stale.After.RowsSHA ||
		d.fences.Fresh.After.Revision != d.fences.Fresh.Before.Revision+1 ||
		d.fences.Stale.After.RowsSHA != d.fences.Fresh.Before.RowsSHA ||
		d.freshLease.Epoch <= lease.Epoch {
		t.Fatalf("wrong stale/fresh owner observations: %+v", d.fences)
	}
	before, err := db.GetWorkflow(ctx, scope.Workflow)
	node, nodeErr := db.GetNode(ctx, scope.Workflow, scope.Node, scope.Iteration)
	if err != nil || nodeErr != nil || before.Revision != d.fences.Fresh.After.Revision ||
		before.State != state.StateRunnable || node.State != state.StateRunnable || node.CurrentAttempt != nil {
		t.Fatalf("fresh-owner transition did not leave L1 runnable without an attempt: %v %v", err, nodeErr)
	}
	d.work.work.NonMarkers = []plannedSubmission{{Role: "l1", ID: scope.Workflow, InitialNode: scope.Node, Input: node.Input}}
	// This is the ordinary store call made by 57baff0 at this point.
	_, oldErr := db.CreateAttempt(ctx, state.AttemptInput{Lease: leaseRef(d.freshLease), WorkflowID: scope.Workflow,
		NodeID: scope.Node, ExpectedRevision: before.Revision, EffectClass: state.EffectPure,
		DispatchLease: time.Minute, ActorID: "j10-fence-scheduler"})
	if oldErr == nil || !strings.Contains(oldErr.Error(), "workflow state RUNNABLE cannot create an attempt") {
		t.Fatalf("q5 negative control did not reject unscheduled L1 at attempt creation: %v", oldErr)
	}

	d.apps.ns, d.apps.markerNamespace = scope.Namespace, scope.Namespace+"-markers"
	t.Setenv("RUNTIME_NAMESPACE", d.apps.markerNamespace)
	d.apps.control, d.apps.workerIdentity, d.apps.workerToken = promotionTestWorker(t, scope.Namespace, db)
	status := promotionHTTPStatuses(d.apps.control.client)
	client := *d.apps.control.client
	client.Transport = status
	d.apps.control.client = &client
	if err := d.completeProbe(ctx); err != nil {
		t.Fatalf("J10_HELD_L1_COMPLETION: probe stopped at %s: %v", d.subStep, err)
	}
	if got := status.snapshot(); got["/claim"] != http.StatusOK || got["/result"] != http.StatusOK {
		t.Fatalf("held L1 worker-control statuses: %v", got)
	}
	assertPromotionSchedule(t, db, scope)
	attempt, err := db.GetAttempt(ctx, scope.Workflow, scope.Node, scope.Iteration, 1)
	if err != nil || attempt.State != state.AttemptSucceeded || attempt.WorkerID != d.apps.workerIdentity {
		t.Fatalf("held L1 result or pod identity did not persist: %v", err)
	}
	if err := d.advanceProbe(ctx); err != nil {
		t.Fatal(err)
	}
	marker, markerLease := seedPromotionL1(t, db, d.apps.markerNamespace, "", "", time.Minute)
	markerRunner := engine.New(db, nil)
	markerRunner.OwnerID, markerRunner.ExternalActivities = markerLease.OwnerID, true
	if _, err := markerRunner.Run(ctx, marker.Workflow); err != nil {
		t.Fatal(err)
	}
	claimed, _, err := claimFixture(ctx, d.apps.control, marker.Workflow, marker.Node, marker.Iteration, 1)
	if err != nil {
		t.Fatal(err)
	}
	if err := resultFixture(ctx, d.apps.control, marker.Workflow, marker.Node, marker.Iteration, claimed, []byte(`{"probe":"l1"}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := markerRunner.Run(ctx, marker.Workflow); err != nil {
		t.Fatal(err)
	}
	if err := d.readEngineEvidence(ctx); err != nil {
		t.Fatal(err)
	}
	probes := d.engine.Probe.Workflows
	markers := d.engine.Markers.Workflows
	probeCheck, markerCheck := invariants.Check(d.engine.Probe), invariants.Check(d.engine.Markers)
	if len(probes) != 1 || probes[0].WorkflowID != scope.Workflow || probes[0].State != "SUCCEEDED" ||
		len(markers) != 1 || markers[0].WorkflowID != marker.Workflow || markers[0].State != "SUCCEEDED" ||
		!probeCheck.Valid || !markerCheck.Valid || len(probeCheck.NonTerminal) != 0 || len(markerCheck.NonTerminal) != 0 {
		t.Fatalf("independent exports did not isolate terminal marker and probe: probe=%+v marker=%+v", probeCheck, markerCheck)
	}
}

func TestPromotionResumesScheduledL1Postgres(t *testing.T) {
	db := openPromotionTestStore(t, promotionPostgresURL(t))
	scope, lease := seedPromotionL1(t, db, "", "", "", time.Minute)
	d := promotionCell{scope: scope}
	w, err := db.GetWorkflow(t.Context(), scope.Workflow)
	if err != nil {
		t.Fatal(err)
	}
	waiting := state.StateWaitingActivity
	if err := db.ApplyOwnerTransition(t.Context(), state.OwnerTransitionInput{Lease: leaseRef(lease), WorkflowID: scope.Workflow,
		NodeID: scope.Node, Iteration: scope.Iteration, ExpectedRevision: w.Revision, NewState: waiting, NodeState: &waiting,
		ActorID: "j10-fence-scheduler", Reason: "ACTIVITY_SCHEDULED"}); err != nil {
		t.Fatal(err)
	}
	retired := lease
	retired.Epoch++
	rejected := d.createProbeAttempt(t.Context(), db, retired)
	if rejected == nil || !strings.Contains(rejected.Error(), "LEASE_NOT_OWNED") {
		t.Fatalf("already scheduled probe accepted a stale lease: %v", rejected)
	}
	if err := d.createProbeAttempt(t.Context(), db, lease); err != nil {
		t.Fatal(err)
	}
	if err := d.createProbeAttempt(t.Context(), db, lease); err == nil || !strings.Contains(err.Error(), "CURRENT_ATTEMPT_PRESENT") {
		t.Fatalf("current attempt was not fenced: %v", err)
	}
	assertPromotionSchedule(t, db, scope)
}

func TestPromotionLostL1Postgres(t *testing.T) {
	dsn := promotionPostgresURL(t)
	admin := openPromotionTestStore(t, dsn)
	for _, cut := range []j10.Cut{j10.LostDifferent, j10.LostSame} {
		t.Run(string(cut), func(t *testing.T) {
			ctx := t.Context()
			source, sourceDSN := openPromotionAuthority(t, admin, dsn)
			target, targetDSN := openPromotionAuthority(t, admin, dsn)
			agent := startTestSchedulerAgent(t)
			ns, id, baseOwner, lostOwner := "r507-"+state.NewID(), state.NewID(), state.NewID(), agent.id.Owner
			scope, sourceBase := seedPromotionL1(t, source, ns, id, baseOwner, 250*time.Millisecond)
			_, targetBase := seedPromotionL1(t, target, ns, id, baseOwner, 250*time.Millisecond)
			// Copy the baseline identity and deadline to represent the replayed prefix.
			if _, err := target.Pool().Exec(ctx, `UPDATE engine.partition_leases SET lease_nonce=$2, lease_expires_at=$3
				WHERE partition_id=$1`, scope.Partition, sourceBase.LeaseNonce, sourceBase.LeaseExpiresAt); err != nil {
				t.Fatal(err)
			}
			targetBase.LeaseNonce, targetBase.LeaseExpiresAt = sourceBase.LeaseNonce, sourceBase.LeaseExpiresAt
			if sourceBase.Ref() != targetBase.Ref() {
				t.Fatal("source and target fixtures do not share a baseline lease reference")
			}
			ledger := newPromotionTestJournal()
			d := promotionCell{cell: j10.Cell{Cut: cut}, scope: scope,
				sourceStore: source, targetStore: target, old: promotionTestDatabase(t, source), newDB: promotionTestDatabase(t, target)}
			d.topo.Primary.Name, d.topo.Standby.Name = ledger.Header().Source, ledger.Header().Target
			d.fences.Lost = &j10.LostTakeover{Acquire: "lost-acquire", Claim: "lost-claim"}
			src, err := j7fences.New(source, ledger, discardPromotionEvidence)
			if err != nil {
				t.Fatal(err)
			}
			conn, err := source.Pool().Acquire(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Release()
			d.primary = conn.Conn()
			if err := d.waitLeaseExpiry(ctx, d.primary, sourceBase.LeaseExpiresAt); err != nil {
				t.Fatal(err)
			}
			d.lostLease, err = src.AcquirePromotionLeaseUsing(ctx, scope, d.topo.Primary.Name, "lost-acquire", lostOwner, time.Minute,
				func(_ context.Context, part int16, owner string, ttl time.Duration) (state.Lease, bool, error) {
					return agent.acquire(sourceDSN, part, owner, ttl)
				})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = source.ReleaseLease(context.Background(), leaseRef(d.lostLease)) })
			if err := d.createProbeAttempt(ctx, d.sourceStore, d.lostLease); err != nil {
				t.Fatal(err)
			}
			d.apps.control, d.apps.workerIdentity, d.apps.workerToken = promotionTestWorker(t, ns, source)
			d.lostClaim, err = src.ClaimPromotionWorker(ctx, scope, d.workerControl(), ledger.Header().Source, "lost-claim", 1)
			if err != nil {
				t.Fatal(err)
			}
			d.fences.Lost.Source, err = src.ObservePromotion(ctx, scope, d.old)
			if err != nil || d.fences.Lost.Source.Lease != restoreledger.LeaseRef(d.lostLease.Ref()) {
				t.Fatalf("captured source lease differs from original agent reply: %v", err)
			}
			ledger.assertOutcome(t, "lost-claim", restoreledger.Acknowledged, "", http.StatusOK)
			assertPromotionSchedule(t, source, scope)

			dst, err := j7fences.New(target, ledger, discardPromotionEvidence)
			if err != nil {
				t.Fatal(err)
			}
			targetConn, err := target.Pool().Acquire(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer targetConn.Release()
			if err := d.waitLeaseExpiry(ctx, targetConn.Conn(), targetBase.LeaseExpiresAt); err != nil {
				t.Fatal(err)
			}
			targetAgent := agent
			if cut == j10.LostDifferent {
				targetAgent = startTestSchedulerAgent(t)
			}
			d.freshLease, err = dst.AcquirePromotionLeaseUsing(ctx, scope, d.topo.Standby.Name, "reissue-owner", targetAgent.id.Owner, time.Minute,
				func(_ context.Context, part int16, owner string, ttl time.Duration) (state.Lease, bool, error) {
					return targetAgent.acquire(targetDSN, part, owner, ttl)
				})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = target.ReleaseLease(context.Background(), leaseRef(d.freshLease)) })
			before, err := dst.ObservePromotion(ctx, scope, d.newDB)
			if err != nil || before.Claim != nil || before.Revision >= d.fences.Lost.Source.Revision || d.freshLease.Epoch != d.lostLease.Epoch || d.freshLease.LeaseNonce == d.lostLease.LeaseNonce {
				t.Fatalf("fixture did not lose the original takeover and claim: %v", err)
			}
			assertStalePromotionLease(t, &d, dst, before)
			if err := d.challengeOwnerWrites(ctx, dst, restoreledger.LeaseRef(d.lostLease.Ref())); err != nil {
				t.Fatal(err)
			}
			stale := d.fences.Stale
			ledger.assertOutcome(t, "stale-owner", restoreledger.Rejected, "LEASE_NOT_OWNED", 0)
			if stale.Before.RowsSHA != stale.After.RowsSHA || stale.Before.Revision != stale.After.Revision {
				t.Fatal("stale owner changed scoped rows")
			}
			if (stale.Before.Lease.OwnerID == d.fences.Lost.Source.Lease.OwnerID) != (cut == j10.LostSame) {
				t.Fatal("controller did not exercise the requested owner relationship")
			}
			ledger.assertOutcome(t, "fresh-owner", restoreledger.Acknowledged, "", 0)

			d.apps.control, d.apps.workerIdentity, d.apps.workerToken = promotionTestWorker(t, ns, target)
			lost := d.fences.Lost
			if err := d.createProbeAttempt(ctx, target, d.freshLease); err != nil {
				t.Fatal(err)
			}
			lost.Replacement = "replacement-claim"
			worker := d.workerControl()
			claim, err := dst.ClaimPromotionWorker(ctx, scope, worker, ledger.Header().Target, lost.Replacement, 1)
			if err != nil {
				t.Fatal(err)
			}
			_, err = target.HeartbeatAttempt(ctx, state.HeartbeatInput{WorkflowID: scope.Workflow, NodeID: scope.Node,
				AttemptNumber: 1, ClaimToken: d.lostClaim.Token, Extension: time.Minute})
			if !errors.Is(err, state.ErrStaleClaim) {
				t.Fatalf("late heartbeat carrying the lost token: %v", err)
			}
			lost.Stale, err = dst.ChallengePromotionWorker(ctx, scope, d.newDB, worker, d.lostClaim, json.RawMessage(`{"result":"old"}`), "stale-worker")
			if err != nil {
				t.Fatalf("lost worker result was not fenced: %v", err)
			}
			ledger.assertOutcome(t, "stale-worker", restoreledger.Rejected, "STALE_ATTEMPT", http.StatusConflict)
			payload := json.RawMessage(`{"result":"fresh"}`)
			lost.Fresh, err = dst.ChallengePromotionWorker(ctx, scope, d.newDB, worker, claim, payload, "fresh-worker")
			if err != nil {
				t.Fatal(err)
			}
			if _, _, err := submitFixtureResult(ctx, d.apps.control, scope.Workflow, scope.Node, scope.Iteration,
				fixtureClaim{Attempt: claim.Ref.Attempt, Token: claim.Token}, payload); err != nil {
				t.Fatalf("fresh worker result replay: %v", err)
			}
			replayed, err := dst.ObservePromotion(ctx, scope, d.newDB)
			if err != nil || replayed.RowsSHA != lost.Fresh.After.RowsSHA {
				t.Fatalf("result replay changed durable rows: %v", err)
			}
			ledger.assertOutcome(t, "replacement-claim", restoreledger.Acknowledged, "", http.StatusOK)
			ledger.assertOutcome(t, "fresh-worker", restoreledger.Acknowledged, "", http.StatusOK)
			if lost.Stale.Before.Claim == nil || lost.Stale.Before.Claim.TokenSHA256 == d.lostClaim.Ref.TokenSHA256 ||
				lost.Stale.Before.RowsSHA != lost.Stale.After.RowsSHA || lost.Fresh.Before.ResultRecorded || !lost.Fresh.After.ResultRecorded ||
				lost.Fresh.After.Claim == nil || *lost.Fresh.After.Claim != *lost.Stale.Before.Claim ||
				lost.Fresh.After.Revision != lost.Fresh.Before.Revision+1 {
				t.Fatal("replacement worker did not fence the lost claim and commit the fresh result")
			}
			assertPromotionSchedule(t, target, scope)
			if err := d.advanceProbe(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func assertStalePromotionLease(t *testing.T, d *promotionCell, probe *j7fences.Probe, before j7fences.PromotionState) {
	t.Helper()
	db, ctx := d.targetStore, t.Context()
	stale, fresh := d.lostLease.Ref(), d.freshLease.Ref()
	for _, ref := range []state.LeaseRef{stale, {PartitionID: fresh.PartitionID, OwnerID: fresh.OwnerID,
		Epoch: fresh.Epoch + 1, LeaseNonce: fresh.LeaseNonce}} {
		if _, err := db.RenewLease(ctx, ref, time.Minute); !errors.Is(err, state.ErrLeaseNotOwned) {
			t.Fatalf("stale renewal = %v", err)
		}
		if err := db.ReleaseLease(ctx, ref); !errors.Is(err, state.ErrLeaseNotOwned) {
			t.Fatalf("stale release = %v", err)
		}
		if _, err := db.ClaimWakeups(ctx, ref, fresh.OwnerID, 1, time.Minute); !errors.Is(err, state.ErrLeaseNotOwned) {
			t.Fatalf("stale wakeup claim = %v", err)
		}
		_, err := db.CreateAttempt(ctx, state.AttemptInput{Lease: ref, WorkflowID: d.scope.Workflow,
			NodeID: d.scope.Node, Iteration: d.scope.Iteration, ExpectedRevision: before.Revision,
			EffectClass: state.EffectPure, DispatchLease: time.Minute, ActorID: "r511-scheduler"})
		if !errors.Is(err, state.ErrLeaseNotOwned) {
			t.Fatalf("stale dispatch = %v", err)
		}
		_, err = db.ConsumeResult(ctx, state.ConsumeResultInput{Lease: ref, WorkflowID: d.scope.Workflow,
			NodeID: d.scope.Node, AttemptNumber: 1, ExpectedRevision: before.Revision, ActorID: "r511-scheduler"})
		if !errors.Is(err, state.ErrLeaseNotOwned) {
			t.Fatalf("stale result consumption = %v", err)
		}
		_, err = db.TimeoutAttempt(ctx, state.TimeoutInput{Lease: ref, WorkflowID: d.scope.Workflow,
			NodeID: d.scope.Node, AttemptNumber: 1, ExpectedRevision: before.Revision, ActorID: "r511-scheduler"})
		if !errors.Is(err, state.ErrLeaseNotOwned) {
			t.Fatalf("stale timeout = %v", err)
		}
	}
	handler := api.NewServer(db).Handler()
	for _, tc := range []struct {
		field  string
		status int
		code   string
	}{
		{"", http.StatusBadRequest, "INVALID_REQUEST"},
		{`,"lease_nonce":"invalid"`, http.StatusBadRequest, "INVALID_REQUEST"},
		{fmt.Sprintf(`,"lease_nonce":%q`, stale.LeaseNonce), http.StatusConflict, "STALE_LEASE"},
	} {
		body := fmt.Sprintf(`{"actor_id":"r511","partition_id":%d,"owner_id":%q,"epoch":%d%s}`,
			stale.PartitionID, stale.OwnerID, stale.Epoch, tc.field)
		req := httptest.NewRequest("POST", "/v1/cancellations/"+state.NewID()+"/apply", strings.NewReader(body))
		res := httptest.NewRecorder()
		handler.ServeHTTP(res, req)
		if res.Code != tc.status || !strings.Contains(res.Body.String(), tc.code) {
			t.Fatalf("stale cancellation response = %d %s", res.Code, res.Body.String())
		}
	}
	after, err := probe.ObservePromotion(ctx, d.scope, d.newDB)
	if err != nil || before.RowsSHA != after.RowsSHA || before.Revision != after.Revision {
		t.Fatalf("rejected lease operations changed scoped durable rows: %v", err)
	}

	wakeup := state.NewID()
	if _, err := db.Pool().Exec(ctx, `INSERT INTO engine.scheduler_wakeups
		(wakeup_id, workflow_id, partition_id, event_id, reason, state, claim_owner, claim_epoch, claim_nonce, claim_expires_at)
		SELECT $1, workflow_id, $3, event_id, 'replayed claim', 'CLAIMED', $4, $5, $6, clock_timestamp()+interval '1 minute'
		FROM engine.outbox WHERE workflow_id=$2 ORDER BY aggregate_revision LIMIT 1`,
		wakeup, d.scope.Workflow, fresh.PartitionID, fresh.OwnerID, fresh.Epoch, stale.LeaseNonce); err != nil {
		t.Fatal(err)
	}
	if err := db.ConsumeWakeup(ctx, fresh, wakeup, fresh.OwnerID); !errors.Is(err, state.ErrWakeupClaimLost) {
		t.Fatalf("fresh lease accepted an earlier lifetime's wakeup: %v", err)
	}
	if _, err := db.Pool().Exec(ctx, `UPDATE engine.scheduler_wakeups SET claim_expires_at=clock_timestamp()
		WHERE wakeup_id=$1`, wakeup); err != nil {
		t.Fatal(err)
	}
	claims, err := db.ClaimWakeups(ctx, fresh, fresh.OwnerID, 1, time.Minute)
	if err != nil || len(claims) != 1 || claims[0].WakeupID != wakeup || claims[0].ClaimNonce != fresh.LeaseNonce {
		t.Fatalf("wakeup was not reclaimable after TTL: %+v %v", claims, err)
	}
	for i := 0; i < 2; i++ {
		if err := db.ConsumeWakeup(ctx, fresh, wakeup, fresh.OwnerID); err != nil {
			t.Fatalf("wakeup consumption or retry: %v", err)
		}
	}
}

// Two independently migrated databases model the pre-takeover baseline and
// the source-only write. This gate uses no physical replication or failover.
func openPromotionAuthority(t *testing.T, admin *state.Store, dsn string) (*state.Store, string) {
	t.Helper()
	name := "r507_" + strings.ReplaceAll(state.NewID(), "-", "")
	quoted := pgx.Identifier{name}.Sanitize()
	if _, err := admin.Pool().Exec(t.Context(), "CREATE DATABASE "+quoted); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := admin.Pool().Exec(ctx, "DROP DATABASE "+quoted+" WITH (FORCE)"); err != nil {
			t.Errorf("drop isolated R507 authority: %v", err)
		}
	})
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.Database = name
	pool, err := pgxpool.NewWithConfig(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	paths, err := filepath.Glob(filepath.Join("..", "..", "migrations", "*.up.sql"))
	if err != nil || len(paths) != len(migrations.BaseVersions()) {
		t.Fatalf("want %d engine migrations, got %d: %v", len(migrations.BaseVersions()), len(paths), err)
	}
	for _, path := range paths {
		sql, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(t.Context(), string(sql)); err != nil {
			t.Fatalf("migrate %s: %v", filepath.Base(path), err)
		}
	}
	target, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	target.Path, target.RawPath = "/"+name, ""
	return state.New(pool), target.String()
}

type promotionAfterSnapshotFault struct {
	*restoreledger.Writer
	cause       error
	freshSynced bool
}

func (j *promotionAfterSnapshotFault) RecordOutcome(out restoreledger.Outcome) (int64, error) {
	ns, err := j.Writer.RecordOutcome(out)
	j.freshSynced = err == nil && out.RequestID == "fresh-owner" && out.Disposition == restoreledger.Acknowledged
	return ns, err
}

func (j *promotionAfterSnapshotFault) NowNS() (int64, error) {
	if j.freshSynced {
		return 0, j.cause
	}
	return j.Writer.NowNS()
}

func TestPromotionFreshAfterSnapshotStopPostgres(t *testing.T) {
	db := openPromotionTestStore(t, promotionPostgresURL(t))
	bound := t.Context()
	scope, stale := seedPromotionL1(t, db, "", "", "", time.Minute)
	if err := db.ReleaseLease(bound, leaseRef(stale)); err != nil {
		t.Fatal(err)
	}
	fresh, ok, err := db.AcquireLease(bound, scope.Partition, state.NewID(), time.Minute)
	if err != nil || !ok {
		t.Fatalf("fixture lease not reissued: %v", err)
	}
	t.Cleanup(func() { _ = db.ReleaseLease(context.Background(), leaseRef(fresh)) })
	dbID := promotionTestDatabase(t, db)
	writer, path := promotionTestLedger(t)
	const secret = "r507-private-after-snapshot-query"
	cause := errors.New(secret)
	journal := &promotionAfterSnapshotFault{Writer: writer, cause: cause}
	probe, err := j7fences.New(db, journal, func(string, []byte) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	h, _ := newBootstrapTestHost(t, "", nil)
	execute := func(d *promotionCell, ctx context.Context) error {
		d.stage, d.scope, d.newDB, d.freshLease = "challenge-old-owner", scope, dbID, fresh
		return d.challengeOwnerWrites(ctx, probe, restoreledger.LeaseRef(stale.Ref()))
	}
	h.assertCellStop(t, execute, "challenge-old-owner", "fresh-after-snapshot",
		"held probe owner challenge failed at fresh-after-snapshot", secret, cause, true)
	assertPromotionExchange(t, path, "fresh-owner", restoreledger.Acknowledged, "", 0)
}

func openPromotionTestStore(t *testing.T, dsn string) *state.Store {
	t.Helper()
	db, err := state.NewFromURL(t.Context(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.Close)
	return db
}

// Explicit IDs let the lost-takeover test seed the same baseline on two
// authorities. Otherwise reserve a fresh partition in this database.
func seedPromotionL1(t *testing.T, db *state.Store, namespace, id, owner string, ttl time.Duration) (j7fences.Scope, state.Lease) {
	t.Helper()
	ctx := t.Context()
	if namespace == "" {
		namespace = "r507-" + state.NewID()
	}
	if owner == "" {
		owner = state.NewID()
	}
	var lease state.Lease
	for range 64 {
		workflow := id
		if workflow == "" {
			workflow = state.NewID()
		}
		part, err := partition.ID(workflow)
		if err != nil {
			t.Fatal(err)
		}
		var acquired bool
		lease, acquired, err = db.AcquireLease(ctx, int16(part), owner, ttl)
		if err != nil {
			t.Fatal(err)
		}
		if acquired {
			id = workflow
			break
		}
	}
	if lease.OwnerID != owner || id == "" {
		t.Fatal("could not reserve a test L1 partition")
	}
	const node = "pure.echo"
	definition := "r507-" + id
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		for _, row := range []struct{ sql, id string }{
			{"DELETE FROM engine.workflow_executions WHERE workflow_id=$1", id},
			{"DELETE FROM engine.workflow_definitions WHERE definition_id=$1", definition},
		} {
			if _, err := db.Pool().Exec(cleanup, row.sql, row.id); err != nil {
				t.Errorf("clean L1 fixture: %v", err)
			}
		}
		_ = db.ReleaseLease(cleanup, leaseRef(lease))
	})
	if err := db.CreateDefinition(ctx, state.DefinitionInput{DefinitionID: definition, Version: 1, DefinitionHash: definition,
		Graph:            []byte(`{"entry":"pure.echo","nodes":[{"id":"pure.echo","kind":"activity","next":"done"},{"id":"done","kind":"success"}]}`),
		ActivityVersions: []byte(`{"pure.echo":"v1"}`), EffectClasses: []byte(`{"pure.echo":"PURE_ACTIVITY"}`)}); err != nil {
		t.Fatal(err)
	}
	if _, err := db.CreateWorkflow(ctx, state.CreateWorkflowInput{WorkflowID: id, Namespace: namespace, SubmissionKey: id,
		SubmissionPayloadHash: id, DefinitionID: definition, DefinitionVersion: 1, PartitionID: lease.PartitionID, InitialNodeID: node,
		InitialInput: json.RawMessage(`{"probe":"l1"}`), ActorID: "r507-fixture"}); err != nil {
		t.Fatal(err)
	}
	return j7fences.Scope{Namespace: namespace, Workflow: id, Node: node, Partition: lease.PartitionID}, lease
}

func promotionTestDatabase(t *testing.T, db *state.Store) j7fences.Database {
	t.Helper()
	var id j7fences.Database
	if err := db.Pool().QueryRow(t.Context(), `SELECT system_identifier, timeline_id FROM pg_control_system(), pg_control_checkpoint()`).
		Scan(&id.SystemID, &id.Timeline); err != nil {
		t.Fatal(err)
	}
	return id
}

func promotionTestLedger(t *testing.T) (*restoreledger.Writer, string) {
	t.Helper()
	_, boot, err := restoreledger.HostClock()
	if err != nil {
		t.Fatal(err)
	}
	hash := strings.Repeat("a", 64)
	path := filepath.Join(t.TempDir(), "ack.jsonl")
	ledger, err := restoreledger.Create(path, restoreledger.Header{
		Schema: restoreledger.NonceSchema, Campaign: "r507", Drill: "probe", RunID: 1, RunAttempt: 1, BootID: boot,
		Revision: strings.Repeat("a", 40), Source: "primary", Target: "standby",
		WorkloadSHA256: hash, TopologySHA256: hash, PolicySHA256: hash,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ledger.Close() })
	return ledger, path
}

func assertPromotionExchange(t *testing.T, path, request, disposition, code string, status int) {
	t.Helper()
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	report, err := restoreledger.Read(file, "", true)
	if err != nil {
		t.Fatal(err)
	}
	for _, x := range report.Exchanges {
		if x.Operation.RequestID != request {
			continue
		}
		if x.Disposition() != disposition || x.Outcome == nil || x.Outcome.Code != code || x.Outcome.HTTPStatus != status {
			t.Fatalf("ledger outcome for %s: %+v", request, x.Outcome)
		}
		return
	}
	t.Fatalf("missing ledger exchange for %s", request)
}

func assertPromotionSchedule(t *testing.T, db *state.Store, scope j7fences.Scope) {
	t.Helper()
	var scheduled, dispatched, attempts int
	if err := db.Pool().QueryRow(t.Context(), `SELECT
		(SELECT count(*) FROM engine.transition_history WHERE workflow_id=$1 AND reason='ACTIVITY_SCHEDULED'),
		(SELECT count(*) FROM engine.outbox WHERE workflow_id=$1 AND event_type='attempt.dispatch' AND payload->>'attempt_number'='1'),
		(SELECT count(*) FROM engine.activity_attempts WHERE workflow_id=$1)`, scope.Workflow).
		Scan(&scheduled, &dispatched, &attempts); err != nil {
		t.Fatal(err)
	}
	if scheduled != 1 || dispatched != 1 || attempts != 1 {
		t.Fatalf("want one schedule and one attempt-1 dispatch, got schedules=%d dispatches=%d attempts=%d", scheduled, dispatched, attempts)
	}
}

type promotionStatusTransport struct {
	base  http.RoundTripper
	mu    sync.Mutex
	codes map[string]int
}

func promotionHTTPStatuses(client *http.Client) *promotionStatusTransport {
	return &promotionStatusTransport{base: client.Transport, codes: make(map[string]int)}
}

func (r *promotionStatusTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := r.base.RoundTrip(req)
	if resp != nil {
		r.mu.Lock()
		r.codes[req.URL.Path[strings.LastIndex(req.URL.Path, "/"):]] = resp.StatusCode
		r.mu.Unlock()
	}
	return resp, err
}

func (r *promotionStatusTransport) snapshot() map[string]int {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make(map[string]int, len(r.codes))
	for path, status := range r.codes {
		out[path] = status
	}
	return out
}

func promotionTestWorker(t *testing.T, podNamespace string, db *state.Store) (fixtureHTTP, string, string) {
	t.Helper()
	const issuer, audience, reviewerToken = "https://j10.fixture", "durable-worker", "reviewer-fixture-token"
	subject := "system:serviceaccount:" + podNamespace + ":worker"
	claims, _ := json.Marshal(map[string]any{"iss": issuer, "sub": subject, "exp": time.Now().Add(time.Hour).Unix(), "aud": []string{audience}})
	token := "e30." + base64.RawURLEncoding.EncodeToString(claims) + ".fixture"
	review := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct{ Spec struct{ Token string } }
		if r.URL.Path != "/apis/authentication.k8s.io/v1/tokenreviews" || r.Header.Get("Authorization") != "Bearer "+reviewerToken ||
			json.NewDecoder(r.Body).Decode(&request) != nil || request.Spec.Token != token {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_, _ = w.Write([]byte(`{"status":{"authenticated":true,"audiences":["durable-worker"],"user":{"username":` +
			strconv.Quote(subject) + `,"extra":{"authentication.kubernetes.io/pod-name":["worker-0"],"authentication.kubernetes.io/pod-uid":["fixture-pod"]}}}}`))
	}))
	t.Cleanup(review.Close)
	dir := t.TempDir()
	caPath, tokenPath := filepath.Join(dir, "ca.pem"), filepath.Join(dir, "reviewer-token")
	if err := os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: review.Certificate().Raw}), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(tokenPath, []byte(reviewerToken), 0600); err != nil {
		t.Fatal(err)
	}
	reviewer, err := api.NewTokenReviewer(api.IdentityConfig{APIURL: review.URL, CAFile: caPath, ReviewerTokenFile: tokenPath,
		Issuer: issuer, Audience: audience, Namespace: podNamespace, ServiceAccount: "worker"})
	if err != nil {
		t.Fatal(err)
	}
	control := httptest.NewTLSServer(api.NewServer(db).WithRoutes(api.RoutesWorkerControl).WithAuthentication(reviewer).Handler())
	t.Cleanup(control.Close)
	return fixtureHTTP{client: control.Client(), origin: control.URL, token: token}, subject + ":pod:worker-0:uid:fixture-pod", token
}

package j10promotion

import (
	"bytes"
	"crypto/ed25519"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"durable-agent-execution-engine/internal/effects/k6sink"
	"durable-agent-execution-engine/internal/invariants"
	"durable-agent-execution-engine/internal/j7fences"
	"durable-agent-execution-engine/internal/j7markers"
	"durable-agent-execution-engine/internal/k6receipt"
	"durable-agent-execution-engine/internal/restoreledger"
)

func ns(seconds int64) int64 { return seconds * int64(time.Second) }

var fixtureClock = PromotionClock{ns(1), time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}

func wall(at int64) time.Time { return fixtureClock.UTC.Add(time.Duration(at - fixtureClock.AtNS)) }
func hash(s string) string    { return restoreledger.SHA256([]byte(s)) }
func fixtureTopology() Topology {
	return Topology{Schema: "j10.topology.v1", Image: lockedImagePrefix + hash("image"), Network: "j10-net", KindNodes: 1,
		Primary: Node{"j10-primary", "j10-primary-vol", "j10-source", hash("primary")},
		Standby: Node{"j10-standby", "j10-standby-vol", "j10-target", hash("standby")}}
}

type fixture struct {
	t      *testing.T
	e      evidence
	events []ledgerEvent
}

type ledgerEvent struct {
	at      int64
	Send    *restoreledger.Operation `json:"send,omitempty"`
	Outcome *restoreledger.Outcome   `json:"outcome,omitempty"`
	Witness *restoreledger.Witness   `json:"witness,omitempty"`
}

func newFixture(t *testing.T, c Cell, missingCut, held, unsafe bool) *fixture {
	t.Helper()
	f := &fixture{t: t}
	e := &f.e
	e.policy, e.topology = CellPolicy(c), fixtureTopology()
	plan, err := j7markers.NewPlan(j7markers.Fixture{Campaign: "fixture", Drill: c.ID, Namespace: "markers", DefinitionID: "echo", DefinitionSHA256: hash("echo")})
	if err != nil {
		t.Fatal(err)
	}
	e.plan = plan
	e.journal.Header = restoreledger.Header{Schema: restoreledger.Schema, Campaign: "fixture", Drill: c.ID,
		RunID: 22, RunAttempt: 1, BootID: "boot-1", Source: e.topology.Primary.Name, Target: e.topology.Standby.Name, Revision: strings.Repeat("a", 40)}
	p := Phases{Schema: "j10.phases.v1", Clock: fixtureClock, BootID: "boot-1", SystemID: 99, OldTimeline: 1, Timeline: 2,
		PrimaryID: e.topology.Primary.ID, StandbyID: e.topology.Standby.ID, OldEndpoint: e.topology.Primary.Endpoint, NewEndpoint: e.topology.Standby.Endpoint,
		RestartPolicy: "no", ExitCode: 137, OldDetached: true, NoOldFallback: true, PromotedCommit: PromotedPolicy(), WriterCommit: PromotedPolicy(),
		KillNS: ns(43), PromotedNS: ns(48), OldWriterDeniedNS: ns(49), PrewriteNS: ns(50), SwitchNS: ns(51), WriteNS: ns(53), ReconcileNS: ns(70)}
	cutAt := ns(42)
	if c.Cut == Plain {
		cutAt, p.KillNS = ns(40), ns(41)
	}
	if held {
		p.KillNS -= ns(1) / 10
		p.CutRequestOutstanding = true
		p.CutRequestObservedNS = p.KillNS - ns(1)/20
		cutAt += ns(1) / 4 // Cut the actual request before its one-second response limit.
	}
	p.ExitNS, p.OldDownNS = p.KillNS+2, p.KillNS+3
	p.OutageNS, p.IsolatedNS = p.OldDownNS, p.OldDownNS+1
	e.phases = p
	w := func(at int64) WALSample {
		state := "async"
		if c.Arm == Sync {
			state = "sync"
		}
		return WALSample{BootID: p.BootID, StartedNS: at, CompletedNS: at + 10, SystemID: p.SystemID, Timeline: p.OldTimeline,
			Receiver: StandbyName, SyncState: state, PrimaryFlush: "0/200", Receive: "0/200", Flush: "0/200", Replay: "0/200", PrimaryPolicy: c.PrimaryPolicy()}
	}
	e.wal = WAL{Schema: "j10.wal.v1", Healthy: w(ns(35) + ns(1)/2), Before: w(ns(37)), Cut: w(cutAt + ns(1)/4)}
	if c.stalled() {
		e.wal.GateClosedNS, e.wal.GateObservedThroughNS = ns(36), p.OutageNS+1
		e.wal.Cut.PrimaryFlush = "0/320"
	} else if missingCut {
		e.wal.Cut.PrimaryFlush = "0/320"
	}
	if held {
		e.wal.SyncWait, e.wal.SyncWaitNS = plan.Markers[6].RequestID, cutAt+ns(1)/8
	}
	e.visible = Visibility{Schema: "j10.visibility.v1", SystemID: 99, Timeline: 2, AtNS: p.PrewriteNS}
	e.engine = Engine{Schema: "j10.engine.v1", Markers: fixtureTrace(), Probe: fixtureTrace()}
	for i, m := range plan.Markers[:8] {
		at, authority := ns(10+int64(i)*5), e.journal.Header.Source
		if i == 6 {
			at = cutAt
		}
		if i == 7 {
			at, authority = ns(52), e.journal.Header.Target
		}
		op := restoreledger.Operation{RequestID: m.RequestID, Kind: restoreledger.Submit, Phase: "markers", Authority: authority,
			Sequence: m.Sequence, WorkflowID: m.WorkflowID, Namespace: plan.Fixture.Namespace, SubmissionKey: m.SubmissionKey,
			RequestSHA256: m.RequestSHA256, ScheduledNS: at}
		row := Row{m.WorkflowID, plan.Fixture.Namespace, m.SubmissionKey, "sub-v1:" + hash(m.WorkflowID), plan.Fixture.DefinitionID, 1}
		out := accepted(m.WorkflowID)
		out.HTTPStatus, out.PayloadHash = 201, row.Hash
		if i == 6 && held {
			out = restoreledger.Outcome{Disposition: restoreledger.Ambiguous, Code: "CONNECTION_LOST"}
		}
		f.exchange(at, op, out, held && i == 6)
		if i == 6 && (missingCut || held) {
			continue
		}
		if i < 7 {
			e.visible.Rows = append(e.visible.Rows, row)
		} else {
			e.visible.First = row
		}
		appendWorkflow(&e.engine.Markers, row, 2, m.ExpectedOutput)
	}
	f.makeFences(unsafe)
	if c.NeedsEffect() {
		e.effects = makeEffect()
	} else {
		e.effects = Effects{Schema: "j10.effects.v1"}
	}
	if c.NeedsEffect() {
		appendWorkflow(&e.engine.Probe, Row{"effect-workflow", "probe", "effect-key", "sub-v1:" + hash("effect"), "cooperating", 1}, 2, nil)
	}
	// The J7 checker export has scoped projections and full raw tables.
	for _, name := range []string{"engine.workflow_executions", "engine.transition_history", "engine.node_instances"} {
		both := append(append([]json.RawMessage{}, e.engine.Markers.Snapshot[name].Rows...), e.engine.Probe.Snapshot[name].Rows...)
		table := invariants.SnapshotTable{Rows: both, Count: len(both), SHA256: restoreledger.SHA256(mustJSON(both))}
		e.engine.Markers.Snapshot[name], e.engine.Probe.Snapshot[name] = table, table
	}
	return f
}

func accepted(id string) restoreledger.Outcome {
	return restoreledger.Outcome{Disposition: restoreledger.Acknowledged, DurableID: id}
}

func (f *fixture) exchange(at int64, op restoreledger.Operation, out restoreledger.Outcome, held bool) {
	f.events = append(f.events, ledgerEvent{at: at - 2, Send: &op})
	out.RequestID, out.SentNS = op.RequestID, at
	done := at + 1
	if held {
		done = f.e.phases.KillNS + 1
	}
	out.CompletedNS, out.ResponseSHA256 = done, hash(op.RequestID+"-result")
	f.events = append(f.events, ledgerEvent{at: done + 1, Outcome: &out})
}

func (f *fixture) makeFences(unsafe bool) {
	e := &f.e
	scope := j7fences.Scope{Namespace: "probe", Workflow: "probe-workflow", Node: "pure.echo", Partition: 4}
	oldDB, newDB := j7fences.Database{SystemID: 99, Timeline: 1}, j7fences.Database{SystemID: 99, Timeline: 2}
	base := restoreledger.LeaseRef{PartitionID: 4, OwnerID: "base-owner", Epoch: 3}
	lost := restoreledger.LeaseRef{PartitionID: 4, OwnerID: "lost-owner", Epoch: 4}
	fresh := restoreledger.LeaseRef{PartitionID: 4, OwnerID: "target-owner", Epoch: 4}
	targetProcess := "target-process"
	if e.policy.Cell.Cut == LostSame {
		fresh.OwnerID, targetProcess = lost.OwnerID, "lost-process"
	}
	start := func(at int64, db j7fences.Database, ref restoreledger.LeaseRef, rev int64, rows string) j7fences.PromotionState {
		expiry := ns(120)
		if ref == base {
			expiry = ns(37) + ns(1)/2
		}
		return j7fences.PromotionState{Scope: scope, Database: db, StartedNS: at, CompletedNS: at + 10, DBTime: wall(at),
			Lease: ref, Expires: wall(expiry), Revision: rev, RowsSHA: hash(rows)}
	}
	h := e.journal.Header
	request := func(at int64, id, kind, auth string, lease *restoreledger.LeaseRef, claim *restoreledger.ClaimRef, out restoreledger.Outcome) string {
		f.exchange(at, restoreledger.Operation{RequestID: id, Kind: kind, Authority: auth, Phase: "probe", WorkflowID: scope.Workflow,
			Namespace: scope.Namespace, Lease: lease, Claim: claim, RequestSHA256: hash(id)}, out, false)
		return id
	}
	mutate := func(at int64, id, kind string, old, now j7fences.PromotionState, ref *restoreledger.LeaseRef, token *restoreledger.ClaimRef,
		outcome restoreledger.Outcome) j7fences.PromotionMutation {
		old.StartedNS, old.CompletedNS, old.DBTime = at-100, at-90, wall(at-100)
		now.StartedNS, now.CompletedNS, now.DBTime = at+100, at+110, wall(at+100)
		return j7fences.PromotionMutation{Request: request(at, id, kind, h.Target, ref, token, outcome), Before: old, After: now}
	}
	e.fences = Fences{Schema: "j10.fences.v1", ReplayBarrier: "0/100",
		Source: start(ns(31), oldDB, base, 1, "baseline"), Replayed: start(ns(32), oldDB, base, 1, "baseline"),
		Promoted: start(ns(49)+200, newDB, base, 1, "baseline")}
	reissued := accepted(scope.Workflow)
	reissued.Lease = &fresh
	e.fences.Reissue = request(ns(54), "reissue", restoreledger.AcquireLease, h.Target, nil, nil, reissued)
	target := start(ns(55), newDB, fresh, 1, "reissue")
	staleRef := base
	if e.policy.Cell.lost() {
		staleRef = lost
	}
	deniedOwner := restoreledger.Outcome{Disposition: restoreledger.Rejected, Code: "LEASE_NOT_OWNED"}
	staleState := target
	if unsafe {
		staleState.Revision++
		staleState.RowsSHA = hash("stale-wrote")
		deniedOwner = accepted(scope.Workflow)
	}
	e.fences.Stale = mutate(ns(57), "stale-owner", restoreledger.OwnerWrite, target, staleState, &staleRef, nil, deniedOwner)
	ownerState := staleState
	ownerState.Revision++
	ownerState.RowsSHA = hash("fresh-wrote")
	e.fences.Fresh = mutate(ns(59), "fresh-owner", restoreledger.OwnerWrite, staleState, ownerState, &fresh, nil, accepted(scope.Workflow))

	finalRev := ownerState.Revision + 1
	if e.policy.Cell.lost() {
		oldToken := restoreledger.ClaimRef{NodeID: "pure.echo", Attempt: 1, TokenSHA256: hash("lost-token")}
		newToken := oldToken
		newToken.TokenSHA256 = hash("replacement-token")
		source := start(ns(40), oldDB, lost, 2, "lost-source")
		source.Claim = &oldToken
		acquired, oldClaim, newClaim := accepted(scope.Workflow), accepted(scope.Workflow), accepted(scope.Workflow)
		acquired.Lease = &lost
		oldClaim.HTTPStatus, oldClaim.Claim = 200, &oldToken
		newClaim.HTTPStatus, newClaim.Claim = 200, &newToken
		l := &LostTakeover{Source: source, BeforeLSN: "0/210", AfterLSN: "0/300", Process: "lost-process", ReissuedProcess: targetProcess}
		l.Acquire = request(ns(38), "source-acquire", restoreledger.AcquireLease, h.Source, nil, nil, acquired)
		l.Claim = request(ns(39), "source-claim", restoreledger.Claim, h.Source, nil, nil, oldClaim)
		l.Replacement = request(ns(61), "replacement-claim", restoreledger.Claim, h.Target, nil, nil, newClaim)
		claimState := ownerState
		claimState.Claim, claimState.RowsSHA = &newToken, hash("replacement-claim")
		denied := restoreledger.Outcome{Disposition: restoreledger.Rejected, HTTPStatus: 409, Code: "STALE_CLAIM"}
		l.Stale = mutate(ns(63), "stale-worker", restoreledger.Result, claimState, claimState, nil, &oldToken, denied)
		workerResult, after := accepted(scope.Workflow), claimState
		workerResult.HTTPStatus = 200
		after.RowsSHA, after.ResultRecorded = hash("accepted-result"), true
		l.Fresh = mutate(ns(65), "fresh-worker", restoreledger.Result, claimState, after, nil, &newToken, workerResult)
		e.fences.Lost = l
		finalRev++
	}
	appendWorkflow(&e.engine.Probe, Row{scope.Workflow, scope.Namespace, "probe-key", "sub-v1:" + hash("probe"), "echo", 1}, finalRev, nil)
}

func makeEffect() Effects {
	key := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{9}, ed25519.SeedSize))
	receipt := k6receipt.Receipt{WorkflowID: "effect-workflow", LogicalKey: "intent-key", ResourceID: "retained-resource",
		CanonicalHash: hash("canonical"), ScopeHash: hash("scope"), IntentID: "intent", AppliedRevision: 1, ApplicationID: "apply-one"}
	original := k6receipt.Claim{NodeID: "dur053.cooperating", Attempt: 1, Fence: 1}
	lookup := k6receipt.Claim{NodeID: "dur053.cooperating", Attempt: 2, Fence: 2}
	response := restoreledger.SHA256(mustJSON(receipt))
	call := k6sink.Call{ResponseHash: &response, CallID: 1, Operation: "apply", WorkflowID: receipt.WorkflowID, LogicalKey: receipt.LogicalKey,
		IntentID: receipt.IntentID, ResourceID: receipt.ResourceID, RequestID: "apply-request", Outcome: "APPLIED", ObservedAt: wall(ns(39)),
		ApplicationID: &receipt.ApplicationID, Attempt: 1, BodyHash: hash("apply body"), ConnectionHash: hash("apply peer")}
	before := k6sink.Snapshot{Calls: []k6sink.Call{call}, Receipts: []k6receipt.Receipt{receipt},
		Resources: []k6sink.ResourceState{{ResourceID: receipt.ResourceID, Revision: 1, LatestFence: 1, InitialStateHash: hash("initial"), FinalStateHash: hash("final")}},
		Journal: []k6sink.Mutation{{ResourceID: receipt.ResourceID, Revision: 1, LogicalKey: receipt.LogicalKey, IntentID: receipt.IntentID,
			OldStateHash: hash("initial"), StateHash: hash("final")}}}
	next := call
	next.CallID, next.Operation, next.RequestID, next.Outcome, next.ObservedAt = 2, "lookup", "lookup-request", "FOUND", wall(ns(66))
	next.Attempt, next.BodyHash, next.ConnectionHash = 2, hash("lookup body"), hash("lookup peer")
	after := before
	after.Calls = []k6sink.Call{call, next}
	return Effects{"j10.effects.v1", &EffectTrial{PublicKey: hex.EncodeToString(key.Public().(ed25519.PublicKey)),
		Original: k6receipt.Proof{Operation: "apply", Receipt: receipt, Signature: k6receipt.Sign(key, original, "apply", receipt)}, OriginalClaim: original,
		Lookup: k6receipt.Proof{Operation: "lookup", Receipt: receipt, Signature: k6receipt.Sign(key, lookup, "lookup", receipt)}, LookupClaim: lookup,
		Before: before, After: after}}
}

func fixtureTrace() invariants.Trace {
	t := invariants.Trace{Snapshot: map[string]invariants.SnapshotTable{}}
	for _, name := range strings.Fields(`
 engine.schema_migrations engine.workflow_executions engine.workflow_definitions engine.node_instances engine.activity_attempts
 engine.partition_leases engine.transition_history engine.outbox engine.event_inbox engine.cancellation_requests engine.lease_acquisitions
 engine.timers engine.checkpoints engine.approval_action_intents engine.consumer_offsets engine.scheduler_wakeups
 engine.reconciliation_items engine.outbox_publications engine.attempt_result_evidence engine.effect_records engine.effect_call_attempts
 engine.effect_resource_fences engine.sandbox_effect_state engine.effect_resolution_audit engine.transport_quarantine engine.retry_policies
 engine.dur050_admission_slots effects.effect_records effects.effect_call_attempts effects.effect_resource_fences effects.sandbox_effect_state
 effects.effect_resolution_audit`) {
		t.Snapshot[name] = invariants.SnapshotTable{SHA256: hash("[]"), Rows: []json.RawMessage{}}
	}
	return t
}
func appendWorkflow(t *invariants.Trace, r Row, revision int64, echo json.RawMessage) {
	t.Workflows = append(t.Workflows, invariants.WorkflowRecord{WorkflowID: r.ID, State: "SUCCEEDED", Revision: revision})
	t.Submissions = append(t.Submissions, invariants.SubmissionRecord{Namespace: r.Namespace, Key: r.Key, Hash: r.Hash, WorkflowID: r.ID})
	appendRaw(t, "engine.workflow_executions", terminalRow{r, "SUCCEEDED", revision})
	oldState := ""
	for i := int64(1); i <= revision; i++ {
		next := "RUNNABLE"
		if i == revision {
			next = "SUCCEEDED"
		}
		t.History = append(t.History, invariants.HistoryRecord{WorkflowID: r.ID, Revision: i, OldState: oldState, NewState: next})
		appendRaw(t, "engine.transition_history", historyRow{WorkflowID: r.ID, Revision: i, OldState: oldState, NewState: next})
		oldState = next
	}
	if echo != nil {
		appendRaw(t, "engine.node_instances", map[string]any{"workflow_id": r.ID, "node_id": "pure.echo", "iteration": 0, "accepted_result": echo})
		t.Results = append(t.Results, invariants.AcceptedResult{WorkflowID: r.ID, NodeID: "pure.echo", Accepted: true})
	}
}
func appendRaw(t *invariants.Trace, table string, v any) {
	s := t.Snapshot[table]
	s.Rows = append(s.Rows, mustJSON(v))
	s.Count, s.SHA256 = len(s.Rows), restoreledger.SHA256(mustJSON(s.Rows))
	t.Snapshot[table] = s
}
func mustJSON(v any) []byte {
	data, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return data
}

func (f *fixture) write(dir, name string, b []byte) {
	f.t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), b, 0600); err != nil {
		f.t.Fatal(err)
	}
}

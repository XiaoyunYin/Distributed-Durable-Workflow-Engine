package invariants

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"
)

// j6SupersededFixture is the q10 shape: attempt 1 of the iteration was claimed
// and then abandoned (TIMED_OUT, not current, no result), and attempt 2
// executed and succeeded. With unfinished, attempt 1's invocation started and
// never ended (a kill between start and end).
func j6SupersededFixture(unfinished bool) (Trace, WitnessExport) {
	trace, _, w := campaignFixture()
	trace.Attempts[0].AttemptNumber = 2
	trace.Attempts = append(trace.Attempts, AttemptRecord{WorkflowID: "wf", NodeID: "root", Iteration: 0, AttemptNumber: 1,
		State: "TIMED_OUT", ClaimToken: "abandoned", WorkerID: "worker", WorkerRequestID: "old"})
	trace.Snapshot["engine.transition_history"] = SnapshotTable{Rows: []json.RawMessage{
		json.RawMessage(`{"workflow_id":"wf","node_id":"root","iteration":0,"attempt_number":2,"reason":"ATTEMPT_RESULT_RECORDED"}`)}}
	rewriteWitness(&w, func(e []WitnessEvent) []WitnessEvent {
		e[1].AttemptNumber, e[2].AttemptNumber = 2, 2
		if !unfinished {
			return e
		}
		old := e[1]
		old.InvocationID, old.AttemptNumber, old.ClaimToken = "old-invocation", 1, "abandoned"
		return []WitnessEvent{e[0], old, e[1], e[2]}
	})
	syncRawAttempts(&trace)
	return trace, w
}

// syncRawAttempts writes the hashed raw engine.activity_attempts rows that agree
// with the trace projection, as the live export does.
func syncRawAttempts(trace *Trace) {
	rows := []json.RawMessage{}
	for _, a := range trace.Attempts {
		result := "null"
		if a.ResultRecorded {
			result = "5"
		}
		rows = append(rows, json.RawMessage(fmt.Sprintf(`{"workflow_id":%q,"node_id":%q,"iteration":%d,"attempt_number":%d,"state":%q,"is_current":%t,"result":%s,"claim_token":%q,"worker_id":%q}`,
			a.WorkflowID, a.NodeID, a.Iteration, a.AttemptNumber, a.State, a.IsCurrent, result, a.ClaimToken, a.WorkerID)))
	}
	trace.Snapshot["engine.activity_attempts"] = SnapshotTable{Count: len(rows), Rows: rows}
}

var j6FixtureStart = time.Date(2026, 11, 4, 0, 0, 0, 0, time.UTC)

// j6Evidence is the harness evidence of the fixture: attempt 2 executed, and with
// unfinished, attempt 1 entered execution and its pod "uid" was killed 200 ms
// after the start, inside a kill command bracketed before 100 ms.
func j6Evidence(unfinished bool) *J6Evidence {
	hash := strings.Repeat("a", 64)
	e := &J6Evidence{Schema: J6EvidenceSchema, Executions: []J6Execution{
		{WorkflowID: "wf", NodeID: "root", Iteration: 0, AttemptNumber: 2, Stage: "execute_start", ClaimTokenSHA256: hash, Worker: "pod"},
		{WorkflowID: "wf", NodeID: "root", Iteration: 0, AttemptNumber: 2, Stage: "execute_end", ClaimTokenSHA256: hash, Worker: "pod"},
	}}
	if !unfinished {
		return e
	}
	e.Executions = append(e.Executions, J6Execution{WorkflowID: "wf", NodeID: "root", Iteration: 0, AttemptNumber: 1, Stage: "execute_start", ClaimTokenSHA256: hash, Worker: "pod"})
	var kill J6Kill
	if err := json.Unmarshal([]byte(`{"command":{"db_lower":"2026-11-04T00:00:00.05Z","db_upper":"2026-11-04T00:00:00.1Z"},
		"death":{"receipts":{"uid":{"db_lower":"2026-11-04T00:00:00.3Z","db_upper":"2026-11-04T00:00:00.4Z",
		"value":{"container_id":"containerd://c","exit_code":137,"finished_at":"2026-11-04T00:00:00.2Z","pod_uid":"uid"}}}}}`), &kill); err != nil {
		panic(err)
	}
	e.Kill = &kill
	return e
}

// j6Reconcile uses the fixture's own evidence: the unfinished fixture is the one
// whose ledger holds the old invocation.
func j6Reconcile(trace Trace, w WitnessExport, on bool) CampaignReport {
	unfinished := strings.Contains(string(w.Ledgers[0].Data), "old-invocation")
	return j6ReconcileWith(trace, w, on, j6Evidence(unfinished))
}

func j6ReconcileWith(trace Trace, w WitnessExport, on bool, evidence *J6Evidence) CampaignReport {
	r := CampaignReport{}
	opts := CampaignOptions{J6SupersededClaims: on}
	if on {
		opts.J6Evidence = evidence
	}
	reconcileWitnessWith(trace, w, &r, opts)
	return r
}

func TestJ6SupersededClaimsAreAcceptedAndReportedByIdentity(t *testing.T) {
	trace, w := j6SupersededFixture(false)
	r := j6Reconcile(trace, w, true)
	want := &J6Superseded{UnexecutedClaims: []string{"wf/root/0/1"}, UnfinishedInvocations: []string{}}
	if len(r.Violations) != 0 || !reflect.DeepEqual(r.J6Superseded, want) || r.AcceptedResults != 1 || r.DuplicateExecutions != 0 {
		t.Fatalf("J6 superseded unexecuted claim was not accepted and reported: %+v", r)
	}
	trace, w = j6SupersededFixture(true)
	r = j6Reconcile(trace, w, true)
	want = &J6Superseded{UnexecutedClaims: []string{}, UnfinishedInvocations: []string{"old-invocation wf/root/0/1"}}
	if len(r.Violations) != 0 || !reflect.DeepEqual(r.J6Superseded, want) || r.AcceptedResults != 1 {
		t.Fatalf("J6 superseded unfinished invocation was not accepted and reported: %+v", r)
	}
	// A healthy campaign in J6 mode reports empty lists, not nothing.
	trace, _, w = campaignFixture()
	r = j6Reconcile(trace, w, true)
	if len(r.Violations) != 0 || !reflect.DeepEqual(r.J6Superseded, &J6Superseded{UnexecutedClaims: []string{}, UnfinishedInvocations: []string{}}) {
		t.Fatalf("J6 mode must report its accepted cases explicitly: %+v", r)
	}
}

func TestJ6SupersededRuleStillRejectsEveryOtherShape(t *testing.T) {
	cases := []struct {
		name    string
		message string
		mutate  func(*Trace, *WitnessExport)
	}{
		{"recorded-result", "", func(t *Trace, _ *WitnessExport) { t.Attempts[1].ResultRecorded = true }},
		{"result-history", "", func(t *Trace, _ *WitnessExport) {
			table := t.Snapshot["engine.transition_history"]
			table.Rows = append(table.Rows, json.RawMessage(`{"workflow_id":"wf","node_id":"root","iteration":0,"attempt_number":1,"reason":"ATTEMPT_RESULT_RECORDED"}`))
			t.Snapshot["engine.transition_history"] = table
		}},
		{"current", "", func(t *Trace, _ *WitnessExport) { t.Attempts[1].IsCurrent = true }},
		{"still-claimed", "", func(t *Trace, _ *WitnessExport) { t.Attempts[1].State = "CLAIMED" }},
		{"not-timed-out", "", func(t *Trace, _ *WitnessExport) { t.Attempts[1].State = "FAILED_RETRYABLE" }},
		{"no-later-attempt", "", func(t *Trace, _ *WitnessExport) { t.Attempts[1].AttemptNumber = 3 }},
		{"other-iteration", "", func(t *Trace, _ *WitnessExport) { t.Attempts[1].Iteration = 1 }},
	}
	for _, unfinished := range []bool{false, true} {
		// The attempt key moves with the no-later-attempt and other-iteration cases.
		message := "claimed attempt missing invocation witness: wf/root/"
		if unfinished {
			message = "unfinished invocation in prerequisites: old-invocation"
		}
		for _, c := range cases {
			t.Run(c.name, func(t *testing.T) {
				trace, w := j6SupersededFixture(unfinished)
				c.mutate(&trace, &w)
				syncRawAttempts(&trace)
				r := j6Reconcile(trace, w, true)
				if !strings.Contains(strings.Join(r.Violations, "\n"), message) {
					t.Fatalf("J6 mode accepted %s (unfinished=%v): %v %+v", c.name, unfinished, r.Violations, r.J6Superseded)
				}
				if r.J6Superseded == nil || len(r.J6Superseded.UnexecutedClaims)+len(r.J6Superseded.UnfinishedInvocations) != 0 {
					t.Fatalf("J6 mode reported a rejected case as accepted: %+v", r.J6Superseded)
				}
			})
		}
	}
	// An unfinished invocation also needs the later attempt to have succeeded.
	for _, change := range []func(*Trace){
		func(t *Trace) { t.Attempts[0].State = "FAILED_RETRYABLE" },
		func(t *Trace) { t.Attempts[0].ResultRecorded = false },
	} {
		trace, w := j6SupersededFixture(true)
		change(&trace)
		syncRawAttempts(&trace)
		r := j6Reconcile(trace, w, true)
		if !strings.Contains(strings.Join(r.Violations, "\n"), "unfinished invocation in prerequisites: old-invocation") {
			t.Fatalf("J6 mode accepted an unfinished invocation without a successful later attempt: %v", r.Violations)
		}
	}
	// A missing start of the later attempt is not a superseded case.
	trace, w := j6SupersededFixture(false)
	trace.Attempts = append(trace.Attempts, AttemptRecord{WorkflowID: "wf", NodeID: "root", Iteration: 0, AttemptNumber: 3, State: "SUCCEEDED", ClaimToken: "late", WorkerID: "worker"})
	syncRawAttempts(&trace)
	r := j6Reconcile(trace, w, true)
	if !strings.Contains(strings.Join(r.Violations, "\n"), "claimed attempt missing invocation witness: wf/root/0/3") {
		t.Fatalf("J6 mode accepted a non-TIMED_OUT claim without a start: %v", r.Violations)
	}
}

func TestJ6SupersededModeOffIsUnchanged(t *testing.T) {
	for _, unfinished := range []bool{false, true} {
		trace, w := j6SupersededFixture(unfinished)
		r := j6Reconcile(trace, w, false)
		legacy := CampaignReport{}
		reconcileWitness(trace, w, &legacy)
		message := "claimed attempt missing invocation witness: wf/root/0/1"
		if unfinished {
			message = "unfinished invocation in prerequisites: old-invocation"
		}
		if r.J6Superseded != nil || !reflect.DeepEqual(r, legacy) || !strings.Contains(strings.Join(r.Violations, "\n"), message) {
			t.Fatalf("J6 mode off changed the registered verdict: %+v", r)
		}
	}
	trace, arrivals, w := campaignFixture()
	trace.Attempts = append(trace.Attempts, AttemptRecord{WorkflowID: "wf", NodeID: "other", Iteration: 0, AttemptNumber: 1, ClaimToken: "token"})
	want, _ := json.Marshal(ReconcileCampaign(trace, arrivals, w, Check(trace), SnapshotIntegrity(trace)))
	got, _ := json.Marshal(ReconcileCampaignWith(trace, arrivals, w, Check(trace), SnapshotIntegrity(trace), CampaignOptions{}))
	if string(want) != string(got) || strings.Contains(string(got), "j6_superseded_claims") {
		t.Fatalf("zero options must reproduce the registered report bytes:\n%s\n%s", want, got)
	}
}

// rejected asserts a J6 case is a violation with the message and is not listed.
func rejected(t *testing.T, r CampaignReport, message string) {
	t.Helper()
	if !strings.Contains(strings.Join(r.Violations, "\n"), message) {
		t.Fatalf("J6 mode accepted the case; want %q in %v", message, r.Violations)
	}
	if r.J6Superseded != nil && len(r.J6Superseded.UnexecutedClaims)+len(r.J6Superseded.UnfinishedInvocations) != 0 {
		t.Fatalf("J6 mode listed a rejected case as accepted: %+v", r.J6Superseded)
	}
}

const (
	j6Unexecuted = "claimed attempt missing invocation witness: wf/root/0/1"
	j6Unfinished = "unfinished invocation in prerequisites: old-invocation"
)

// R560: the exemption needs harness evidence, and the delivery ledgers must
// agree with the invocation ledger.
func TestJ6ExemptionCrossChecksDeliveryExecutions(t *testing.T) {
	hash := strings.Repeat("a", 64)
	run := func(stage string) J6Execution {
		return J6Execution{WorkflowID: "wf", NodeID: "root", Iteration: 0, AttemptNumber: 1, Stage: stage, ClaimTokenSHA256: hash, Worker: "pod"}
	}
	for _, stage := range []string{"execute_start", "execute_end"} {
		trace, w := j6SupersededFixture(false)
		e := j6Evidence(false)
		e.Executions = append(e.Executions, run(stage))
		rejected(t, j6ReconcileWith(trace, w, true, e), j6Unexecuted)
	}
	trace, w := j6SupersededFixture(true)
	e := j6Evidence(true)
	e.Executions = append(e.Executions, run("execute_end"))
	rejected(t, j6ReconcileWith(trace, w, true, e), j6Unfinished)
	e = j6Evidence(true)
	e.Executions = e.Executions[:2]
	rejected(t, j6ReconcileWith(trace, w, true, e), j6Unfinished)
	for name, change := range map[string]func(*J6Evidence) *J6Evidence{
		"missing":    func(*J6Evidence) *J6Evidence { return nil },
		"schema":     func(e *J6Evidence) *J6Evidence { e.Schema = "other"; return e },
		"executions": func(e *J6Evidence) *J6Evidence { e.Executions = nil; return e },
		"stage":      func(e *J6Evidence) *J6Evidence { e.Executions[0].Stage = "execute"; return e },
		"hash":       func(e *J6Evidence) *J6Evidence { e.Executions[0].ClaimTokenSHA256 = "short"; return e },
	} {
		trace, w := j6SupersededFixture(false)
		r := j6ReconcileWith(trace, w, true, change(j6Evidence(false)))
		rejected(t, r, j6Unexecuted)
		if !strings.Contains(strings.Join(r.Violations, "\n"), "invalid or missing J6 checker evidence") {
			t.Fatalf("%s: malformed J6 evidence was not reported: %v", name, r.Violations)
		}
	}
}

// R561: one invocation start per attempt; a start that does not match the claim
// is never accepted.
func TestJ6ExemptionNeedsOneMatchingStart(t *testing.T) {
	trace, w := j6SupersededFixture(true)
	rewriteWitness(&w, func(e []WitnessEvent) []WitnessEvent {
		second := e[1]
		second.InvocationID = "second-invocation"
		return []WitnessEvent{e[0], e[1], second, e[2], e[3]}
	})
	r := j6Reconcile(trace, w, true)
	rejected(t, r, "duplicate invocation start for attempt: wf/root/0/1")
	rejected(t, r, j6Unfinished)
	trace, w = j6SupersededFixture(true)
	rewriteWitness(&w, func(e []WitnessEvent) []WitnessEvent { e[1].ClaimToken = "forged"; return e })
	r = j6Reconcile(trace, w, true)
	rejected(t, r, "invocation does not match engine claim: old-invocation")
	rejected(t, r, j6Unfinished)
}

// R562: the exempt attempt and its successor must agree with their hashed raw rows.
func TestJ6ExemptionAgreesWithRawAttemptRows(t *testing.T) {
	setRaw := func(trace *Trace, index int, from, to string) {
		table := trace.Snapshot["engine.activity_attempts"]
		rows := append([]json.RawMessage{}, table.Rows...)
		rows[index] = json.RawMessage(strings.Replace(string(rows[index]), from, to, 1))
		table.Rows = rows
		trace.Snapshot["engine.activity_attempts"] = table
	}
	for _, unfinished := range []bool{false, true} {
		message := j6Unexecuted
		if unfinished {
			message = j6Unfinished
		}
		for name, change := range map[string]func(*Trace){
			"raw-result":    func(t *Trace) { setRaw(t, 1, `"result":null`, `"result":{"done":true}`) },
			"raw-state":     func(t *Trace) { setRaw(t, 1, `"state":"TIMED_OUT"`, `"state":"SUCCEEDED"`) },
			"raw-current":   func(t *Trace) { setRaw(t, 1, `"is_current":false`, `"is_current":true`) },
			"raw-token":     func(t *Trace) { setRaw(t, 1, `"claim_token":"abandoned"`, `"claim_token":"other"`) },
			"raw-missing":   func(t *Trace) { setRaw(t, 1, `"attempt_number":1`, `"attempt_number":9`) },
			"raw-successor": func(t *Trace) { setRaw(t, 0, `"state":"SUCCEEDED"`, `"state":"TIMED_OUT"`) },
			"raw-duplicate": func(t *Trace) {
				table := t.Snapshot["engine.activity_attempts"]
				table.Rows = append(table.Rows, table.Rows[1])
				t.Snapshot["engine.activity_attempts"] = table
			},
			"raw-stale-evidence": func(t *Trace) {
				t.Snapshot["engine.attempt_result_evidence"] = SnapshotTable{Rows: []json.RawMessage{json.RawMessage(`{"workflow_id":"wf","node_id":"root","iteration":0,"attempt_number":1}`)}}
			},
		} {
			trace, w := j6SupersededFixture(unfinished)
			change(&trace)
			t.Run(name, func(t *testing.T) { rejected(t, j6Reconcile(trace, w, true), message) })
		}
	}
}

// Round 1184: an unfinished invocation needs independent kill evidence for its own pod.
func TestJ6UnfinishedInvocationNeedsKillEvidence(t *testing.T) {
	for name, change := range map[string]func(*J6Evidence){
		"no-kill": func(e *J6Evidence) { e.Kill = nil },
		"other-pod": func(e *J6Evidence) {
			r := e.Kill.Death.Receipts["uid"]
			r.Value.PodUID = "other"
			e.Kill.Death.Receipts = map[string]J6DeathReceipt{"other": r}
		},
		"died-before": func(e *J6Evidence) {
			r := e.Kill.Death.Receipts["uid"]
			r.Value.FinishedAt = j6FixtureStart.Add(-time.Millisecond)
			e.Kill.Death.Receipts["uid"] = r
		},
		"started-after": func(e *J6Evidence) {
			e.Kill.Command.Upper = j6FixtureStart
			e.Kill.Command.Lower = j6FixtureStart.Add(-time.Second)
		},
	} {
		trace, w := j6SupersededFixture(true)
		e := j6Evidence(true)
		change(e)
		t.Run(name, func(t *testing.T) { rejected(t, j6ReconcileWith(trace, w, true, e), j6Unfinished) })
	}
	// A claim that never started needs no kill evidence.
	trace, w := j6SupersededFixture(false)
	e := j6Evidence(false)
	if r := j6ReconcileWith(trace, w, true, e); len(r.Violations) != 0 || len(r.J6Superseded.UnexecutedClaims) != 1 {
		t.Fatalf("an unexecuted claim must not need kill evidence: %v %+v", r.Violations, r.J6Superseded)
	}
}

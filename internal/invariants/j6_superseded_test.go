package invariants

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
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
	return trace, w
}

func j6Reconcile(trace Trace, w WitnessExport, on bool) CampaignReport {
	r := CampaignReport{}
	reconcileWitnessWith(trace, w, &r, CampaignOptions{J6SupersededClaims: on})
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
		r := j6Reconcile(trace, w, true)
		if !strings.Contains(strings.Join(r.Violations, "\n"), "unfinished invocation in prerequisites: old-invocation") {
			t.Fatalf("J6 mode accepted an unfinished invocation without a successful later attempt: %v", r.Violations)
		}
	}
	// A missing start of the later attempt is not a superseded case.
	trace, w := j6SupersededFixture(false)
	trace.Attempts = append(trace.Attempts, AttemptRecord{WorkflowID: "wf", NodeID: "root", Iteration: 0, AttemptNumber: 3, State: "SUCCEEDED", ClaimToken: "late", WorkerID: "worker"})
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

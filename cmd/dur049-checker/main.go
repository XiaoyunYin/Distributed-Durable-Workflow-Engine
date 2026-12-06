// dur049-checker exports and independently checks durable workflow evidence
// for the AWS recovery campaign. Live mode reads PostgreSQL; snapshot mode
// checks the exported Trace after the database has been destroyed.
package main

import (
	"context"
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"flag"
	"fmt"
	"os"
	"runtime"
	"strings"
	"time"

	"durable-agent-execution-engine/internal/invariants"
	"durable-agent-execution-engine/internal/state"
)

type report struct {
	InvariantsCovered    []string                   `json:"invariants_covered"`
	InvariantsNotCovered []string                   `json:"invariants_not_covered"`
	InvariantOutcomes    map[string]string          `json:"invariant_outcomes"`
	NonTerminal          []string                   `json:"non_terminal"`
	Campaign             *invariants.CampaignReport `json:"campaign,omitempty"`
	Status               string                     `json:"status"`
	WorkflowIDs          []string                   `json:"workflow_ids,omitempty"`
	Trace                *invariants.Trace          `json:"trace,omitempty"`
	Valid                bool                       `json:"valid"`
	Violations           []string                   `json:"violations,omitempty"`
	Fence                *fenceReport               `json:"fence,omitempty"`
}

type fenceReport struct {
	PreFaultRevision    int64 `json:"pre_fault_revision"`
	RecoveryRevision    int64 `json:"recovery_revision"`
	RecoveryEpoch       int64 `json:"recovery_epoch"`
	SupersededCount     int   `json:"superseded_epoch_transitions_after_recovery_boundary"`
	StaleAttemptNumber  int64 `json:"stale_attempt_number"`
	StaleAttemptFound   bool  `json:"stale_attempt_found"`
	StaleAttemptCurrent bool  `json:"stale_attempt_current"`
	StaleResultRecorded bool  `json:"stale_result_recorded"`
}

func main() {
	if hasK6Selector(os.Args[1:]) {
		os.Exit(k6Mode(os.Args[1:], os.Stdout, os.Stderr))
	}
	lifecyclePath := flag.String("lifecycle", "", "K4 offline lifecycle timeline (explicit mode)")
	leaseAuditPath := flag.String("lease-audit", "", "K4 committed lease audit; required with lifecycle")
	workflowIDs := flag.String("workflow-ids", "", "comma-separated workflow IDs to export")
	snapshotPath := flag.String("snapshot", "", "offline Trace JSON snapshot")
	databaseURL := flag.String("database-url", os.Getenv("DATABASE_URL"), "PostgreSQL URL for live export")
	preFaultRevision := flag.Int64("pre-fault-revision", 0, "durable revision captured before fault injection; the lower bound for post-fault fence checks")
	recoveryRevision := flag.Int64("recovery-revision", 0, "TIMEOUT_REPLACEMENT revision that establishes the recovered owner boundary")
	recoveryEpoch := flag.Int64("recovery-epoch", 0, "epoch at the first new-owner acquisition")
	staleAttemptNumber := flag.Int64("stale-attempt-number", 0, "old attempt number that must remain unrecorded and non-current")
	campaignPath := flag.String("arrivals", "", "DUR-053 arrival manifest; requires witness-export")
	witnessPath := flag.String("witness-export", "", "external worker witness export")
	namespace := flag.String("namespace", "", "export every durable submission in this namespace")
	requireTerminal := flag.Bool("require-terminal", false, "fail on non-terminal accepted work")
	clockProbe := flag.Bool("clock-probe", false, "bracket a database clock query with observer UTC")
	j6Superseded := flag.Bool("j6-superseded-claims", false, "J6 Amendment 3: accept and report superseded TIMED_OUT claims without a complete invocation; requires arrivals and j6-evidence")
	j6EvidencePath := flag.String("j6-evidence", "", "J6 Amendment 3 harness evidence (worker execution rows and kill.json); requires j6-superseded-claims")
	flag.Parse()
	// J6 mode is validated before any mode dispatch, so no path ignores it.
	if *j6Superseded || *j6EvidencePath != "" {
		switch {
		case *lifecyclePath != "" || *leaseAuditPath != "" || *clockProbe:
			fatal(fmt.Errorf("j6-superseded-claims excludes lifecycle and clock-probe modes"))
		case *campaignPath == "" || *witnessPath == "":
			fatal(fmt.Errorf("j6-superseded-claims requires arrivals and witness-export"))
		case !*j6Superseded || *j6EvidencePath == "":
			fatal(fmt.Errorf("j6-superseded-claims and j6-evidence are required together"))
		}
	}
	if *lifecyclePath != "" || *leaseAuditPath != "" {
		if *lifecyclePath == "" || *leaseAuditPath == "" || *snapshotPath != "" || *campaignPath != "" || *witnessPath != "" || *clockProbe || *preFaultRevision != 0 || *recoveryRevision != 0 || *recoveryEpoch != 0 || *staleAttemptNumber != 0 || *workflowIDs != "" || *namespace != "" || *requireTerminal {
			fatal(fmt.Errorf("lifecycle requires timeline and lease-audit and excludes legacy modes"))
		}
		if !lifecycleMode(*lifecyclePath, *leaseAuditPath) {
			os.Exit(1)
		}
		return
	}
	if *clockProbe {
		probe, err := databaseClockProbe(*databaseURL)
		if err != nil {
			fatal(err)
		}
		write(probe)
		return
	}
	if (*campaignPath == "") != (*witnessPath == "") {
		fatal(fmt.Errorf("arrivals and witness-export required together"))
	}
	var j6Evidence *invariants.J6Evidence
	if *j6EvidencePath != "" {
		raw, err := os.ReadFile(*j6EvidencePath)
		if err != nil {
			fatal(err)
		}
		j6Evidence = &invariants.J6Evidence{}
		if err := json.Unmarshal(raw, j6Evidence); err != nil {
			fatal(err)
		}
	}
	phase := checkerPhases(os.Getenv("J2_CHECKER_PHASES") == "1")
	emit := func(trace invariants.Trace, ids []string) bool {
		var integrityErr error
		if *campaignPath != "" {
			integrityErr = invariants.SnapshotIntegrity(trace)
			phase.mark("hash")
		}
		baseVerdict := invariants.Check(trace)
		verdict, fence := checkFence(trace, baseVerdict, *preFaultRevision, *recoveryRevision, *recoveryEpoch, *staleAttemptNumber)
		if *requireTerminal && len(verdict.NonTerminal) > 0 {
			verdict.Violations = append(verdict.Violations, "accepted work is non-terminal")
			verdict.Valid = false
		}
		phase.mark("check")
		covered, missing, outcomes := invariants.PureCoverage()
		result := report{Status: status(verdict.Valid), WorkflowIDs: ids, Trace: &trace, Valid: verdict.Valid, Violations: verdict.Violations, Fence: fence, NonTerminal: verdict.NonTerminal, InvariantsCovered: covered, InvariantsNotCovered: missing, InvariantOutcomes: outcomes}
		// Legacy reports do not claim a PURE campaign's reconciliation coverage.
		for key := range outcomes {
			outcomes[key] = "not-covered (legacy trace check only)"
		}
		result.InvariantsCovered = []string{"supplied history/results/submission/attempt/transport structural checks"}
		result.InvariantsNotCovered = append(missing, "campaign-wide submission and external witness reconciliation NOT COVERED without -arrivals")
		if *campaignPath != "" {
			var witness invariants.WitnessExport
			arrivals, err := readCampaignArrivals(*campaignPath)
			if err != nil {
				fatal(err)
			}
			ledger, err := os.ReadFile(*witnessPath)
			if err != nil {
				fatal(err)
			}
			if err := json.Unmarshal(ledger, &witness); err != nil {
				fatal(err)
			}
			campaign := invariants.ReconcileCampaignWith(trace, arrivals, witness, baseVerdict, integrityErr,
				invariants.CampaignOptions{J6SupersededClaims: *j6Superseded, J6Evidence: j6Evidence})
			phase.mark("campaign_check")
			result.Campaign = &campaign
			result.Valid = result.Valid && campaign.Valid
			result.Status = status(result.Valid)
			result.InvariantsCovered = campaign.InvariantsCovered
			result.InvariantsNotCovered = campaign.InvariantsNotCovered
			result.InvariantOutcomes = campaign.InvariantOutcomes
		}
		if err := writeReport(os.Stdout, result); err != nil {
			fatal(err)
		}
		phase.mark("write")
		return result.Valid
	}

	if *snapshotPath != "" {
		trace, err := readSnapshot(*snapshotPath)
		if err != nil {
			fatal(err)
		}
		phase.mark("offline_decode")
		if !emit(trace, nil) {
			os.Exit(1)
		}
		return
	}

	ids := splitIDs(*workflowIDs)
	if (len(ids) == 0 && *namespace == "") || *databaseURL == "" {
		fatal(fmt.Errorf("workflow-ids and database-url are required for live export"))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	store, err := state.NewCheckerFromURL(ctx, *databaseURL)
	if err != nil {
		fatal(err)
	}
	defer store.Close()
	var trace invariants.Trace
	if *namespace != "" {
		trace, err = invariants.LoadNamespace(ctx, store, *namespace)
		ids = nil
		for _, workflow := range trace.Workflows {
			ids = append(ids, workflow.WorkflowID)
		}
	} else {
		trace, err = invariants.Load(ctx, store, ids)
	}
	if err != nil {
		fatal(err)
	}
	phase.mark("load")
	if !emit(trace, ids) {
		os.Exit(1)
	}
}

func checkFence(trace invariants.Trace, verdict invariants.Verdict, preFaultRevision, recoveryRevision, recoveryEpoch, staleAttemptNumber int64) (invariants.Verdict, *fenceReport) {
	if preFaultRevision == 0 && recoveryRevision == 0 && recoveryEpoch == 0 && staleAttemptNumber == 0 {
		return verdict, nil
	}
	fence := &fenceReport{PreFaultRevision: preFaultRevision, RecoveryRevision: recoveryRevision, RecoveryEpoch: recoveryEpoch, StaleAttemptNumber: staleAttemptNumber}
	if preFaultRevision <= 0 || recoveryRevision <= preFaultRevision || recoveryEpoch <= 0 {
		verdict.Violations = append(verdict.Violations, "recovery fence evidence requires positive pre-fault revision, a later recovery revision, and a positive epoch")
	}
	for _, record := range trace.History {
		if record.Revision > recoveryRevision && record.SchedulerEpoch != nil && *record.SchedulerEpoch < recoveryEpoch {
			fence.SupersededCount++
		}
	}
	if fence.SupersededCount != 0 {
		verdict.Violations = append(verdict.Violations, fmt.Sprintf("%d post-recovery history records carry an epoch older than the recovery owner", fence.SupersededCount))
	}
	if staleAttemptNumber > 0 {
		for _, attempt := range trace.Attempts {
			if attempt.AttemptNumber == staleAttemptNumber {
				fence.StaleAttemptFound = true
				fence.StaleAttemptCurrent = attempt.IsCurrent
				fence.StaleResultRecorded = attempt.ResultRecorded
				break
			}
		}
		if !fence.StaleAttemptFound {
			verdict.Violations = append(verdict.Violations, "stale attempt evidence is missing from the durable trace")
		} else {
			if fence.StaleAttemptCurrent {
				verdict.Violations = append(verdict.Violations, "stale attempt remains current after recovery")
			}
			if fence.StaleResultRecorded {
				verdict.Violations = append(verdict.Violations, "stale attempt has a recorded result after the stale-result rejection probe")
			}
		}
	}
	verdict.Valid = len(verdict.Violations) == 0
	return verdict, fence
}

func splitIDs(value string) []string {
	var ids []string
	for _, item := range strings.Split(value, ",") {
		if item = strings.TrimSpace(item); item != "" {
			ids = append(ids, item)
		}
	}
	return ids
}

func status(valid bool) string {
	if valid {
		return "PASS"
	}
	return "FAIL"
}

func readCampaignArrivals(path string) (invariants.Arrivals, error) {
	var arrivals invariants.Arrivals
	file, err := os.Open(path)
	if err != nil {
		return arrivals, err
	}
	// Legacy error reporting pre-validates the complete document. Stream the
	// normal path and replay malformed inputs through the legacy decoder.
	err = jsonv2.UnmarshalRead(file, &arrivals, json.DefaultOptionsV1(), json.ReportErrorsWithLegacySemantics(false))
	file.Close()
	if err == nil {
		return arrivals, nil
	}
	arrivals = invariants.Arrivals{}
	data, err := os.ReadFile(path)
	if err != nil {
		return arrivals, err
	}
	err = json.Unmarshal(data, &arrivals)
	return arrivals, err
}

func write(value any) {
	if err := json.NewEncoder(os.Stdout).Encode(value); err != nil {
		fatal(err)
	}
}

type checkerPhases bool

func (enabled checkerPhases) mark(phase string) {
	if !enabled {
		return
	}
	var memory runtime.MemStats
	runtime.ReadMemStats(&memory)
	fmt.Fprintf(os.Stderr, "J2_PHASE {\"phase\":%q,\"at_ns\":%d,\"heap_alloc\":%d,\"heap_inuse\":%d,\"sys\":%d,\"num_gc\":%d}\n",
		phase, time.Now().UnixNano(), memory.HeapAlloc, memory.HeapInuse, memory.Sys, memory.NumGC)
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, err)
	os.Exit(1)
}

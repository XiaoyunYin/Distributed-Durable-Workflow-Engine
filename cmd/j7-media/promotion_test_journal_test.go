package main

import (
	"os"
	"os/exec"
	"testing"
	"time"

	"durable-agent-execution-engine/internal/restoreledger"
)

func TestR511SchedulerAgentProcess(t *testing.T) {
	if os.Getenv("DURABLE_R511_SCHEDULER_CHILD") != "1" {
		return
	}
	if err := runPromotionScheduler(t.Context(), []string{"j10-scheduler-agent"}, os.Stdin, os.Stdout); err != nil {
		os.Exit(1)
	}
	os.Exit(0)
}

func startTestSchedulerAgent(t *testing.T) *schedulerAgent {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), exe, "-test.run=^TestR511SchedulerAgentProcess$")
	cmd.Env = append(os.Environ(), "DURABLE_R511_SCHEDULER_CHILD=1")
	agent, err := openSchedulerAgent(cmd)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(agent.close)
	return agent
}

// This fixture checks store behavior with independent scoped SQL snapshots.
// The production ledger and its durable replay are exercised separately.
type promotionTestJournal struct {
	start    time.Time
	outcomes map[string]restoreledger.Outcome
}

func newPromotionTestJournal() *promotionTestJournal {
	return &promotionTestJournal{start: time.Now(), outcomes: map[string]restoreledger.Outcome{}}
}

func (j *promotionTestJournal) Header() restoreledger.Header {
	return restoreledger.Header{Source: "primary", Target: "standby", Schema: restoreledger.NonceSchema}
}
func (j *promotionTestJournal) NowNS() (int64, error) {
	return time.Since(j.start).Nanoseconds() + 1, nil
}
func (j *promotionTestJournal) RecordSend(restoreledger.Operation) (int64, error) {
	return j.NowNS()
}
func (j *promotionTestJournal) RecordOutcome(o restoreledger.Outcome) (int64, error) {
	j.outcomes[o.RequestID] = o
	return j.NowNS()
}
func (j *promotionTestJournal) RecordWitness(restoreledger.Witness) error {
	return nil
}
func (j *promotionTestJournal) assertOutcome(t *testing.T, id, disposition, code string, status int) {
	t.Helper()
	if o := j.outcomes[id]; o.Disposition != disposition || o.Code != code || o.HTTPStatus != status {
		t.Fatalf("ledger outcome for %s: %+v", id, o)
	}
}
func discardPromotionEvidence(string, []byte) error { return nil }

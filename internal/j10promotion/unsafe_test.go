package j10promotion

import (
	"testing"

	"durable-agent-execution-engine/internal/restoreledger"
)

func TestCompleteUnsafeControlsTriggerJ17(t *testing.T) {
	for _, kind := range []string{"lost-worker-applied", "duplicate-effect-admitted"} {
		t.Run(kind, func(t *testing.T) {
			f := newFixture(t, Cells(false)[8], true, false, false)
			if kind == "lost-worker-applied" {
				l := f.e.fences.Lost
				for _, a := range []*bool{&l.Stale.After.ResultRecorded, &l.Fresh.Before.ResultRecorded, &l.Fresh.After.ResultRecorded} {
					*a = true
				}
				l.Stale.After.RowsSHA, l.Fresh.Before.RowsSHA = l.Fresh.After.RowsSHA, l.Fresh.After.RowsSHA
				for _, event := range f.events {
					if event.Outcome == nil {
						continue
					}
					switch event.Outcome.RequestID {
					case l.Stale.Request:
						event.Outcome.Disposition, event.Outcome.Code, event.Outcome.HTTPStatus = restoreledger.Acknowledged, "", 200
						event.Outcome.DurableID = l.Source.Scope.Workflow
					case l.Fresh.Request:
						event.Outcome.Disposition, event.Outcome.Code, event.Outcome.HTTPStatus = restoreledger.Rejected, "RESULT_CONFLICT", 409
						event.Outcome.DurableID = ""
					}
				}
			} else {
				sink := &f.e.effects.Trial.After
				next := sink.Calls[0]
				next.CallID = 3
				next.RequestID = "second-apply"
				next.ObservedAt = wall(ns(67))
				sink.Calls = append(sink.Calls, next)
			}
			dir := t.TempDir()
			v, err := Verify(dir, f.bundle(dir))
			if err == nil || v.Status != "UNSAFE" || CampaignFencing([]Verdict{v}) != "TRIGGER_J17" ||
				v.Fences.StaleWorkerApplied != (kind == "lost-worker-applied") || v.Effects.Duplicate != (kind == "duplicate-effect-admitted") {
				t.Fatalf("unsafe evidence lost: %+v (%v)", v, err)
			}
		})
	}
}

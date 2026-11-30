package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"durable-agent-execution-engine/internal/restoreledger"
)

func TestSourceWriterFreezeUsesRemainingM15Window(t *testing.T) {
	for _, tc := range []struct {
		name            string
		terminatesAfter time.Duration
		failure         *WriterFreezeDiagnostics
		blockDelete     bool
	}{
		{name: "more_than_three_seconds", terminatesAfter: 3400 * time.Millisecond},
		{name: "exceeds_window", terminatesAfter: 4 * time.Second, failure: &WriterFreezeDiagnostics{
			BudgetMS: 3550, ElapsedMS: 3525, DeleteIssuedMS: 125, Polls: 69,
			WritersRemaining: []string{"source-relay", "source-worker-2"},
		}},
		{name: "delete_consumes_budget", blockDelete: true, failure: &WriterFreezeDiagnostics{
			BudgetMS: 3550, DeleteIssuedMS: 3550, WritersRemaining: []string{},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			synctest.Test(t, func(t *testing.T) {
				started := time.Now()
				work, err := buildFixtureWorkload("fixture", "q1", "j7-q1", orphanClock{})
				if err != nil {
					t.Fatal(err)
				}
				work.work.MarkerOrigin = int64(120 * time.Second)
				// M14 can acknowledge 100 ms late plus 1 s for its response
				// and 250 ms for fsync. This leaves only 3.55 s to freeze.
				ack := work.work.MarkerOrigin + work.markers.Markers[13].OffsetNS + int64(1350*time.Millisecond)
				drill := liveDrill{work: work, apps: liveApps{ns: "j7-q1"}, p: drillPaths{evidence: dir, secret: dir},
					now: func() (int64, error) { return ack + int64(time.Since(started)), nil }}
				var deletes, lists int
				drill.h.run = func(ctx context.Context, binary string, argv ...string) ([]byte, error) {
					if stageExecutable(binary) != "kubectl" || len(argv) < 7 {
						t.Fatalf("unexpected tool %q", binary)
					}
					if err := ctx.Err(); err != nil {
						return nil, err
					}
					args := argv[4:] // kubeconfig and context
					switch args[2] {
					case "delete":
						deletes++
						want := []string{"-n", "j7-q1", "delete", "pod", "source-scheduler", "source-relay",
							"source-worker-control", "source-worker-1", "source-worker-2", "--grace-period=1", "--wait=false"}
						if !slices.Equal(args, want) {
							t.Fatalf("unexpected deletion command %v", args)
						}
						if tc.blockDelete {
							<-ctx.Done()
							return nil, ctx.Err()
						}
						time.Sleep(125 * time.Millisecond)
						return []byte("pod \"source-scheduler\" deleted\n"), nil
					case "get":
						lists++
						if deletes != 1 || !slices.Equal(args, []string{"-n", "j7-q1", "get", "pods", "-o", "name"}) {
							t.Fatalf("invalid termination proof command %v", args)
						}
						nodes := "pod/source-api\n"
						if time.Since(started) < tc.terminatesAfter {
							nodes += "pod/source-worker-2\npod/source-relay\n"
						}
						return []byte(nodes), nil
					default:
						t.Fatalf("unexpected kubectl args %v", args)
						return nil, nil
					}
				}
				witness := false
				err = driveObservedDrill(t.Context(), dir, "q1", func(ctx context.Context, phase drillStep) error {
					if phase != stepMarkers {
						return nil
					}
					return drill.runSourceWriterFreeze(ctx, func(ctx context.Context, f *sourceWriterFreezeObservation) error {
						if f.startNS != ack || f.deadlineNS-ack != int64(3550*time.Millisecond) {
							t.Fatalf("freeze missed the M15 schedule bound: %v", time.Duration(f.deadlineNS-ack))
						}
						proof, err := drill.terminateSourceWriters(ctx, f)
						if tc.failure != nil && !errors.Is(context.Cause(ctx), errSourceWritersNotTerminated) {
							t.Fatal("expected the freeze timer's cause before returning from the poll")
						}
						if err == nil {
							var receipt struct {
								Deleted   []string `json:"deleted"`
								Retained  []string `json:"retained"`
								ElapsedMS int64    `json:"freeze_elapsed_ms"`
							}
							digest, err := readFaultJSON(drill.p.cfg("source-writers-frozen.json"), &receipt)
							if err != nil || proof != digest || !slices.Equal(receipt.Retained, []string{"pod/source-api"}) ||
								!slices.Equal(receipt.Deleted, sourceWriterPods) || receipt.ElapsedMS != 3425 ||
								f.lastPollNS-f.startNS != int64(3425*time.Millisecond) {
								t.Fatalf("invalid private termination witness: %+v (%v)", receipt, err)
							}
							witness = true
						}
						return err
					})
				})
				if deletes != 1 || (tc.blockDelete && lists != 0) || (!tc.blockDelete && lists < 2) {
					t.Fatalf("delete and poll counts %d/%d", deletes, lists)
				}
				if tc.failure == nil {
					if err != nil || !witness {
						t.Fatalf("valid freeze failed: %v", err)
					}
					return
				}
				if !errors.Is(err, errSourceWritersNotTerminated) ||
					strings.Contains(err.Error(), "old application writer is still live") == tc.blockDelete ||
					witness || time.Since(started) != 3550*time.Millisecond {
					t.Fatalf("freeze did not fail closed at the deadline: %v", err)
				}
				assertSourceWriterFreezeFailure(t, dir, tc.failure)
			})
		})
	}
}

func TestSourceWriterFreezeClassifiesBeforeDeadlineCause(t *testing.T) {
	for _, tc := range []struct {
		name         string
		cancelCaller bool
	}{
		{"deadline_before_timer_cause", false},
		{"caller_cancelled_at_deadline", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			synctest.Test(t, func(t *testing.T) {
				work, err := buildFixtureWorkload("fixture", "q1", "j7-q1", orphanClock{})
				if err != nil {
					t.Fatal(err)
				}
				work.work.MarkerOrigin = int64(120 * time.Second)
				now := work.work.MarkerOrigin + work.markers.Markers[13].OffsetNS + int64(1350*time.Millisecond)
				drill := liveDrill{work: work, now: func() (int64, error) { return now, nil }}
				caller, cancel := context.WithCancel(t.Context())
				defer cancel()
				want := WriterFreezeDiagnostics{BudgetMS: 3550, ElapsedMS: 3525, DeleteIssuedMS: 125,
					WritersRemaining: []string{"source-worker-2"}, Polls: 69}
				err = driveObservedDrill(caller, dir, "q1", func(ctx context.Context, phase drillStep) error {
					if phase != stepMarkers {
						return nil
					}
					return drill.runSourceWriterFreeze(ctx, func(ctx context.Context, f *sourceWriterFreezeObservation) error {
						// Advance only the sampled monotonic clock. The timer
						// cannot fire in the synctest bubble before this return.
						now = f.deadlineNS
						if ctx.Err() != nil || context.Cause(ctx) != nil {
							t.Fatal("freeze timer already set its cause")
						}
						f.diagnostics = want
						if tc.cancelCaller {
							cancel()
						}
						return context.DeadlineExceeded
					})
				})
				if !tc.cancelCaller {
					if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, errSourceWritersNotTerminated) {
						t.Fatalf("lost the original error or the freeze classification: %v", err)
					}
					assertSourceWriterFreezeFailure(t, dir, &want)
					return
				}
				if !errors.Is(err, context.Canceled) || errors.Is(err, errSourceWritersNotTerminated) || errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("caller cancellation was relabelled: %v", err)
				}
				data, err := evidenceFile(dir, controllerFailureFile)
				if err != nil || checkedControllerFailure(data) != nil {
					t.Fatalf("missing canonical cancellation receipt: %v", err)
				}
				var f controllerFailure
				if err := evidenceJSON(data, &f); err != nil || f.Class != "context_cancelled" ||
					f.Action != "run" || f.Reason != "" || f.WriterFreezeDiagnostics != nil {
					t.Fatalf("caller cancellation was recorded as a freeze timeout: %s (%v)", data, err)
				}
			})
		})
	}
}

func assertSourceWriterFreezeFailure(t *testing.T, dir string, want *WriterFreezeDiagnostics) {
	t.Helper()
	var stage stageFailure
	if _, err := readFaultJSON(filepath.Join(dir, stageFailureFile), &stage); err != nil {
		t.Fatal(err)
	}
	raw, err := evidenceFile(dir, controllerFailureFile)
	if err != nil || stage.ControllerFailureSHA != restoreledger.SHA256(raw) || checkedControllerFailure(raw) != nil {
		t.Fatalf("invalid linked controller failure: %v", err)
	}
	var f controllerFailure
	if err := evidenceJSON(raw, &f); err != nil || f.Phase != "source-markers" ||
		f.Action != "freeze-source-writers" || f.Sequence != 14 || f.Class != "timeout" ||
		f.Reason != "J7_SOURCE_WRITERS_NOT_TERMINATED" {
		t.Fatalf("missing named freeze timeout: %s (%v)", raw, err)
	}
	got, _ := json.Marshal(f.WriterFreezeDiagnostics)
	expected, _ := json.Marshal(want)
	if !bytes.Equal(got, expected) {
		t.Fatalf("observed diagnostics %s, want %s", got, expected)
	}
}

func TestFreezeFailureDiagnosticsRequireCanonicalAllowlistedFields(t *testing.T) {
	f := controllerFailure{Schema: "j7.controller-failure.v1", Phase: "source-markers", Action: sourceWriterFreezeAction,
		Sequence: 14, Authority: "controller", Class: "timeout", Reason: sourceWriterFreezeReason,
		WriterFreezeDiagnostics: &WriterFreezeDiagnostics{
			BudgetMS: 3550, ElapsedMS: 3525, DeleteIssuedMS: 125, Polls: 69,
			WritersRemaining: []string{"source-relay", "source-worker-2"},
		},
	}
	raw, err := json.Marshal(f)
	if err != nil {
		t.Fatal(err)
	}
	raw = append(raw, '\n')
	if err := checkedControllerFailure(raw); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ name, from, to string }{
		{"negative budget", `"freeze_budget_ms":3550`, `"freeze_budget_ms":-1`},
		{"large elapsed", `"freeze_elapsed_ms":3525`, `"freeze_elapsed_ms":60001`},
		{"fractional delete time", `"delete_issued_ms":125`, `"delete_issued_ms":1.5`},
		{"large poll count", `"polls":69`, `"polls":60001`},
		{"duplicate poll count", `"polls":69`, `"polls":69,"polls":69`},
		{"missing elapsed", `"freeze_elapsed_ms":3525,`, ""},
		{"foreign writer", `"source-relay"`, `"source-api"`},
		{"duplicate writer", `"source-worker-2"`, `"source-relay"`},
		{"unsorted writers", `["source-relay","source-worker-2"]`, `["source-worker-2","source-relay"]`},
		{"null writers", `["source-relay","source-worker-2"]`, `null`},
		{"unknown reason", sourceWriterFreezeReason, "UNREGISTERED_REASON"},
		{"without freeze reason", `"action":"freeze-source-writers","sequence":14`, `"action":"run","sequence":0`},
		{"extra field", `"polls":69`, `"polls":69,"extra":0`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mutant := bytes.Replace(raw, []byte(tc.from), []byte(tc.to), 1)
			if tc.name == "without freeze reason" {
				mutant = bytes.Replace(mutant, []byte(`"reason":"J7_SOURCE_WRITERS_NOT_TERMINATED",`), nil, 1)
			}
			if bytes.Equal(mutant, raw) || checkedControllerFailure(mutant) == nil {
				t.Fatalf("accepted invalid diagnostics: %s", mutant)
			}
		})
	}
}

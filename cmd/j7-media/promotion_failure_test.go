package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"

	j10 "durable-agent-execution-engine/internal/j10promotion"
	"durable-agent-execution-engine/internal/j7fences"
	"durable-agent-execution-engine/internal/state"
)

type promotionTestBackend struct {
	*promotionHost
	execute func(*promotionCell, context.Context) error
}

type promotionStopStore struct {
	workflowState state.WorkflowState
	nodeState     state.WorkflowState
	scheduleErr   error
	createErr     error
}

func (s promotionStopStore) GetWorkflow(context.Context, string) (state.Workflow, error) {
	return state.Workflow{State: s.workflowState, Revision: 12}, nil
}

func (s promotionStopStore) GetNode(context.Context, string, string, int) (state.NodeInstance, error) {
	return state.NodeInstance{State: s.nodeState}, nil
}

func (s promotionStopStore) ApplyOwnerTransition(context.Context, state.OwnerTransitionInput) error {
	return s.scheduleErr
}

func (s promotionStopStore) CreateAttempt(context.Context, state.AttemptInput) (state.Attempt, error) {
	return state.Attempt{}, s.createErr
}

type unreadablePromotionBody struct{ err error }

func (b unreadablePromotionBody) Read([]byte) (int, error) { return 0, b.err }
func (b unreadablePromotionBody) Close() error             { return nil }

func TestPromotionProbeStopDiagnostics(t *testing.T) {
	const secret = "PRIVATE_R507_BEARER_CLAIM_ENVELOPE"
	const valid = `{"attempt_number":1,"claim_token":"` + secret + `","heartbeat_deadline":"2030-01-01T00:00:00Z"}`
	injected := errors.New(secret)
	for _, tc := range []struct {
		name   string
		step   j10.CellStep
		reason string
		status int
		body   string
		cause  error
	}{
		{"schedule", j10.CellScheduleActivity, "held probe store rejection LEASE_NOT_OWNED (workflow=RUNNABLE, node=RUNNABLE, observed_revision=12, expected_revision=12, current_attempt=false)", 0, "", state.ErrLeaseNotOwned},
		{"create", j10.CellCreateAttempt, "held probe store rejection REVISION_CONFLICT (workflow=WAITING_ACTIVITY, node=WAITING_ACTIVITY, observed_revision=12, expected_revision=12, current_attempt=false)", 0, "", state.ErrRevisionConflict},
		{"claim-conflict", j10.CellClaim, "worker-control claim API_REJECTED HTTP 409 STALE_ATTEMPT", 409, `{"error":{"code":"STALE_ATTEMPT","message":"` + secret + `"}}`, nil},
		{"malformed-claim", j10.CellClaim, "worker-control claim MALFORMED_SUCCESS HTTP 200", 200, `{"k6_dispatch":"` + secret + `"`, nil},
		{"wrong-attempt", j10.CellClaim, "worker-control claim WRONG_ATTEMPT HTTP 200", 200, `{"attempt_number":2,"claim_token":"` + secret + `"}`, nil},
		{"missing-token", j10.CellClaim, "worker-control claim MISSING_TOKEN HTTP 200", 200, `{"attempt_number":1}`, nil},
		{"missing-deadline", j10.CellClaim, "worker-control claim MISSING_DEADLINE HTTP 200", 200, `{"attempt_number":1,"claim_token":"` + secret + `"}`, nil},
		{"unreadable", j10.CellClaim, "worker-control claim UNREADABLE_RESPONSE HTTP 200", 200, "", injected},
		{"transport", j10.CellClaim, "worker-control claim NO_RESPONSE", 0, "", injected},
		{"result-rejected", j10.CellResultSubmission, "worker-control result API_REJECTED HTTP 409 RESULT_CONFLICT", 409, `{"error":{"code":"RESULT_CONFLICT","message":"` + secret + `"}}`, nil},
		{"unknown-code", j10.CellResultSubmission, "worker-control result API_REJECTED HTTP 409", 409, `{"error":{"code":"` + secret + `"}}`, nil},
		{"malformed-result", j10.CellResultSubmission, "worker-control result MALFORMED_SUCCESS HTTP 200", 200, secret, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, _ := newBootstrapTestHost(t, "", nil)
			baseRun := h.run
			h.run = func(ctx context.Context, program string, args ...string) ([]byte, error) {
				if program == "docker" && slices.Equal(args[1:3], []string{"volume", "ls"}) {
					return nil, bootstrapTestExit{injected}
				}
				return baseRun(ctx, program, args...)
			}
			execute := func(d *promotionCell, ctx context.Context) error {
				d.scope = j7fences.Scope{Workflow: "probe", Node: "pure.echo"}
				d.work.work.NonMarkers = []plannedSubmission{{Role: "l1", Input: []byte(`{}`)}}
				store := promotionStopStore{workflowState: state.StateWaitingActivity, nodeState: state.StateWaitingActivity}
				switch tc.step {
				case j10.CellScheduleActivity:
					store.workflowState, store.nodeState, store.scheduleErr = state.StateRunnable, state.StateRunnable, errors.Join(tc.cause, injected)
				case j10.CellCreateAttempt:
					store.createErr = errors.Join(tc.cause, injected)
				}
				d.apps.control = fixtureHTTP{origin: "https://worker.fixture", token: secret, client: &http.Client{
					Transport: fixtureSubmissionTransport(func(r *http.Request) (*http.Response, error) {
						if tc.step == j10.CellScheduleActivity || tc.step == j10.CellCreateAttempt {
							t.Fatal("HTTP request after store rejection")
						}
						if tc.step == j10.CellResultSubmission && strings.HasSuffix(r.URL.Path, "/claim") {
							return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(valid))}, nil
						}
						if tc.status == 0 {
							return nil, tc.cause
						}
						var body io.ReadCloser = io.NopCloser(strings.NewReader(tc.body))
						if tc.cause != nil {
							body = unreadablePromotionBody{tc.cause}
						}
						return &http.Response{StatusCode: tc.status, Body: body}, nil
					}),
				}}
				return d.completeProbeUsing(ctx, store)
			}
			// Cleanup also fails with a secret-bearing error. The stage and
			// reason in all three publications must come from probe execution.
			h.assertCellStop(t, execute, stageCompleteProbe, tc.step, tc.reason, secret, tc.cause, false)
		})
	}
}

func (b promotionTestBackend) Cell(ctx context.Context, c j10.Cell) (j10.CellResult, j10.Verdict, error) {
	return b.runCell(ctx, c, b.execute)
}

func TestCampaignRetainsCellCause(t *testing.T) {
	for i, tc := range []struct {
		name    string
		step    j10.CellStep
		message string
	}{
		{"capacity", j10.CellCapacity, "check runner capacity for the cell"},
		{"workload", j10.CellWorkload, "build the registered cell workload"},
		{"ca", j10.CellCA, "generate the cell certificate authority"},
		{"sampler", j10.CellSampler, "start the resource sampler"},
		{"databases", j10.CellDatabases, "start the primary, sink, standby and broker"},
		{"topology-validate", j10.CellTopologyValidate, "validate the registered primary and standby topology"},
		{"migrations", j10.CellMigrations, "verify the primary has the 23 registered migrations"},
		{"image", j10.CellImage, "inspect the pinned PostgreSQL image ID"},
		{"binding", j10.CellBinding, "verify the owned database container and volume bindings"},
		{"setup-sample", j10.CellSampler, "collect the topology setup resource sample"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, name := range []string{"exit-status", "utf8-bound"} {
				t.Run(name, func(t *testing.T) {
					const secret = "untrusted-cell-env-value-or-token"
					t.Setenv("J10_CELL_TEST_TOKEN", secret)
					injected := bootstrapTestExit{errors.New(os.Getenv("J10_CELL_TEST_TOKEN"))}
					cause := error(injected)
					want := tc.message + ": exit status 22"
					if name == "utf8-bound" {
						// One invalid byte, followed by runes that straddle the byte limit.
						cause = j10.OperationError("x\xff"+strings.Repeat("界", 1024), injected)
						want = "x�" + strings.Repeat("界", 681)
					}
					h, _ := newBootstrapTestHost(t, "", nil)
					execute := func(d *promotionCell, ctx context.Context) error {
						d.stage = "qualify-owned-topology"
						steps := d.topologySteps()
						for n := range steps {
							steps[n].run = func(context.Context) error {
								switch {
								case n == i:
									return cause
								case n > i:
									t.Fatal("topology execution continued after the failed operation")
								}
								return nil
							}
						}
						return d.runTopologySteps(ctx, steps)
					}
					h.assertCellStop(t, execute, "qualify-owned-topology", tc.step, want, secret, injected, true)
				})
			}
		})
	}
}

func TestCampaignRetainsCellSetupAndSamplerCauses(t *testing.T) {
	t.Run("setup", func(t *testing.T) {
		h, _ := newBootstrapTestHost(t, "", nil)
		if err := os.Mkdir(filepath.Join(h.private, "q-sync"), 0700); err != nil {
			t.Fatal(err)
		}
		h.assertCellStop(t, (*promotionCell).run, "setup", j10.CellCreatePaths,
			"create private cell evidence directory: already exists", h.private, os.ErrExist, false)
	})
	t.Run("background sampler", func(t *testing.T) {
		h, _ := newBootstrapTestHost(t, "", nil)
		const secret = "private-sampler-command-output"
		injected := bootstrapTestExit{errors.New(secret)}
		execute := func(d *promotionCell, ctx context.Context) error {
			d.stage, d.subStep = "seed-streaming", j10.CellExecute
			d.stop(&promotionSampleError{j10.OperationError("collect a background resource sample", injected)})
			return ctx.Err()
		}
		h.assertCellStop(t, execute, "seed-streaming", j10.CellSampler,
			"collect a background resource sample: exit status 22", secret, injected, true)
	})
}

func TestPromotionRetainsCgroupFailureDiagnostics(t *testing.T) {
	const output = "private-sampler-command-output"
	const uid = "f624bb0e-a400-4615-a8c4-938039d29b4b"
	id := strings.Repeat("a", 64)
	for _, tc := range []struct {
		name, stage, reason string
		step                j10.CellStep
		resource            sampledResource
		counterErr          error
	}{
		{"foreground cut", "confirm-isolation",
			"sample the owned resource cgroups: J7_CAPACITY: role: worker-1 pod: source-worker-1 operation: pod-recheck outcome: unarmed cause: ENODEV counter: io.stat",
			j10.CellExecute, sampledResource{role: "worker-1", podName: "source-worker-1", podUID: uid}, syscall.ENODEV},
		{"background kubectl", "seed-streaming",
			"sample the owned resource cgroups: J7_CAPACITY: role: worker-1 pod: source-worker-1 operation: pod-recheck outcome: unexpected-exit cause: kubectl-get(exit-status-22) counter: io.stat",
			j10.CellSampler, sampledResource{role: "worker-1", podName: "source-worker-1", podUID: uid}, syscall.ENOENT},
		{"background Docker", "seed-streaming",
			"sample the owned resource cgroups: J7_CAPACITY: docker role: source-kafka operation: docker-recheck outcome: unexpected-exit cause: docker-inspect(exit-status-22)+docker-list(EBUSY) counter: io.stat",
			j10.CellSampler, sampledResource{role: sourceKafkaRole}, syscall.EBUSY},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h, _ := newBootstrapTestHost(t, "", nil)
				root := t.TempDir()
				writeSampleScope(t, root, id, true)
				commandErr := bootstrapTestExit{errors.New(output)}
				execute := func(d *promotionCell, ctx context.Context) error {
					d.stage, d.subStep = tc.stage, j10.CellExecute
					d.resourceProbe.h.run = func(_ context.Context, program string, args ...string) ([]byte, error) {
						if tc.step == j10.CellExecute {
							raw := samplePodJSON(tc.resource.podName, tc.resource.role, id, "terminated")
							return bytes.ReplaceAll(raw, []byte("fixture-uid"), []byte(uid)), nil
						}
						if program == "docker" && args[2] == "ls" {
							return nil, &os.PathError{Op: "list", Path: root, Err: syscall.EBUSY}
						}
						return []byte(output), commandErr
					}
					d.sampler.now = h.now
					d.sampler.collect = func(ctx context.Context) (resourceSample, error) {
						var r resourceSample
						err := d.resourceProbe.sampleCgroupsWithReader(ctx, root, map[string]sampledResource{id: tc.resource}, &r,
							func(path string) ([]byte, error) {
								if filepath.Base(path) == "io.stat" {
									return nil, &os.PathError{Op: "read", Path: path, Err: tc.counterErr}
								}
								return os.ReadFile(path)
							})
						return r, promotionSamplerOperation("sample the owned resource cgroups", err)
					}
					if tc.step == j10.CellExecute {
						return d.DetachPrimary(ctx, j10.Node{})
					}
					collect := d.sampler.collect
					first := true
					d.sampler.collect = func(ctx context.Context) (resourceSample, error) {
						if first {
							first = false
							return resourceSample{FreeKiB: 4 << 20, AvailableKiB: 2 << 20}, nil
						}
						return collect(ctx)
					}
					if err := d.sampler.start(ctx, d.stopForSamplerError); err != nil {
						return err
					}
					<-ctx.Done()
					if !errors.Is(context.Cause(ctx), commandErr) {
						t.Fatalf("underlying command failure missing: %v", context.Cause(ctx))
					}
					return ctx.Err()
				}
				h.assertCellStop(t, execute, tc.stage, tc.step, tc.reason, output, tc.counterErr, true, root, id, uid)
			})
		})
	}
}

func (h *promotionHost) assertCellStop(t *testing.T, execute func(*promotionCell, context.Context) error,
	stage string, step j10.CellStep, want, secret string, injected error, clean bool, additionalSecrets ...string,
) {
	t.Helper()
	err := j10.RunCampaign(t.Context(), h.now, int64(time.Minute), h.id, h.retained, promotionTestBackend{h, execute})
	if err == nil || (injected != nil && !errors.Is(err, injected)) {
		t.Fatalf("original cell error missing from chain: %v", err)
	}
	var stderr bytes.Buffer
	if code := commandExitCode([]string{"hosted-promotion"}, &stderr, err); code != 1 {
		t.Fatalf("cell failure exited %d", code)
	}
	line := fmt.Sprintf("J10 cell q-sync stopped at %s (%s): %s\n", stage, step, want)
	if !strings.HasPrefix(stderr.String(), line) {
		t.Fatalf("J10_CELL_CAUSE_MISSING: unexpected stderr: %q", stderr.String())
	}
	secrets := append([]string{secret}, additionalSecrets...)
	for _, secret := range secrets {
		if strings.Contains(stderr.String(), secret) {
			t.Fatal("secret leaked into stderr")
		}
	}
	var stop stopRecord
	readPromotionFailureJSON(t, filepath.Join(h.retained, "q-sync", "stop.json"), &stop, secrets...)
	if stop.Schema != "j10.cell-stop.v1" || stop.Stage != stage || stop.SubStep != step || stop.Reason != want || stop.Cleanup != clean ||
		len(stop.Reason) > 2048 || !utf8.ValidString(stop.Reason) {
		t.Fatalf("J10_CELL_CAUSE_MISSING: incorrect stop receipt, stage=%q substep=%q reason=%q cleanup=%t",
			stop.Stage, stop.SubStep, stop.Reason, stop.Cleanup)
	}
	var report j10.CampaignReport
	readPromotionFailureJSON(t, filepath.Join(h.retained, "campaign.json"), &report, secrets...)
	cell := report.Cells[0]
	if report.Status != "STOPPED" || report.Stage != stage || cell.Status != "STOPPED" ||
		cell.Stage != stop.Stage || cell.SubStep != stop.SubStep || cell.Reason != stop.Reason ||
		cell.Cleanup != clean || report.Cells[1].Status != "UNPERFORMED" {
		t.Fatalf("J10_CELL_CAUSE_MISSING: incorrect campaign cell: %+v", cell)
	}
}

func readPromotionFailureJSON[T any](t *testing.T, path string, result *T, secrets ...string) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, secret := range secrets {
		if bytes.Contains(raw, []byte(secret)) {
			t.Fatalf("secret leaked into %s", filepath.Base(path))
		}
	}
	if _, err := readFaultJSON(path, result); err != nil {
		t.Fatal(err)
	}
}

func TestPromotionCleanupRetainsCauses(t *testing.T) {
	for _, name := range []string{"command-failed", "unexpected-name", "utf8-bound"} {
		t.Run(name, func(t *testing.T) {
			h, _ := newBootstrapTestHost(t, "", nil)
			const secret = "private-cleanup-env-value-or-foreign-volume"
			baseRun := h.run
			inventoryMessage := "Docker volume inventory command failed: exit status 22"
			if name == "unexpected-name" {
				inventoryMessage = "unexpected ID returned by Docker volume listing"
			}
			if name == "utf8-bound" {
				inventoryMessage = "x�" + strings.Repeat("界", 681)
			}
			h.run = func(ctx context.Context, program string, args ...string) ([]byte, error) {
				switch {
				case program == "docker" && slices.Equal(args[1:3], []string{"volume", "ls"}):
					if name == "unexpected-name" {
						return []byte(secret), nil
					}
					if name == "utf8-bound" {
						return nil, j10.OperationError("x\xff"+strings.Repeat("界", 1024), errors.New(secret))
					}
					return nil, bootstrapTestExit{errors.New(secret)}
				case program == "docker" && slices.Equal(args[1:3], []string{"volume", "rm"}):
					t.Fatal("cleanup removed a volume from an unverified inventory")
				case filepath.Base(program) == "kubectl" && slices.Contains(args, "--ignore-not-found"):
					if slices.Contains(args, "namespace/"+kubeNamespace("q-sync")) {
						if slices.Contains(args, "delete") {
							return nil, bootstrapTestExit{errors.New(secret)}
						}
						return nil, errors.Join(context.DeadlineExceeded, errors.New(secret))
					}
					return nil, nil
				}
				return baseRun(ctx, program, args...)
			}
			injected := errors.New(secret)
			execute := func(d *promotionCell, _ context.Context) error {
				d.stage, d.subStep = "hold-baseline", j10.CellExecute
				d.kube = true
				d.pending = make(chan heldOffer, 1)
				d.pending <- heldOffer{err: injected}
				return injected
			}
			h.assertCellStop(t, execute, "hold-baseline", j10.CellExecute,
				"could not complete hold-baseline", secret, injected, false)
			for _, cell := range []string{"", "q-sync"} {
				var receipt hostTeardown
				readPromotionFailureJSON(t, filepath.Join(h.retained, cell, "cleanup.json"), &receipt, secret)
				if receipt.Verified || !slices.Contains(receipt.Residuals, "volume-inventory-unavailable") ||
					!slices.Contains(receipt.Causes, cleanupFailure{"volume-inventory-before-removal", inventoryMessage}) ||
					!slices.Contains(receipt.Causes, cleanupFailure{"volume-inventory-unavailable", inventoryMessage}) {
					t.Fatalf("missing volume inventory cause for %q: %+v", cell, receipt)
				}
				for _, failure := range receipt.Causes {
					if failure.Cause == "" || len(failure.Cause) > 2048 || !utf8.ValidString(failure.Cause) {
						t.Fatalf("invalid cleanup cause: %+v", failure)
					}
				}
				if cell != "" && (!slices.Contains(receipt.Residuals, "kubernetes-namespace-or-rbac") ||
					!slices.Contains(receipt.Causes, cleanupFailure{"namespace", "delete the owned Kubernetes namespace: exit status 22"}) ||
					!slices.Contains(receipt.Causes, cleanupFailure{"namespace", "verify the owned Kubernetes namespace is absent: deadline exceeded"}) ||
					!slices.Contains(receipt.Causes, cleanupFailure{"held-request", "finish the outstanding cut marker"})) {
					t.Fatalf("missing cell teardown causes: %+v", receipt)
				}
			}
		})
	}
}

func TestPromotionUsesRegisteredDependencyNames(t *testing.T) {
	h, _ := newBootstrapTestHost(t, "", nil)
	h.cluster, h.runID = "j10-46760960587-1", "46760960587"
	const cell = "q-sync"
	deps := h.dependencies(cell)
	broker := deps[3]
	if broker.Endpoint != "j10-46760960587-1-q-sync-source-kafka" {
		t.Fatalf("unexpected q2 broker name: %q", broker.Endpoint)
	}
	args, err := h.sourceKafkaCommand(cell, broker, "fixture-cluster")
	if err != nil || !slices.Contains(args, "--network-alias="+broker.Endpoint) ||
		!slices.Contains(args, "--mount=type=volume,src="+broker.Volume+",dst="+kafkaData) {
		t.Fatalf("registered q2 Kafka placement rejected: %v", err)
	}
	wrongPort := broker
	wrongPort.HostPort++
	for _, wrong := range []controllerDependency{
		h.dependencies("q-async")[3],
		wrongPort,
	} {
		if _, err := h.sourceKafkaCommand(cell, wrong, "fixture-cluster"); err == nil {
			t.Fatal("unregistered J10 broker placement was accepted")
		}
	}
	j7 := h.fixtureHost
	j7.cluster, j7.promotion = "j7-46760960587-1", false
	if _, err := j7.sourceKafkaCommand("q1", j7.dependencies("q1")[3], "fixture-cluster"); err != nil {
		t.Fatalf("registered J7 broker placement rejected: %v", err)
	}
	if _, err := j7.sourceKafkaCommand("q1", broker, "fixture-cluster"); err == nil {
		t.Fatal("J7 accepted a J10 broker placement")
	}

	for _, drill := range []string{cell, ""} {
		t.Run("cleanup-"+drill, func(t *testing.T) {
			volumes := []string{deps[0].Volume, deps[1].Volume, deps[2].Volume, broker.Volume}
			if drill == "" {
				volumes = append(volumes, h.dependencies("a1")[0].Volume)
			}
			var removed []string
			baseRun := h.run
			t.Cleanup(func() { h.run = baseRun })
			h.run = func(ctx context.Context, program string, args ...string) ([]byte, error) {
				switch {
				case program == "docker" && slices.Equal(args[1:3], []string{"volume", "ls"}):
					for _, filter := range []string{"label=j7.restore.run=" + h.runID, "label=j7.restore.attempt=1",
						"label=j7.restore.campaign=" + h.campaign} {
						if !slices.Contains(args, filter) {
							t.Fatalf("cleanup lost ownership filter %q", filter)
						}
					}
					if slices.Contains(args, "label=j7.restore.drill="+cell) != (drill != "") {
						t.Fatal("wrong cleanup cell ownership scope")
					}
					return []byte(strings.Join(volumes, "\n")), nil
				case program == "docker" && slices.Equal(args[1:3], []string{"volume", "rm"}):
					id := args[len(args)-1]
					i := slices.Index(volumes, id)
					if i < 0 {
						t.Fatalf("cleanup removed an unexpected volume %q", id)
					}
					removed = append(removed, id)
					volumes = slices.Delete(volumes, i, i+1)
					return nil, nil
				}
				return baseRun(ctx, program, args...)
			}
			want := slices.Clone(volumes)
			w, err := h.observeTeardown(t.Context(), drill)
			if err != nil || !w.Verified || len(w.Residuals) != 0 || len(w.Causes) != 0 || !slices.Equal(removed, want) {
				t.Fatalf("registered J10 storage was not cleaned: receipt=%+v removed=%v error=%v", w, removed, err)
			}
		})
	}
}

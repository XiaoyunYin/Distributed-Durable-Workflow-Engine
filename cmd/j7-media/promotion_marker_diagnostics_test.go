package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	j10 "durable-agent-execution-engine/internal/j10promotion"
	"durable-agent-execution-engine/internal/j7markers"
	"durable-agent-execution-engine/internal/restoreledger"
	"durable-agent-execution-engine/internal/state"
	"durable-agent-execution-engine/internal/transport"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func promotionMarkerTestApps(t *testing.T, promotion bool) liveApps {
	t.Helper()
	plan, err := readControllerPlan(controllerTestRoot(t))
	if err != nil {
		t.Fatal(err)
	}
	ns := kubeNamespace("q-sync")
	markerNS := ns
	if promotion {
		plan.Target.Environment = map[string]string{j10.RelaySwitch: "1"}
		markerNS += "-markers"
	}
	return liveApps{h: fixtureHost{plan: plan, promotion: promotion, runID: "46891598028"},
		ns: ns, markerNamespace: markerNS, receiptKey: ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))}
}

func TestPromotionQ4MarkerNamespaceRender(t *testing.T) {
	a := promotionMarkerTestApps(t, true)
	for _, phase := range []string{"source", "target"} {
		t.Run(phase, func(t *testing.T) {
			scheduler, control := a.runtimeConsumers(phase, controllerDependency{}, controllerDependency{}, nil, dbLogin{})
			for _, role := range []podFixture{scheduler, control} {
				pod := fixturePod(fixtureImage(a.h), role)[1]
				spec := pod["spec"].(fixtureObject)
				env := spec["containers"].([]fixtureObject)[0]["env"].([]fixtureObject)
				want := fixtureObject{"name": "RUNTIME_NAMESPACE", "value": "j7-q-sync-markers"}
				if !slices.ContainsFunc(env, func(row fixtureObject) bool { return row["name"] == want["name"] && row["value"] == want["value"] }) {
					t.Fatalf("J10_MARKER_NAMESPACE: %s uses the wrong workflow namespace", role.role)
				}
				if pod["metadata"].(fixtureObject)["namespace"] != "j7-q-sync" {
					t.Fatal("J10_POD_IDENTITY: pod was moved to the workflow namespace")
				}
			}
			if control.account != fixtureReviewSA || control.env["RUNTIME_TOKEN_NAMESPACE"] != "j7-q-sync" ||
				control.env["RUNTIME_TOKEN_SERVICE_ACCOUNT"] != fixtureWorkerSA {
				t.Fatal("J10_POD_IDENTITY: worker-control token review must remain in the pod namespace")
			}
		})
	}
}

func TestJ7MarkerNamespaceRenderBytes(t *testing.T) {
	a := promotionMarkerTestApps(t, false)
	// A distinct markerNamespace must still have no effect on non-promotion pods.
	a.markerNamespace += "-unused"
	for _, phase := range []string{"source", "target"} {
		dep, broker, login := controllerDependency{Endpoint: "db"}, controllerDependency{Endpoint: "kafka"}, dbLogin{}
		scheduler, control := a.runtimeConsumers(phase, dep, broker, nil, login)
		oldScheduler := a.runtimeSpec("scheduler", "scheduler,ingestor", phase, dep, broker, nil, login)
		oldControl := a.runtimeSpec("worker-control", "worker-control", phase, dep, broker, nil, login)
		configureFixtureAuth(&oldControl, fixtureWorkerSA, workerAudience)
		for i, want := range []podFixture{oldScheduler, oldControl} {
			got := []podFixture{scheduler, control}[i]
			actual, _ := json.Marshal(fixturePod(fixtureImage(a.h), got))
			expected, _ := json.Marshal(fixturePod(fixtureImage(a.h), want))
			if !bytes.Equal(actual, expected) {
				t.Fatalf("J7_MARKER_RENDER: %s rendering changed", want.name)
			}
		}
	}
	config, err := json.Marshal(workerFixtureConfig{ControlOrigin: "https://source-worker-control:8080", Broker: "broker:19092", CA: "ca", Held: []string{"e1"}})
	if err != nil || string(config) != `{"ControlOrigin":"https://source-worker-control:8080","Broker":"broker:19092","CA":"ca","Held":["e1"]}` {
		t.Fatal("J7_MARKER_RENDER: worker configuration bytes changed")
	}
}

func TestPromotionCapturesRunningMarkerNamespaces(t *testing.T) {
	d := promotionCell{h: &promotionHost{now: func() (int64, error) { return 123, nil }}, apps: promotionMarkerTestApps(t, true)}
	d.work.markers.Fixture.Namespace = "j7-q-sync-markers"
	d.h.run = func(_ context.Context, _ string, args ...string) ([]byte, error) {
		if !strings.HasSuffix(args[len(args)-1], `.env[?(@.name=="RUNTIME_NAMESPACE")].value}`) {
			t.Fatalf("did not ask for the running container's namespace: %v", args)
		}
		ns := "j7-q-sync-markers"
		if slices.Contains(args, "source-worker-control") {
			ns = "j7-q-sync" // The witness must report observed drift even when the render was correct.
		}
		return []byte("25752074-9d87-4b87-a4dc-4b4d42910489 j7-q-sync " + ns), nil
	}
	for _, phase := range []string{"source", "target"} {
		d.captureMarkerNamespaces(t.Context(), phase)
	}
	got := d.markers.Namespaces
	if len(got) != 2 || got[0].Phase != "source" || got[1].Phase != "target" || got[0].Plan != "j7-q-sync-markers" ||
		len(got[0].Pods) != 2 || len(got[1].Pods) != 2 || got[0].Pods[1].Workflow != "j7-q-sync" ||
		got[1].Pods[1].Workflow != "j7-q-sync-markers" || got[1].Pods[1].Name != "target-worker-control" ||
		got[0].Pods[0].UID == "" || got[0].Pods[0].Pod != "j7-q-sync" || got[0].ObservedNS != 123 {
		t.Fatalf("J10_RUNNING_NAMESPACES: unexpected witnesses %+v", got)
	}
}

func TestPromotionPollRetainsExpiryAndLastObservation(t *testing.T) {
	h, _ := newBootstrapTestHost(t, "", nil)
	observed := []markerState{{ID: "m01", State: "WAITING_ACTIVITY", Revision: 2}, {ID: "m02", State: "absent"}}
	const secret = "private-driver-detail"
	plan := q4DiagnosticTestPlan(t)
	baseRun := h.run
	h.run = func(ctx context.Context, program string, args ...string) ([]byte, error) {
		if filepath.Base(program) == "kubectl" && slices.Contains(args, "logs") {
			return nil, errors.New(secret)
		}
		return baseRun(ctx, program, args...)
	}
	execute := func(d *promotionCell, ctx context.Context) error {
		d.stage = "acknowledged-markers"
		d.apps.ns, d.work.markers = "j7-q-sync", plan
		return d.pollSourceTerminal(ctx, 20*time.Millisecond, func(context.Context) ([]markerState, error) {
			return observed, nil
		})
	}
	h.assertCellStop(t, execute, "acknowledged-markers", j10.CellSourceTerminal,
		"could not complete acknowledged-markers: deadline exceeded", secret, context.DeadlineExceeded, true)
	path := filepath.Join(h.retained, "q-sync", "marker-diagnostics.json")
	raw, err := os.ReadFile(path)
	var got markerDiagnostics
	if err != nil || json.Unmarshal(raw, &got) != nil {
		t.Fatalf("J10_MARKER_RETENTION: cannot load marker diagnostics: %v", err)
	}
	var report j10.CampaignReport
	readPromotionFailureJSON(t, filepath.Join(h.retained, "campaign.json"), &report, secret)
	if report.Cells[0].MarkerDiagnosticsSHA != restoreledger.SHA256(raw) || got.BootID != h.boot {
		t.Fatal("J10_MARKER_RETENTION: receipt lost its digest or boot identity")
	}
	step := got.SourceTerminal
	if !step.Entered || step.StartedNS <= 0 || step.DeadlineNS <= step.StartedNS || step.EndedNS < step.StartedNS ||
		step.ExitReason != "deadline-exceeded" || step.Error == nil || step.Error.Child != "deadline-exceeded" || step.Error.Parent != "active" {
		t.Fatalf("J10_POLL_EXPIRY: unexpected timing or cause: %+v", step)
	}
	last := got.LastSource
	if len(got.SourcePolls) == 0 || last == nil || last.Succeeded == nil || *last.Succeeded != 0 || last.StartedNS <= 0 ||
		last.EndedNS < last.StartedNS || !slices.Equal(last.Markers, observed) || got.LastSourceError != nil {
		t.Fatalf("J10_LAST_SOURCE_POLL: unexpected observations: %+v", got)
	}
	if got.HealthyWAL.Entered || got.Replay.Entered {
		t.Fatal("J10_POLL_EXPIRY: a later step ran after source polling expired")
	}
	delivery := got.Delivery
	if delivery == nil || len(delivery.Markers) != 8 || len(delivery.WorkerErrors) != 2 ||
		delivery.Markers[0].ID != plan.Markers[0].WorkflowID || delivery.Markers[0].DBError == nil ||
		bytes.Contains(raw, []byte(secret)) {
		t.Fatal("J10_STOP_DELIVERY: partial delivery diagnostics or their redaction were lost on a failed read")
	}
}

func TestPromotionPollSeparatesQueryError(t *testing.T) {
	h, _ := newBootstrapTestHost(t, "", nil)
	d := &promotionCell{h: h}
	const secret = "private-driver-detail"
	var polls int
	cause := &pgconn.PgError{Code: "57014", Message: secret}
	err := d.pollSourceTerminal(t.Context(), time.Second, func(context.Context) ([]markerState, error) {
		polls++
		if polls == 1 {
			return []markerState{{ID: "m01", State: "SUCCEEDED", Revision: 3}}, nil
		}
		return nil, cause
	})
	m := d.markers
	if !errors.Is(err, cause) || len(m.SourcePolls) != 2 || m.SourcePolls[1].Succeeded != nil ||
		m.LastSource == nil || m.LastSource.Succeeded == nil || *m.LastSource.Succeeded != 1 ||
		m.SourceTerminal.ExitReason != "query-error" || m.LastSourceError == nil ||
		m.LastSourceError.Class != "source-query/57014" || m.LastSourceError.Child != "active" || m.LastSourceError.Parent != "active" {
		t.Fatalf("J10_SOURCE_QUERY_CAUSE: observation and query error were conflated: %+v", m)
	}
	raw, _ := json.Marshal(m)
	unknown := markerError(t.Context(), t.Context(), "source-query", &pgconn.PgError{Code: secret, Message: secret})
	if bytes.Contains(raw, []byte(secret)) || unknown.Class != "source-query/postgres" || strings.Contains(unknown.Cause, secret) {
		t.Fatal("J10_MARKER_REDACTION: database detail reached retained evidence")
	}
}

func TestPromotionMarkerStepUsesEffectiveDeadline(t *testing.T) {
	start := time.Now()
	d := promotionCell{h: &promotionHost{now: func() (int64, error) {
		return int64(time.Minute + time.Since(start)), nil
	}}}
	parent, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	ack := &d.markers.Acknowledgment
	if err := d.markerStep(parent, parent, j10.CellMarkerAck, ack, func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	want := int64(time.Minute + time.Second)
	if !ack.Entered || ack.StartedNS < int64(time.Minute) || ack.EndedNS < ack.StartedNS ||
		ack.DeadlineNS < want-int64(10*time.Millisecond) || ack.DeadlineNS > want+int64(10*time.Millisecond) ||
		ack.ExitReason != "complete" || d.subStep != j10.CellMarkerAck {
		t.Fatalf("J10_EFFECTIVE_MARKER_DEADLINE: acknowledgment timing or effective deadline lost: %+v", ack)
	}
	if sourceTerminalLimit != 3*time.Second {
		t.Fatal("J10_SOURCE_TERMINAL_LIMIT: source-terminal guard changed")
	}
	err := d.pollSourceTerminal(parent, sourceTerminalLimit, func(context.Context) ([]markerState, error) {
		cancel()
		return nil, context.Canceled
	})
	poll := d.markers.SourceTerminal
	if !errors.Is(err, context.Canceled) || poll.ExitReason != "query-error" || poll.Error == nil ||
		poll.Error.Child != "canceled" || poll.Error.Parent != "canceled" || d.markers.LastSource != nil ||
		poll.DeadlineNS < ack.DeadlineNS-int64(10*time.Millisecond) || poll.DeadlineNS > ack.DeadlineNS+int64(10*time.Millisecond) {
		t.Fatalf("J10_EFFECTIVE_MARKER_DEADLINE: shortened deadline or both query contexts lost: %+v", poll)
	}
}

type markerTestWAL func(context.Context, string, ...any) pgx.Row

func (f markerTestWAL) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	return f(ctx, sql, args...)
}

type markerTestRow func(...any) error

func (f markerTestRow) Scan(dest ...any) error { return f(dest...) }

func TestPromotionWALKeepsPartialAndLastReplay(t *testing.T) {
	h, _ := newBootstrapTestHost(t, "", nil)
	d := &promotionCell{h: h}
	standby := markerTestWAL(func(context.Context, string, ...any) pgx.Row {
		return markerTestRow(func(dest ...any) error {
			*dest[0].(*uint64), *dest[1].(*uint32) = 1, 1
			*dest[2].(*string), *dest[3].(*string), *dest[4].(*string) = "0/30", "0/20", "0/10"
			return nil
		})
	})
	cause := &pgconn.PgError{Code: "08006", Message: "untrusted-driver-output"}
	primary := markerTestWAL(func(context.Context, string, ...any) pgx.Row {
		return markerTestRow(func(...any) error { return cause })
	})
	err := d.readHealthyWAL(t.Context(), primary, standby)
	w := d.markers.HealthyWAL
	if !errors.Is(err, cause) || !w.Entered || w.Error == nil || w.Error.Class != "primary-query/08006" ||
		w.SampleStartNS <= 0 || w.Receive != "0/30" || w.Flush != "0/20" || w.Replay != "0/10" ||
		d.wal.Healthy != (j10.WALSample{}) || d.markers.Replay.Entered {
		t.Fatalf("J10_PARTIAL_WAL: bad partial WAL observation: %+v", w)
	}

	for _, fail := range []bool{false, true} {
		var queries int
		replay := markerTestWAL(func(_ context.Context, sql string, args ...any) pgx.Row {
			if !strings.Contains(sql, "lsn >= $1::pg_lsn") || len(args) != 1 || args[0] != "0/30" {
				t.Fatal("replay poll changed the flush barrier")
			}
			return markerTestRow(func(dest ...any) error {
				queries++
				if queries == 2 && fail {
					return cause
				}
				lsn := "0/20"
				if queries == 2 {
					lsn = "0/30"
				}
				*dest[0].(*string), *dest[1].(*bool) = lsn, queries == 2
				return nil
			})
		})
		d.markers.Replay = markerReplayDiagnostic{}
		err := d.waitMarkerReplay(t.Context(), replay, "0/30")
		r := d.markers.Replay
		want, exit := "0/30", "complete"
		if fail {
			want, exit = "0/20", "query-error"
		}
		if r.LastReplay != want || r.TargetFlush != "0/30" || !r.Entered || r.DeadlineNS <= r.StartedNS ||
			r.ExitReason != exit || fail != errors.Is(err, cause) || fail != (r.LastError != nil) {
			t.Fatalf("J10_REPLAY_WITNESS: bad replay observation: %+v, %v", r, err)
		}
	}
}

func TestPromotionWorkerWitnessJoinsExactDelivery(t *testing.T) {
	event := state.NewID()
	for _, taskReturned := range []bool{false, true} {
		var requests []string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			requests = append(requests, r.URL.Path)
			switch r.URL.Path {
			case "/v1/worker-deliveries":
				var task *state.RuntimeActivity
				if taskReturned {
					task = &state.RuntimeActivity{WorkflowID: "m01", NodeID: "pure.echo", AttemptNumber: 1,
						ActivityName: "pure.echo", ActivityVersion: "v1", Input: json.RawMessage(`{"value":7}`)}
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"task": task, "disposition": "ACCEPTED", "next_offset": 1, "commit_offset": true})
			case attemptPath("m01", "pure.echo", 0) + "/claim":
				_ = json.NewEncoder(w).Encode(fixtureClaim{Attempt: 1, Token: "private-claim", Deadline: time.Now()})
			case attemptPath("m01", "pure.echo", 0) + "/result":
				_ = json.NewEncoder(w).Encode(state.ResultReceipt{Disposition: state.ResultAccepted,
					WorkflowID: "m01", NodeID: "pure.echo", AttemptNumber: 1, AttemptState: state.AttemptSucceeded})
			default:
				t.Errorf("unexpected path %s", r.URL.Path)
			}
		}))
		var logs bytes.Buffer
		broker := transport.NewMemorySource(nil)
		err := acceptFixtureTask(t.Context(), workerFixtureConfig{}, broker, newFixtureHTTP(srv.URL, "", nil),
			transport.Message{EventID: event}, &logs)
		srv.Close()
		logs.WriteString(fmt.Sprintf("j10-delivery %s ACCEPTED true true\n", state.NewID()))
		rows := []markerDelivery{{TaskEvent: event}, {TaskEvent: state.NewID()}}
		recordWorkerDeliveries(logs.Bytes(), rows)
		got := rows[0]
		wantRequests := 1
		if taskReturned {
			wantRequests = 3
		}
		if err != nil || len(requests) != wantRequests || !slices.Equal(broker.Commits(), []int64{1}) ||
			got.TaskReturned == nil || *got.TaskReturned != taskReturned || got.WorkerCommitted == nil || !*got.WorkerCommitted ||
			got.WorkerReply != "ACCEPTED" || rows[1].TaskReturned != nil || strings.Contains(logs.String(), "private-claim") {
			t.Fatalf("J10_WORKER_DELIVERY_WITNESS: task=%t, requests=%v, witness=%+v, error=%v", taskReturned, requests, got, err)
		}
	}
}

func q4DiagnosticTestPlan(t *testing.T) j7markers.Plan {
	t.Helper()
	plan, err := j7markers.NewPlan(j7markers.Fixture{Campaign: "j10-q4-a1b9439c", Drill: "q-sync",
		Namespace: "j7-q-sync-markers", DefinitionID: "pure-marker", DefinitionSHA256: strings.Repeat("a", 64)})
	if err != nil {
		t.Fatal(err)
	}
	return plan
}

func TestPromotionMarkerPlanIdentities(t *testing.T) {
	plan := q4DiagnosticTestPlan(t)
	d := promotionCell{}
	d.work.markers = plan
	ids := d.markerIDs(baselineMarkerCount)
	if len(ids) != 6 || ids[0] != plan.Markers[0].WorkflowID || ids[5] != plan.Markers[5].WorkflowID {
		t.Fatal("J10_BASELINE_POPULATION: source observation must name M01-M06")
	}
}

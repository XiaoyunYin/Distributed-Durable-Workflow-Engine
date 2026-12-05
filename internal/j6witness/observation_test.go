package j6witness

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"durable-agent-execution-engine/internal/j6"
)

func TestJ6CutBracketsBothVectors(t *testing.T) {
	ctx := context.Background()
	now := time.Now()
	actions := ""
	clock := func(context.Context) (time.Time, error) { actions += "C"; return now, nil }
	snapshot := func(context.Context) (Snapshot, error) {
		actions += "S"
		return Snapshot{ID: "snapshot", Lower: now, Upper: now}, nil
	}
	after := false
	offsets := func(context.Context) ([]Position, error) {
		actions += "K"
		end := int64(1)
		if after {
			end = 2
		}
		after = true
		return []Position{{End: end}}, nil
	}
	read := func(_ context.Context, lane int, start, end int64, emit func(Record)) error {
		actions += "R"
		for offset := start; offset < end; offset++ {
			emit(Record{Lane: lane, Offset: offset})
		}
		return nil
	}
	cut, err := captureCut(ctx, "restart", clock, snapshot, offsets, read, true)
	if err != nil || actions != "CKCSCKCR" || len(cut.Records) != 2 || cut.Before.Lanes[0].End != 1 ||
		cut.After.Lanes[0].End != 2 {
		t.Fatalf("cut lost a bracket or crossing record: %s %+v %v", actions, cut, err)
	}
	offsets = func(context.Context) ([]Position, error) {
		after = !after
		next := int64(0)
		if after {
			next = 1
		}
		return []Position{{Next: next, End: 2}}, nil
	}
	if _, err := captureCut(ctx, "restart", clock, snapshot, offsets, read, true); err == nil {
		t.Fatal("outage cut accepted advancing offsets")
	}
}

func TestJ6ResumeRequiresRetainedPosition(t *testing.T) {
	if _, err := positionAt(0, 0, -1, 5, false); err == nil {
		t.Fatal("unproved missing offset was reset")
	}
	if _, err := positionAt(0, 5, 1, 5, true); err == nil {
		t.Fatal("expired position was accepted")
	}
	if p, err := positionAt(0, 0, -1, 5, true); err != nil || p.Next != 0 || p.HasCommit {
		t.Fatal("fresh topic lacked initial position")
	}
}

func TestJ6NodeTerminationAndSlotOwner(t *testing.T) {
	reply := `{"pod_uid":"uid","container_id":"containerd://abc","finished_at":"2026-12-02T00:00:01Z","exit_code":0}`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.Header.Get("Authorization") != "Bearer node-reader" {
			t.Error("wrong node read")
		}
		if r.URL.Query().Get("pod_uid") != "uid" {
			t.Error("missing node identity")
		}
		_, _ = w.Write([]byte(reply))
	}))
	defer server.Close()
	pods := Pods{NodeClient: server.Client(), NodeEndpoint: server.URL, NodeToken: "node-reader"}
	if _, err := pods.Termination(context.Background(), "uid", "containerd://abc"); err != nil {
		t.Fatal(err)
	}
	if _, err := pods.Termination(context.Background(), "uid", "containerd://other"); err == nil {
		t.Fatal("another container's termination satisfied the cut")
	}
	var pod Pod
	if err := json.Unmarshal([]byte(`{"metadata":{"name":"pod","uid":"uid","annotations":{"j6.durable-agent/slots":"0,1"}},"status":{"containerStatuses":[{"name":"worker","containerID":"id","state":{"running":{}}}]}}`), &pod); err != nil {
		t.Fatal(err)
	}
	if worker, _, err := findWorker([]Pod{pod}, "worker", 0); err != nil || worker != "pod:0" {
		t.Fatal("missing slot owner")
	}
	if _, _, err := findWorker([]Pod{pod, pod}, "worker", 0); err == nil {
		t.Fatal("ambiguous slot ownership was accepted")
	}
}

func TestPostgresJ6WitnessReadOnly(t *testing.T) {
	dsn := os.Getenv("J6_WITNESS_TEST_DSN")
	if dsn == "" {
		t.Skip("J6_WITNESS_TEST_DSN requires a migrated fixture and the dedicated reader role")
	}
	db, err := OpenPostgres(context.Background(), dsn, "j6-witness-test")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Pool.Close()
	if _, err := db.Snapshot(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Pool.Exec(context.Background(), "UPDATE engine.outbox SET relay_attempts = 0 WHERE false"); err == nil {
		t.Fatal("witness credentials could write engine tables")
	}
	notice := j6.Notice{EventID: "00000000-0000-0000-0000-000000000001", Transport: "kafka", EventType: "attempt.dispatch"}
	if _, err := db.Delivery(context.Background(), notice); err == nil || strings.Contains(err.Error(), "SQLSTATE") {
		t.Fatalf("missing delivery must be rejected by a valid query: %v", err)
	}
}

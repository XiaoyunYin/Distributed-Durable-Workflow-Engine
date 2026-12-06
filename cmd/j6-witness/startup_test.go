package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"durable-agent-execution-engine/internal/j6witness"
)

// fakeStartup is a startup with a clock that only the backoff sleeps advance.
type fakeStartup struct {
	*startup
	now    time.Time
	sleeps []time.Duration
	logs   []string
}

func newFakeStartup(parent context.Context) *fakeStartup {
	f := &fakeStartup{now: time.Unix(1_000_000, 0)}
	p := defaultStartupPolicy([]string{"s3cr3t-value"})
	p.Now = func() time.Time { return f.now }
	p.Sleep = func(_ context.Context, d time.Duration) error {
		f.sleeps = append(f.sleeps, d)
		f.now = f.now.Add(d)
		return nil
	}
	p.Logf = func(format string, args ...any) { f.logs = append(f.logs, fmt.Sprintf(format, args...)) }
	f.startup = newStartup(parent, p)
	return f
}

func freshCut(lanes int) j6witness.RestartCut {
	cut := j6witness.RestartCut{Label: "initial"}
	for lane := 0; lane < lanes; lane++ {
		cut.Before.Lanes = append(cut.Before.Lanes, j6witness.Position{Lane: lane})
		cut.After.Lanes = append(cut.After.Lanes, j6witness.Position{Lane: lane})
	}
	return cut
}

func opened(context.Context) (*j6witness.Postgres, error) { return &j6witness.Postgres{}, nil }

func TestJ6WitnessStartupRetriesATransientFailureAndContinues(t *testing.T) {
	f := newFakeStartup(context.Background())
	opens, captures := 0, 0
	db, initial, err := bootstrap(f.startup, bootstrapOps{
		open: func(ctx context.Context) (*j6witness.Postgres, error) {
			opens++
			if opens < 3 {
				return nil, errors.New("connection refused password=s3cr3t-value")
			}
			return &j6witness.Postgres{}, nil
		},
		capture: func(context.Context, *j6witness.Postgres) (j6witness.RestartCut, error) {
			captures++
			if captures < 2 {
				return j6witness.RestartCut{}, errors.New("SASL authentication failed")
			}
			return freshCut(8), nil
		},
	})
	if err != nil || db == nil || len(initial.Before.Lanes) != 8 {
		t.Fatalf("J6 witness startup did not recover from a transient failure: %v", err)
	}
	if opens != 3 || captures != 2 {
		t.Fatalf("J6 witness startup attempts: opens %d captures %d", opens, captures)
	}
	if len(f.sleeps) != 3 || f.sleeps[0] != startupBackoffMin || f.sleeps[1] != 2*startupBackoffMin {
		t.Fatalf("J6 witness startup backoff: %v", f.sleeps)
	}
	text := strings.Join(f.logs, "\n")
	if len(f.logs) != 3 || !strings.Contains(text, "database attempt 2 failed") ||
		!strings.Contains(text, "initial cut attempt 1 failed") || !strings.Contains(text, "SASL authentication failed") {
		t.Fatalf("J6 witness startup did not log every failed attempt:\n%s", text)
	}
	if strings.Contains(text, "s3cr3t-value") {
		t.Fatalf("J6 witness startup logged a credential:\n%s", text)
	}
}

func TestJ6WitnessStartupGivesUpAtTheDeadlineWithTheLastError(t *testing.T) {
	f := newFakeStartup(context.Background())
	attempts := 0
	_, _, err := bootstrap(f.startup, bootstrapOps{
		open: func(context.Context) (*j6witness.Postgres, error) {
			attempts++
			return nil, errors.New("dial tcp: connection refused " + string(rune('0'+attempts%10)) + " token=s3cr3t-value")
		},
		capture: func(context.Context, *j6witness.Postgres) (j6witness.RestartCut, error) {
			t.Fatal("J6 witness captured a cut without a database")
			return j6witness.RestartCut{}, nil
		},
	})
	if err == nil || !strings.Contains(err.Error(), "witness startup database failed after") ||
		!strings.Contains(err.Error(), "connection refused "+string(rune('0'+attempts%10))) {
		t.Fatalf("J6 witness startup did not return the last error at the deadline: %v", err)
	}
	if strings.Contains(err.Error(), "s3cr3t-value") {
		t.Fatalf("J6 witness startup returned a credential: %v", err)
	}
	if attempts < 6 || attempts > 20 {
		t.Fatalf("J6 witness startup attempts are not bounded by the deadline: %d", attempts)
	}
	var total time.Duration
	for _, d := range f.sleeps {
		if d > startupBackoffMax {
			t.Fatalf("J6 witness startup backoff exceeded its cap: %v", f.sleeps)
		}
		total += d
	}
	if total > startupDeadline {
		t.Fatalf("J6 witness startup waited past its deadline: %v", total)
	}
	if f.now.Sub(time.Unix(1_000_000, 0)) > startupDeadline {
		t.Fatalf("J6 witness startup ran past its deadline")
	}
}

func TestJ6WitnessStartupDoesNotRetryAValidationFailure(t *testing.T) {
	cases := map[string]bootstrapOps{
		"unparsable DSN": {
			open: func(context.Context) (*j6witness.Postgres, error) { return nil, j6witness.ErrInvalidDSN },
		},
		"namespace not fresh": {
			open: opened,
			capture: func(context.Context, *j6witness.Postgres) (j6witness.RestartCut, error) {
				cut := freshCut(8)
				cut.After.Lanes[3].End = 4
				return cut, nil
			},
		},
		"committed offset": {
			open: opened,
			capture: func(context.Context, *j6witness.Postgres) (j6witness.RestartCut, error) {
				cut := freshCut(8)
				cut.Before.Lanes[0].HasCommit = true
				return cut, nil
			},
		},
	}
	for name, ops := range cases {
		f := newFakeStartup(context.Background())
		opens, captures := 0, 0
		inner := ops
		ops.open = func(ctx context.Context) (*j6witness.Postgres, error) { opens++; return inner.open(ctx) }
		if inner.capture != nil {
			ops.capture = func(ctx context.Context, db *j6witness.Postgres) (j6witness.RestartCut, error) {
				captures++
				return inner.capture(ctx, db)
			}
		}
		_, _, err := bootstrap(f.startup, ops)
		if err == nil || opens != 1 || captures > 1 || len(f.sleeps) != 0 || len(f.logs) != 0 {
			t.Fatalf("J6 witness startup retried a validation failure (%s): err %v opens %d captures %d sleeps %v",
				name, err, opens, captures, f.sleeps)
		}
		if name == "unparsable DSN" && !errors.Is(err, j6witness.ErrInvalidDSN) {
			t.Fatalf("J6 witness startup lost the DSN error: %v", err)
		}
		if name != "unparsable DSN" && !errors.Is(err, errNotFresh) {
			t.Fatalf("J6 witness startup lost the freshness error (%s): %v", name, err)
		}
	}
}

func TestJ6WitnessStartupStopsWhenTheProcessIsStopped(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	f := newFakeStartup(ctx)
	attempts := 0
	_, _, err := bootstrap(f.startup, bootstrapOps{
		open: func(context.Context) (*j6witness.Postgres, error) {
			attempts++
			cancel()
			return nil, errors.New("connection reset")
		},
	})
	if err == nil || attempts != 1 || !strings.Contains(err.Error(), "interrupted") {
		t.Fatalf("J6 witness startup kept retrying after a stop: %v after %d attempts", err, attempts)
	}
}

func TestJ6WitnessStartupBoundsEachAttempt(t *testing.T) {
	f := newFakeStartup(context.Background())
	var seen time.Duration
	_, _, _ = bootstrap(f.startup, bootstrapOps{
		open: func(ctx context.Context) (*j6witness.Postgres, error) {
			deadline, ok := ctx.Deadline()
			if !ok {
				t.Fatal("J6 witness startup attempt has no timeout")
			}
			seen = time.Until(deadline)
			return &j6witness.Postgres{}, nil
		},
		capture: func(context.Context, *j6witness.Postgres) (j6witness.RestartCut, error) {
			return freshCut(1), nil
		},
	})
	if seen <= 0 || seen > startupAttemptTimeout {
		t.Fatalf("J6 witness startup attempt timeout is %v", seen)
	}
}

func TestJ6WitnessRunTreatsConfigurationErrorsAsFatalWithoutRetrying(t *testing.T) {
	dir := t.TempDir()
	write := func(name, value string) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(value), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	base := config{
		Address: "127.0.0.1:0", Arm: "kafka", Namespace: "j6-test", Journal: filepath.Join(dir, "witness.jsonl"),
		DSNFile: write("dsn", "postgresql://j6_witness:pw@127.0.0.1:1/x"), PermitTokenFile: write("permit", "permit-token"),
		ObserverTokenFile: write("observer", "observer-token"), KafkaAddress: "127.0.0.1:1",
		KafkaUserFile: write("ku", "u"), KafkaPasswordFile: write("kp", "p"), KafkaCAFile: write("ca", "not a certificate"),
		OffsetGroup: "j6-group", KubeURL: "https://127.0.0.1:1", KubeCAFile: write("kca", "not a certificate"),
		KubeTokenFile: write("kt", "kube-token"), PodSelector: "a=b", Container: "c", NodeURL: "https://127.0.0.1:1",
		NodeTokenFile: write("nt", "node-token"), NodeCAFile: write("nca", "not a certificate"),
	}
	started := time.Now()
	check := func(label string, c config, want string) {
		err := run(context.Background(), c)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("J6 witness run accepted %s: %v", label, err)
		}
	}
	incomplete := base
	incomplete.OffsetGroup = "j6-"
	check("an incomplete configuration", incomplete, "incomplete J6 witness configuration")
	missing := base
	missing.DSNFile = filepath.Join(dir, "absent")
	check("an unreadable secret", missing, "missing witness credential input")
	same := base
	same.ObserverTokenFile = base.PermitTokenFile
	check("identical permit and observation credentials", same, "must differ")
	if time.Since(started) > startupAttemptTimeout {
		t.Fatalf("J6 witness run retried a fatal configuration error")
	}
	if _, err := os.Stat(base.Journal); err == nil {
		t.Fatalf("J6 witness run created its journal after a configuration error")
	}
}

func TestJ6WitnessJournalIsCreatedOnlyAfterTheInitialCut(t *testing.T) {
	data, err := os.ReadFile("main.go")
	if err != nil {
		t.Fatal(err)
	}
	source := string(data)
	if strings.Index(source, "bootstrap(") < 0 || strings.Index(source, "os.OpenFile(c.Journal") < strings.Index(source, "bootstrap(") ||
		!strings.Contains(source, "os.O_EXCL") {
		t.Fatalf("J6 witness journal must open with O_EXCL only after the bootstrap cut")
	}
}

func TestJ6WitnessRedactsCredentialsFromStartupErrors(t *testing.T) {
	secrets := startupSecrets("postgresql://j6_witness:hunter2pw@10.0.0.1:5432/db", "tok-abcdef")
	text := redactText("failed postgresql://j6_witness:hunter2pw@10.0.0.1/db Bearer tok-abcdef password=xyz", secrets)
	for _, leak := range []string{"hunter2pw", "tok-abcdef", "xyz"} {
		if strings.Contains(text, leak) {
			t.Fatalf("J6 witness startup text leaked %q: %s", leak, text)
		}
	}
	if _, err := json.Marshal(text); err != nil {
		t.Fatal(err)
	}
}

func TestJ6WitnessRefusalIsJournaledAsItsOwnKind(t *testing.T) {
	path := filepath.Join(t.TempDir(), "witness.jsonl")
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		t.Fatal(err)
	}
	j := &journal{file: file}
	slot := 1
	refused(j, j6witness.Refusal{Sequence: 1, Stage: "identity", Status: 409, Reason: "slot has no observed container", DeliveryID: "d", Slot: &slot})
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var row struct {
		Kind string            `json:"kind"`
		Data j6witness.Refusal `json:"data"`
	}
	if err := json.Unmarshal(raw, &row); err != nil || row.Kind != "refusal" || row.Data.Stage != "identity" || row.Data.Status != 409 || *row.Data.Slot != 1 {
		t.Fatalf("refusal journal row drift: %s %v", raw, err)
	}
	if !strings.Contains(mainSource(t), "Redact:  func(text string) string { return redactText(text, secrets) }") {
		t.Fatal("J6 witness refusals must be redacted with the startup secrets")
	}
}

func mainSource(t *testing.T) string {
	t.Helper()
	raw, err := os.ReadFile("main.go")
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

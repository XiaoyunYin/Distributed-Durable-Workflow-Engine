package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"

	"durable-agent-execution-engine/internal/restoreledger"
)

func TestAwaitReplayRetainsTargetFailure(t *testing.T) {
	wal, complete := completeReplayFixture()
	const fatalText = "FATAL:  could not restore file \"000000010000000000000001\" from archive: command not executable"
	const fatal = "2026-11-29 21:55:08.056 UTC [234] " + fatalText
	for _, tc := range []struct {
		name, status, reason, logs string
		restarts                   int
	}{
		{name: "exited", status: "exited", reason: restoreTargetExited, logs: fatal + "\n"},
		{name: "restarted", status: "running", reason: restoreTargetExited, logs: "LOG: starting archive recovery\n", restarts: 1},
		{name: "fatal", status: "running", reason: restoreTargetReplayFailed, logs: fatal + "\n"},
		{name: "panic", status: "running", reason: restoreTargetReplayFailed, logs: "PANIC: recovery encountered a critical error\n"},
		{name: "readiness_rejected", status: "running", reason: restoreTargetNotReady, logs: complete},
		{name: "success", status: "running", logs: complete},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := restoreReceipt{WAL: wal, TargetID: strings.Repeat("a", 64)}
			started, finished := "2026-11-29T21:55:07.812345678Z", "0001-01-01T00:00:00Z"
			state := replayTargetState{ID: r.TargetID, RestartCount: tc.restarts}
			state.State.Status = tc.status
			state.State.Running, state.State.Pid = true, 234
			if tc.status == "exited" {
				state.State.Running, state.State.Pid = false, 0
				state.State.ExitCode, state.State.OOMKilled = 137, true
				state.State.Error = "Authorization: Bearer " + stageSecret
				finished = "2026-11-29T21:55:08.056030011Z"
			}
			state.State.StartedAt, state.State.FinishedAt = started, finished
			out, err := json.Marshal([]replayTargetState{state})
			if err != nil {
				t.Fatal(err)
			}
			var inspections, logs, probes, tails int
			d := restoreDocker{
				localDocker: localDocker{run: func(_ context.Context, _ string, args ...string) ([]byte, error) {
					switch args[2] {
					case "inspect":
						inspections++
						return out, nil
					case "exec":
						probes++
						if tc.reason == restoreTargetNotReady {
							return nil, errors.New("socket not accepting")
						}
						return nil, nil
					default:
						t.Fatalf("unexpected target observation: %v", args)
						return nil, nil
					}
				}},
				logs: localDocker{run: func(_ context.Context, _ string, args ...string) ([]byte, error) {
					if slices.Equal(args[2:], []string{"logs", "--tail", "40", r.TargetID}) {
						tails++
						return []byte(tc.logs + "j7-archive restored 000000010000000000000001\nunregistered output\n"), nil
					}
					if !slices.Equal(args[2:], []string{"logs", r.TargetID}) {
						t.Fatalf("unexpected target log query: %v", args)
					}
					logs++
					return []byte(tc.logs), nil
				}},
			}
			dir := t.TempDir()
			var tick int64 = 10
			err = driveObservedDrill(t.Context(), dir, "q1", func(ctx context.Context, step drillStep) error {
				if step != stepRestore {
					return nil
				}
				return d.awaitReplay(ctx, 1, "engine", func() (int64, error) { tick++; return tick, nil }, &r)
			})
			if tc.reason == "" {
				if err != nil || probes != 1 || logs != 1 || tails != 0 || inspections != 1 ||
					r.ReplayLogs != complete || r.FirstReplayNS != 11 || r.ReadyObservedNS != 12 {
					t.Fatalf("successful replay changed: witness %+v, error %v", r, err)
				}
				if _, err := evidenceFile(dir, controllerFailureFile); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("successful replay created a failure receipt: %v", err)
				}
				return
			}
			var failure *restoreTargetFailure
			if !errors.As(err, &failure) || failure.reason != tc.reason || tails != 1 || r.ReadyObservedNS != 0 {
				t.Fatalf("wrong replay failure or observations: %v", err)
			}
			raw, err := evidenceFile(dir, controllerFailureFile)
			var stage stageFailure
			var f controllerFailure
			if err != nil || checkedControllerFailure(raw) != nil || evidenceJSON(raw, &f) != nil ||
				f.Reason != tc.reason || f.Class != "restore" || f.Action != "await-replay" ||
				f.RestoreTarget.Status != tc.status || f.RestoreTarget.RestartCount != tc.restarts ||
				f.RestoreTarget.StartedAt != started || f.RestoreTarget.FinishedAt != finished {
				t.Fatalf("diagnostic record differs: %s (%v)", raw, err)
			}
			if _, err := readFaultJSON(filepath.Join(dir, stageFailureFile), &stage); err != nil ||
				stage.ControllerFailureSHA != restoreledger.SHA256(raw) {
				t.Fatalf("stage receipt lost the controller digest: %v", err)
			}
			wantTail := "j7-archive restored 000000010000000000000001"
			if !slices.Contains(f.RestoreTarget.LogTail, wantTail) ||
				!slices.Contains(f.RestoreTarget.LogTail, withheldDiagnostic([]byte("unregistered output"))) {
				t.Fatalf("diagnostic tail not properly filtered: %v", f.RestoreTarget.LogTail)
			}
			if tc.status == "exited" {
				if f.RestoreTarget.ExitCode != 137 || !f.RestoreTarget.OOMKilled ||
					f.RestoreTarget.Error != withheldDiagnostic([]byte(state.State.Error)) ||
					f.RestoreTarget.LogTail[0] != fatalText {
					t.Fatalf("exited target lost state or Postgres error: %+v", *f.RestoreTarget)
				}
				assertPublicRestoreFailure(t, dir, raw)
			}
		})
	}
}

func assertPublicRestoreFailure(t *testing.T, dir string, raw []byte) {
	t.Helper()
	_, seal, err := captureIndex(dir, evidenceIndex{Revision: strings.Repeat("a", 40), Run: 123,
		Attempt: 1, Campaign: "restore-test", Drill: "q1"})
	if err != nil {
		t.Fatal(err)
	}
	b, err := openBundle(dir, seal)
	if err != nil {
		t.Fatal(err)
	}
	projected, err := publicEvidence(b, b.files[controllerFailureFile])
	if err != nil || !bytes.Equal(raw, projected) || bytes.Contains(projected, []byte(stageSecret)) {
		t.Fatalf("restore receipt failed the public credential scan: %v", err)
	}
	var jobLog bytes.Buffer
	if err := printStageFailure(dir, &jobLog); err != nil || !bytes.Contains(jobLog.Bytes(), projected) {
		t.Fatalf("bound restore diagnostic did not reach the job log: %v", err)
	}
}

func TestRestoreDiagnosticTailAllowlistAndBounds(t *testing.T) {
	const message = "WARNING: invalid input found"
	const pgPrefix = "2026-11-29 21:55:08 UTC [234] "
	escaped := "DETAIL: shell output | discarded"
	secret := "HINT: Authorization: Bearer " + stageSecret
	evidence := []string{pgPrefix + message, escaped, secret, "DEBUG: not a public severity",
		"j7-archive integrity error: open /j7/archive/000000010000000000000001: permission denied"}
	tail := publicRestoreLogTail(strings.Join(evidence, "\n"))
	want := []string{message, withheldDiagnostic([]byte(escaped)), withheldDiagnostic([]byte(secret)),
		withheldDiagnostic([]byte(evidence[3])), evidence[4]}
	if !slices.Equal(tail, want) {
		t.Fatalf("unexpected log tail: %v", tail)
	}
	tooLong := "FATAL: " + strings.Repeat("part ", 120)
	if got := publicRestoreLogTail(tooLong); !slices.Equal(got, []string{withheldDiagnostic([]byte(tooLong))}) {
		t.Fatalf("oversized line passed: %v", got)
	}
	if got := publicRestoreLogTail(strings.Repeat(message+"\n", 45)); len(got) != 40 {
		t.Fatalf("line cap: %d", len(got))
	}
	var logs strings.Builder
	for i := range 50 {
		fmt.Fprintf(&logs, "LOG: line %02d %s\n", i, strings.Repeat("text ", 95))
	}
	got := publicRestoreLogTail(logs.String())
	if len(got) >= 40 || len(got) == 0 || len(strings.Join(got, "\n")) > 8192 ||
		!strings.HasPrefix(got[len(got)-1], "LOG: line 49 ") ||
		!publicRestoreTarget(replayTargetState{}, logs.String()).valid() {
		t.Fatalf("byte cap did not retain the newest valid suffix (%d lines)", len(got))
	}
}

func TestRestoreFailureReceiptIsCanonicalAndClosed(t *testing.T) {
	state := publicRestoreTarget(replayTargetState{}, "FATAL: recovery stopped\n")
	f := controllerFailure{Schema: "j7.controller-failure.v1", Phase: "restore", Action: "await-replay",
		Authority: "controller", Class: "restore", Reason: restoreTargetReplayFailed, RestoreTarget: &state}
	raw, err := json.Marshal(f)
	if err != nil {
		t.Fatal(err)
	}
	raw = append(raw, '\n')
	if err := checkedControllerFailure(raw); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ name, from, to string }{
		{"unknown status", `"status":"unknown"`, `"status":"unexpected"`},
		{"extra state key", `"exit_code":0`, `"exit_code":0,"pid":234`},
		{"duplicate field", `"exit_code":0`, `"exit_code":0,"exit_code":0`},
		{"unscanned error", `"error":""`, `"error":"password=fixture"`},
		{"missing state object", `,"restore_target":` + string(mustRestoreJSON(t, state)), ""},
		{"unregistered reason", restoreTargetReplayFailed, "J7_UNKNOWN_REASON"},
		{"disallowed severity", "FATAL: recovery stopped", "DEBUG: recovery stopped"},
		{"oversized tail line", "FATAL: recovery stopped", "FATAL: " + strings.Repeat("text ", 120)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bad := bytes.Replace(raw, []byte(tc.from), []byte(tc.to), 1)
			if bytes.Equal(bad, raw) || checkedControllerFailure(bad) == nil {
				t.Fatal("validator accepted invalid restore diagnostics")
			}
		})
	}
}

func mustRestoreJSON(t *testing.T, value any) []byte {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func TestGrantReplayArchiveReadPreservesSealedBytesAndPrivateParent(t *testing.T) {
	parent := t.TempDir()
	if err := os.Chmod(parent, 0o700); err != nil {
		t.Fatal(err)
	}
	archive := filepath.Join(parent, "archive")
	if err := os.Mkdir(archive, 0o700); err != nil {
		t.Fatal(err)
	}
	name := "00000002.history"
	file := filepath.Join(archive, name)
	if err := os.WriteFile(file, []byte("1\t0/4000000\tend of recovery\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	sealed, err := readArchive(archive, []string{name})
	if err != nil {
		t.Fatal(err)
	}
	if err := grantReplayArchiveRead(archive, sealed); err != nil {
		t.Fatal(err)
	}
	got, err := readArchive(archive, []string{name})
	if err != nil || !slices.Equal(sealed, got) {
		t.Fatalf("permission change altered sealed media: %v %v", got, err)
	}
	if runtime.GOOS != "windows" {
		for path, mode := range map[string]os.FileMode{parent: 0o700, archive: 0o755, file: 0o644} {
			info, err := os.Stat(path)
			if err != nil || info.Mode().Perm() != mode {
				t.Fatalf("wrong restore access mode for %s: %v (%v)", path, info, err)
			}
		}
	}
}

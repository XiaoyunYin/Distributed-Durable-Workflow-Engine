package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"durable-agent-execution-engine/internal/restoreledger"
)

const stageSecret = "private-fixture-value"

func assertPublicStageFailure(t *testing.T, dir, stage string, log []byte) {
	t.Helper()
	idx, seal, err := captureIndex(dir, evidenceIndex{Revision: strings.Repeat("a", 40), Campaign: "stage-test", Drill: "q1", Run: 123, Attempt: 1})
	if err != nil {
		t.Fatal(err)
	}
	if len(idx.Files) != 1 || idx.Files[0].Name != stageFailureFile {
		t.Fatalf("failure receipt inventory %v", idx.Files)
	}
	b, err := openBundle(dir, seal)
	if err != nil {
		t.Fatal(err)
	}
	public := filepath.Join(t.TempDir(), "retained")
	projected, err := publishBundle(b, public)
	if err != nil {
		t.Fatal(err)
	}
	projectedBundle, err := openBundle(public, projected)
	if err != nil {
		t.Fatal(err)
	}
	data, err := projectedBundle.read(stageFailureFile)
	if err != nil {
		t.Fatal(err)
	}
	var r stageFailure
	if err = evidenceJSON(data, &r); err != nil {
		t.Fatal(err)
	}
	if validateStageFailure(r) != nil || r.Stage != stage || r.ExitStatus != 37 ||
		!strings.Contains(r.StdoutTail, "fixture stdout") || !strings.Contains(r.StderrTail, "fixture stderr") {
		t.Fatalf("unexpected diagnostic %s", data)
	}
	if bytes.Contains(data, []byte(stageSecret)) || bytes.Contains(log, []byte(stageSecret)) ||
		bytes.Contains(data, []byte("short-arg")) || bytes.Contains(log, []byte("short-arg")) ||
		!strings.Contains(string(data), tokenPrefix) || !bytes.Contains(log, bytes.TrimSpace(data)) {
		t.Fatalf("unexpected retained or printed diagnostic: %s / %s", data, log)
	}
	var verdict drillVerdict
	if err := evaluateDrill(projectedBundle, "", nil, &verdict); err == nil || err.Error() != "controller stopped in "+stage {
		t.Fatalf("independent verifier ignored the stop: %v", err)
	}
}

func TestEveryControllerStageRetainsRedactedFailure(t *testing.T) {
	for index, phase := range drillSequence {
		t.Run(string(phase), func(t *testing.T) {
			dir := t.TempDir()
			var order []drillStep
			failed := &observedToolFailure{argv: []string{"docker", "--password=" + stageSecret, "short-arg"}, err: stageExit(37)}
			_, _ = io.WriteString(&failed.stdout, "fixture stdout\nAuthorization: Bearer "+stageSecret+"\nshort-arg\n")
			_, _ = io.WriteString(&failed.stderr, "fixture stderr\nPOSTGRES_PASSWORD="+stageSecret+"\n")
			err := driveObservedDrill(t.Context(), dir, "q1", func(ctx context.Context, s drillStep) error {
				if ctx.Value(stageContextKey{}) == nil {
					t.Fatal("stage command was not observed")
				}
				order = append(order, s)
				if s == phase {
					return failed
				}
				return nil
			})
			if !errors.Is(err, stageExit(37)) || len(order) != index+1 {
				t.Fatalf("stage order %v: %v", order, err)
			}
			// Process-level fallback preserves the exact failed inner command.
			if err := retainStageFailure(dir, "drill", []string{"bash"}, time.Second, stageExit(1)); err != nil {
				t.Fatal(err)
			}
			var log bytes.Buffer
			if err := printStageFailure(dir, &log); err != nil {
				t.Fatal(err)
			}
			assertPublicStageFailure(t, dir, string(phase), log.Bytes())
		})
	}
}

func TestStageCommandChild(t *testing.T) {
	if os.Getenv("J7_TEST_STAGE_COMMAND") != "1" {
		return
	}
	fmt.Fprintln(os.Stdout, "fixture stdout")
	fmt.Fprintln(os.Stdout, "Authorization: Bearer "+stageSecret)
	fmt.Fprintln(os.Stderr, "fixture stderr")
	fmt.Fprintln(os.Stderr, "short-arg")
	fmt.Fprintln(os.Stderr, "POSTGRES_PASSWORD="+stageSecret)
	os.Exit(37)
}

func TestStageCommandReportsExitAndPublishesOnlyRedactedTails(t *testing.T) {
	t.Setenv("J7_TEST_STAGE_COMMAND", "1")
	dir := t.TempDir()
	child, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	var normal, log bytes.Buffer
	err = runStageCommand(t.Context(), []string{"--dir", dir, "--stage", "bootstrap", "--", child,
		"-test.run=^TestStageCommandChild$", "--", stageSecret, "short-arg"}, &normal, &log)
	if !errors.Is(err, stageExit(37)) {
		t.Fatal(err)
	}
	if !strings.Contains(normal.String(), "fixture stdout") {
		t.Fatal("command stdout did not reach its private consumer")
	}
	assertPublicStageFailure(t, dir, "bootstrap", log.Bytes())
}

func TestStageTailRejectsTruncationAndCredentialMaterial(t *testing.T) {
	for _, input := range []string{
		strings.Repeat("x", stageTailBytes+1) + "short-secret",
		"-----BEGIN EC PRIVATE KEY-----\nshort-secret\n-----END EC PRIVATE KEY-----",
		"failed at https://user:short-secret@fixture.invalid",
		"value: short-secret\nAuthorization: Bearer short-secret",
	} {
		var tail stageTail
		// The literal argument must be withheld even when the child echoes just its value.
		_, _ = io.WriteString(&tail, input)
		got := publicStageTail(tail, []string{"docker", "short-secret"})
		if !strings.Contains(got, tokenPrefix) || strings.Contains(got, "short-secret") || len(got) > stageTailBytes {
			t.Fatal(got)
		}
	}
}

func TestUnredactedStageRecordIsWithheld(t *testing.T) {
	dir := t.TempDir()
	bad := stageFailure{Schema: "j7.stage-failure.v1", Stage: "drill", Argv: []string{"docker"}, ArgvSHA: restoreledger.SHA256([]byte("argv")),
		ExitStatus: 2, StderrTail: "POSTGRES_PASSWORD=unsafe"}
	data, err := json.Marshal(bad)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(dir, stageFailureFile), data, 0600); err != nil {
		t.Fatal(err)
	}
	_, sha, err := captureIndex(dir, evidenceIndex{Revision: strings.Repeat("a", 40), Campaign: "stage-test", Drill: "q1", Run: 15, Attempt: 1})
	if err != nil {
		t.Fatal(err)
	}
	b, err := openBundle(dir, sha)
	if err != nil {
		t.Fatal(err)
	}
	var copied bool
	idx, err := projectBundle(b, func(string, []byte) error { copied = true; return nil })
	if err != nil || copied || len(idx.Withheld) != 1 || idx.Withheld[0] != stageFailureFile {
		t.Fatal(idx, err)
	}
}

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
	"slices"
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
	wantFiles := 2
	if stage == "bootstrap" {
		wantFiles = 1
	}
	if len(idx.Files) != wantFiles || idx.Files[0].Name != stageFailureFile {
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
	if wantFiles == 2 {
		controller, err := projectedBundle.read(controllerFailureFile)
		if err != nil || r.ControllerFailureSHA != restoreledger.SHA256(controller) ||
			!bytes.Contains(log, bytes.TrimSpace(controller)) {
			t.Fatalf("missing bound controller failure: %v", err)
		}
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

func TestTruncatedStageTailRetainsCompleteSafeLines(t *testing.T) {
	const lastLines = "kept first line\nPOSTGRES_PASSWORD=short-secret\nkept final line\n"
	input := strings.Repeat("x", stageTailBytes+1) + "\n" + lastLines
	for _, split := range []int{0, stageTailBytes - 1, stageTailBytes + 1, len(input) - 3} {
		var tail stageTail
		_, _ = io.WriteString(&tail, input[:split])
		_, _ = io.WriteString(&tail, input[split:])
		want := "kept first line\n" + withheldDiagnostic([]byte("POSTGRES_PASSWORD=short-secret")) + "\nkept final line"
		if got := publicStageTail(tail, nil); got != want {
			t.Fatalf("split at %d: got %q; want %q", split, got, want)
		}
	}
	var tail stageTail
	bound := "complete first line\n" + strings.Repeat(" ", stageTailBytes-len("complete first line\n"))
	_, _ = io.WriteString(&tail, "discarded line\n"+bound)
	if got := publicStageTail(tail, nil); got != "complete first line" {
		t.Fatalf("truncation on a line boundary lost the first complete line: %q", got)
	}
}

func TestStageTailWithholdsEachPEMLine(t *testing.T) {
	input := []string{"first message", "-----END CERTIFICATE-----", "kept message", "-----BEGIN CERTIFICATE-----",
		"YQ==", "-----END CERTIFICATE-----", "more context", "-----BEGIN PRIVATE KEY-----", "last message"}
	var tail stageTail
	_, _ = io.WriteString(&tail, strings.Join(input, "\r\n"))
	for _, i := range []int{1, 3, 4, 5, 7} {
		input[i] = withheldDiagnostic([]byte(input[i]))
	}
	if got := publicStageTail(tail, nil); got != strings.Join(input, "\n") {
		t.Fatalf("PEM or neighboring text was mishandled: %s", got)
	}
}

func TestStageTailKeepsNewestLinesWithinByteCap(t *testing.T) {
	var tail stageTail
	_, _ = io.WriteString(&tail, strings.Repeat("secret\n", 560)+"latest context")
	got := publicStageTail(tail, nil)
	if len(got) > stageTailBytes || !strings.HasSuffix(got, "latest context") || strings.Contains(got, "secret") ||
		!strings.HasPrefix(got, withheldDiagnostic([]byte("secret"))+"\n") {
		t.Fatalf("public tail does not keep the newest whole redacted lines (%d bytes)", len(got))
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

func TestStageTailKeepsOwnedKubectlLifecycleLines(t *testing.T) {
	argv := []string{filepath.Join("private", "bin", "kubectl"), "delete", "pod", "source-worker-control", stageSecret}
	allowed := []string{
		`pod "source-worker-control" deleted`,
		"error: timed out waiting for the condition on pods/source-worker-control",
		`Error from server (NotFound): pods "source-worker-control" not found`,
	}
	withheld := []string{
		`pod "foreign" deleted`,
		"error: timed out waiting for the condition on pods/foreign",
		`Error from server (NotFound): pods "foreign" not found`,
		allowed[0] + " " + stageSecret,
		"pod source-worker-control deleted",
		"Authorization: Bearer " + stageSecret,
	}
	var tail stageTail
	_, _ = io.WriteString(&tail, strings.Join(append(slices.Clone(allowed), withheld...), "\n"))
	public := publicStageTail(tail, argv)
	lines := strings.Split(public, "\n")
	if len(lines) != len(allowed)+len(withheld) || !slices.Equal(lines[:len(allowed)], allowed) {
		t.Fatalf("known kubectl messages were redacted: %s", public)
	}
	for i, line := range withheld {
		if lines[len(allowed)+i] != withheldDiagnostic([]byte(line)) {
			t.Fatalf("undisclosed line was not redacted: %q", lines[len(allowed)+i])
		}
	}
	receipt := stageFailure{Schema: "j7.stage-failure.v1", Stage: "source-markers", Argv: stageArgv(argv),
		ArgvSHA: restoreledger.SHA256([]byte("argv")), ExitStatus: 1, StderrTail: public}
	if err := validateStageFailure(receipt); err != nil {
		t.Fatal(err)
	}
	receipt.StderrTail = withheld[0]
	if validateStageFailure(receipt) == nil {
		t.Fatal("receipt accepted a foreign pod name")
	}
	receipt.Argv[0] = "docker"
	receipt.StderrTail = allowed[1]
	if validateStageFailure(receipt) == nil {
		t.Fatal("receipt extended the exception to another executable")
	}
}

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"durable-agent-execution-engine/internal/restoreledger"
)

const stageFailureFile = "stage-failure.json"
const stageTailBytes = 4096

type stageFailure struct {
	Schema               string   `json:"schema"`
	Stage                string   `json:"stage"`
	Argv                 []string `json:"argv"`
	ArgvSHA              string   `json:"argv_sha256"`
	ExitStatus           int      `json:"exit_status"`
	ElapsedMS            int64    `json:"elapsed_ms"`
	StdoutTail           string   `json:"stdout_tail"`
	StderrTail           string   `json:"stderr_tail"`
	ControllerFailureSHA string   `json:"controller_failure_sha256,omitempty"`
}

// Display only recognized executable basenames.
// Every other argument is fingerprinted, including all positional values,
// inline assignments, config paths, and connection strings.
var stagePrograms = strings.Fields(`
 j7-media bash timeout docker kind kubectl env go curl git jq df awk nproc
 sha256sum cp mv mkdir kill test pg_basebackup pg_verifybackup pg_waldump psql pg_isready
`)

func stageArgv(raw []string) []string {
	output := make([]string, 0, len(raw))
	for i, arg := range raw {
		value := arg
		if i == 0 {
			value = stageExecutable(arg)
		}
		if i == 0 && slices.Contains(stagePrograms, value) {
			output = append(output, value)
		} else {
			output = append(output, tokenPrefix+restoreledger.SHA256([]byte(arg)))
		}
	}
	return output
}

func stageExecutable(arg string) string {
	return strings.TrimSuffix(filepath.Base(arg), ".exe")
}

type stageTail struct {
	data        []byte
	truncated   bool
	partialLine bool
}

func (t *stageTail) Write(data []byte) (int, error) {
	n := len(data)
	if n >= stageTailBytes {
		switch {
		case n > stageTailBytes:
			t.truncated = true
			t.partialLine = data[n-stageTailBytes-1] != '\n'
		case len(t.data) > 0:
			t.truncated = true
			t.partialLine = t.data[len(t.data)-1] != '\n'
		}
		t.data = append(t.data[:0], data[n-stageTailBytes:]...)
		return n, nil
	}
	if overflow := len(t.data) + n - stageTailBytes; overflow > 0 {
		t.truncated = true
		t.partialLine = t.data[overflow-1] != '\n'
		t.data = t.data[:copy(t.data, t.data[overflow:])]
	}
	t.data = append(t.data, data...)
	return n, nil
}

var credentialText = regexp.MustCompile(`(?i)(authorization|passwd|password|secret|private[ _-]*key|token|bearer|credential|api[ _-]*key|client[ _-]*assertion|(^|[[:space:]])value[[:space:]]*:|cert[ _-]*data|key[ _-]*data|://[^[:space:]"]+@|::(add-mask|set-output|warning|error))`)
var opaqueText = regexp.MustCompile(`[A-Za-z0-9_+/=.~%\-]{24,}`)
var fingerprintText = regexp.MustCompile(`^\[withheld j7sha256:[0-9a-f]{64}\]$`)

func diagnosticLineSafe(line string) bool {
	if !utf8.ValidString(line) || !safeEvidenceValue(line) || credentialText.MatchString(line) || opaqueText.MatchString(line) {
		return false
	}
	for _, r := range line {
		if unicode.IsControl(r) && r != '\t' {
			return false
		}
	}
	return true
}

func stageDiagnosticLineSafe(line string, kubectl bool, argv []string) bool {
	if kubectl {
		for _, template := range [...]struct{ prefix, suffix string }{
			{`pod "`, `" deleted`},
			{"error: timed out waiting for the condition on pods/", ""},
			{`Error from server (NotFound): pods "`, `" not found`},
		} {
			if rest, ok := strings.CutPrefix(line, template.prefix); ok {
				if name, ok := strings.CutSuffix(rest, template.suffix); ok {
					// Use the owned writer inventory. Only these exact
					// messages may echo a pod name from kubectl's argv.
					return slices.Contains(sourceWriterPods, name)
				}
			}
		}
	}
	if strings.HasPrefix(line, orphanRebindError+": "+orphanGrantChanged) {
		return orphanGrantDiagnostic(line) && !echoesStageArgument(line, argv)
	}
	return diagnosticLineSafe(line) && !echoesStageArgument(line, argv)
}

func publicStageTail(t stageTail, argv []string) string {
	raw := t.data
	if t.partialLine {
		// Only the leading fragment lacks a line boundary.
		cut := bytes.IndexByte(raw, '\n')
		if cut < 0 {
			return ""
		}
		raw = raw[cut+1:]
	}
	lines := strings.Split(strings.TrimRight(string(raw), "\r\n"), "\n")
	pem := pemLines(lines, t.truncated)
	kubectl := len(argv) > 0 && stageExecutable(argv[0]) == "kubectl"
	for i, line := range lines {
		line = strings.TrimSuffix(line, "\r")
		if pem[i] || !stageDiagnosticLineSafe(line, kubectl, argv) {
			lines[i] = withheldDiagnostic([]byte(line))
		} else {
			lines[i] = line
		}
	}
	start, remaining := len(lines), stageTailBytes+1
	for start > 0 && len(lines[start-1])+1 <= remaining {
		start--
		remaining -= len(lines[start]) + 1
	}
	return strings.TrimSpace(strings.Join(lines[start:], "\n"))
}
func pemBoundary(line string) (begin, end bool) {
	return strings.Contains(line, "-----BEGIN"), strings.Contains(line, "-----END")
}

var pemBodyLine = regexp.MustCompile(`^[A-Za-z0-9+/]+={0,2}$`)

func pemLines(lines []string, truncated bool) []bool {
	withhold := make([]bool, len(lines))
	start := -1
	for i, line := range lines {
		begin, end := pemBoundary(line)
		if begin {
			withhold[i] = true
			if start < 0 {
				start = i
			}
		}
		if end {
			withhold[i] = true
			if start >= 0 {
				for j := start + 1; j < i; j++ {
					withhold[j] = true
				}
				start = -1
			} else if truncated {
				// The missing start may be outside the buffer. Withhold
				// material that can be the end of a PEM body.
				for j := i - 1; j >= 0 && possiblePEMBody(lines[j]); j-- {
					withhold[j] = true
				}
			}
		}
	}
	if start >= 0 {
		// A lone header is withheld. If the body was interrupted, protect
		// its base64 lines while preserving subsequent diagnostic text.
		for i := start + 1; i < len(lines) && possiblePEMBody(lines[i]); i++ {
			withhold[i] = true
		}
	}
	return withhold
}

func possiblePEMBody(line string) bool {
	line = strings.TrimSpace(line)
	return len(line)%4 == 0 && pemBodyLine.MatchString(line)
}

func echoesStageArgument(line string, argv []string) bool {
	for i := 1; i < len(argv); i++ {
		arg := argv[i]
		if arg != "" && (len(arg) >= 8 || credentialText.MatchString(argv[i-1])) && strings.Contains(line, arg) {
			return true
		}
		if key, value, ok := strings.Cut(arg, "="); ok && value != "" && (len(value) >= 4 || credentialText.MatchString(key)) && strings.Contains(line, value) {
			return true
		}
	}
	return false
}
func withheldDiagnostic(raw []byte) string {
	return "[withheld " + tokenPrefix + restoreledger.SHA256(raw) + "]"
}

func validateStageFailure(r stageFailure) error {
	if r.Schema != "j7.stage-failure.v1" || !fixtureName.MatchString(r.Stage) || r.ElapsedMS < 0 || r.ExitStatus == 0 ||
		!restoreledger.IsSHA256(r.ArgvSHA) || len(r.Argv) == 0 || len(r.Argv) > 256 ||
		(r.ControllerFailureSHA != "" && !restoreledger.IsSHA256(r.ControllerFailureSHA)) {
		return errors.New("invalid J7 stage failure receipt")
	}
	for i, arg := range r.Argv {
		digest, prefixed := strings.CutPrefix(arg, tokenPrefix)
		if !(i == 0 && slices.Contains(stagePrograms, arg)) && (!prefixed || !restoreledger.IsSHA256(digest)) {
			return errors.New("unredacted stage argument")
		}
	}
	for _, tail := range []string{r.StdoutTail, r.StderrTail} {
		if len(tail) > stageTailBytes {
			return errors.New("oversized stage failure tail")
		}
		for _, line := range strings.Split(tail, "\n") {
			begin, end := pemBoundary(line)
			if begin || end || !stageDiagnosticLineSafe(line, r.Argv[0] == "kubectl", nil) && !fingerprintText.MatchString(line) {
				return errors.New("unredacted stage failure tail")
			}
		}
	}
	return nil
}

type observedToolFailure struct {
	argv           []string
	stdout, stderr stageTail
	err            error
}

func (e *observedToolFailure) Error() string { return e.err.Error() }
func (e *observedToolFailure) Unwrap() error { return e.err }

// Execute with independent tails. Existing program output remains available
// to callers that parse it; it goes through the public scanner only on emit.
func stageExec(ctx context.Context, out io.Writer, argv []string) error {
	f := &observedToolFailure{argv: slices.Clone(argv)}
	command := exec.CommandContext(ctx, argv[0], argv[1:]...)
	command.Stdout = io.MultiWriter(out, &f.stdout)
	command.Stderr = &f.stderr
	f.err = command.Run()
	if f.err == nil {
		return nil
	}
	var exit *exec.ExitError
	if errors.As(f.err, &exit) {
		exit.Stderr = slices.Clone(f.stderr.data)
	}
	if len(f.stderr.data) == 0 {
		_, _ = io.WriteString(&f.stderr, f.err.Error())
	}
	return f
}

type stageContextKey struct{}

func observeStage(ctx context.Context, dir, stage string, argv []string, action func(context.Context) error) error {
	start := time.Now()
	ctx = context.WithValue(ctx, stageContextKey{}, true)
	if err := action(ctx); err != nil {
		return errors.Join(err, retainStageFailure(dir, stage, argv, time.Since(start), err))
	}
	return nil
}

func retainStageFailure(dir, stage string, argv []string, duration time.Duration, err error) error {
	if err := checkedEvidenceDir(dir); err != nil {
		return err
	}
	// Preserve the first, more specific failure written by a nested controller.
	name := filepath.Join(dir, stageFailureFile)
	if _, err := os.Lstat(name); err == nil {
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	var tool *observedToolFailure
	if !errors.As(err, &tool) {
		tool = &observedToolFailure{argv: argv, err: err}
		_, _ = io.WriteString(&tool.stderr, err.Error())
	} else if len(tool.stderr.data) == 0 {
		_, _ = io.WriteString(&tool.stderr, err.Error())
	}
	status := 1
	var exit interface{ ExitCode() int }
	if errors.As(err, &exit) {
		status = exit.ExitCode()
	}
	raw, _ := json.Marshal(tool.argv)
	r := stageFailure{Schema: "j7.stage-failure.v1", Stage: stage, Argv: stageArgv(tool.argv), ArgvSHA: restoreledger.SHA256(raw),
		ExitStatus: status, ElapsedMS: duration.Milliseconds(), StdoutTail: publicStageTail(tool.stdout, tool.argv), StderrTail: publicStageTail(tool.stderr, tool.argv)}
	controller, readErr := evidenceFile(dir, controllerFailureFile)
	if readErr == nil {
		r.ControllerFailureSHA = restoreledger.SHA256(controller)
	} else if !errors.Is(readErr, os.ErrNotExist) {
		return readErr
	}
	if err := validateStageFailure(r); err != nil {
		return err
	}
	raw, err = json.Marshal(r)
	if err != nil {
		return err
	}
	return publishStageReceipt(dir, name, append(raw, '\n'))
}

func publishStageReceipt(dir, name string, raw []byte) error {
	file, err := os.CreateTemp(dir, ".stage-failure-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	_, err = file.Write(raw)
	if err = errors.Join(err, file.Sync(), file.Close()); err != nil {
		return err
	}
	if err = os.Link(file.Name(), name); errors.Is(err, os.ErrExist) {
		return nil
	} else if err != nil {
		return err
	}
	return syncEvidenceDirectory(dir)
}
func printStageFailure(dir string, out io.Writer) error {
	raw, err := evidenceFile(dir, stageFailureFile)
	if err != nil {
		return err
	}
	var r stageFailure
	if evidenceJSON(raw, &r) != nil || validateStageFailure(r) != nil {
		return errors.New("J7 stage failure receipt was not safe to print")
	}
	readController := func() ([]byte, error) { return evidenceFile(dir, controllerFailureFile) }
	controller, err := linkedControllerFailure(r, readController)
	if err != nil {
		return err
	}
	if _, err = fmt.Fprintf(out, "J7 stage failure %s", raw); err != nil || controller == nil {
		return err
	}
	_, err = fmt.Fprintf(out, "J7 controller failure %s", controller)
	return err
}

type stageExit int

func (e stageExit) Error() string { return fmt.Sprintf("stage exited with status %d", e) }
func (e stageExit) ExitCode() int { return int(e) }

func runStageCommand(ctx context.Context, args []string, out, diagnostics io.Writer) error {
	flags := flag.NewFlagSet("stage-command", flag.ContinueOnError)
	flags.SetOutput(diagnostics)
	dir := flags.String("dir", "", "existing private evidence directory")
	stage := flags.String("stage", "", "fixed controller stage")
	status := flags.Int("status", 0, "shell failure exit status if the command already ran")
	elapsed := flags.Duration("elapsed", 0, "elapsed duration for a shell failure")
	if err := flags.Parse(args); err != nil {
		return err
	}
	argv := flags.Args()
	if !fixtureName.MatchString(*stage) || len(argv) == 0 || len(argv) > 256 || *status < 0 || *status > 255 || *elapsed < 0 {
		return errors.New("invalid J7 stage parameters")
	}
	if err := checkedEvidenceDir(*dir); err != nil {
		return err
	}
	if *status != 0 {
		return errors.Join(retainStageFailure(*dir, *stage, argv, *elapsed, stageExit(*status)), printStageFailure(*dir, diagnostics))
	}
	err := observeStage(ctx, *dir, *stage, argv, func(ctx context.Context) error { return stageExec(ctx, out, argv) })
	if err == nil {
		return nil
	}
	printErr := printStageFailure(*dir, diagnostics)
	if printErr != nil {
		_, _ = fmt.Fprintln(diagnostics, "J7 stage failure receipt could not be printed")
	}
	var exit interface{ ExitCode() int }
	if errors.As(err, &exit) && exit.ExitCode() > 0 {
		return errors.Join(stageExit(exit.ExitCode()), printErr)
	}
	return errors.Join(stageExit(1), printErr)
}

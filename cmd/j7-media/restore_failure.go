package main

import (
	"regexp"
	"slices"
	"strings"
	"time"
)

const (
	restoreTargetExited       = "J7_RESTORE_TARGET_EXITED"
	restoreTargetReplayFailed = "J7_RESTORE_TARGET_REPLAY_FAILED"
	restoreTargetNotReady     = "J7_RESTORE_TARGET_NOT_READY"
	restoreTargetLogLines     = 40
	restoreTargetLogBytes     = 8 << 10
	restoreTargetLineBytes    = 512
)

type replayTargetState struct {
	ID           string
	RestartCount int
	State        struct {
		containerState
		Error string
	}
}

type restoreTargetDiagnostic struct {
	Status       string   `json:"status"`
	ExitCode     int      `json:"exit_code"`
	OOMKilled    bool     `json:"oom_killed"`
	Error        string   `json:"error"`
	StartedAt    string   `json:"started_at"`
	FinishedAt   string   `json:"finished_at"`
	RestartCount int      `json:"restart_count"`
	LogTail      []string `json:"log_tail"`
}

type restoreTargetFailure struct {
	reason string
	target restoreTargetDiagnostic
	err    error
}

func (e *restoreTargetFailure) Error() string { return e.reason + ": " + e.err.Error() }
func (e *restoreTargetFailure) Unwrap() error { return e.err }

var (
	restoreLogPrefix   = regexp.MustCompile(`^(?:[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,9})? (?:UTC|GMT) +)?(?:\[[0-9]{1,10}\] +)?`)
	restoreLogSeverity = regexp.MustCompile(`^(?:LOG|WARNING|ERROR|FATAL|PANIC|DETAIL|HINT|CONTEXT): +`)
	restoreLogChars    = regexp.MustCompile(`^[A-Za-z0-9 .,;:!?'"()\[\]{}/_+=%#@*<>-]+$`)
	// A 24-hex WAL name would otherwise match the opaque-string scanner.
	// Exempt it only in the helper's archive fields and Postgres's
	// restore-file error, leaving the rest of either message in the scan.
	restoreLogWALField = regexp.MustCompile(`(/j7/archive/|could not restore file "|sealed WAL changed: )[0-9A-F]{24}\b`)
)

func restoreLogTextSafe(s string) bool {
	begin, end := pemBoundary(s)
	return len(s) <= restoreTargetLineBytes && !begin && !end && restoreLogChars.MatchString(s) && diagnosticLineSafe(s)
}

func restoreLogLineSafe(line string) bool {
	for _, prefix := range []string{"j7-archive restored ", "j7-archive absent "} {
		if name, ok := strings.CutPrefix(line, prefix); ok {
			_, err := archiveSizeLimit(name)
			return err == nil
		}
	}
	return (restoreLogSeverity.MatchString(line) || strings.HasPrefix(line, "j7-archive integrity error: ")) &&
		len(line) <= restoreTargetLineBytes && restoreLogTextSafe(restoreLogWALField.ReplaceAllString(line, "$1"))
}

func publicRestoreLogTail(logs string) []string {
	tail := make([]string, 0, restoreTargetLogLines)
	size := 0
	logs = strings.TrimSuffix(logs, "\n")
	for logs != "" && len(tail) < restoreTargetLogLines {
		cut := strings.LastIndexByte(logs, '\n')
		raw := strings.TrimSuffix(logs[cut+1:], "\r")
		line := strings.TrimPrefix(raw, restoreLogPrefix.FindString(raw))
		if !restoreLogLineSafe(line) {
			line = withheldDiagnostic([]byte(raw))
		}
		if size+len(line)+1 > restoreTargetLogBytes {
			break
		}
		tail = append(tail, line)
		size += len(line) + 1
		if cut < 0 {
			break
		}
		logs = logs[:cut]
	}
	slices.Reverse(tail)
	return tail
}

func restoreStateTime(s string) string {
	if _, err := time.Parse(time.RFC3339Nano, s); err != nil {
		return ""
	}
	return s
}

var restoreStateStatuses = strings.Fields("unknown created restarting running removing paused exited dead")

func publicRestoreTarget(state replayTargetState, logs string) restoreTargetDiagnostic {
	s := state.State
	status := s.Status
	if !slices.Contains(restoreStateStatuses, status) {
		status = "unknown"
	}
	message := s.Error
	if message != "" && !restoreLogTextSafe(message) {
		message = withheldDiagnostic([]byte(message))
	}
	return restoreTargetDiagnostic{Status: status, ExitCode: s.ExitCode, OOMKilled: s.OOMKilled, Error: message,
		StartedAt: restoreStateTime(s.StartedAt), FinishedAt: restoreStateTime(s.FinishedAt),
		RestartCount: state.RestartCount, LogTail: publicRestoreLogTail(logs)}
}

func (r restoreTargetDiagnostic) valid() bool {
	if !slices.Contains(restoreStateStatuses, r.Status) || r.ExitCode < 0 || r.ExitCode > 255 ||
		r.RestartCount < 0 || r.StartedAt != restoreStateTime(r.StartedAt) || r.FinishedAt != restoreStateTime(r.FinishedAt) ||
		(r.Error != "" && !restoreLogTextSafe(r.Error) && !fingerprintText.MatchString(r.Error)) ||
		r.LogTail == nil || len(r.LogTail) > restoreTargetLogLines {
		return false
	}
	size := 0
	for _, line := range r.LogTail {
		if !restoreLogLineSafe(line) && !fingerprintText.MatchString(line) {
			return false
		}
		size += len(line) + 1
	}
	return size <= restoreTargetLogBytes
}

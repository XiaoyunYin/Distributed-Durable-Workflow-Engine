package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/url"
	"regexp"
	"strings"
	"time"

	"durable-agent-execution-engine/internal/j6witness"
)

// The harness waits 60 s for the witness rollout (`kubectl rollout status
// deploy/witness --timeout=60s` in scripts/j6_hosted.py). Startup therefore gives
// up after 40 s, which leaves the pod's scheduling and image start inside the wait.
// A failure that outlasts the deadline still exits, so the pod restarts and the
// harness's zero-restart check stops the run.
const (
	startupDeadline       = 40 * time.Second
	startupAttemptTimeout = 8 * time.Second
	startupBackoffMin     = 500 * time.Millisecond
	startupBackoffMax     = 4 * time.Second
)

// fatalStartup marks an error that retrying cannot fix (configuration, credentials,
// or a namespace that is not fresh). It is returned at once.
type fatalStartup struct{ err error }

func (e fatalStartup) Error() string { return e.err.Error() }
func (e fatalStartup) Unwrap() error { return e.err }

func fatal(err error) error {
	if err == nil {
		return nil
	}
	return fatalStartup{err}
}

// redactedError carries the text that is safe to print and keeps the original for errors.Is.
type redactedError struct {
	text string
	err  error
}

func (e redactedError) Error() string { return e.text }
func (e redactedError) Unwrap() error { return e.err }

var credentialShapes = []*regexp.Regexp{
	regexp.MustCompile(`(?i)(://[^/@\s:]*:)[^/@\s]+@`),
	regexp.MustCompile(`(?i)\b(password|passwd|token|secret)(=|:\s*)\S+`),
	regexp.MustCompile(`(?i)(bearer\s+)\S+`),
}

// redactText removes every registered secret and every credential-looking shape.
func redactText(text string, secrets []string) string {
	for _, secret := range secrets {
		if len(secret) >= 4 {
			text = strings.ReplaceAll(text, secret, "<redacted>")
		}
	}
	text = credentialShapes[0].ReplaceAllString(text, "${1}<redacted>@")
	text = credentialShapes[1].ReplaceAllString(text, "${1}${2}<redacted>")
	return credentialShapes[2].ReplaceAllString(text, "${1}<redacted>")
}

// startupSecrets lists every value that must never reach the log, including the
// password inside the DSN.
func startupSecrets(values ...string) []string {
	out := append([]string{}, values...)
	for _, value := range values {
		if u, err := url.Parse(value); err == nil && u.User != nil {
			if password, ok := u.User.Password(); ok {
				out = append(out, password)
			}
		}
	}
	return out
}

type startupPolicy struct {
	Deadline time.Duration
	Attempt  time.Duration
	Min, Max time.Duration
	Now      func() time.Time
	Sleep    func(context.Context, time.Duration) error
	Logf     func(format string, args ...any)
	Secrets  []string
}

func defaultStartupPolicy(secrets []string) startupPolicy {
	return startupPolicy{
		Deadline: startupDeadline, Attempt: startupAttemptTimeout,
		Min: startupBackoffMin, Max: startupBackoffMax,
		Now: time.Now,
		Sleep: func(ctx context.Context, d time.Duration) error {
			timer := time.NewTimer(d)
			defer timer.Stop()
			select {
			case <-timer.C:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
		Logf:    func(format string, args ...any) { log.Printf(format, args...) },
		Secrets: secrets,
	}
}

// startup retries transient failures with bounded backoff until one shared deadline.
type startup struct {
	policy   startupPolicy
	parent   context.Context
	deadline time.Time
}

func newStartup(ctx context.Context, p startupPolicy) *startup {
	return &startup{policy: p, parent: ctx, deadline: p.Now().Add(p.Deadline)}
}

// do runs op until it succeeds, returns a fatalStartup error, the shared deadline
// would pass before the next attempt, or the process is asked to stop. Each attempt
// is bounded by its own timeout and is logged with its redacted error.
func (s *startup) do(what string, op func(context.Context) error) error {
	delay := s.policy.Min
	for attempt := 1; ; attempt++ {
		attemptCtx, cancel := context.WithTimeout(s.parent, s.policy.Attempt)
		err := op(attemptCtx)
		cancel()
		if err == nil {
			return nil
		}
		var permanent fatalStartup
		if errors.As(err, &permanent) {
			return err
		}
		text := redactText(err.Error(), s.policy.Secrets)
		if s.parent.Err() != nil {
			return redactedError{fmt.Sprintf("witness startup %s interrupted after %d attempts: %s", what, attempt, text), err}
		}
		if s.deadline.Sub(s.policy.Now()) <= delay {
			return redactedError{fmt.Sprintf("witness startup %s failed after %d attempts: %s", what, attempt, text), err}
		}
		s.policy.Logf("J6 witness startup %s attempt %d failed, retrying in %s: %s", what, attempt, delay, text)
		if sleepErr := s.policy.Sleep(s.parent, delay); sleepErr != nil {
			return redactedError{fmt.Sprintf("witness startup %s interrupted after %d attempts: %s", what, attempt, text), err}
		}
		if delay *= 2; delay > s.policy.Max {
			delay = s.policy.Max
		}
	}
}

// bootstrapOps are the network steps of startup, replaced in tests.
type bootstrapOps struct {
	open    func(context.Context) (*j6witness.Postgres, error)
	capture func(context.Context, *j6witness.Postgres) (j6witness.RestartCut, error)
}

var errNotFresh = errors.New("witness bootstrap requires a verified fresh topic and offset namespace")

// requireFresh refuses a cut that shows any retained or committed Kafka state.
func requireFresh(initial j6witness.RestartCut) error {
	for _, p := range initial.Before.Lanes {
		end := initial.After.Lanes[p.Lane]
		if p.HasCommit || end.HasCommit || p.Earliest != 0 || end.Earliest != 0 || p.End != 0 || end.End != 0 {
			return errNotFresh
		}
	}
	return nil
}

// bootstrap opens the database and captures the initial cut, retrying transient
// failures. Configuration errors, an unparsable DSN and a namespace that is not
// fresh stay fatal. The journal is not touched here: the caller opens it with
// O_EXCL only after this returns.
func bootstrap(s *startup, ops bootstrapOps) (*j6witness.Postgres, j6witness.RestartCut, error) {
	var db *j6witness.Postgres
	var initial j6witness.RestartCut
	err := s.do("database", func(ctx context.Context) error {
		opened, err := ops.open(ctx)
		if errors.Is(err, j6witness.ErrInvalidDSN) {
			return fatal(err)
		}
		if err != nil {
			return err
		}
		db = opened
		return nil
	})
	if err != nil {
		return nil, initial, err
	}
	err = s.do("initial cut", func(ctx context.Context) error {
		cut, err := ops.capture(ctx, db)
		if err != nil {
			return err
		}
		if err := requireFresh(cut); err != nil {
			return fatal(err)
		}
		initial = cut
		return nil
	})
	if err != nil {
		if db != nil && db.Pool != nil {
			db.Pool.Close()
		}
		return nil, initial, err
	}
	return db, initial, nil
}

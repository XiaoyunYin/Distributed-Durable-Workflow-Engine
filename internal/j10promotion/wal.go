package j10promotion

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"durable-agent-execution-engine/internal/restoreledger"
	"github.com/jackc/pgx/v5"
)

const (
	ClockBound  = 100 * time.Millisecond
	StallWindow = 500 * time.Millisecond
)

type WALSample struct {
	BootID        string       `json:"boot_id"`
	StartedNS     int64        `json:"started_ns"`
	CompletedNS   int64        `json:"completed_ns"`
	SystemID      uint64       `json:"system_identifier"`
	Timeline      uint32       `json:"timeline"`
	Receiver      string       `json:"receiver"`
	SyncState     string       `json:"sync_state"`
	PrimaryFlush  string       `json:"primary_flush"`
	Receive       string       `json:"standby_receive"`
	Flush         string       `json:"standby_flush"`
	Replay        string       `json:"standby_replay"`
	PrimaryPolicy CommitPolicy `json:"primary_writer_settings"`
}

type WAL struct {
	Schema                string    `json:"schema"`
	Healthy               WALSample `json:"healthy"`
	Before                WALSample `json:"before_cut_write"`
	Cut                   WALSample `json:"cut"`
	GateClosedNS          int64     `json:"gate_closed_ns,omitempty"`
	GateObservedThroughNS int64     `json:"gate_observed_through_ns,omitempty"`
	SyncWait              string    `json:"sync_wait_request_id,omitempty"`
	SyncWaitNS            int64     `json:"sync_wait_ns,omitempty"`
}

// ReadWAL uses authenticated connections already bound to the two endpoints.
// The primary connection must use the same commit policy as the application
// writer. Sampling standby first gives the primary flush a later upper bound.
type WALConnection interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

type walReadError struct {
	phase string
	error
}

func (e *walReadError) Unwrap() error { return e.error }

// WALReadFailure identifies the failed observation without rendering driver text.
func WALReadFailure(err error) string {
	var read *walReadError
	if errors.As(err, &read) {
		return read.phase
	}
	return "unknown"
}

func ReadWAL(ctx context.Context, now restoreledger.Clock, boot string, primary, standby WALConnection) (WALSample, error) {
	var s WALSample
	s.BootID = boot
	var err error
	s.StartedNS, err = now()
	if err != nil {
		return s, &walReadError{"clock", err}
	}
	var standbySys uint64
	var standbyTimeline uint32
	var walFile string
	err = standby.QueryRow(ctx, `SELECT (SELECT system_identifier FROM pg_control_system()), received_tli,
		written_lsn::text, flushed_lsn::text, pg_last_wal_replay_lsn()::text
		FROM pg_stat_wal_receiver WHERE status='streaming' AND pg_is_in_recovery()`).
		Scan(&standbySys, &standbyTimeline, &s.Receive, &s.Flush, &s.Replay)
	if err != nil {
		return s, &walReadError{"standby-query", fmt.Errorf("observe named standby WAL receiver: %w", err)}
	}
	err = primary.QueryRow(ctx, `SELECT (SELECT system_identifier FROM pg_control_system()),
		pg_walfile_name(pg_current_wal_insert_lsn()), pg_current_wal_flush_lsn()::text,
		application_name, sync_state, current_setting('synchronous_standby_names'), current_setting('synchronous_commit')
		FROM pg_stat_replication WHERE application_name=$1 AND state='streaming' AND NOT pg_is_in_recovery()
		AND (SELECT count(*) FROM pg_stat_replication)=1`, StandbyName).
		Scan(&s.SystemID, &walFile, &s.PrimaryFlush, &s.Receiver, &s.SyncState,
			&s.PrimaryPolicy.StandbyNames, &s.PrimaryPolicy.Commit)
	if err != nil {
		return s, &walReadError{"primary-query", fmt.Errorf("observe primary flush and named sender: %w", err)}
	}
	s.Timeline, err = timelineFromWAL(walFile)
	if err != nil {
		return s, &walReadError{"validation", err}
	}
	s.CompletedNS, err = now()
	if err != nil {
		return s, &walReadError{"clock", err}
	}
	if s.SystemID != standbySys || s.Timeline != standbyTimeline {
		return s, &walReadError{"validation", errors.New("primary and receiver WAL identities differ")}
	}
	if err := s.validate(); err != nil {
		phase := "validation"
		if s.StartedNS <= 0 || s.CompletedNS < s.StartedNS || s.CompletedNS-s.StartedNS > int64(ClockBound) {
			phase = "clock"
		}
		return s, &walReadError{phase, err}
	}
	return s, nil
}

func timelineFromWAL(name string) (uint32, error) {
	if len(name) != 24 {
		return 0, errors.New("invalid timeline from PostgreSQL WAL file")
	}
	n, err := strconv.ParseUint(name[:8], 16, 32)
	return uint32(n), err
}

func lsn(v string) (uint64, error) {
	a, b, ok := strings.Cut(v, "/")
	if !ok || a == "" || b == "" || strings.ToUpper(v) != v || strings.ContainsAny(a+b, "+-_ ") {
		return 0, errors.New("invalid PostgreSQL LSN")
	}
	hi, e1 := strconv.ParseUint(a, 16, 32)
	lo, e2 := strconv.ParseUint(b, 16, 32)
	if e1 != nil || e2 != nil {
		return 0, errors.New("invalid PostgreSQL LSN")
	}
	return hi<<32 | lo, nil
}
func lsnValue(v string) uint64 { n, _ := lsn(v); return n }
func (s WALSample) validate() error {
	if s.BootID == "" || s.SystemID == 0 || s.Timeline == 0 || s.StartedNS <= 0 || s.CompletedNS < s.StartedNS ||
		s.CompletedNS-s.StartedNS > int64(ClockBound) || s.Receiver != StandbyName ||
		(s.SyncState != "sync" && s.SyncState != "async") {
		return errors.New("invalid WAL sample identity, receiver or clock bracket")
	}
	var previous uint64
	for _, v := range []string{s.Replay, s.Flush, s.Receive, s.PrimaryFlush} {
		n, err := lsn(v)
		if err != nil || n == 0 || n < previous {
			return errors.New("WAL positions must satisfy replay <= flush <= receive <= primary flush")
		}
		previous = n
	}
	return nil
}
func (w WAL) Validate(c Cell, p Phases) error {
	if w.Schema != "j10.wal.v1" {
		return errors.New("unsupported WAL witness")
	}
	want := "async"
	if c.Arm == Sync {
		want = "sync"
	}
	samples := []WALSample{w.Healthy, w.Before, w.Cut}
	var last WALSample
	for _, s := range samples {
		if err := s.validate(); err != nil {
			return err
		}
		if s.BootID != p.BootID || s.SystemID != p.SystemID || s.Timeline != p.OldTimeline ||
			s.StartedNS <= last.CompletedNS || s.CompletedNS >= p.KillNS ||
			s.PrimaryPolicy != c.PrimaryPolicy() || s.SyncState != want ||
			lsnValue(s.PrimaryFlush) < lsnValue(last.PrimaryFlush) || lsnValue(s.Receive) < lsnValue(last.Receive) ||
			lsnValue(s.Flush) < lsnValue(last.Flush) || lsnValue(s.Replay) < lsnValue(last.Replay) {
			return errors.New("WAL sample sequence, positions or primary commit settings drifted")
		}
		last = s
	}
	if !c.stalled() {
		if w.GateClosedNS != 0 || w.GateObservedThroughNS != 0 || w.SyncWait != "" || w.SyncWaitNS != 0 {
			return errors.New("plain kill contains a stall")
		}
		return nil
	}
	if w.GateClosedNS < w.Healthy.CompletedNS || w.GateClosedNS > w.Before.StartedNS || w.GateObservedThroughNS < p.OutageNS ||
		w.GateObservedThroughNS > p.PromotedNS || w.Cut.StartedNS-w.Before.CompletedNS < int64(StallWindow) ||
		lsnValue(w.Before.Replay) < lsnValue(w.Healthy.PrimaryFlush) ||
		w.Before.Receive != w.Cut.Receive || w.Before.Flush != w.Cut.Flush ||
		lsnValue(w.Cut.PrimaryFlush) <= lsnValue(w.Before.PrimaryFlush) || lsnValue(w.Cut.PrimaryFlush) <= lsnValue(w.Cut.Receive) {
		return errors.New("WAL delivery and flush stall is not witnessed through the kill")
	}
	if c.Arm == Sync {
		if w.SyncWait == "" || w.SyncWaitNS < w.Before.CompletedNS || w.SyncWaitNS > p.KillNS {
			return errors.New("sync control lacks a scoped SyncRep wait")
		}
	} else if w.SyncWait != "" || w.SyncWaitNS != 0 {
		return errors.New("async control has an unexpected SyncRep wait")
	}
	return nil
}

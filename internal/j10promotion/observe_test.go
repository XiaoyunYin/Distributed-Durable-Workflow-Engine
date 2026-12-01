package j10promotion

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
)

type observedRow []any

func (row observedRow) Scan(dest ...any) error {
	if len(row) != len(dest) {
		return errors.New("incorrect SQL witness width")
	}
	for i, v := range row {
		reflect.ValueOf(dest[i]).Elem().Set(reflect.ValueOf(v))
	}
	return nil
}

type queryFunc func(string, ...any) pgx.Row

func (q queryFunc) QueryRow(_ context.Context, s string, args ...any) pgx.Row { return q(s, args...) }

func TestObserveWALAndPromotedIdentity(t *testing.T) {
	now := func() (int64, error) { return ns(5), nil }
	primary := queryFunc(func(q string, args ...any) pgx.Row {
		if len(args) != 1 || args[0] != StandbyName || !strings.Contains(q, "pg_current_wal_flush_lsn()") {
			t.Fatal(q, args)
		}
		return observedRow{uint64(99), "000000010000000000000001", "0/300", StandbyName, "async", "", "on"}
	})
	standby := queryFunc(func(q string, args ...any) pgx.Row {
		if !strings.Contains(q, "written_lsn") || !strings.Contains(q, "flushed_lsn") || !strings.Contains(q, "pg_last_wal_replay_lsn()") {
			t.Fatal(q)
		}
		return observedRow{uint64(99), uint32(1), "0/280", "0/270", "0/260"}
	})
	got, err := ReadWAL(t.Context(), now, "boot", primary, standby)
	if err != nil || got.Timeline != 1 || got.PrimaryFlush != "0/300" || got.Receive != "0/280" || got.Flush != "0/270" || got.Replay != "0/260" {
		t.Fatal(got, err)
	}
	for _, checkpoint := range []uint32{1, 2} {
		db := queryFunc(func(q string, _ ...any) pgx.Row {
			if !strings.Contains(q, "pg_is_in_recovery()") || !strings.Contains(q, "current_setting('synchronous_commit')") {
				t.Fatal(q)
			}
			return observedRow{uint64(99), false, checkpoint, "000000020000000000000001", "", "on"}
		})
		p, err := ObservePromoted(t.Context(), now, db)
		if (err != nil) != (checkpoint != 2) || p.Timeline != 2 {
			t.Fatal(p, err)
		}
	}
}

func TestObserveSyncWaitUsesDedicatedRequestPool(t *testing.T) {
	session := CutWaitSession("marker-cut")
	calls := 0
	primary := queryFunc(func(q string, args ...any) pgx.Row {
		calls++
		if len(args) != 1 || args[0] != session.Application || !strings.Contains(q, "SyncRep") {
			t.Fatal(q, args)
		}
		return observedRow{52}
	})
	now := func() (int64, error) { return ns(10), nil }
	obs, err := ObserveSyncWait(t.Context(), now, primary, session)
	if err != nil || obs.BackendPID != 52 || obs.RequestID != session.RequestID {
		t.Fatal(obs, err)
	}
	session.RequestID = "unregistered-other-request"
	if _, err := ObserveSyncWait(t.Context(), now, primary, session); err == nil || calls != 1 {
		t.Fatal("unbound writer admitted")
	}
}

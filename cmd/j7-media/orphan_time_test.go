package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"

	"durable-agent-execution-engine/internal/effects/k6sink"
	"durable-agent-execution-engine/internal/restoreledger"
	"durable-agent-execution-engine/internal/state"
)

func postgresStyleTimestamps(raw []byte) []byte {
	return bytes.ReplaceAll(raw, []byte(`Z"`), []byte(`+00:00"`))
}

func TestE1DatabaseAndFileSamplesNormalizeTimestamps(t *testing.T) {
	f := makeOrphanFixture()
	args := json.RawMessage(`{"cohort":"E1"}`)
	canonical, err := state.CanonicalPayloadHash(args)
	if err != nil {
		t.Fatal(err)
	}
	f.hold.CanonicalHash, f.prior.Grant.Canonical, f.rebound.Grant.Canonical = canonical, canonical, canonical
	f.rebound.History = []dispatchHistory{{CreatedAt: f.rebound.DBTime}}

	dbRaw, err := json.Marshal(struct {
		orphanDBWire
		Arguments json.RawMessage `json:"grant_arguments"`
	}{orphanDBWire(f.rebound), args})
	if err != nil {
		t.Fatal(err)
	}
	target, err := decodeOrphanDB(postgresStyleTimestamps(dbRaw))
	if err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	var source orphanObservation
	for _, tc := range []struct {
		name    string
		db      orphanDB
		pgStyle bool
	}{
		{orphanSourceFile, f.prior, false},
		{orphanRebindFile, f.rebound, true},
		{"final-engine.json", f.rebound, true},
	} {
		var fromFile orphanObservation
		var payload any = orphanObservation{DB: tc.db}
		if tc.name == "final-engine.json" {
			payload = tc.db
		}
		raw, err := json.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		if tc.pgStyle {
			raw = postgresStyleTimestamps(raw)
		}
		path := filepath.Join(dir, tc.name)
		if err := os.WriteFile(path, raw, 0o600); err != nil {
			t.Fatal(err)
		}
		var digest string
		if tc.name == "final-engine.json" {
			digest, err = readFaultJSON(path, &fromFile.DB)
		} else {
			digest, err = readFaultJSON(path, &fromFile)
		}
		if err != nil || digest != restoreledger.SHA256(raw) {
			t.Fatalf("%s decode digest %q: %v", tc.name, digest, err)
		}
		if kept, err := os.ReadFile(path); err != nil || !bytes.Equal(kept, raw) {
			t.Fatalf("%s changed on decode: %v", tc.name, err)
		}
		assertOrphanSampleUTC(t, fromFile.DB)
		if tc.name == orphanSourceFile {
			source = fromFile
		}
	}
	assertOrphanSampleUTC(t, target)
	o := orphanInputs{cfg: orphanConfig{Clock: f.clock, Namespace: "fixture", SinkClient: "10.1.1.7"}, hold: f.hold}
	input := reboundInputs{source: source, target: orphanTargetBinding{KindAddress: target.Address}, restored: restoreReceipt{
		State: targetState{SystemID: target.SystemID, Timeline: target.Timeline}, CompletedNS: f.clock.StartNS + int64(90*time.Second),
	}}
	if err := o.checkRebind(target, input); err != nil {
		t.Fatal(err)
	}
}

func assertOrphanSampleUTC(t *testing.T, db orphanDB) {
	t.Helper()
	times := []time.Time{db.DBTime, db.Grant.DecidedAt, db.Grant.Expires, db.Grant.WindowEnd, db.Grant.IntentEnd}
	for _, session := range db.Sessions {
		times = append(times, session.StartedAt)
	}
	for _, attempt := range db.Attempts {
		times = append(times, attempt.Deadline)
	}
	for _, row := range db.History {
		times = append(times, row.CreatedAt)
	}
	for _, stamp := range times {
		if stamp.IsZero() || stamp.Location() != time.UTC {
			t.Fatalf("expected a populated UTC sample time, got %v (%v)", stamp, stamp.Location())
		}
	}
}

func TestOrphanGrantNamesOnlyChangedTime(t *testing.T) {
	f := makeOrphanFixture()
	raw, err := json.Marshal(f.prior.Grant)
	if err != nil {
		t.Fatal(err)
	}
	var source, target orphanGrant
	if err := json.Unmarshal(raw, &source); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(postgresStyleTimestamps(raw), &target); err != nil {
		t.Fatal(err)
	}
	if !source.equal(target) || len(orphanGrantChangedFields(source, target)) != 0 {
		t.Fatalf("equal instants reported changed fields: %v", orphanGrantChangedFields(source, target))
	}
	for _, tc := range []struct {
		name string
		time func(*orphanGrant) *time.Time
	}{
		{"DecidedAt", func(g *orphanGrant) *time.Time { return &g.DecidedAt }},
		{"Expires", func(g *orphanGrant) *time.Time { return &g.Expires }},
		{"WindowEnd", func(g *orphanGrant) *time.Time { return &g.WindowEnd }},
		{"IntentEnd", func(g *orphanGrant) *time.Time { return &g.IntentEnd }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			old, current := f.prior, f.rebound
			old.Grant, current.Grant = source, target
			stamp := tc.time(&current.Grant)
			*stamp = stamp.Add(time.Microsecond)
			restored := restoreReceipt{State: targetState{SystemID: current.SystemID, Timeline: current.Timeline}}
			err := checkOrphanRebindIdentity(current, old, restored, current.Address)
			want := orphanRebindError + ": " + orphanGrantChanged + tc.name
			if err == nil || err.Error() != want {
				t.Fatalf("got %v, want %q", err, want)
			}
		})
	}
}

func TestE1TimeBearingJoinsCompareInstants(t *testing.T) {
	f := makeOrphanFixture()
	zone := time.FixedZone("postgres", 0)
	hold := f.hold
	hold.Attempt.Deadline = hold.Attempt.Deadline.In(zone)
	if !f.hold.equal(hold) {
		t.Fatal("held attempt deadline changed with its location")
	}
	hold.Attempt.Deadline = hold.Attempt.Deadline.Add(time.Microsecond)
	if f.hold.equal(hold) {
		t.Fatal("accepted a different held attempt deadline")
	}

	session := f.rebound.Sessions[0]
	session.StartedAt = session.StartedAt.In(zone)
	if !slices.ContainsFunc(f.rebound.Sessions, session.equal) {
		t.Fatal("reader TLS session start changed with its location")
	}
	session.StartedAt = session.StartedAt.Add(time.Microsecond)
	if slices.ContainsFunc(f.rebound.Sessions, session.equal) {
		t.Fatal("accepted a different reader TLS session start")
	}

	call := k6sink.Call{ObservedAt: f.rebound.DBTime.In(zone)}
	observed := k6sink.Call{ObservedAt: f.rebound.DBTime}
	if !sameSinkCall(observed, call) {
		t.Fatal("sink call time changed with its location")
	}
	call.ObservedAt = call.ObservedAt.Add(time.Microsecond)
	if sameSinkCall(observed, call) {
		t.Fatal("accepted a different sink call time")
	}
}

func TestE1ComparisonsCoverEveryField(t *testing.T) {
	checkE1ComparedFields(t, orphanGrant.equal)
	checkE1ComparedFields(t, readerSession.equal)
	checkE1ComparedFields(t, attemptAtCut.equal)
	checkE1ComparedFields(t, effectAtCut.equal)
	checkE1ComparedFields(t, sameSinkCall)
}

func checkE1ComparedFields[T any](t *testing.T, equal func(T, T) bool) {
	t.Helper()
	typ := reflect.TypeFor[T]()
	t.Run(typ.Name(), func(t *testing.T) {
		var baseline T
		if !equal(baseline, baseline) {
			t.Fatal("identical values did not compare equal")
		}
		for i := range typ.NumField() {
			t.Run(typ.Field(i).Name, func(t *testing.T) {
				changed := baseline
				changeE1ComparedField(t, reflect.ValueOf(&changed).Elem().Field(i))
				if equal(baseline, changed) || equal(changed, baseline) {
					t.Fatal("comparison ignored the changed field")
				}
			})
		}
	})
}

func changeE1ComparedField(t *testing.T, field reflect.Value) {
	t.Helper()
	if field.Type() == reflect.TypeFor[time.Time]() {
		field.Set(reflect.ValueOf(field.Interface().(time.Time).Add(time.Nanosecond)))
		return
	}
	switch field.Kind() {
	case reflect.Bool:
		field.SetBool(!field.Bool())
	case reflect.String:
		field.SetString(field.String() + "changed")
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		field.SetInt(field.Int() + 1)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		field.SetUint(field.Uint() + 1)
	case reflect.Pointer:
		field.Set(reflect.New(field.Type().Elem()))
	case reflect.Struct:
		if field.NumField() == 0 {
			t.Fatal("empty field cannot be changed")
		}
		changeE1ComparedField(t, field.Field(0))
	default:
		t.Fatalf("add a field mutation for %s", field.Type())
	}
}

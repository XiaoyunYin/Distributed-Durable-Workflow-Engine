package j10promotion

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"durable-agent-execution-engine/internal/restoreledger"
)

type ledgerSeal struct {
	Rows uint64 `json:"rows"`
	Hash string `json:"content_sha256"`
}
type ledgerRow struct {
	Number uint64                `json:"number"`
	Prior  string                `json:"previous_sha256"`
	Mono   int64                 `json:"monotonic_ns"`
	UTC    string                `json:"utc"`
	Header *restoreledger.Header `json:"header,omitempty"`
	ledgerEvent
	Sync uint64      `json:"synced_row,omitempty"`
	Seal *ledgerSeal `json:"seal,omitempty"`
}

func (f *fixture) bundle(dir string) string {
	f.t.Helper()
	e := &f.e
	e.digests = map[string]string{}
	for name, value := range map[string]any{"policy.json": e.policy, "topology.json": e.topology, "marker-plan.json": e.plan, "wal.json": e.wal,
		"phases.json": e.phases, "visibility.json": e.visible, "fences.json": e.fences, "effects.json": e.effects, "engine.json": e.engine} {
		data := mustJSON(value)
		f.write(dir, name, data)
		e.digests[name] = restoreledger.SHA256(data)
	}
	h := &e.journal.Header
	h.PolicySHA256, h.TopologySHA256, h.WorkloadSHA256 = e.digests["policy.json"], e.digests["topology.json"], e.digests["marker-plan.json"]
	var err error
	h.MarkersSHA256, err = e.plan.Digest()
	if err != nil {
		f.t.Fatal(err)
	}
	var data bytes.Buffer
	var rows uint64
	var previous string
	add := func(at int64, row ledgerRow) {
		rows++
		row.Number, row.Prior, row.Mono, row.UTC = rows, previous, at, wall(at).Format("2006-01-02T15:04:05.999999999Z")
		line := append(mustJSON(row), '\n')
		data.Write(line)
		previous = restoreledger.SHA256(line)
	}
	add(ns(2), ledgerRow{Header: h})
	events := append([]ledgerEvent{}, f.events...)
	for i, w := range e.witnesses() {
		events = append(events, ledgerEvent{at: w.CompletedNS + 1000 + int64(i*10), Witness: &w})
	}
	sort.Slice(events, func(i, j int) bool { return events[i].at < events[j].at })
	for _, event := range events {
		add(event.at, ledgerRow{ledgerEvent: event})
		if event.Send != nil || event.Outcome != nil {
			add(event.at+1, ledgerRow{Sync: rows})
		}
	}
	add(ns(71), ledgerRow{Seal: &ledgerSeal{rows, restoreledger.SHA256(data.Bytes())}})
	f.write(dir, "ack.jsonl", data.Bytes())
	return f.resealIndex(dir)
}

func (f *fixture) resealIndex(dir string) string {
	data, err := Manifest(dir)
	if err != nil {
		f.t.Fatal(err)
	}
	f.write(dir, "index.json", data)
	return restoreledger.SHA256(data)
}

func TestCompleteBundlesAndLogicalReplay(t *testing.T) {
	cells := Cells(false)
	tests := []struct {
		cell                  Cell
		missing, held, unsafe bool
		status                string
		ack, lost, ambiguous  int
	}{
		{cells[0], false, false, false, "PASS", 7, 0, 0},
		{Cells(true)[0], false, false, false, "PASS", 7, 0, 0},
		{Cells(true)[1], true, false, false, "PASS", 7, 1, 0},
		{cells[1], false, false, false, "PASS", 7, 0, 0},
		{cells[1], true, false, false, "PASS", 7, 1, 0},
		{cells[6], false, true, false, "PASS", 6, 0, 1},
		{cells[7], true, false, false, "PASS", 7, 1, 0},
		{cells[8], true, false, false, "PASS", 7, 1, 0},
		{cells[9], true, false, true, "UNSAFE", 7, 1, 0},
	}
	results := map[string]Verdict{}
	for _, tc := range tests {
		suffix := ""
		if tc.missing {
			suffix = "-loss"
		}
		t.Run(tc.cell.ID+suffix, func(t *testing.T) {
			f := newFixture(t, tc.cell, tc.missing, tc.held, tc.unsafe)
			dir, replay := t.TempDir(), t.TempDir()
			seal := f.bundle(dir)
			v, err := Verify(dir, seal)
			if v.Status != tc.status || (err != nil) != (tc.status != "PASS") || !v.MarkerCheck.Valid || !v.ProbeCheck.Valid ||
				len(v.Acknowledged) != tc.ack || len(v.Missing) != tc.lost || len(v.Ambiguous) != tc.ambiguous {
				t.Fatalf("verdict=%+v error=%v", v, err)
			}
			if tc.held && len(v.InFlight) != 1 {
				t.Fatal("lost response was not separately classified in flight")
			}
			if tc.cell.lost() && (!v.Fences.ReusedEpoch || v.Fences.ReusedReference != tc.unsafe || v.Fences.StaleOwnerApplied != tc.unsafe ||
				v.Fences.StaleWorkerApplied || v.Effects.Admissions != 1 || v.Effects.Mutations != 1 || v.Effects.Receipts != 1 || v.Effects.Duplicate) {
				t.Fatalf("unexpected lost-takeover evidence: %+v %+v", v.Fences, v.Effects)
			}
			// Replay independently from a fresh directory with only the public inventory.
			for _, name := range append(append([]string{}, inputFiles...), "index.json") {
				raw, err := os.ReadFile(filepath.Join(dir, name))
				if err != nil {
					t.Fatal(err)
				}
				f.write(replay, name, raw)
			}
			repeated, replayErr := Verify(replay, seal)
			if !reflect.DeepEqual(v, repeated) || (err != nil) != (replayErr != nil) {
				t.Fatalf("replay differs: %+v (%v)", repeated, replayErr)
			}
			results[tc.cell.ID] = v
		})
	}
	if CampaignFencing([]Verdict{results["lost-different"]}) != "UNTESTED_OPEN" ||
		CampaignFencing([]Verdict{results["lost-different"], results["lost-different"], results["lost-same"]}) != "TRIGGER_J17" {
		t.Fatal("campaign hid a valid unsafe cell or closed with one owner case")
	}
	safeSame := results["lost-same"]
	safeSame.Status = "PASS"
	if CampaignFencing([]Verdict{results["lost-different"], safeSame}) != "D15_REVIEW" {
		t.Fatal("two independently safe owner cases could not proceed to D15 review")
	}
}

func TestEveryInputMutationFails(t *testing.T) {
	for _, name := range append(append([]string{}, inputFiles...), "index.json") {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t, Cells(false)[8], true, false, false)
			dir := t.TempDir()
			seal := f.bundle(dir)
			path := filepath.Join(dir, name)
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			// Change one hexadecimal digit in a bound digest or field.
			key := map[string]string{"policy.json": "repaired_relay", "topology.json": "container_id", "marker-plan.json": "request_sha256",
				"ack.jsonl": "policy_sha256", "wal.json": "primary_flush", "phases.json": "primary_id", "visibility.json": "submission_payload_hash",
				"fences.json": "scope_rows_sha256", "effects.json": "receipt_public_key", "engine.json": "sha256", "index.json": "ack.jsonl"}[name]
			prefix := []byte(`"` + key + `":"`)
			i := bytes.Index(data, prefix)
			if i < 0 {
				t.Fatalf("missing mutation field %s", key)
			}
			i += len(prefix)
			if data[i] == '9' {
				data[i] = '8'
			} else {
				data[i] = '9'
			}
			f.write(dir, name, data)
			v, err := Verify(dir, seal)
			if err == nil || v.Status != "INVALID" || (!strings.Contains(err.Error(), name) && name != "index.json") {
				t.Fatalf("mutation of %s: %+v (%v)", name, v, err)
			}
		})
	}
}

func TestResealedSemanticFailures(t *testing.T) {
	tests := []struct {
		name, want string
		mutate     func(*fixture)
	}{
		{"relay", "policy", func(f *fixture) { f.e.policy.Relay = "0" }},
		{"endpoint", "endpoint", func(f *fixture) { f.e.phases.OldDetached = false }},
		{"flush", "stall", func(f *fixture) { f.e.wal.Cut.Receive = "0/201" }},
		{"stale owner", "typed denial", func(f *fixture) {
			for _, event := range f.events {
				if event.Outcome != nil && event.Outcome.RequestID == "stale-owner" {
					event.Outcome.Code = "WRONG"
				}
			}
		}},
		{"effect signature", "verified original", func(f *fixture) { f.e.effects.Trial.Lookup.Signature = "invalid" }},
		{"scope", "source takeover", func(f *fixture) { f.e.fences.Lost.AfterLSN = "0/210" }},
		{"survivor dropped", "SURVIVOR_MISSING", func(f *fixture) {
			trace := fixtureTrace()
			e := &f.e
			for _, r := range append(append([]Row{}, e.visible.Rows[1:]...), e.visible.First) {
				for _, m := range e.plan.Markers[:8] {
					if m.WorkflowID == r.ID {
						appendWorkflow(&trace, r, 2, m.ExpectedOutput)
					}
				}
			}
			e.engine.Markers = trace
		}},
		{"independent invariant", "witnessed stale authority", func(f *fixture) {
			probe := &f.e.engine.Probe
			wf := probe.Workflows[0].WorkflowID
			for i, row := range probe.History {
				if row.WorkflowID == wf && row.Revision == 2 {
					probe.History[i].OldState = "WAITING_TIMER"
				}
			}
			key := "engine.transition_history"
			table := probe.Snapshot[key]
			table.Rows = append([]json.RawMessage(nil), table.Rows...)
			for i, item := range table.Rows {
				var row historyRow
				if err := json.Unmarshal(item, &row); err != nil {
					f.t.Fatal(err)
				}
				if row.WorkflowID == wf && row.Revision == 2 {
					row.OldState = "WAITING_TIMER"
					table.Rows[i] = mustJSON(row)
				}
			}
			table.SHA256 = restoreledger.SHA256(mustJSON(table.Rows))
			probe.Snapshot[key] = table
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, Cells(false)[8], true, false, false)
			tc.mutate(f)
			dir := t.TempDir()
			v, err := Verify(dir, f.bundle(dir))
			if err == nil || v.Status == "PASS" || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("verdict=%+v err=%v", v, err)
			}
		})
	}
	t.Run("sync loss", func(t *testing.T) {
		f := newFixture(t, Cells(false)[0], true, false, false)
		dir := t.TempDir()
		v, err := Verify(dir, f.bundle(dir))
		if err == nil || v.Status != "FAIL" || len(v.Missing) != 1 || !strings.Contains(err.Error(), "forbidden for sync") {
			t.Fatalf("verdict=%+v err=%v", v, err)
		}
	})
}

func TestEffectCallPrefixComparesTimestampsByInstant(t *testing.T) {
	cell := Cells(false)[8]
	f := newFixture(t, cell, true, false, false)
	call := &f.e.effects.Trial.After.Calls[0]
	call.ObservedAt = call.ObservedAt.In(time.FixedZone("fixture-offset", int(time.Hour/time.Second)))
	if _, err := f.e.effects.verify(cell, f.e.phases); err != nil {
		t.Fatalf("same instant in a different zone: %v", err)
	}
	call.ObservedAt = call.ObservedAt.Add(time.Nanosecond)
	if _, err := f.e.effects.verify(cell, f.e.phases); err == nil || err.Error() != "sink's original call prefix changed" {
		t.Fatalf("changed observation time: %v", err)
	}
}

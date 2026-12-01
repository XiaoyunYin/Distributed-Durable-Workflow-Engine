package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"durable-agent-execution-engine/internal/restoreledger"
)

func TestEachSinkCheckNamesItsFailedComparison(t *testing.T) {
	covered := map[string]bool{}
	for _, tc := range []struct {
		check, snapshot string
		mutate          func(*orphanFixture)
	}{
		{"relation_counts", "source", func(f *orphanFixture) { f.source.Calls = nil }},
		{"resource_id", "source", func(f *orphanFixture) { f.source.Resources[0].ResourceID = "foreign" }},
		{"revision", "source", func(f *orphanFixture) { f.source.Resources[0].Revision++ }},
		{"latest_fence", "source", func(f *orphanFixture) { f.source.Resources[0].LatestFence++ }},
		{"state_hash", "source", func(f *orphanFixture) { f.source.Resources[0].FinalStateHash = testDigest }},
		{"allocation_intent", "source", func(f *orphanFixture) { f.source.Allocations[0].IntentID = "foreign" }},
		{"allocation_grant", "source", func(f *orphanFixture) { f.source.Allocations[0].GrantHash = testDigest }},
		{"allocation_resource", "source", func(f *orphanFixture) { f.source.Allocations[0].ResourceID = "foreign" }},
		{"allocation_attempt", "source", func(f *orphanFixture) { f.source.Allocations[0].Attempt++ }},
		{"allocation_fence", "source", func(f *orphanFixture) { f.source.Allocations[0].Fence++ }},
		{"call_id", "source", func(f *orphanFixture) { f.source.Calls[0].CallID = 0 }},
		{"call_operation", "source", func(f *orphanFixture) { f.source.Calls[0].Operation = "lookup" }},
		{"call_outcome", "source", func(f *orphanFixture) { f.source.Calls[0].Outcome = "FOUND" }},
		{"call_attempt", "source", func(f *orphanFixture) { f.source.Calls[0].Attempt++ }},
		{"call_workflow", "source", func(f *orphanFixture) { f.source.Calls[0].WorkflowID = "foreign" }},
		{"call_logical_key", "source", func(f *orphanFixture) { f.source.Calls[0].LogicalKey = "foreign" }},
		{"call_intent", "source", func(f *orphanFixture) { f.source.Calls[0].IntentID = "foreign" }},
		{"call_resource", "source", func(f *orphanFixture) { f.source.Calls[0].ResourceID = "foreign" }},
		{"call_request_id", "source", func(f *orphanFixture) { f.source.Calls[0].RequestID = "" }},
		{"call_message_id", "source", func(f *orphanFixture) { f.source.Calls[0].MessageID = "" }},
		{"call_body_hash", "source", func(f *orphanFixture) { f.source.Calls[0].BodyHash = "malformed" }},
		{"call_connection_hash", "source", func(f *orphanFixture) { f.source.Calls[0].ConnectionHash = "malformed" }},
		{"call_observed_at", "source", func(f *orphanFixture) { f.source.Calls[0].ObservedAt = time.Time{} }},
		{"request_binding", "source", func(f *orphanFixture) { f.source.RequestBindings[0].BodyHash = f.source.Calls[0].BodyHash }},
		{"call_history", "final", func(f *orphanFixture) { f.final.Calls[0].MessageID = "foreign" }},
		{"call_order", "final", func(f *orphanFixture) { f.final.Calls[3].ObservedAt = f.final.Calls[0].ObservedAt }},
		{"receipt_call", "prewrite", func(f *orphanFixture) { f.pre.Calls[1].ResponseHash = nil }},
		{"receipt", "prewrite", func(f *orphanFixture) { f.pre.Receipts[0].ApplicationID = "foreign" }},
		{"journal", "final", func(f *orphanFixture) {
			f.final.Journal = slices.Clone(f.final.Journal)
			f.final.Journal[0].LogicalKey = "foreign"
		}},
		{"revision_chain", "prewrite", func(f *orphanFixture) { f.pre.Journal[0].OldRevision++ }},
	} {
		covered[tc.check] = true
		t.Run(tc.check, func(t *testing.T) {
			f := makeOrphanFixture()
			if err := verifySourceSink(f.source, f.hold); err != nil {
				t.Fatal(err)
			}
			if _, _, err := verifyRetainedSink(f.source, f.pre, f.final, f.hold, f.apply.Receipt, f.end.Attempts[1]); err != nil {
				t.Fatal(err)
			}
			tc.mutate(&f)
			_, _, err := verifyRetainedSink(f.source, f.pre, f.final, f.hold, f.apply.Receipt, f.end.Attempts[1])
			var failure *sinkCheckFailure
			if !errors.As(err, &failure) || failure.Check != tc.check || failure.Shape.Snapshot != tc.snapshot ||
				!validSinkFailureShape(failure.Check, &failure.Shape) {
				t.Fatalf("check %s on %s: %v", tc.check, tc.snapshot, err)
			}
			if !slices.Contains(sinkCheckNames, tc.check) {
				t.Fatal("check is outside the receipt allowlist")
			}
		})
	}
	for _, name := range sinkCheckNames {
		if !covered[name] {
			t.Errorf("missing mutation for %s", name)
		}
	}
}

func TestSinkFailureShapeIsIndexedBoundAndRedacted(t *testing.T) {
	f := makeOrphanFixture()
	call := f.source.Calls[0]
	f.source.RequestBindings[0].BodyHash = call.BodyHash
	dir := t.TempDir()
	err := driveObservedDrill(t.Context(), dir, "q1", func(_ context.Context, phase drillStep) error {
		if phase == stepMarkers {
			return &observedToolFailure{argv: []string{"j7-media", "orphan-source"}, err: verifySourceSink(f.source, f.hold)}
		}
		return nil
	})
	var failure *sinkCheckFailure
	if !errors.As(err, &failure) || failure.Check != "request_binding" {
		t.Fatalf("media stage lost the sink failure: %v", err)
	}
	var log bytes.Buffer
	if err := printStageFailure(dir, &log); err != nil {
		t.Fatal(err)
	}
	_, index, err := captureIndex(dir, evidenceIndex{Revision: strings.Repeat("a", 40), Run: 123,
		Attempt: 1, Campaign: "sink-check", Drill: "q1"})
	if err != nil {
		t.Fatal(err)
	}
	rawBundle, err := openBundle(dir, index)
	if err != nil {
		t.Fatal(err)
	}
	dest := filepath.Join(t.TempDir(), "public")
	published, err := publishBundle(rawBundle, dest)
	if err != nil {
		t.Fatal(err)
	}
	public, err := openBundle(dest, published)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := public.read(controllerFailureFile)
	if err != nil || checkedControllerFailure(raw) != nil || !bytes.Contains(log.Bytes(), raw) {
		t.Fatalf("receipt was not published and printed: %v", err)
	}
	var got controllerFailure
	var stage stageFailure
	if err := errors.Join(public.decode(controllerFailureFile, &got), public.decode(stageFailureFile, &stage)); err != nil {
		t.Fatal(err)
	}
	if got.Check != "request_binding" || !validSinkFailureShape(got.Check, got.SinkShape) ||
		got.SinkShape.Counts != expectedSinkCounts("source") || len(got.SinkShape.Checks) != 25 ||
		got.SinkShape.Revision == nil || *got.SinkShape.Revision != 0 ||
		got.SinkShape.LatestFence == nil || *got.SinkShape.LatestFence != 1 ||
		stage.ControllerFailureSHA != restoreledger.SHA256(raw) || len(public.index.Withheld) != 0 {
		t.Fatalf("incorrect retained shape or stage link: %+v %+v", got, got.SinkShape)
	}
	for _, value := range []string{call.RequestID, call.MessageID, call.BodyHash, call.ConnectionHash, f.hold.Intent, f.hold.GrantSHA} {
		if bytes.Contains(raw, []byte(value)) || strings.Contains(log.String(), value) {
			t.Fatal("a raw identifier or digest was retained")
		}
	}
	for _, mutation := range []struct{ name, from, to string }{
		{"unknown check", `"check":"request_binding"`, `"check":"foreign_check"`},
		{"extra field", `"check":"request_binding"`, `"unexpected":"private","check":"request_binding"`},
		{"unknown shape comparison", `"request_binding":false`, `"request_binding":false,"foreign_check":false`},
		{"oversized counter", `"latest_fence":1`, `"latest_fence":123456789`},
	} {
		t.Run(mutation.name, func(t *testing.T) {
			bad := bytes.Replace(raw, []byte(mutation.from), []byte(mutation.to), 1)
			if bytes.Equal(bad, raw) || checkedControllerFailure(bad) == nil {
				t.Fatal("controller accepted invalid shape evidence")
			}
		})
	}
	var parsed any
	if err := json.Unmarshal(raw, &parsed); err != nil || !safeEvidenceValue(parsed) {
		t.Fatal("shape failed the credential scan")
	}
}

func TestSinkFailureOmitsUnregisteredCounterValues(t *testing.T) {
	f := makeOrphanFixture()
	r := &f.source.Resources[0]
	r.Revision, r.LatestFence = 900000, -1
	var failure *sinkCheckFailure
	if err := verifySourceSink(f.source, f.hold); !errors.As(err, &failure) ||
		failure.Shape.Revision != nil || failure.Shape.LatestFence != nil ||
		failure.Shape.Checks["revision"] || failure.Shape.Checks["latest_fence"] {
		t.Fatalf("out-of-range counter was reported as a public value: %v", err)
	}
}

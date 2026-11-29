package main

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"durable-agent-execution-engine/internal/effects/k6sink"
	"durable-agent-execution-engine/internal/k6receipt"
	"durable-agent-execution-engine/internal/restoreledger"
)

var sinkCheckNames = strings.Fields(`
	relation_counts resource_id revision latest_fence state_hash
	allocation_intent allocation_grant allocation_resource allocation_attempt allocation_fence
	call_id call_operation call_outcome call_attempt call_workflow call_logical_key call_intent call_resource
	call_request_id call_message_id call_body_hash call_connection_hash call_observed_at
	request_binding call_history call_order receipt_call receipt journal revision_chain
`)

type sinkRelationCounts struct {
	Resources       int `json:"resources"`
	Allocations     int `json:"allocations"`
	Calls           int `json:"calls"`
	Receipts        int `json:"receipts"`
	Journal         int `json:"journal"`
	RequestBindings int `json:"request_bindings"`
}

type sinkFailureShape struct {
	Snapshot    string             `json:"snapshot"`
	Counts      sinkRelationCounts `json:"counts"`
	Checks      map[string]bool    `json:"checks"`
	Revision    *int64             `json:"revision,omitempty"`
	LatestFence *int64             `json:"latest_fence,omitempty"`
}

type sinkCheckFailure struct {
	Check string
	Shape sinkFailureShape
}

func (f *sinkCheckFailure) Error() string {
	return fmt.Sprintf("E1 %s sink check failed: %s", f.Shape.Snapshot, f.Check)
}

func expectedSinkCounts(snapshot string) sinkRelationCounts {
	switch snapshot {
	case "source":
		return sinkRelationCounts{Resources: 1, Allocations: 1, Calls: 1, RequestBindings: 1}
	case "prewrite":
		return sinkRelationCounts{Resources: 1, Allocations: 1, Calls: 2, Receipts: 1, Journal: 1, RequestBindings: 2}
	case "final":
		return sinkRelationCounts{Resources: 1, Allocations: 2, Calls: 4, Receipts: 1, Journal: 1, RequestBindings: 4}
	default:
		return sinkRelationCounts{}
	}
}

func smallSinkCounter(n int64) bool { return n >= 0 && n <= 16 }

func assessSink(snapshot string, s k6sink.Snapshot) *sinkCheckFailure {
	f := &sinkCheckFailure{Shape: sinkFailureShape{Snapshot: snapshot, Checks: map[string]bool{},
		Counts: sinkRelationCounts{Resources: len(s.Resources), Allocations: len(s.Allocations), Calls: len(s.Calls),
			Receipts: len(s.Receipts), Journal: len(s.Journal), RequestBindings: len(s.RequestBindings)}}}
	if len(s.Resources) == 1 {
		r := s.Resources[0]
		if smallSinkCounter(r.Revision) {
			f.Shape.Revision = &r.Revision
		}
		if smallSinkCounter(r.LatestFence) {
			f.Shape.LatestFence = &r.LatestFence
		}
	}
	f.check("relation_counts", f.Shape.Counts == expectedSinkCounts(snapshot))
	return f
}

func (f *sinkCheckFailure) check(name string, ok bool) {
	if prev, exists := f.Shape.Checks[name]; exists {
		ok = prev && ok
	}
	f.Shape.Checks[name] = ok
	if !ok && f.Check == "" {
		f.Check = name
	}
}

func (f *sinkCheckFailure) err() error {
	if f.Check != "" {
		return f
	}
	return nil
}

func (f *sinkCheckFailure) checkResource(r k6sink.ResourceState, resource string, revision, fence int64, initial, final string) {
	f.check("resource_id", r.ResourceID == resource)
	f.check("revision", r.InitialRevision == 0 && r.Revision == revision)
	f.check("latest_fence", r.LatestFence == fence)
	f.check("state_hash", restoreledger.IsSHA256(r.InitialStateHash) && r.InitialStateHash == initial &&
		restoreledger.IsSHA256(r.FinalStateHash) && r.FinalStateHash == final)
}

func (f *sinkCheckFailure) checkAllocation(a k6sink.Allocation, hold effectAtCut, attempt, fence int64) {
	f.check("allocation_intent", a.IntentID == hold.Intent)
	f.check("allocation_grant", a.GrantHash == hold.GrantSHA)
	f.check("allocation_resource", a.ResourceID == hold.Resource)
	f.check("allocation_attempt", a.Attempt == attempt)
	f.check("allocation_fence", a.Fence == fence)
}

func (f *sinkCheckFailure) checkCall(c k6sink.Call, hold effectAtCut, attempt int64, operation, outcome string) {
	f.check("call_id", c.CallID > 0)
	f.check("call_operation", c.Operation == operation)
	f.check("call_outcome", c.Outcome == outcome)
	f.check("call_attempt", c.Attempt == attempt)
	f.check("call_workflow", c.WorkflowID == hold.Attempt.WorkflowID)
	f.check("call_logical_key", c.LogicalKey == hold.LogicalKey)
	f.check("call_intent", c.IntentID == hold.Intent)
	f.check("call_resource", c.ResourceID == hold.Resource)
	f.check("call_request_id", c.RequestID != "")
	f.check("call_message_id", c.MessageID != "")
	f.check("call_body_hash", restoreledger.IsSHA256(c.BodyHash))
	f.check("call_connection_hash", restoreledger.IsSHA256(c.ConnectionHash))
	f.check("call_observed_at", !c.ObservedAt.IsZero())
}

func verifySourceSink(s k6sink.Snapshot, hold effectAtCut) error {
	f := assessSink("source", s)
	if f.Check != "" {
		return f
	}
	r := s.Resources[0]
	f.checkResource(r, hold.Resource, 0, hold.Fence, r.InitialStateHash, r.InitialStateHash)
	f.checkAllocation(s.Allocations[0], hold, 1, hold.Fence)
	f.checkCall(s.Calls[0], hold, 1, "allocate", "ALLOCATED")
	f.checkBindings(s)
	f.check("revision_chain", s.CheckRevisionChain() == nil)
	return f.err()
}

func (f *sinkCheckFailure) checkBindings(s k6sink.Snapshot) {
	for _, c := range s.Calls {
		f.check("request_binding", slices.ContainsFunc(s.RequestBindings, func(b k6sink.RequestBinding) bool {
			return b.MatchesCall(c)
		}))
	}
}

func matchingReceiptCall(call k6sink.Call, receipt k6receipt.Receipt) bool {
	raw, _ := json.Marshal(receipt)
	return call.ApplicationID != nil && *call.ApplicationID == receipt.ApplicationID &&
		call.ResponseHash != nil && *call.ResponseHash == restoreledger.SHA256(raw)
}

func verifyRetainedSink(source, prewrite, final k6sink.Snapshot, hold effectAtCut, receipt k6receipt.Receipt,
	replacement orphanAttempt) (k6sink.Call, k6sink.Call, error) {
	if err := verifySourceSink(source, hold); err != nil {
		return k6sink.Call{}, k6sink.Call{}, err
	}
	if err := verifyPrewriteSink(source, prewrite, hold, receipt); err != nil {
		return k6sink.Call{}, k6sink.Call{}, err
	}
	f := assessSink("final", final)
	if f.Check != "" {
		return k6sink.Call{}, k6sink.Call{}, f
	}
	original, lookup := final.Calls[1], final.Calls[3]
	old := prewrite.Resources[0]
	f.checkResource(final.Resources[0], hold.Resource, 1, replacement.Fence, old.InitialStateHash, old.FinalStateHash)
	f.checkAllocation(final.Allocations[0], hold, 1, hold.Fence)
	f.checkAllocation(final.Allocations[1], hold, replacement.Attempt, replacement.Fence)
	f.check("call_history", sameSinkCall(prewrite.Calls[0], final.Calls[0]) && sameSinkCall(prewrite.Calls[1], original))
	f.checkCall(final.Calls[2], hold, 2, "allocate", "ALLOCATED")
	f.checkCall(lookup, hold, 2, "lookup", "FOUND")
	for i := 1; i < len(final.Calls); i++ {
		prev, call := final.Calls[i-1], final.Calls[i]
		f.check("call_order", call.CallID > prev.CallID && !call.ObservedAt.Before(prev.ObservedAt))
	}
	f.checkBindings(final)
	f.check("receipt_call", matchingReceiptCall(lookup, receipt))
	f.check("receipt", final.Receipts[0] == receipt)
	mutation := final.Journal[0]
	f.check("journal", mutation == prewrite.Journal[0] && mutation.IntentID == hold.Intent && mutation.LogicalKey == hold.LogicalKey)
	f.check("revision_chain", final.CheckRevisionChain() == nil)
	return original, lookup, f.err()
}

func verifyPrewriteSink(source, prewrite k6sink.Snapshot, hold effectAtCut, receipt k6receipt.Receipt) error {
	f := assessSink("prewrite", prewrite)
	if f.Check != "" {
		return f
	}
	r := prewrite.Resources[0]
	f.checkResource(r, hold.Resource, 1, hold.Fence, source.Resources[0].InitialStateHash, r.FinalStateHash)
	f.checkAllocation(prewrite.Allocations[0], hold, 1, hold.Fence)
	f.check("call_history", sameSinkCall(source.Calls[0], prewrite.Calls[0]))
	original := prewrite.Calls[1]
	f.checkCall(original, hold, 1, "apply", "APPLIED")
	f.checkBindings(prewrite)
	f.check("receipt_call", matchingReceiptCall(original, receipt))
	f.check("receipt", prewrite.Receipts[0] == receipt)
	f.check("revision_chain", prewrite.CheckRevisionChain() == nil)
	return f.err()
}

func validSinkFailureShape(check string, shape *sinkFailureShape) bool {
	if shape == nil || !slices.Contains([]string{"source", "prewrite", "final"}, shape.Snapshot) {
		return false
	}
	for _, c := range []int{shape.Counts.Resources, shape.Counts.Allocations, shape.Counts.Calls,
		shape.Counts.Receipts, shape.Counts.Journal, shape.Counts.RequestBindings} {
		if c < 0 {
			return false
		}
	}
	for _, n := range []*int64{shape.Revision, shape.LatestFence} {
		if n != nil && (shape.Counts.Resources != 1 || !smallSinkCounter(*n)) {
			return false
		}
	}
	for name := range shape.Checks {
		if !slices.Contains(sinkCheckNames, name) {
			return false
		}
	}
	passed, present := shape.Checks[check]
	countsOK, assessed := shape.Checks["relation_counts"]
	return present && !passed && assessed && countsOK == (shape.Counts == expectedSinkCounts(shape.Snapshot)) &&
		(countsOK || (check == "relation_counts" && len(shape.Checks) == 1))
}

package j10promotion

import (
	"crypto/ed25519"
	"encoding/hex"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"time"

	"durable-agent-execution-engine/internal/effects/k6sink"
	"durable-agent-execution-engine/internal/k6receipt"
	"durable-agent-execution-engine/internal/restoreledger"
)

type Effects struct {
	Schema string       `json:"schema"`
	Trial  *EffectTrial `json:"trial,omitempty"`
}
type EffectTrial struct {
	PublicKey     string          `json:"receipt_public_key"`
	Original      k6receipt.Proof `json:"original"`
	OriginalClaim k6receipt.Claim `json:"original_receipt_claim"`
	Lookup        k6receipt.Proof `json:"lookup"`
	LookupClaim   k6receipt.Claim `json:"lookup_receipt_claim"`
	Before        k6sink.Snapshot `json:"retained_before"`
	After         k6sink.Snapshot `json:"retained_after"`
}

type effectResult struct {
	Admissions int  `json:"admitted_applications"`
	Mutations  int  `json:"physical_mutations"`
	Receipts   int  `json:"receipts"`
	Duplicate  bool `json:"duplicate_effect_admission"`
}

func (e Effects) verify(c Cell, p Phases) (effectResult, error) {
	var out effectResult
	if e.Schema != "j10.effects.v1" || (e.Trial != nil) != c.lost() {
		return out, errors.New("effect trial does not match the lost-takeover case")
	}
	if e.Trial == nil {
		return out, nil
	}
	t := e.Trial
	key, err := hex.DecodeString(t.PublicKey)
	if err != nil || len(key) != ed25519.PublicKeySize ||
		t.Original.Operation != "apply" || t.Lookup.Operation != "lookup" ||
		!k6receipt.Verify(key, t.OriginalClaim, t.Original) || !k6receipt.Verify(key, t.LookupClaim, t.Lookup) ||
		t.Original.Receipt != t.Lookup.Receipt || t.OriginalClaim.NodeID != "dur053.cooperating" ||
		t.LookupClaim.NodeID != t.OriginalClaim.NodeID || t.LookupClaim.Iteration != t.OriginalClaim.Iteration ||
		t.LookupClaim.Attempt < t.OriginalClaim.Attempt || t.LookupClaim.Fence < t.OriginalClaim.Fence || t.OriginalClaim.Attempt <= 0 || t.OriginalClaim.Fence <= 0 {
		return out, errors.New("cooperating effect lacks verified original and replay receipt identities")
	}
	r := t.Original.Receipt
	if r.ResourceID == "" || r.LogicalKey == "" || r.IntentID == "" || r.WorkflowID == "" || r.ApplicationID == "" || r.ExpectedRevision != 0 || r.AppliedRevision != 1 ||
		len(t.Before.Resources) != 1 || len(t.After.Resources) != 1 || t.Before.Resources[0].ResourceID != r.ResourceID ||
		t.After.Resources[0].ResourceID != r.ResourceID || t.Before.Resources[0].InitialRevision != 0 ||
		t.Before.Resources[0].InitialStateHash != t.After.Resources[0].InitialStateHash ||
		t.Before.CheckApplications(1) != nil || t.Before.CheckRevisionChain() != nil ||
		len(t.Before.Receipts) != 1 || t.Before.Receipts[0] != r || !slices.Contains(t.After.Receipts, r) ||
		len(t.After.Journal) < 1 || t.Before.Journal[0] != t.After.Journal[0] || t.After.CheckRevisionChain() != nil {
		return out, errors.New("retained effect sink chain does not join the original signed receipt")
	}
	for _, m := range t.After.Journal {
		if m.ResourceID != r.ResourceID || m.LogicalKey != r.LogicalKey || m.IntentID != r.IntentID {
			return out, errors.New("unexpected effect mutation outside the sealed logical scope")
		}
	}
	applications := map[string]bool{}
	for _, receipt := range t.After.Receipts {
		if receipt.WorkflowID != r.WorkflowID || receipt.LogicalKey != r.LogicalKey || receipt.IntentID != r.IntentID ||
			receipt.ResourceID != r.ResourceID || receipt.ApplicationID == "" || applications[receipt.ApplicationID] {
			return out, errors.New("unbound or duplicate receipt row identity")
		}
		applications[receipt.ApplicationID] = true
	}
	beforeCalls, err := checkEffectCalls(t.Before.Calls, r)
	if err != nil || beforeCalls != 1 || !hasReceiptCall(t.Before.Calls, t.OriginalClaim, "apply", "APPLIED", r, p.Clock.UTC, p.wall(p.KillNS)) {
		return out, errors.New("sink does not prove exactly one original admission")
	}
	out.Admissions, err = checkEffectCalls(t.After.Calls, r)
	if err != nil || out.Admissions < 1 || len(t.After.Calls) <= len(t.Before.Calls) ||
		!hasReceiptCall(t.After.Calls[len(t.Before.Calls):], t.LookupClaim, "lookup", "FOUND", r, p.wall(p.SwitchNS), p.wall(p.ReconcileNS)) {
		return out, errors.New("sink lacks the original admission and observed replacement lookup")
	}
	for i, old := range t.Before.Calls {
		if !reflect.DeepEqual(old, t.After.Calls[i]) {
			return out, errors.New("sink's original call prefix changed")
		}
	}
	out.Mutations, out.Receipts = len(t.After.Journal), len(t.After.Receipts)
	out.Duplicate = max(out.Admissions, out.Mutations, out.Receipts) > 1
	return out, nil
}

func hasReceiptCall(calls []k6sink.Call, claim k6receipt.Claim, op, outcome string, r k6receipt.Receipt, from, to time.Time) bool {
	data, _ := json.Marshal(r)
	digest := restoreledger.SHA256(data)
	return slices.ContainsFunc(calls, func(c k6sink.Call) bool {
		return c.Operation == op && c.Outcome == outcome && c.Attempt == claim.Attempt &&
			c.ApplicationID != nil && *c.ApplicationID == r.ApplicationID && c.ResponseHash != nil && *c.ResponseHash == digest &&
			!c.ObservedAt.Before(from) && !c.ObservedAt.After(to)
	})
}

func checkEffectCalls(calls []k6sink.Call, r k6receipt.Receipt) (applied int, err error) {
	var last int64
	var at time.Time
	seen := map[string]bool{}
	for _, c := range calls {
		if c.CallID <= last || c.ResourceID != r.ResourceID || c.WorkflowID != r.WorkflowID || c.LogicalKey != r.LogicalKey ||
			c.IntentID != r.IntentID || c.RequestID == "" || c.ObservedAt.IsZero() || c.ObservedAt.Before(at) ||
			!restoreledger.IsSHA256(c.BodyHash) || !restoreledger.IsSHA256(c.ConnectionHash) {
			return 0, errors.New("invalid effect call provenance")
		}
		last, at = c.CallID, c.ObservedAt
		switch {
		case c.Operation == "apply" && c.Outcome == "APPLIED":
			if c.ApplicationID == nil || *c.ApplicationID == "" || seen[c.RequestID] {
				return 0, errors.New("admission has no unique application request identity")
			}
			seen[c.RequestID] = true
			applied++
		}
	}
	return applied, nil
}

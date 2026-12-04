package j7fences

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"
	"time"

	"durable-agent-execution-engine/internal/restoreledger"
	"durable-agent-execution-engine/internal/state"
)

func TestPromotionOwnerKeepsDeniedAndAliasedReferences(t *testing.T) {
	j := journalFixture()
	scope := Scope{Namespace: "j10", Workflow: "fence", Node: "pure.echo", Partition: 3}
	f := &fakeOwner{t: t, j: j, reads: 2, lease: Lease{Owner: "original-owner", Epoch: 3, Expires: utcFixture.Add(-time.Second)},
		workflow: Workflow{scope.Workflow, scope.Namespace, scope.Partition, state.StateRunnable, 1}}
	p := &Probe{journal: j, save: j.save, repo: f, read: func(_ context.Context, got Scope, _ bool) (sample, error) {
		return newSample(j, got, map[string]any{"workflow": f.workflow, "lease": f.lease, "attempts": []Attempt{}, "result_evidence": []json.RawMessage{}, "history": f.history}), nil
	}}
	base := f.lease.ref(scope.Partition)
	acquire, err := p.AcquirePromotionLease(t.Context(), scope, j.header.Target, "reissue", "restored-owner", probeLease)
	if err != nil || acquire.Epoch != base.Epoch+1 {
		t.Fatal(acquire, err)
	}
	denied, err := p.ChallengePromotionOwner(t.Context(), scope, dbTarget, base, "stale", func(string) {})
	if err != nil || denied.Before.RowsSHA != denied.After.RowsSHA || j.outcomes[1].Code != "LEASE_NOT_OWNED" {
		t.Fatal(denied, err)
	}
	// A complete lost reference can alias the newly reissued lease. Preserve
	// the actual store result so the verifier can flag it.
	alias := f.lease.ref(scope.Partition)
	applied, err := p.ChallengePromotionOwner(t.Context(), scope, dbTarget, alias, "lost-same", func(string) {})
	if err != nil || applied.After.Revision != applied.Before.Revision+1 || applied.After.RowsSHA == applied.Before.RowsSHA ||
		j.outcomes[2].Disposition != restoreledger.Acknowledged || j.sends[2].Lease == nil || *j.sends[2].Lease != alias {
		t.Fatal(applied, err, j.outcomes)
	}
}

func TestPromotionTokenRetentionVerifiesExactCredential(t *testing.T) {
	raw := "old-fixture-token"
	old := PromotionClaim{Ref: restoreledger.ClaimRef{NodeID: "pure.echo", Attempt: 1, TokenSHA256: restoreledger.SHA256([]byte(raw))}, Token: raw}
	fresh := old
	fresh.Token = "new-fixture-token"
	if err := RetainPromotionTokens(t.TempDir(), old, fresh); err == nil {
		t.Fatal("unmatched credential was retained")
	}
	fresh.Ref.TokenSHA256 = restoreledger.SHA256([]byte(fresh.Token))
	// The production retention path needs Linux directory fsync. The public
	// projection masks the token on all platforms.
	b, err := json.Marshal(fresh)
	if err != nil || !bytes.Contains(b, []byte(fresh.Ref.TokenSHA256)) || bytes.Contains(b, []byte(fresh.Token)) {
		t.Fatal(string(b), err)
	}
}

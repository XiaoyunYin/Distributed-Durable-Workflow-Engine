package main

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"
	"time"

	"durable-agent-execution-engine/internal/j7fences"
	"durable-agent-execution-engine/internal/restoreledger"
	"durable-agent-execution-engine/internal/state"
)

type promotionOwnerChallengeFunc func(restoreledger.LeaseRef, string)

func (f promotionOwnerChallengeFunc) ChallengePromotionOwner(_ context.Context, _ j7fences.Scope,
	_ j7fences.Database, ref restoreledger.LeaseRef, id string, _ func(string)) (j7fences.PromotionMutation, error) {
	f(ref, id)
	return j7fences.PromotionMutation{}, nil
}

func TestR511SchedulerAgentRetainsSavedReference(t *testing.T) {
	old := state.Lease{PartitionID: 2, OwnerID: state.NewID(), Epoch: 2, LeaseNonce: state.NewID(), LeaseExpiresAt: time.Now().Add(time.Minute)}
	fresh := old
	fresh.LeaseNonce = state.NewID()
	var wire, requests bytes.Buffer
	for _, lease := range []state.Lease{old, fresh} {
		if err := json.NewEncoder(&wire).Encode(schedulerResponse{Lease: lease, Acquired: true}); err != nil {
			t.Fatal(err)
		}
	}
	agent := schedulerAgent{id: schedulerIdentity{Owner: old.OwnerID, Process: "same-process"},
		dec: json.NewDecoder(&wire), enc: json.NewEncoder(&requests)}
	saved, ok, err := agent.acquire("source", old.PartitionID, old.OwnerID, time.Minute)
	if err != nil || !ok || saved.Ref() != old.Ref() {
		t.Fatalf("source response lost the issued lease: %+v, %v", saved, err)
	}
	reissue, ok, err := agent.acquire("target", fresh.PartitionID, fresh.OwnerID, time.Minute)
	if err != nil || !ok || reissue.Ref() != fresh.Ref() {
		t.Fatalf("target response lost the issued lease: %+v, %v", reissue, err)
	}
	d := promotionCell{lostLease: saved, freshLease: reissue}
	expected := map[string]restoreledger.LeaseRef{
		"stale-owner": restoreledger.LeaseRef(old.Ref()),
		"fresh-owner": restoreledger.LeaseRef(fresh.Ref()),
	}
	challenge := promotionOwnerChallengeFunc(func(ref restoreledger.LeaseRef, id string) {
		if ref != expected[id] {
			t.Fatalf("%s substituted the queued lease reference", id)
		}
		delete(expected, id)
	})
	if err := d.challengeOwnerWrites(t.Context(), challenge, restoreledger.LeaseRef(saved.Ref())); err != nil || len(expected) != 0 {
		t.Fatalf("did not challenge both exact references: %v", err)
	}
}

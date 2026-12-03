package api

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"durable-agent-execution-engine/internal/state"
)

type leaseNonceRepository struct {
	*identityRepository
	presented state.LeaseRef
}

func (f *leaseNonceRepository) CreateApprovalIntent(_ context.Context, input state.ApprovalIntentInput) (state.ApprovalIntent, error) {
	f.presented = input.Lease
	return state.ApprovalIntent{}, state.ErrLeaseNotOwned
}

func (f *leaseNonceRepository) ApplyApproval(_ context.Context, input state.ApplyApprovalInput) (state.ApprovalGrant, error) {
	f.presented = input.Lease
	return state.ApprovalGrant{}, state.ErrLeaseNotOwned
}

func (f *leaseNonceRepository) ApplyCancellationRequest(_ context.Context, ref state.LeaseRef, _, _ string) (state.Workflow, error) {
	f.presented = ref
	return state.Workflow{}, state.ErrLeaseNotOwned
}

func TestR511HTTPLeaseNonce(t *testing.T) {
	repo := &leaseNonceRepository{identityRepository: newJ12Repository().identityRepository}
	handler := NewServer(repo).Handler()
	const nonce = "57fff958-feda-4c33-83aa-7b5daa7d90cb"
	const base = `{"owner_id":"owner","partition_id":2,"epoch":1,"actor_id":"scheduler"`
	want := state.LeaseRef{OwnerID: "owner", PartitionID: 2, Epoch: 1, LeaseNonce: nonce}
	for _, route := range []struct{ path, body string }{
		{"/v1/workflows/w/nodes/n/iterations/0/approval", ""},
		{"/v1/approvals/a/apply", `,"intent_id":"a","workflow_id":"w","node_id":"n"`},
		{"/v1/cancellations/c/apply", ""},
	} {
		for _, tc := range []struct {
			field, code string
			status      int
			expected    state.LeaseRef
		}{
			{"", "INVALID_REQUEST", http.StatusBadRequest, state.LeaseRef{}},
			{`,"lease_nonce":"malformed"`, "INVALID_REQUEST", http.StatusBadRequest, state.LeaseRef{}},
			{`,"lease_nonce":"` + nonce + `"`, "STALE_LEASE", http.StatusConflict, want},
		} {
			repo.presented = state.LeaseRef{}
			res := j12Request(handler, "POST", route.path, "", base+route.body+tc.field+"}")
			if res.Code != tc.status || !strings.Contains(res.Body.String(), tc.code) || repo.presented != tc.expected {
				t.Fatalf("%s field %q: lease wire check got %d %s, ref %+v", route.path, tc.field, res.Code, res.Body, repo.presented)
			}
		}
	}
}

package state

import (
	"testing"
	"time"
)

func TestR511LeaseIdentity(t *testing.T) {
	now := time.Unix(1000, 0)
	// Restore the same expired prefix twice and issue the same owner and epoch.
	prefix := Lease{PartitionID: 2, OwnerID: NewID(), Epoch: 1, LeaseNonce: NewID(), LeaseExpiresAt: now}
	owner := NewID()
	issue := func(from Lease) Lease {
		t.Helper()
		issued, acquired, err := issueLease(from, owner, now, time.Minute)
		if err != nil || !acquired || !ValidLeaseNonce(issued.LeaseNonce) {
			t.Fatalf("issue = %+v, %v, %v", issued, acquired, err)
		}
		return issued
	}
	lost, fresh := issue(prefix), issue(prefix)
	if lost.Epoch != 2 || fresh.Epoch != lost.Epoch || fresh.OwnerID != lost.OwnerID || fresh.LeaseNonce == lost.LeaseNonce {
		t.Fatal("equal owner and epoch across histories must have distinct nonce")
	}
	if retried := issue(fresh); retried.Ref() != fresh.Ref() {
		t.Fatal("live retry changed the issued reference")
	}
	held, acquired, err := issueLease(fresh, NewID(), now, time.Minute)
	if err != nil || acquired || held.OwnerID != fresh.OwnerID || held.LeaseNonce != "" {
		t.Fatalf("losing acquisition returned authority: %+v %v %v", held, acquired, err)
	}
	released := Lease{PartitionID: fresh.PartitionID, Epoch: fresh.Epoch}
	if reissued := issue(released); reissued.Epoch != fresh.Epoch+1 || reissued.LeaseNonce == fresh.LeaseNonce {
		t.Fatal("released lease did not start a new lifetime")
	}
}

func TestR511LeaseAuthorization(t *testing.T) {
	now := time.Unix(1000, 0)
	live := Lease{PartitionID: 2, OwnerID: NewID(), Epoch: 2, LeaseNonce: NewID(), LeaseExpiresAt: now.Add(time.Minute)}
	for _, tc := range []struct {
		name    string
		alter   func(*LeaseRef)
		allowed bool
	}{
		{"fresh", func(*LeaseRef) {}, true},
		{"lost lifetime", func(r *LeaseRef) { r.LeaseNonce = NewID() }, false},
		{"missing nonce", func(r *LeaseRef) { r.LeaseNonce = "" }, false},
		{"wrong epoch", func(r *LeaseRef) { r.Epoch-- }, false},
		{"wrong owner", func(r *LeaseRef) { r.OwnerID = NewID() }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ref := live.Ref()
			tc.alter(&ref)
			if allowed := leaseAuthorizes(ref, &live.OwnerID, live.Epoch, &live.LeaseNonce, &live.LeaseExpiresAt, now); allowed != tc.allowed {
				t.Fatalf("lease authorization = %t, want %t", allowed, tc.allowed)
			}
		})
	}
	if leaseAuthorizes(live.Ref(), &live.OwnerID, live.Epoch, &live.LeaseNonce, &live.LeaseExpiresAt, live.LeaseExpiresAt) {
		t.Fatal("lease authorized at its deadline")
	}
}

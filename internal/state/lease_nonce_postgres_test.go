package state

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func TestR511LeaseLifecyclePostgres(t *testing.T) {
	// A broken renewal can persist a nonce that none of this test's references
	// can release. Drop a private database so the mutation cannot leave a live
	// lease in the database used by the restored baseline.
	store := newMigratedTestStore(t, integrationDatabaseURL(t), "r511_")
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	owner := NewID()
	original, acquired, err := acquireTestLease(ctx, store, owner)
	if err != nil || !acquired {
		t.Fatalf("initial acquire: %+v %v", original, err)
	}
	retry, acquired, err := store.AcquireLease(ctx, original.PartitionID, owner, 2*time.Minute)
	if err != nil || !acquired || retry.Ref() != original.Ref() {
		t.Fatalf("lost-ACK retry changed lease identity: %+v %v", retry, err)
	}
	renewed, err := store.RenewLease(ctx, original.Ref(), 3*time.Minute)
	if err != nil || renewed.Ref() != original.Ref() || !renewed.LeaseExpiresAt.After(retry.LeaseExpiresAt) {
		t.Fatalf("renew changed lease identity: %+v %v", renewed, err)
	}
	if _, err := store.RenewLease(ctx, original.Ref(), 3*time.Minute); err != nil {
		t.Fatalf("renewed reference stopped authorizing: %v", err)
	}
	loser, acquired, err := store.AcquireLease(ctx, original.PartitionID, NewID(), time.Minute)
	if err != nil || acquired || loser.LeaseNonce != "" {
		t.Fatalf("losing acquire exposed authority: %+v %v", loser, err)
	}
	if err := store.ReleaseLease(ctx, loser.Ref()); !errors.Is(err, ErrLeaseNotOwned) {
		t.Fatalf("loser used held lease: %v", err)
	}

	if _, err := store.Pool().Exec(ctx, `UPDATE engine.partition_leases SET lease_expires_at=clock_timestamp()
        WHERE partition_id=$1`, original.PartitionID); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RenewLease(ctx, original.Ref(), time.Minute); !errors.Is(err, ErrLeaseNotOwned) {
		t.Fatalf("expired reference renewed: %v", err)
	}
	abort := errors.New("abort before commit")
	var uncommitted string
	failed, acquired, err := store.acquireLease(ctx, original.PartitionID, owner, time.Minute, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, `SELECT lease_nonce::text FROM engine.partition_leases WHERE partition_id=$1`,
			original.PartitionID).Scan(&uncommitted); err != nil {
			return err
		}
		return abort
	})
	if !errors.Is(err, abort) || acquired || failed != (Lease{}) || uncommitted == original.LeaseNonce {
		t.Fatalf("aborted acquisition disclosed a reference: %+v %v", failed, err)
	}
	current, acquired, err := store.AcquireLease(ctx, original.PartitionID, owner, time.Minute)
	if err != nil || !acquired || current.Epoch != original.Epoch+1 ||
		current.LeaseNonce == original.LeaseNonce || current.LeaseNonce == uncommitted {
		t.Fatalf("same-owner acquisition after expiry and rollback: %+v %v", current, err)
	}
	released := current
	if err := store.ReleaseLease(ctx, released.Ref()); err != nil {
		t.Fatal(err)
	}
	current, acquired, err = store.AcquireLease(ctx, original.PartitionID, owner, time.Minute)
	if err != nil || !acquired || current.Epoch != released.Epoch+1 || current.LeaseNonce == released.LeaseNonce {
		t.Fatalf("same-owner acquisition after release: %+v %v", current, err)
	}
}

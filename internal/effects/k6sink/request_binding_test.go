package k6sink

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestAllocationWritesOperationScopedRequestBinding(t *testing.T) {
	tx := &recordedAllocationTx{}
	now := time.Now()
	auth := authorization{deadline: now.Add(time.Minute), sinkCutoff: now.Add(time.Minute)}
	bodyHash := hash([]byte("allocated request fixture"))
	delivery := delivery{operation: "allocate", bodyHash: bodyHash, cooperating: true, auth: auth,
		request: Request{RequestID: "alloc-1", Attempt: 1, ResourceID: "fixture-resource"}}

	result, err := perform(t.Context(), tx, delivery, func(context.Context) (authorization, error) { return auth, nil })
	if err != nil || result.outcome != "ALLOCATED" || tx.fence != 1 {
		t.Fatalf("allocation did not reach the store's successful write path: %v", err)
	}
	// Compare the two recorded insert rows. Only the binding hash is
	// operation-scoped. The call hash remains the wire digest.
	const expected = "ed18bc41d8a2420d741ece39bf913cdd70ad6022f1dc885a3230668316fa94e5"
	if tx.binding.BodyHash != expected || tx.call.BodyHash != bodyHash || tx.binding.BodyHash == tx.call.BodyHash ||
		tx.call.Operation != "allocate" || tx.call.RequestID != delivery.request.RequestID || !tx.binding.MatchesCall(tx.call) {
		t.Fatal("stored binding and call did not join on the operation-scoped hash")
	}
	wrong := tx.call
	wrong.Operation = "lookup"
	if tx.binding.MatchesCall(wrong) {
		t.Fatal("binding accepted the same body for a different operation")
	}
	unscoped := RequestBinding{RequestID: tx.call.RequestID, BodyHash: tx.call.BodyHash}
	if unscoped.MatchesCall(tx.call) {
		t.Fatal("binding accepted the raw wire hash")
	}
}

// Record actual perform/allocate SQL arguments without starting PostgreSQL.
type recordedAllocationTx struct {
	pgx.Tx
	fence   int64
	binding RequestBinding
	call    Call
}

func (tx *recordedAllocationTx) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	switch {
	case strings.Contains(sql, "INSERT INTO k6_sink.request_bindings"):
		tx.binding = RequestBinding{RequestID: args[0].(string), BodyHash: args[1].(string)}
	case strings.Contains(sql, "INSERT INTO k6_sink.calls"):
		tx.call = Call{Operation: args[0].(string), RequestID: args[7].(string), BodyHash: args[8].(string)}
	case strings.HasPrefix(sql, "SAVEPOINT"), strings.Contains(sql, "INSERT INTO k6_sink.resources"),
		strings.Contains(sql, "INSERT INTO k6_sink.allocations"):
	default:
		return pgconn.CommandTag{}, fmt.Errorf("unexpected allocation statement: %s", sql)
	}
	return pgconn.NewCommandTag("INSERT 0 1"), nil
}

type recordedAllocationRow func(...any) error

func (r recordedAllocationRow) Scan(args ...any) error { return r(args...) }

func (tx *recordedAllocationTx) QueryRow(_ context.Context, sql string, _ ...any) pgx.Row {
	return recordedAllocationRow(func(dest ...any) error {
		switch {
		case strings.Contains(sql, "SELECT revision, latest_fence"):
			*dest[0].(*int64), *dest[1].(*int64) = 0, tx.fence
		case strings.Contains(sql, "SELECT fence FROM k6_sink.allocations"):
			return pgx.ErrNoRows
		case strings.Contains(sql, "SELECT body_hash FROM k6_sink.request_bindings"):
			*dest[0].(*string) = tx.binding.BodyHash
		case strings.Contains(sql, "SELECT EXISTS (SELECT FROM k6_sink.allocations"):
			*dest[0].(*bool) = false
		case strings.Contains(sql, "UPDATE k6_sink.resources SET latest_fence"):
			tx.fence++
			*dest[0].(*int64) = tx.fence
		default:
			return fmt.Errorf("unexpected allocation query: %s", sql)
		}
		return nil
	})
}

func TestK6SinkExportJoinsRecordedRequestBinding(t *testing.T) {
	db := newTestDB(t)
	grants := testGrants{}
	req := grants.add(t, testRequest(), time.Now().Add(time.Minute))
	clients := newTestServer(t, serviceHandler(t, db.service, grants))
	req.Fence = issueFence(t, clients, req, "alloc-1")
	workerCall(t, clients, "apply", req, http.StatusOK)

	snapshot := db.snapshot(t)
	if len(snapshot.Calls) != 2 || len(snapshot.RequestBindings) != 2 || snapshot.CheckApplications(1) != nil {
		t.Fatal("sink did not export one allocation and one apply")
	}
	for _, c := range snapshot.Calls {
		matches := 0
		for _, b := range snapshot.RequestBindings {
			if b.MatchesCall(c) && b.BodyHash != c.BodyHash {
				matches++
			}
		}
		if c.ObservedAt.IsZero() || matches != 1 {
			t.Fatalf("export did not bind the recorded %s call", c.Operation)
		}
	}
}

package j7fences

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"durable-agent-execution-engine/internal/restoreledger"
	"durable-agent-execution-engine/internal/state"
)

// PromotionState is a bounded read of the scoped lease, workflow, node,
// attempt, history and outbox relations. Worker credentials are fingerprinted.
type PromotionState struct {
	Scope          Scope                   `json:"scope"`
	Database       Database                `json:"database"`
	StartedNS      int64                   `json:"started_ns"`
	CompletedNS    int64                   `json:"completed_ns"`
	DBTime         time.Time               `json:"database_time"`
	Lease          restoreledger.LeaseRef  `json:"lease"`
	Expires        time.Time               `json:"expires_at"`
	Revision       int64                   `json:"revision"`
	Claim          *restoreledger.ClaimRef `json:"claim,omitempty"`
	ResultRecorded bool                    `json:"result_recorded"`
	RowsSHA        string                  `json:"scope_rows_sha256"`
	WorkerRows     *WorkerRows             `json:"worker_rows,omitempty"`
}

// WorkerRows fingerprints all attempt and result evidence rows tied to claims
// in the scoped workflow and node, including retired claims.
type WorkerRows struct {
	Attempts []WorkerRow `json:"attempts"`
	Results  []WorkerRow `json:"results"`
}

type WorkerRow struct {
	Claim          restoreledger.ClaimRef `json:"claim"`
	RowsSHA        string                 `json:"row_sha256"`
	ResultRecorded bool                   `json:"result_recorded,omitempty"`
}

func promotionWorkerRows(s sample) (*WorkerRows, error) {
	out := &WorkerRows{Attempts: []WorkerRow{}, Results: []WorkerRow{}}
	for _, relation := range []struct {
		name string
		rows *[]WorkerRow
	}{{"attempts", &out.Attempts}, {"result_evidence", &out.Results}} {
		var rows []json.RawMessage
		if err := json.Unmarshal(s.Rows[relation.name], &rows); err != nil {
			return nil, err
		}
		for _, raw := range rows {
			var a Attempt
			if err := json.Unmarshal(raw, &a); err != nil {
				return nil, err
			}
			if a.Node != s.Scope.Node || a.Iteration != s.Scope.Iteration || a.TokenSHA == "" {
				continue
			}
			*relation.rows = append(*relation.rows, WorkerRow{Claim: a.ref(), RowsSHA: restoreledger.SHA256(raw),
				ResultRecorded: a.State == state.AttemptSucceeded && hasResult(a.Result)})
		}
	}
	return out, nil
}

// ObservePromotion reads through the same independent SQL snapshot as J7.
func (p *Probe) ObservePromotion(ctx context.Context, scope Scope, db Database) (PromotionState, error) {
	var out PromotionState
	s, err := p.observe(ctx, scope, db, true, true)
	if err != nil {
		return out, err
	}
	w, err := s.workflow()
	if err != nil {
		return out, err
	}
	l, err := s.lease()
	if err != nil {
		return out, err
	}
	rows, err := json.Marshal(s.Rows)
	if err != nil {
		return out, err
	}
	out = PromotionState{Scope: scope, Database: db, StartedNS: s.StartedNS, CompletedNS: s.CompletedNS,
		DBTime: s.DBTime, Lease: l.ref(scope.Partition), Expires: l.Expires, Revision: w.Revision, RowsSHA: restoreledger.SHA256(rows)}
	out.WorkerRows, err = promotionWorkerRows(s)
	if err != nil {
		return out, err
	}
	attempts, err := s.attempts()
	if err != nil || len(attempts) == 0 {
		return out, err
	}
	n, err := s.node()
	if err != nil {
		return out, err
	}
	for _, a := range attempts {
		// RecordResultReceipt retires the claim before the scheduler consumes
		// the result and clears the node's attempt pointer. Keep that receipt
		// bound to the same attempt in the challenge's after-snapshot.
		if a.Node != scope.Node || a.Iteration != scope.Iteration || a.Number != n.Current || a.TokenSHA == "" {
			continue
		}
		recorded := a.State == state.AttemptSucceeded && hasResult(a.Result)
		if !a.Current && !recorded {
			continue
		}
		if out.Claim != nil {
			return out, errors.New("multiple scoped claims in promotion witness")
		}
		ref := a.ref()
		out.Claim = &ref
		out.ResultRecorded = recorded
	}
	return out, nil
}

type PromotionMutation struct {
	Request string         `json:"request_id"`
	Before  PromotionState `json:"before"`
	After   PromotionState `json:"after"`
}

const (
	PromotionBeforeSnapshot = "before-snapshot"
	PromotionWriteOutcome   = "write-outcome"
	PromotionAfterSnapshot  = "after-snapshot"
)

func (p *Probe) promotionOperation(authority string, op restoreledger.Operation, raw []byte) (operation, error) {
	op.Authority = authority
	op.RequestSHA256 = restoreledger.SHA256(raw)
	if _, err := p.journal.RecordSend(op); err != nil {
		return operation{}, err
	}
	at, err := p.journal.NowNS()
	return operation{journal: p.journal, start: at, id: op.RequestID}, err
}

// AcquirePromotionLease records a client-observed store result. Keep a
// separate flush/replay witness to show which commits survive the promotion.
func (p *Probe) AcquirePromotionLease(ctx context.Context, scope Scope, authority, request, owner string, ttl time.Duration) (state.Lease, error) {
	return p.AcquirePromotionLeaseUsing(ctx, scope, authority, request, owner, ttl, p.repo.AcquireLease)
}

func (p *Probe) AcquirePromotionLeaseUsing(ctx context.Context, scope Scope, authority, request, owner string, ttl time.Duration, acquire func(context.Context, int16, string, time.Duration) (state.Lease, bool, error)) (state.Lease, error) {
	var none state.Lease
	op, err := p.promotionOperation(authority, restoreledger.Operation{RequestID: request, Kind: restoreledger.AcquireLease,
		Phase: "j10-acquire", WorkflowID: scope.Workflow, Namespace: scope.Namespace}, payload(struct {
		Partition int16
		Owner     string
		TTL       time.Duration
	}{scope.Partition, owner, ttl}))
	if err != nil {
		return none, err
	}
	l, ok, err := acquire(ctx, scope.Partition, owner, ttl)
	if err != nil {
		return none, errors.Join(err, op.outcome(restoreledger.Outcome{Disposition: restoreledger.Ambiguous, Code: "LEASE_ACQUIRE_UNCERTAIN"}, nil))
	}
	if !ok {
		return none, errors.Join(errors.New("promotion lease still held"),
			op.repositoryOutcome(restoreledger.Outcome{Disposition: restoreledger.Rejected, Code: "LEASE_HELD"}, l))
	}
	ref := restoreledger.LeaseRef(l.Ref())
	return l, op.repositoryOutcome(restoreledger.Outcome{Disposition: restoreledger.Acknowledged, DurableID: scope.Workflow, Lease: &ref}, l)
}

// ChallengePromotionOwner deliberately supplies the current workflow revision
// with the selected reference. A successful stale mutation is retained as an
// observation so the independent verifier can classify the unsafe outcome.
func (p *Probe) ChallengePromotionOwner(ctx context.Context, scope Scope, db Database, ref restoreledger.LeaseRef, request string, step func(string)) (PromotionMutation, error) {
	out := PromotionMutation{Request: request}
	var err error
	step(PromotionBeforeSnapshot)
	out.Before, err = p.ObservePromotion(ctx, scope, db)
	if err != nil {
		return out, err
	}
	input := state.OwnerTransitionInput{Lease: stateRef(ref), WorkflowID: scope.Workflow, ExpectedRevision: out.Before.Revision,
		NewState: state.StateRunnable, ActorID: "j10-owner-probe", Reason: "J10_OWNER_PROBE"}
	step(PromotionWriteOutcome)
	op, err := p.promotionOperation(p.journal.Header().Target, restoreledger.Operation{RequestID: request,
		Kind: restoreledger.OwnerWrite, Phase: "j10-owner", WorkflowID: scope.Workflow, Namespace: scope.Namespace, Lease: &ref}, payload(input))
	if err != nil {
		return out, err
	}
	err = p.repo.ApplyOwnerTransition(ctx, input)
	switch {
	case errors.Is(err, state.ErrLeaseNotOwned):
		err = op.repositoryOutcome(restoreledger.Outcome{Disposition: restoreledger.Rejected, Code: "LEASE_NOT_OWNED"},
			map[string]string{"code": "LEASE_NOT_OWNED"})
	case err == nil:
		err = op.repositoryOutcome(restoreledger.Outcome{Disposition: restoreledger.Acknowledged, DurableID: scope.Workflow},
			map[string]int64{"revision": input.ExpectedRevision + 1})
	default:
		err = errors.Join(fmt.Errorf("lease probe outcome was not typed: %w", err),
			op.outcome(restoreledger.Outcome{Disposition: restoreledger.Ambiguous, Code: "OWNER_WRITE_UNPROVED"}, nil))
	}
	if err != nil {
		return out, err
	}
	step(PromotionAfterSnapshot)
	out.After, err = p.ObservePromotion(ctx, scope, db)
	return out, err
}

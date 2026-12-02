package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	j10 "durable-agent-execution-engine/internal/j10promotion"
	"durable-agent-execution-engine/internal/state"
)

type promotionProbeStore interface {
	GetWorkflow(context.Context, string) (state.Workflow, error)
	GetNode(context.Context, string, string, int) (state.NodeInstance, error)
	ApplyOwnerTransition(context.Context, state.OwnerTransitionInput) error
	CreateAttempt(context.Context, state.AttemptInput) (state.Attempt, error)
}

func (d *promotionCell) createProbeAttempt(ctx context.Context, store promotionProbeStore, lease state.Lease) error {
	const actor = "j10-fence-scheduler"
	scope := d.scope
	d.subStep = j10.CellReadWorkflow
	w, err := store.GetWorkflow(ctx, scope.Workflow)
	if err != nil {
		return j10.OperationError("read the held probe workflow", err)
	}
	switch w.State {
	case state.StateWaitingActivity:
		// A prior scheduling transaction may have committed without a dispatch.
		// CreateAttempt checks the existing node state and current attempt.
	case state.StateRunnable:
		d.subStep = j10.CellScheduleActivity
		node, err := store.GetNode(ctx, scope.Workflow, scope.Node, scope.Iteration)
		if err != nil {
			return d.probeStoreFailure(ctx, store, w.Revision, err)
		}
		if node.CurrentAttempt != nil {
			return d.probeStoreFailure(ctx, store, w.Revision, state.ErrAttemptNotCurrent)
		}
		if node.State != state.StateRunnable {
			return d.probeStoreFailure(ctx, store, w.Revision, state.ErrInvalidTransition)
		}
		waiting := state.StateWaitingActivity
		transition := state.OwnerTransitionInput{Lease: leaseRef(lease), WorkflowID: scope.Workflow,
			NodeID: scope.Node, Iteration: scope.Iteration, ExpectedRevision: w.Revision,
			NewState: waiting, NodeState: &waiting, ActorID: actor, Reason: "ACTIVITY_SCHEDULED"}
		if err := store.ApplyOwnerTransition(ctx, transition); err != nil {
			return d.probeStoreFailure(ctx, store, w.Revision, err)
		}
		d.subStep = j10.CellReadScheduled
		w, err = store.GetWorkflow(ctx, scope.Workflow)
		if err != nil {
			return d.probeStoreFailure(ctx, store, transition.ExpectedRevision+1, err)
		}
	}
	d.subStep = j10.CellCreateAttempt
	_, err = store.CreateAttempt(ctx, state.AttemptInput{Lease: leaseRef(lease), WorkflowID: scope.Workflow, NodeID: scope.Node,
		Iteration: scope.Iteration, ExpectedRevision: w.Revision, EffectClass: state.EffectPure, DispatchLease: time.Minute, ActorID: actor})
	if err != nil {
		return d.probeStoreFailure(ctx, store, w.Revision, err)
	}
	return nil
}

func (d *promotionCell) probeStoreFailure(ctx context.Context, store promotionProbeStore, expected int64, cause error) error {
	// These observations are best effort after the rejected operation. Preserve
	// its cause even if the reads fail or another writer has advanced the rows.
	read, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	w, wErr := store.GetWorkflow(read, d.scope.Workflow)
	n, nErr := store.GetNode(read, d.scope.Workflow, d.scope.Node, d.scope.Iteration)
	revision, current := "unavailable", "unavailable"
	if wErr == nil {
		revision = fmt.Sprint(w.Revision)
	}
	if nErr == nil {
		current = fmt.Sprint(n.CurrentAttempt != nil)
	}
	reason := "STORE_REJECTED"
	switch {
	case errors.Is(cause, state.ErrLeaseNotOwned):
		reason = "LEASE_NOT_OWNED"
	case errors.Is(cause, state.ErrRevisionConflict):
		reason = "REVISION_CONFLICT"
	case errors.Is(cause, state.ErrAttemptNotCurrent):
		reason = "CURRENT_ATTEMPT_PRESENT"
	case errors.Is(cause, state.ErrInvalidTransition):
		reason = "INVALID_TRANSITION"
	case errors.Is(cause, state.ErrEffectClassMismatch):
		reason = "EFFECT_CLASS_MISMATCH"
	case errors.Is(cause, state.ErrMissingEffectClass):
		reason = "MISSING_EFFECT_CLASS"
	case errors.Is(cause, state.ErrWorkflowNotFound), errors.Is(cause, state.ErrNodeNotFound):
		reason = "SCOPE_NOT_FOUND"
	case d.subStep == j10.CellCreateAttempt && wErr == nil && w.State != state.StateWaitingActivity:
		reason = "WORKFLOW_NOT_WAITING"
	case d.subStep == j10.CellCreateAttempt && nErr == nil && n.State != state.StateWaitingActivity:
		reason = "NODE_NOT_WAITING"
	case d.subStep == j10.CellCreateAttempt && nErr == nil && n.CurrentAttempt != nil:
		reason = "CURRENT_ATTEMPT_PRESENT"
	}
	return j10.OperationError(fmt.Sprintf("held probe store rejection %s (workflow=%s, node=%s, observed_revision=%s, expected_revision=%d, current_attempt=%s)",
		reason, probeState(w.State), probeState(n.State), revision, expected, current), cause)
}

func probeState(s state.WorkflowState) string {
	switch s {
	case state.StateRunnable, state.StateWaitingActivity, state.StateWaitingTimer, state.StateWaitingApproval,
		state.StatePausedUnsupportedVersion, state.StateReconciliationRequired, state.StateSucceeded, state.StateFailed,
		state.StateRejected, state.StateCanceled, state.StateAbandoned:
		return string(s)
	default:
		return "unavailable"
	}
}

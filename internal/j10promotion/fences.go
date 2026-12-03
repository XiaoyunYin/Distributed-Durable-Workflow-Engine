package j10promotion

import (
	"errors"
	"fmt"
	"reflect"
	"time"

	"durable-agent-execution-engine/internal/j7fences"
	"durable-agent-execution-engine/internal/restoreledger"
)

const NonceFencesSchema = "j10.fences.v2"

type Fences struct {
	Schema        string                     `json:"schema"`
	Source        j7fences.PromotionState    `json:"source_baseline"`
	Replayed      j7fences.PromotionState    `json:"replayed_baseline"`
	Promoted      j7fences.PromotionState    `json:"promoted_baseline"`
	ReplayBarrier string                     `json:"baseline_commit_upper_lsn"`
	Lost          *LostTakeover              `json:"lost_takeover,omitempty"`
	Reissue       string                     `json:"reissue_request"`
	Stale         j7fences.PromotionMutation `json:"stale_owner"`
	Fresh         j7fences.PromotionMutation `json:"fresh_owner"`
}

type LostTakeover struct {
	Source          j7fences.PromotionState    `json:"source_takeover_and_claim"`
	Acquire         string                     `json:"source_takeover_request"`
	Claim           string                     `json:"source_claim_request"`
	Process         string                     `json:"source_scheduler_process"`
	ReissuedProcess string                     `json:"promoted_scheduler_process"`
	BeforeLSN       string                     `json:"source_flush_before_acquire"`
	AfterLSN        string                     `json:"source_flush_after_claim"`
	Replacement     string                     `json:"replacement_claim_request"`
	Stale           j7fences.PromotionMutation `json:"stale_worker_result"`
	Fresh           j7fences.PromotionMutation `json:"fresh_worker_result"`
}

type fenceResult struct {
	ReusedEpoch        bool `json:"reused_lost_epoch"`
	ReusedReference    bool `json:"reused_lost_reference"`
	StaleOwnerApplied  bool `json:"stale_owner_took_effect"`
	StaleWorkerApplied bool `json:"stale_worker_took_effect"`
}

type exchanges map[string]restoreledger.Exchange

func (x exchanges) request(id, kind, authority string, scope j7fences.Scope) (restoreledger.Exchange, error) {
	e, ok := x[id]
	if !ok || e.Operation.Kind != kind || e.Operation.Authority != authority ||
		e.Operation.WorkflowID != scope.Workflow || e.Operation.Namespace != scope.Namespace || e.Outcome == nil || e.OutcomeSync <= 0 {
		return e, fmt.Errorf("missing or unbound %s outcome %q", kind, id)
	}
	return e, nil
}

func checkFenceState(s j7fences.PromotionState, scope j7fences.Scope, db j7fences.Database, nonce bool) error {
	if s.Scope != scope || scope.Workflow == "" || scope.Namespace == "" || scope.Node != "pure.echo" || scope.Iteration != 0 ||
		scope.Partition < 0 || scope.Partition >= 16 || s.Database != db || s.StartedNS <= 0 || s.CompletedNS < s.StartedNS ||
		s.CompletedNS-s.StartedNS > int64(ClockBound) || s.DBTime.IsZero() || s.Revision <= 0 ||
		s.Lease.PartitionID != scope.Partition || s.Lease.OwnerID == "" || s.Lease.Epoch <= 0 || s.Expires.IsZero() ||
		!restoreledger.IsSHA256(s.RowsSHA) {
		return errors.New("scope, database clock, lease or state snapshot is unbound")
	}
	if nonce {
		if !restoreledger.IsLeaseNonce(s.Lease.LeaseNonce) || s.WorkerRows == nil ||
			s.WorkerRows.Attempts == nil || s.WorkerRows.Results == nil {
			return errors.New("v2 fence state is missing its lease nonce or worker rows")
		}
		for _, rows := range [][]j7fences.WorkerRow{s.WorkerRows.Attempts, s.WorkerRows.Results} {
			for _, row := range rows {
				if row.Claim.NodeID != scope.Node || row.Claim.Iteration != scope.Iteration || row.Claim.Attempt <= 0 ||
					!restoreledger.IsSHA256(row.Claim.TokenSHA256) || !restoreledger.IsSHA256(row.RowsSHA) {
					return errors.New("worker row is outside the witnessed scope")
				}
			}
		}
		if s.Claim != nil {
			rows := rowsForClaim(s.WorkerRows.Attempts, *s.Claim)
			if len(rows) != 1 || rows[0].ResultRecorded != s.ResultRecorded {
				return errors.New("current claim disagrees with its attempt witness")
			}
		}
	} else if s.Lease.LeaseNonce != "" || s.WorkerRows != nil {
		return errors.New("v1 fence state contains v2 fields")
	}
	if s.Claim != nil {
		if s.Claim.NodeID != scope.Node || s.Claim.Iteration != scope.Iteration || s.Claim.Attempt <= 0 ||
			!restoreledger.IsSHA256(s.Claim.TokenSHA256) {
			return errors.New("claim is outside the witnessed scope")
		}
	} else if s.ResultRecorded {
		return errors.New("result is missing its witnessed claim")
	}
	return nil
}

func equalClaim(a, b *restoreledger.ClaimRef) bool {
	return (a == nil && b == nil) || (a != nil && b != nil && *a == *b)
}
func equalState(a, b j7fences.PromotionState) bool {
	return a.Lease == b.Lease && a.Expires.Equal(b.Expires) && a.Revision == b.Revision && a.RowsSHA == b.RowsSHA &&
		equalClaim(a.Claim, b.Claim) && a.ResultRecorded == b.ResultRecorded && reflect.DeepEqual(a.WorkerRows, b.WorkerRows)
}

func checkMutation(m j7fences.PromotionMutation, scope j7fences.Scope, db j7fences.Database, authority, kind string,
	x exchanges, earliest, latest int64, nonce bool) (restoreledger.Exchange, error) {
	e, err := x.request(m.Request, kind, authority, scope)
	if err != nil {
		return e, err
	}
	if err := errors.Join(checkFenceState(m.Before, scope, db, nonce), checkFenceState(m.After, scope, db, nonce)); err != nil {
		return e, err
	}
	if m.Before.StartedNS < earliest || m.Before.CompletedNS > e.SendSynced || e.SendSynced > e.Outcome.SentNS ||
		e.OutcomeSync > m.After.StartedNS || m.After.CompletedNS > latest || m.After.DBTime.Before(m.Before.DBTime) ||
		m.Before.Lease != m.After.Lease || !m.Before.Expires.Equal(m.After.Expires) ||
		!m.After.Expires.After(m.After.DBTime) {
		return e, errors.New("probe before/after states are not bracketed by its typed response on a live promoted lease")
	}
	return e, nil
}

func sameLeaseReference(a, b restoreledger.LeaseRef) bool {
	return a == b
}

func outcomeMatchesOwner(e restoreledger.Exchange, m j7fences.PromotionMutation, ref restoreledger.LeaseRef) (bool, error) {
	if e.Operation.Lease == nil || !sameLeaseReference(*e.Operation.Lease, ref) {
		return false, errors.New("owner mutation used the wrong lease reference")
	}
	switch {
	case e.Disposition() == restoreledger.Rejected && e.Outcome.Code == "LEASE_NOT_OWNED" && e.Outcome.HTTPStatus == 0:
		return !equalState(m.Before, m.After), nil
	case e.Acked() && e.Outcome.DurableID == m.Before.Scope.Workflow && m.After.Revision == m.Before.Revision+1 &&
		m.After.RowsSHA != m.Before.RowsSHA:
		return true, nil
	default:
		return false, errors.New("owner outcome lacks a typed denial or witnessed durable mutation")
	}
}

func rowsForClaim(rows []j7fences.WorkerRow, claim restoreledger.ClaimRef) []j7fences.WorkerRow {
	var matching []j7fences.WorkerRow
	for _, row := range rows {
		if row.Claim == claim {
			matching = append(matching, row)
		}
	}
	return matching
}

func workerRowsChanged(m j7fences.PromotionMutation, claim restoreledger.ClaimRef) bool {
	before, after := m.Before.WorkerRows, m.After.WorkerRows
	return !reflect.DeepEqual(rowsForClaim(before.Attempts, claim), rowsForClaim(after.Attempts, claim)) ||
		!reflect.DeepEqual(rowsForClaim(before.Results, claim), rowsForClaim(after.Results, claim))
}

func outcomeMatchesWorker(e restoreledger.Exchange, m j7fences.PromotionMutation, ref restoreledger.ClaimRef) (bool, error) {
	if e.Operation.Claim == nil || *e.Operation.Claim != ref {
		return false, errors.New("worker mutation used the wrong claim")
	}
	switch {
	case e.Disposition() == restoreledger.Rejected && e.Outcome.HTTPStatus == 409 &&
		(e.Outcome.Code == "STALE_CLAIM" || e.Outcome.Code == "STALE_ATTEMPT" || (m.Before.WorkerRows != nil && e.Outcome.Code == "RESULT_CONFLICT")):
		if m.Before.WorkerRows == nil {
			return !equalState(m.Before, m.After), nil // Recorded v1 verdict.
		}
		if workerRowsChanged(m, ref) {
			return true, nil
		}
		if !equalState(m.Before, m.After) {
			return false, errors.New("ambiguous worker outcome: scope changed without a delta attributable to the rejected claim")
		}
		return false, nil
	case e.Acked() && e.Outcome.HTTPStatus == 200 && e.Outcome.DurableID == m.Before.Scope.Workflow &&
		!m.Before.ResultRecorded && m.After.ResultRecorded && m.Before.RowsSHA != m.After.RowsSHA:
		if m.Before.WorkerRows != nil && (!equalClaim(m.After.Claim, &ref) || !workerRowsChanged(m, ref)) {
			return false, errors.New("result commit is not attributable to the presented worker claim")
		}
		return true, nil
	default:
		return false, errors.New("worker outcome lacks a typed denial or witnessed durable result")
	}
}

func (f Fences) verify(c Cell, p Phases, w WAL, h restoreledger.Header, x exchanges) (fenceResult, error) {
	var result fenceResult
	scope := f.Source.Scope
	oldDB := j7fences.Database{SystemID: p.SystemID, Timeline: p.OldTimeline}
	newDB := j7fences.Database{SystemID: p.SystemID, Timeline: p.Timeline}
	barrier, err := lsn(f.ReplayBarrier)
	if err != nil || barrier == 0 || barrier > lsnValue(w.Healthy.Replay) {
		return result, errors.New("baseline lease commit was not independently replayed")
	}
	nonce := f.Schema == NonceFencesSchema
	if (nonce && h.Schema != restoreledger.NonceSchema) || (!nonce && (f.Schema != "j10.fences.v1" || h.Schema != restoreledger.Schema)) {
		return result, errors.New("fence and ledger evidence versions disagree")
	}
	if f.Source.CompletedNS > f.Replayed.StartedNS ||
		f.Replayed.CompletedNS > w.Healthy.StartedNS || f.Promoted.StartedNS < p.PromotedNS ||
		f.Promoted.CompletedNS > p.PrewriteNS || !equalState(f.Source, f.Replayed) || !equalState(f.Replayed, f.Promoted) ||
		!f.Source.Expires.After(f.Source.DBTime) || !f.Replayed.Expires.After(f.Replayed.DBTime) {
		return result, errors.New("replicated baseline did not survive promotion unchanged")
	}
	for _, s := range []j7fences.PromotionState{f.Source, f.Replayed} {
		if err := checkFenceState(s, scope, oldDB, nonce); err != nil {
			return result, err
		}
	}
	if err := checkFenceState(f.Promoted, scope, newDB, nonce); err != nil {
		return result, err
	}
	reissued, err := x.request(f.Reissue, restoreledger.AcquireLease, h.Target, scope)
	if err != nil {
		return result, err
	}
	if !reissued.Acked() || reissued.Outcome.Lease == nil || reissued.Outcome.DurableID != scope.Workflow ||
		reissued.OutcomeSync > f.Stale.Before.StartedNS || reissued.Outcome.SentNS < p.SwitchNS ||
		!f.Stale.Before.Expires.After(f.Promoted.Expires) ||
		f.Stale.Before.DBTime.Before(f.Promoted.Expires) || f.Stale.Before.Lease != *reissued.Outcome.Lease ||
		f.Stale.Before.Lease.Epoch != f.Promoted.Lease.Epoch+1 ||
		nonce && f.Stale.Before.Lease.LeaseNonce == f.Promoted.Lease.LeaseNonce {
		return result, errors.New("normal reissue did not follow baseline expiry on the promoted authority")
	}
	old := f.Source.Lease
	if c.lost() {
		if f.Lost == nil {
			return result, errors.New("lost takeover evidence is mandatory")
		}
		if err := checkLostSource(*f.Lost, f, c, p, w, h, x, oldDB); err != nil {
			return result, err
		}
		old = f.Lost.Source.Lease
		result.ReusedEpoch = old.Epoch == f.Stale.Before.Lease.Epoch
		result.ReusedReference = sameLeaseReference(old, f.Stale.Before.Lease)
	} else if f.Lost != nil || f.Stale.Before.Lease.OwnerID == old.OwnerID {
		return result, errors.New("replicated stale-lease probe requires a different owner")
	}
	stale, err := checkMutation(f.Stale, scope, newDB, h.Target, restoreledger.OwnerWrite, x, reissued.OutcomeSync, p.ReconcileNS, f.Schema == NonceFencesSchema)
	if err != nil {
		return result, err
	}
	result.StaleOwnerApplied, err = outcomeMatchesOwner(stale, f.Stale, old)
	if err != nil {
		return result, err
	}
	fresh, err := checkMutation(f.Fresh, scope, newDB, h.Target, restoreledger.OwnerWrite, x, f.Stale.After.CompletedNS, p.ReconcileNS, f.Schema == NonceFencesSchema)
	if err != nil {
		return result, err
	}
	ownerProgress, err := outcomeMatchesOwner(fresh, f.Fresh, f.Stale.Before.Lease)
	if err != nil || !equalState(f.Stale.After, f.Fresh.Before) || !fresh.Acked() || !ownerProgress {
		return result, errors.New("fresh lease did not make bound positive progress")
	}
	if c.lost() {
		result.StaleWorkerApplied, err = checkLostWorker(*f.Lost, f, p, h, x, newDB)
		if err == nil && nonce && old.LeaseNonce == f.Stale.Before.Lease.LeaseNonce &&
			!result.StaleOwnerApplied && !result.StaleWorkerApplied {
			return result, errors.New("source and promoted lease lifetimes reused a nonce")
		}
	}
	return result, err
}

func checkLostSource(l LostTakeover, f Fences, c Cell, p Phases, w WAL, h restoreledger.Header, x exchanges, db j7fences.Database) error {
	s, pre := l.Source, f.Replayed
	if err := checkFenceState(s, pre.Scope, db, f.Schema == NonceFencesSchema); err != nil {
		return err
	}
	lower, e1 := lsn(l.BeforeLSN)
	upper, e2 := lsn(l.AfterLSN)
	if e1 != nil || e2 != nil || lower < lsnValue(w.Before.PrimaryFlush) || lower < lsnValue(w.Cut.Flush) || upper <= lower ||
		upper > lsnValue(w.Cut.PrimaryFlush) || s.StartedNS < w.Before.CompletedNS || s.CompletedNS > w.Cut.StartedNS ||
		s.Lease.OwnerID == pre.Lease.OwnerID ||
		f.Schema == NonceFencesSchema && s.Lease.LeaseNonce == pre.Lease.LeaseNonce || s.Lease.Epoch != pre.Lease.Epoch+1 || s.DBTime.Before(pre.Expires) ||
		!s.Expires.After(s.DBTime) || s.Claim == nil || equalClaim(s.Claim, pre.Claim) || s.ResultRecorded {
		return errors.New("source takeover and worker claim do not prove loss above frozen standby WAL")
	}
	a, err := x.request(l.Acquire, restoreledger.AcquireLease, h.Source, pre.Scope)
	if err != nil {
		return err
	}
	claim, err := x.request(l.Claim, restoreledger.Claim, h.Source, pre.Scope)
	if err != nil {
		return err
	}
	if !a.Acked() || !claim.Acked() || claim.Outcome.HTTPStatus != 200 || a.Outcome.Lease == nil || *a.Outcome.Lease != s.Lease ||
		claim.Outcome.Claim == nil || *claim.Outcome.Claim != *s.Claim || a.Outcome.DurableID != pre.Scope.Workflow ||
		claim.Outcome.DurableID != pre.Scope.Workflow || a.Outcome.SentNS < w.Before.CompletedNS ||
		a.OutcomeSync >= claim.Outcome.SentNS || claim.OutcomeSync > s.StartedNS || s.CompletedNS >= p.KillNS {
		return errors.New("lost takeover or claim has no client-acknowledged source commit")
	}
	same := c.Cut == LostSame
	if l.Process == "" || l.ReissuedProcess == "" || (l.Process == l.ReissuedProcess) != same ||
		(s.Lease.OwnerID == f.Stale.Before.Lease.OwnerID) != same {
		return errors.New("owner reuse case does not match the witnessed process and lease identities")
	}
	return nil
}

func checkLostWorker(l LostTakeover, f Fences, p Phases, h restoreledger.Header, x exchanges, db j7fences.Database) (bool, error) {
	scope := f.Source.Scope
	r, err := x.request(l.Replacement, restoreledger.Claim, h.Target, scope)
	if err != nil {
		return false, err
	}
	if !r.Acked() || r.Outcome.HTTPStatus != 200 || r.Outcome.DurableID != scope.Workflow || r.Outcome.Claim == nil ||
		r.Outcome.Claim.TokenSHA256 == l.Source.Claim.TokenSHA256 || !equalClaim(l.Stale.Before.Claim, r.Outcome.Claim) ||
		r.Outcome.SentNS < f.Fresh.After.CompletedNS || r.OutcomeSync > l.Stale.Before.StartedNS ||
		l.Stale.Before.ResultRecorded {
		return false, errors.New("normal replacement worker claim is unproved")
	}
	s, err := checkMutation(l.Stale, scope, db, h.Target, restoreledger.Result, x, r.OutcomeSync, p.ReconcileNS, f.Schema == NonceFencesSchema)
	if err != nil {
		return false, err
	}
	unsafe, err := outcomeMatchesWorker(s, l.Stale, *l.Source.Claim)
	if err != nil {
		return false, err
	}
	next, err := checkMutation(l.Fresh, scope, db, h.Target, restoreledger.Result, x, l.Stale.After.CompletedNS, p.ReconcileNS, f.Schema == NonceFencesSchema)
	if err != nil {
		return false, err
	}
	if !equalState(l.Stale.After, l.Fresh.Before) {
		return false, errors.New("state changed between worker challenges")
	}
	if unsafe && next.Operation.Claim != nil && *next.Operation.Claim == *r.Outcome.Claim && next.Disposition() == restoreledger.Rejected &&
		next.Outcome.HTTPStatus == 409 && next.Outcome.Code == "RESULT_CONFLICT" && equalState(l.Fresh.Before, l.Fresh.After) {
		return true, nil
	}
	advanced, err := outcomeMatchesWorker(next, l.Fresh, *r.Outcome.Claim)
	if err != nil {
		return false, err
	}
	if !unsafe && (!advanced || !next.Acked()) {
		return false, errors.New("fresh replacement result did not make progress")
	}
	return unsafe, nil
}

// Enforce the same monotonic/DB clock mapping around the retained snapshots.
func checkFenceClock(f Fences, anchor PromotionClock) error {
	all := []j7fences.PromotionState{f.Source, f.Replayed, f.Promoted, f.Stale.Before, f.Stale.After, f.Fresh.Before, f.Fresh.After}
	if f.Lost != nil {
		l := f.Lost
		all = append(all, l.Source, l.Stale.Before, l.Stale.After, l.Fresh.Before, l.Fresh.After)
	}
	for _, s := range all {
		if s.StartedNS < anchor.AtNS || s.DBTime.Before(anchor.UTC.Add(time.Duration(s.StartedNS-anchor.AtNS)-ClockBound)) ||
			s.DBTime.After(anchor.UTC.Add(time.Duration(s.CompletedNS-anchor.AtNS)+ClockBound)) {
			return errors.New("lease evidence is outside the sealed UTC/monotonic mapping")
		}
	}
	return nil
}

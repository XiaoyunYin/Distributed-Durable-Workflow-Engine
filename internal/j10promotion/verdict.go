package j10promotion

import (
	"errors"
	"fmt"
	"sort"
	"time"

	"durable-agent-execution-engine/internal/invariants"
	"durable-agent-execution-engine/internal/restoreledger"
)

type Timings struct {
	KillNS       int64 `json:"kill_requested_ns"`
	OutageNS     int64 `json:"outage_ns"`
	PromotionNS  int64 `json:"promotion_from_outage_ns"`
	SwitchNS     int64 `json:"switch_from_outage_ns"`
	NewWriteNS   int64 `json:"new_write_from_outage_ns"`
	ReconciledNS int64 `json:"reconciled_from_outage_ns"`
}

type Verdict struct {
	Schema           string             `json:"schema"`
	Status           string             `json:"status"`
	Reason           string             `json:"reason,omitempty"`
	Cell             Cell               `json:"cell"`
	Campaign         string             `json:"campaign"`
	Revision         string             `json:"revision"`
	LedgerSHA        string             `json:"ledger_sha256"`
	Timings          Timings            `json:"timings"`
	Acknowledged     []string           `json:"acknowledged_before_kill"`
	Missing          []string           `json:"missing_acknowledged"`
	InFlight         []string           `json:"in_flight_at_kill"`
	Ambiguous        []string           `json:"ambiguous_requests"`
	AmbiguousPresent []string           `json:"ambiguous_workflows_present"`
	Rejected         []string           `json:"rejected_requests"`
	NotSent          []string           `json:"not_sent_requests"`
	Fences           fenceResult        `json:"fences"`
	Effects          effectResult       `json:"effects"`
	MarkerCheck      invariants.Verdict `json:"marker_check"`
	ProbeCheck       invariants.Verdict `json:"probe_check"`
}

func Verify(dir, indexSHA string) (Verdict, error) {
	v := Verdict{Schema: "j10.verdict.v1", Status: "INVALID"}
	e, err := openEvidence(dir, indexSHA)
	if err == nil {
		err = e.verify(&v)
	}
	if err != nil {
		v.Reason = err.Error()
	}
	return v, err
}

func (e evidence) verify(v *Verdict) error {
	p, h, c := e.phases, e.journal.Header, e.policy.Cell
	v.Cell, v.Campaign, v.Revision, v.LedgerSHA = c, h.Campaign, h.Revision, e.journal.Digest
	if !c.Valid() || e.policy != CellPolicy(c) || h.Drill != c.ID || h.BootID != p.BootID || h.Source != e.topology.Primary.Name || h.Target != e.topology.Standby.Name || !e.journal.Sealed ||
		h.PolicySHA256 != e.digests["policy.json"] || h.TopologySHA256 != e.digests["topology.json"] ||
		h.WorkloadSHA256 != e.digests["marker-plan.json"] {
		return errors.New("policy, cell or topology differs from the sealed ledger header")
	}
	planSHA, err := e.plan.Digest()
	if err != nil || planSHA != h.MarkersSHA256 || e.plan.Fixture.Campaign != h.Campaign || e.plan.Fixture.Drill != h.Drill {
		return errors.New("marker workload differs from the sealed ledger header")
	}
	if err := p.Validate(e.topology); err != nil {
		return err
	}
	v.Timings = Timings{p.KillNS, p.OutageNS, p.PromotedNS - p.OutageNS, p.SwitchNS - p.OutageNS, p.WriteNS - p.OutageNS, p.ReconcileNS - p.OutageNS}
	if err = e.wal.Validate(c, p); err != nil {
		return err
	}
	if err = checkFenceClock(e.fences, p.Clock); err != nil {
		return err
	}
	if err = e.checkWitnesses(); err != nil {
		return err
	}
	x := make(exchanges, len(e.journal.Exchanges))
	for _, item := range e.journal.Exchanges {
		x[item.Operation.RequestID] = item
	}
	if err = e.reconcileMarkers(x, v); err != nil {
		v.Status = "FAIL"
		return err
	}
	v.Fences, err = e.fences.verify(c, p, e.wal, h, x)
	if err != nil {
		return err
	}
	if err = e.checkExchangeInventory(x); err != nil {
		return err
	}
	v.Effects, err = e.effects.verify(c, p)
	if err != nil {
		return err
	}
	v.ProbeCheck, err = e.checkProbeTrace()
	if err != nil {
		return err
	}
	unsafe := v.Fences.StaleOwnerApplied || v.Fences.StaleWorkerApplied || v.Effects.Duplicate ||
		(c.lost() && (!v.ProbeCheck.Valid || !v.MarkerCheck.Valid))
	switch {
	case unsafe:
		v.Status = "UNSAFE"
		return errors.New("witnessed stale authority, broken promotion invariant, or duplicate effect admission")
	case !v.MarkerCheck.Valid || !v.ProbeCheck.Valid || len(v.MarkerCheck.NonTerminal) != 0 || len(v.ProbeCheck.NonTerminal) != 0:
		v.Status = "FAIL"
		return errors.New("terminal reconciliation or independent invariant checker failed")
	}
	v.Status = "PASS"
	return nil
}

func (e evidence) checkExchangeInventory(x exchanges) error {
	required := map[string]bool{}
	for _, m := range e.plan.Markers[:8] {
		required[m.RequestID] = true
	}
	f := e.fences
	ids := []string{f.Reissue, f.Stale.Request, f.Fresh.Request}
	if f.Lost != nil {
		l := f.Lost
		ids = append(ids, l.Acquire, l.Claim, l.Replacement, l.Stale.Request, l.Fresh.Request)
	}
	for _, id := range ids {
		if id == "" || required[id] {
			return errors.New("promotion request identities are duplicated")
		}
		required[id] = true
	}
	if len(required) != len(x) {
		return errors.New("unexpected or incomplete request population in the sealed ledger")
	}
	for id := range x {
		if !required[id] {
			return fmt.Errorf("unregistered request %s", id)
		}
	}
	return nil
}

func (e evidence) witnesses() []restoreledger.Witness {
	p, h, w := e.phases, e.journal.Header, e.wal
	expected := []restoreledger.Witness{
		{Kind: restoreledger.StateProbe, Phase: "j10-outage", Authority: h.Source, StartedNS: p.KillNS, CompletedNS: p.OutageNS, EvidenceSHA: e.digests["phases.json"], Timeline: p.OldTimeline},
		{Kind: restoreledger.AuthorityChange, Phase: "j10-switch", Authority: h.Target, Former: h.Source, StartedNS: p.IsolatedNS, CompletedNS: p.SwitchNS, EvidenceSHA: e.digests["phases.json"], Timeline: p.Timeline},
		{Kind: restoreledger.StateProbe, Phase: "j10-prewrite", Authority: h.Target, StartedNS: p.PromotedNS, CompletedNS: p.PrewriteNS, EvidenceSHA: e.digests["visibility.json"], Timeline: p.Timeline},
		{Kind: restoreledger.StateProbe, Phase: "j10-first-write", Authority: h.Target, RequestID: e.plan.Markers[7].RequestID, StartedNS: p.SwitchNS, CompletedNS: p.WriteNS, EvidenceSHA: e.digests["visibility.json"], Timeline: p.Timeline},
		{Kind: restoreledger.StateProbe, Phase: "j10-fences", Authority: h.Target, StartedNS: p.PromotedNS, CompletedNS: p.ReconcileNS, EvidenceSHA: e.digests["fences.json"], Timeline: p.Timeline},
		{Kind: restoreledger.StateProbe, Phase: "j10-effects", Authority: h.Target, StartedNS: p.PromotedNS, CompletedNS: p.ReconcileNS, EvidenceSHA: e.digests["effects.json"], Timeline: p.Timeline},
		{Kind: restoreledger.StateProbe, Phase: "j10-engine", Authority: h.Target, StartedNS: p.WriteNS, CompletedNS: p.ReconcileNS, EvidenceSHA: e.digests["engine.json"], Timeline: p.Timeline},
	}
	samples := []struct {
		name   string
		sample WALSample
	}{{"healthy", w.Healthy}, {"before", w.Before}, {"cut", w.Cut}}
	for _, item := range samples {
		for _, point := range []struct{ label, value, authority string }{
			{"primary_flush", item.sample.PrimaryFlush, h.Source},
			{"standby_receive", item.sample.Receive, h.Target}, {"standby_flush", item.sample.Flush, h.Target},
			{"standby_replay", item.sample.Replay, h.Target},
		} {
			expected = append(expected, restoreledger.Witness{Kind: restoreledger.WALObservation, Phase: "j10-wal-" + item.name + "-" + point.label,
				Authority: point.authority, Timeline: p.OldTimeline, StartedNS: item.sample.StartedNS, CompletedNS: item.sample.CompletedNS,
				Position: point.label, LSN: point.value, EvidenceSHA: e.digests["wal.json"]})
		}
	}
	return expected
}

func (e evidence) checkWitnesses() error {
	expected := e.witnesses()
	if len(expected) != len(e.journal.Witnesses) {
		return errors.New("unexpected count of independent phase witnesses")
	}
	got := map[string]restoreledger.RecordedWitness{}
	for _, j := range e.journal.Witnesses {
		if _, dup := got[j.Phase]; dup {
			return errors.New("duplicated independent phase witness")
		}
		got[j.Phase] = j
	}
	for _, want := range expected {
		j := got[want.Phase]
		if j.Witness != want || j.RecordedNS < want.CompletedNS {
			return fmt.Errorf("ledger phase witness differs: %s", want.Phase)
		}
	}
	return nil
}

// CampaignFencing only permits a D15 close with both mandatory owner cases.
// A valid unsafe outcome triggers J17 even if a later cell was unperformed.
func CampaignFencing(campaign []Verdict) string {
	states := map[Cut]bool{}
	duplicate := false
	var campaignID, revision string
	for _, v := range campaign {
		if v.Schema != "j10.verdict.v1" || !v.Cell.Valid() {
			continue
		}
		if v.Status == "UNSAFE" {
			return "TRIGGER_J17"
		}
		if v.Cell.lost() {
			if campaignID == "" {
				campaignID, revision = v.Campaign, v.Revision
			}
			if v.Campaign == "" || v.Revision == "" || v.Campaign != campaignID || v.Revision != revision {
				duplicate = true
			}
			if _, dup := states[v.Cell.Cut]; dup {
				duplicate = true
			}
			states[v.Cell.Cut] = v.Status == "PASS"
		}
	}
	if !duplicate && states[LostDifferent] && states[LostSame] {
		return "D15_REVIEW"
	}
	return "UNTESTED_OPEN"
}

func sortVerdict(v *Verdict) {
	for _, ids := range [][]string{v.Acknowledged, v.Missing, v.InFlight, v.Ambiguous, v.AmbiguousPresent, v.Rejected, v.NotSent} {
		sort.Strings(ids)
	}
}
func withinDuration(at, scheduled int64, limit time.Duration) bool {
	return at >= scheduled-int64(limit) && at <= scheduled+int64(limit)
}

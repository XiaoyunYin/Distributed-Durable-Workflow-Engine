package j10promotion

import (
	"context"
	"errors"
	"fmt"
	"time"

	"durable-agent-execution-engine/internal/j7markers"
	"durable-agent-execution-engine/internal/restoreledger"
)

// IsolationBackend is supplied by the hosted execution slice. Each method
// waits for an independent observation of its named operation before returning.
type IsolationBackend interface {
	KillPrimary(context.Context, Node) error
	ConfirmPrimaryExit(context.Context, Node) (code int, restart string, err error)
	ConfirmOldRouteDown(context.Context, Node) error
	DetachPrimary(context.Context, Node) error
	Promote(context.Context, Node) (PromotedObservation, error)
	DenyOldWriter(context.Context, Node, Node) error
	ExportBeforeWrites(context.Context, PromotedObservation) (Visibility, error)
	SwitchWriter(context.Context, Node) (writer PromotedObservation, oldPoolsRetired bool, err error)
	VerifyFirstWrite(context.Context, PromotedObservation) (Row, error)
	VerifyTerminal(context.Context) error
}

type CutPreparation struct {
	Root                 string
	Topology             Topology
	Cell                 Cell
	WAL                  WAL
	Clock                PromotionClock
	CutRequestObservedNS int64
	Markers              j7markers.Plan
	LedgerPrefix         restoreledger.Report
}

// CollectCutover orchestrates the planned actions on the same ledger clock
// and returns the observed prefix on failure. The hosted driver owns teardown
// and must retain that prefix. The offline CLI never supplies a backend.
func CollectCutover(ctx context.Context, now restoreledger.Clock, c CutPreparation, b IsolationBackend) (Phases, Visibility, error) {
	var visible Visibility
	var p Phases
	if err := CheckAdmission(c.Root); err != nil {
		return p, visible, err
	}
	if err := c.Topology.Validate(); err != nil {
		return p, visible, err
	}
	if b == nil || now == nil || !c.Cell.Valid() || c.Clock.UTC.IsZero() || c.Clock.AtNS <= 0 {
		return p, visible, errors.New("missing prepared cut inputs")
	}
	t, s := c.Topology, c.WAL.Cut
	p = Phases{Schema: "j10.phases.v1", BootID: s.BootID, Clock: c.Clock, SystemID: s.SystemID, OldTimeline: s.Timeline,
		PrimaryID: t.Primary.ID, StandbyID: t.Standby.ID, OldEndpoint: t.Primary.Endpoint, NewEndpoint: t.Standby.Endpoint,
		CutRequestOutstanding: c.CutRequestObservedNS != 0, CutRequestObservedNS: c.CutRequestObservedNS}
	mark := func(out *int64) error {
		at, err := now()
		if err == nil {
			*out = at
		}
		return err
	}
	if err := mark(&p.KillNS); err != nil {
		return p, visible, err
	}
	if p.KillNS <= s.CompletedNS || p.KillNS <= p.Clock.AtNS {
		return p, visible, errors.New("kill clock is not after the prepared observations")
	}
	if err := checkCutPreparation(c, p); err != nil {
		return p, visible, err
	}
	outageCtx, cancelOutage := context.WithTimeout(ctx, 2*time.Second)
	defer cancelOutage()
	if err := b.KillPrimary(outageCtx, t.Primary); err != nil {
		return p, visible, fmt.Errorf("request primary kill: %w", err)
	}
	var err error
	p.ExitCode, p.RestartPolicy, err = b.ConfirmPrimaryExit(outageCtx, t.Primary)
	if err != nil {
		return p, visible, err
	}
	if err = mark(&p.ExitNS); err != nil {
		return p, visible, err
	}
	if p.ExitCode != 137 || p.RestartPolicy != "no" {
		return p, visible, errors.New("old primary exit or restart policy failed")
	}
	if err = b.ConfirmOldRouteDown(outageCtx, t.Primary); err != nil {
		return p, visible, err
	}
	if err = mark(&p.OldDownNS); err != nil {
		return p, visible, err
	}
	p.OutageNS = max(p.ExitNS, p.OldDownNS)
	cancelOutage()
	if p.ExitNS < p.KillNS || p.OldDownNS < p.KillNS || p.OutageNS-p.KillNS > int64(2*time.Second) {
		return p, visible, errors.New("old primary outage missed the registered bound")
	}
	deadline := func(limit time.Duration) (context.Context, context.CancelFunc, error) {
		at, err := now()
		if err != nil {
			return nil, nil, err
		}
		remaining := limit - time.Duration(at-p.OutageNS)
		if remaining <= 0 || at < p.OutageNS {
			return nil, nil, errors.New("promotion milestone deadline already elapsed")
		}
		x, cancel := context.WithTimeout(ctx, remaining)
		return x, cancel, nil
	}
	promotionCtx, cancelPromotion, err := deadline(60 * time.Second)
	if err != nil {
		return p, visible, err
	}
	defer cancelPromotion()
	if err = b.DetachPrimary(promotionCtx, t.Primary); err != nil {
		return p, visible, err
	}
	p.OldDetached = true
	if err = mark(&p.IsolatedNS); err != nil {
		return p, visible, err
	}
	promoted, err := b.Promote(promotionCtx, t.Standby)
	cancelPromotion()
	if err != nil {
		return p, visible, err
	}
	p.PromotedNS, p.Timeline, p.PromotionInRecovery, p.PromotedCommit = promoted.CompletedNS, promoted.Timeline, promoted.InRecovery, promoted.Policy
	if !validPromotionObservation(promoted, p, p.IsolatedNS) || p.Timeline <= p.OldTimeline ||
		p.PromotedNS-p.OutageNS > int64(60*time.Second) {
		return p, visible, errors.New("promoted server identity, settings or deadline failed")
	}
	switchCtx, cancelSwitch, err := deadline(120 * time.Second)
	if err != nil {
		return p, visible, err
	}
	defer cancelSwitch()
	if err = b.DenyOldWriter(switchCtx, t.Primary, t.Standby); err != nil {
		return p, visible, err
	}
	if err = mark(&p.OldWriterDeniedNS); err != nil {
		return p, visible, err
	}
	visible, err = b.ExportBeforeWrites(switchCtx, promoted)
	if err != nil {
		return p, visible, err
	}
	p.PrewriteNS = visible.AtNS
	if visible.Schema != "j10.visibility.v1" || visible.SystemID != p.SystemID || visible.Timeline != p.Timeline || p.PrewriteNS < p.OldWriterDeniedNS {
		return p, visible, errors.New("pre-write export does not bind the isolated target")
	}
	writer, retired, err := b.SwitchWriter(switchCtx, t.Standby)
	cancelSwitch()
	if err != nil {
		return p, visible, err
	}
	p.SwitchNS, p.WriterCommit, p.NoOldFallback = writer.CompletedNS, writer.Policy, retired
	if _, err = EndpointSwitch(t, p); err != nil {
		return p, visible, err
	}
	if !validPromotionObservation(writer, p, p.PrewriteNS) || p.SwitchNS-p.OutageNS > int64(120*time.Second) {
		return p, visible, errors.New("reopened writer identity, settings or deadline failed")
	}
	writeCtx, cancelWrite, err := deadline(180 * time.Second)
	if err != nil {
		return p, visible, err
	}
	defer cancelWrite()
	visible.First, err = b.VerifyFirstWrite(writeCtx, writer)
	cancelWrite()
	if err != nil {
		return p, visible, err
	}
	if err = mark(&p.WriteNS); err != nil {
		return p, visible, err
	}
	if visible.First.ID == "" || p.WriteNS <= p.SwitchNS || p.WriteNS-p.OutageNS > int64(180*time.Second) {
		return p, visible, errors.New("first verified write missed the registered gate")
	}
	terminalCtx, cancelTerminal, err := deadline(600 * time.Second)
	if err != nil {
		return p, visible, err
	}
	defer cancelTerminal()
	if err = b.VerifyTerminal(terminalCtx); err != nil {
		return p, visible, err
	}
	if err = mark(&p.ReconcileNS); err != nil {
		return p, visible, err
	}
	return p, visible, p.Validate(t)
}

func validPromotionObservation(o PromotedObservation, p Phases, earliest int64) bool {
	return o.SystemID == p.SystemID && o.Timeline == p.Timeline && !o.InRecovery && o.Policy == PromotedPolicy() &&
		o.StartedNS >= earliest && o.CompletedNS >= o.StartedNS && o.CompletedNS-o.StartedNS <= int64(ClockBound)
}

func checkCutPreparation(c CutPreparation, p Phases) error {
	// The post-outage persistence check is filled with the provisional kill
	// mark here and checked again by the independent verifier using live times.
	wal := c.WAL
	if c.Cell.stalled() {
		wal.GateObservedThroughNS, p.OutageNS, p.PromotedNS = p.KillNS, p.KillNS, p.KillNS
	}
	if err := wal.Validate(c.Cell, p); err != nil {
		return err
	}
	held := c.Cell.Arm == Sync && c.Cell.Cut == Stall
	if p.CutRequestOutstanding != held || (held && (p.CutRequestObservedNS < c.WAL.SyncWaitNS ||
		p.CutRequestObservedNS > p.KillNS || p.KillNS-p.CutRequestObservedNS > int64(ClockBound))) {
		return errors.New("cut request does not bind the admitted stall")
	}
	return checkCutAcknowledgments(c, p, held)
}

func checkCutAcknowledgments(c CutPreparation, p Phases, held bool) error {
	h := c.LedgerPrefix.Header
	digest, err := c.Markers.Digest()
	if err != nil || digest != h.MarkersSHA256 || h.BootID != p.BootID || h.Drill != c.Cell.ID || h.Campaign != c.Markers.Fixture.Campaign ||
		h.Drill != c.Markers.Fixture.Drill || h.Source != c.Topology.Primary.Name || h.Target != c.Topology.Standby.Name || c.LedgerPrefix.Sealed {
		return errors.New("cut requires a bound live client ledger prefix")
	}
	x := make(exchanges, len(c.LedgerPrefix.Exchanges))
	for _, s := range c.LedgerPrefix.Exchanges {
		x[s.Operation.RequestID] = s
	}
	for i, m := range c.Markers.Markers[:7] {
		s := x[m.RequestID]
		if !markerBinding(s, m, c.Markers.Fixture, h.Source) || s.SendSynced >= p.KillNS {
			return errors.New("prepared cut lacks the sealed marker offer")
		}
		if i == 6 && held {
			if s.Outcome != nil || c.WAL.SyncWait != m.RequestID || s.Operation.ScheduledNS > c.WAL.SyncWaitNS ||
				p.KillNS-s.Operation.ScheduledNS >= int64(time.Second) {
				return errors.New("prepared sync cut lacks a witnessed outstanding marker")
			}
		} else if !s.Acked() || s.OutcomeSync >= p.KillNS || !validMarkerAcknowledgment(s) ||
			(i == 6 && p.KillNS-s.OutcomeSync > int64(2*time.Second)) {
			return errors.New("prepared cut lacks a nonempty durable acknowledged cohort")
		}
	}
	return nil
}

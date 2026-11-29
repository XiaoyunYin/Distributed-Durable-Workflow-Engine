package main

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"durable-agent-execution-engine/internal/restoreledger"
)

const (
	sourceWriterFreezeMarker = 14
	sourceWriterFreezeAction = "freeze-source-writers"
	sourceWriterFreezeReason = "J7_SOURCE_WRITERS_NOT_TERMINATED"
	sourceWriterSendReserve  = 100 * time.Millisecond
)

var sourceWriterPods = []string{"source-scheduler", "source-relay", "source-worker-control", "source-worker-1", "source-worker-2"}

var errSourceWritersNotTerminated = errors.New(sourceWriterFreezeReason)

const maxFreezeDiagnostic = 60_000

// WriterFreezeDiagnostics contains only relative times, a poll count, and
// names from the owned writer inventory.
type WriterFreezeDiagnostics struct {
	BudgetMS         int64    `json:"freeze_budget_ms"`
	ElapsedMS        int64    `json:"freeze_elapsed_ms"`
	DeleteIssuedMS   int64    `json:"delete_issued_ms"`
	WritersRemaining []string `json:"writers_remaining"`
	Polls            int64    `json:"polls"`
}

func (f WriterFreezeDiagnostics) valid() bool {
	for _, n := range [...]int64{f.BudgetMS, f.ElapsedMS, f.DeleteIssuedMS, f.Polls} {
		if n < 0 || n > maxFreezeDiagnostic {
			return false
		}
	}
	for i, name := range f.WritersRemaining {
		if !slices.Contains(sourceWriterPods, name) || (i > 0 && f.WritersRemaining[i-1] >= name) {
			return false
		}
	}
	return f.WritersRemaining != nil
}

type sourceWriterFreezeObservation struct {
	startNS, deadlineNS, lastPollNS int64
	diagnostics                     WriterFreezeDiagnostics
}

func freezeDiagnosticMS(ns int64) int64 {
	return min(max(time.Duration(ns).Milliseconds(), 0), maxFreezeDiagnostic)
}

type sourceWriterFreezeTimeout struct{ diagnostics WriterFreezeDiagnostics }

func (f *sourceWriterFreezeTimeout) Error() string { return sourceWriterFreezeReason }
func (f *sourceWriterFreezeTimeout) Unwrap() error { return errSourceWritersNotTerminated }

func (d *liveDrill) freezeSource(ctx context.Context) error {
	return d.runSourceWriterFreeze(ctx, d.freezeSourceBeforeM15)
}

func (d *liveDrill) runSourceWriterFreeze(ctx context.Context, freeze func(context.Context, *sourceWriterFreezeObservation) error) (err error) {
	// M14's hook runs after its fsynced ack. Marker offsets are already
	// validated by the sender. Use the absolute M15 slot, leaving time for
	// the next send rather than spending its jitter allowance on the freeze.
	next := d.work.work.MarkerOrigin + d.work.markers.Markers[sourceWriterFreezeMarker].OffsetNS
	deadline := next - int64(sourceWriterSendReserve)
	start, err := d.now()
	if err != nil {
		return err
	}
	observation := sourceWriterFreezeObservation{startNS: start, deadlineNS: deadline, diagnostics: WriterFreezeDiagnostics{
		BudgetMS: freezeDiagnosticMS(deadline - start), WritersRemaining: []string{},
	}}
	if start >= deadline {
		return &sourceWriterFreezeTimeout{observation.diagnostics}
	}
	ctx, cancel := context.WithTimeoutCause(ctx, time.Duration(deadline-start), errSourceWritersNotTerminated)
	defer cancel()
	defer func() {
		if errors.Is(context.Cause(ctx), errSourceWritersNotTerminated) || errors.Is(err, errSourceWritersNotTerminated) {
			err = errors.Join(err, &sourceWriterFreezeTimeout{observation.diagnostics})
		}
	}()
	if err := freeze(ctx, &observation); err != nil {
		return err
	}
	now, err := d.now()
	if err == nil && now >= deadline {
		return errSourceWritersNotTerminated
	}
	return err
}

func (d *liveDrill) freezeSourceBeforeM15(ctx context.Context, f *sourceWriterFreezeObservation) error {
	var e effectCommit
	select {
	case e = <-d.effectDone:
		d.effectDone = nil
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(2 * time.Second):
		return errors.New("E1 outcome was not committed before the source writer freeze")
	}
	if e.err != nil {
		return e.err
	}
	sum, err := savePrivateJSON(d.p.raw("source-proof.json"), e.proof)
	if err != nil {
		return err
	}
	h := d.ledger.Header()
	if err := d.witness("post-cut-effect", h.Source, d.backup.Source.Timeline, e.start, e.end, sum); err != nil {
		return err
	}
	now, err := d.now()
	if err != nil {
		return err
	}
	if now >= f.deadlineNS {
		return errSourceWritersNotTerminated
	}
	d.freezing.Store(true)
	sum, err = d.terminateSourceWriters(ctx, f)
	if err != nil {
		return err
	}
	now, err = d.now()
	if err != nil {
		return err
	}
	if now >= f.deadlineNS {
		return errSourceWritersNotTerminated
	}
	return d.witness("writers-frozen", h.Source, d.backup.Source.Timeline, f.startNS, f.lastPollNS, sum)
}

func (d *liveDrill) terminateSourceWriters(ctx context.Context, f *sourceWriterFreezeObservation) (string, error) {
	args := append([]string{"-n", d.apps.ns, "delete", "pod"}, sourceWriterPods...)
	args = append(args, "--grace-period=1", "--wait=false")
	_, deleteErr := d.h.kubectl(ctx, args...)
	if now, err := d.now(); err != nil {
		return "", errors.Join(deleteErr, err)
	} else {
		f.diagnostics.DeleteIssuedMS = freezeDiagnosticMS(now - f.startNS)
	}
	if deleteErr != nil {
		return "", deleteErr
	}
	deadline, _ := ctx.Deadline()
	var retained []string
	err := pollFixture(ctx, time.Until(deadline), func(ctx context.Context) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		f.diagnostics.Polls = min(f.diagnostics.Polls+1, maxFreezeDiagnostic)
		nodes, err := d.h.kubectl(ctx, "-n", d.apps.ns, "get", "pods", "-o", "name")
		if err != nil {
			return false, err
		}
		at, err := d.now()
		if err != nil {
			return false, err
		}
		retained = splitNames(nodes)
		remaining := f.diagnostics.WritersRemaining[:0]
		for _, name := range sourceWriterPods {
			if slices.Contains(retained, "pod/"+name) {
				remaining = append(remaining, name)
			}
		}
		slices.Sort(remaining)
		f.diagnostics.WritersRemaining = remaining
		f.lastPollNS = at
		f.diagnostics.ElapsedMS = freezeDiagnosticMS(at - f.startNS)
		if at >= f.deadlineNS {
			return false, errSourceWritersNotTerminated
		}
		return len(remaining) == 0, nil
	})
	if err != nil {
		if len(f.diagnostics.WritersRemaining) > 0 {
			err = errors.Join(err, errors.New("old application writer is still live"))
		}
		return "", err
	}
	raw, err := json.Marshal(map[string]any{
		"deleted": sourceWriterPods, "retained": retained, "freeze_elapsed_ms": f.diagnostics.ElapsedMS,
	})
	if err != nil {
		return "", err
	}
	raw = append(raw, '\n')
	return restoreledger.SHA256(raw), writeEvidenceBytes(d.p.cfg("source-writers-frozen.json"), raw)
}

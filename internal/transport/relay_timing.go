package transport

import (
	"context"
	"time"

	"durable-agent-execution-engine/internal/state"
	"durable-agent-execution-engine/internal/telemetry"
)

func (r *Relay) publish(ctx context.Context, event state.OutboxEvent) error {
	started := r.Config.Metrics.StartStage()
	err := r.Broker.Publish(ctx, event)
	r.observeStageSince(telemetry.StageRelayBrokerPublish, started)
	return err
}

func (r *Relay) finalizePublication(ctx context.Context, event state.OutboxEvent, acknowledged bool,
	publishErr string, retryAfter time.Duration) error {
	started := r.Config.Metrics.StartStage()
	err := r.Store.FinalizeOutboxPublication(ctx, event.EventID, r.Config.OwnerID, event.RelayAttempts,
		acknowledged, publishErr, retryAfter)
	r.observeStageSince(telemetry.StageRelayFinalize, started)
	return err
}

func (r *Relay) observeStageSince(stage telemetry.Stage, start time.Time) {
	if !start.IsZero() {
		r.observeStage(stage, time.Since(start))
	}
}

func (r *Relay) observeStage(stage telemetry.Stage, elapsed time.Duration) {
	r.Config.Metrics.RecordStage(stage, elapsed)
	if r.Config.ObserveStage != nil {
		r.Config.ObserveStage(stage, elapsed)
	}
}

package j9aharness

import (
	"context"
	"errors"
	"fmt"
	"time"

	"durable-agent-execution-engine/internal/state"
	"durable-agent-execution-engine/internal/telemetry"
	"durable-agent-execution-engine/internal/transport"
	"github.com/jackc/pgx/v5"
)

var Controls = []string{"short", "failing-broker", "claim-error", "finalization-error", "cancellation", "drain"}

type ControlEvidence struct {
	Name     string        `json:"name"`
	Before   []Publication `json:"before"`
	After    []Publication `json:"after"`
	Stages   []StageSample `json:"stages"`
	Started  []Start       `json:"starts"`
	Errors   []string      `json:"pass_errors"`
	Acked    int           `json:"broker_acks"`
	Rejected int           `json:"broker_rejections"`
}

type controlBroker struct {
	result *ControlEvidence
}

func (b controlBroker) Publish(_ context.Context, _ state.OutboxEvent) error {
	if b.result.Name == "failing-broker" {
		b.result.Rejected++
		return errors.New("qualification broker rejected publish")
	}
	b.result.Acked++
	return nil
}

func (b controlBroker) Close() error { return nil }

func RunControl(ctx context.Context, dsn, name string) (ControlEvidence, error) {
	result := ControlEvidence{Name: name}
	db, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return result, errors.New("connect to isolated qualification database")
	}
	defer db.Close(ctx)
	if name == "short" {
		_, err = db.Exec(ctx, `DELETE FROM engine.outbox WHERE event_id NOT IN (
			SELECT event_id FROM engine.outbox ORDER BY created_at, event_id LIMIT 7)`)
		if err != nil {
			return result, err
		}
	}
	_, result.Before, err = finalSeeded(ctx, db)
	if err != nil {
		return result, err
	}
	store, err := state.NewFromURL(ctx, dsn)
	if err != nil {
		return result, errors.New("connect to isolated qualification relay database")
	}
	defer store.Close()
	metrics := telemetry.NewWithStageTimings("relay", true)
	var run SeedRun
	relay := newWitnessedRelay(store, controlBroker{&result}, metrics, "on", &run)
	controlCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	drain := make(chan struct{})
	relay.Config.Drain = drain
	switch name {
	case "claim-error":
		invalid := int16(-1)
		relay.Config.PartitionID = &invalid
	case "finalization-error":
		witness := relay.Config.AfterClaimBoundary
		relay.Config.AfterClaimBoundary = func(boundary string, row state.OutboxEvent) error {
			if err := witness(boundary, row); err != nil {
				return err
			}
			if boundary == "after_broker_ack" {
				_, err := db.Exec(ctx, "UPDATE engine.outbox SET claim_owner=$1 WHERE event_id=$2",
					state.NewID(), row.EventID)
				return err
			}
			return nil
		}
	case "cancellation":
		relay.Config.OnSuccess = func(transport.RelayReport) { cancel() }
	case "drain":
		relay.Config.OnSuccess = func(transport.RelayReport) { close(drain) }
	case "short", "failing-broker":
	default:
		return result, errors.New("unknown J9a qualification control")
	}
	relay.RunWakeup(controlCtx)
	result.Stages, result.Started, result.Errors = run.Stage, run.Evidence.Starts, run.PassErrors
	_, result.After, err = finalSeeded(ctx, db)
	if err != nil {
		return result, err
	}
	return result, ReplayControl(result)
}

func ReplayControl(e ControlEvidence) error {
	passCount := 0
	for _, sample := range e.Stages {
		if sample.Stage == telemetry.StageRelayClaim {
			passCount++
		}
		if sample.NS < 0 || sample.NS > 60*time.Second {
			return errors.New("invalid qualification control sample")
		}
	}
	wantRows, wantAttempts, wantPublished, wantErrors, wantAcks, wantRejects := FixtureRows, 10, 0, 0, 0, 0
	switch e.Name {
	case "short":
		wantRows, wantAttempts, wantPublished, wantAcks = 7, 7, 7, 7
	case "failing-broker":
		wantRejects = 10
	case "claim-error":
		wantAttempts, wantErrors = 0, 1
	case "finalization-error":
		wantErrors, wantAcks = 1, 1
	case "drain", "cancellation":
		wantPublished, wantAcks = 10, 10
	default:
		return errors.New("unknown qualification control")
	}
	if passCount != 1 || len(e.Before) != wantRows || len(e.After) != wantRows ||
		len(e.Errors) != wantErrors || e.Acked != wantAcks || e.Rejected != wantRejects ||
		len(e.Started) != wantAcks+wantRejects {
		return fmt.Errorf("registered control %s pass, population, attempts or acknowledgements differ", e.Name)
	}
	for i, before := range e.Before {
		after := e.After[i]
		expected := 0
		if i < wantAttempts {
			expected = 1
		}
		expectedState := "PENDING"
		expectedAck := 0
		if i < wantPublished {
			expectedState, expectedAck = "PUBLISHED", 1
		} else if i < wantAttempts && e.Name == "finalization-error" {
			expectedState = "CLAIMED"
		}
		if before.ID == "" || before.ID != after.ID || before.State != "PENDING" ||
			before.At != nil || before.Attempts != 0 || before.Acked != 0 ||
			after.Attempts != expected || after.Acked != expectedAck || after.State != expectedState ||
			(after.At != nil) != (expectedState == "PUBLISHED") {
			return fmt.Errorf("control %s row %q differs from the one-wakeup bound", e.Name, after.ID)
		}
	}
	return nil
}

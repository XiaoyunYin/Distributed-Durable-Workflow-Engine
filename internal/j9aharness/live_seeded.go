package j9aharness

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"time"

	"durable-agent-execution-engine/internal/state"
	"durable-agent-execution-engine/internal/telemetry"
	"durable-agent-execution-engine/internal/transport"
	"github.com/jackc/pgx/v5"
)

type StageSample struct {
	Stage telemetry.Stage `json:"stage"`
	NS    time.Duration   `json:"ns"`
}

type SeedRun struct {
	Evidence    Seeded           `json:"evidence"`
	StartBroker []PartitionCut   `json:"start_broker"`
	EndBroker   []PartitionCut   `json:"end_broker"`
	Before      string           `json:"scrape_before"`
	After       string           `json:"scrape_after"`
	Stage       []StageSample    `json:"stage_samples"`
	PassErrors  []string         `json:"pass_errors"`
	Profiles    *Profiles        `json:"profiles,omitempty"`
	Resources   []ResourceSample `json:"resource_samples"`
}

func dbClock(ctx context.Context, conn *pgx.Conn) (time.Time, error) {
	var clock time.Time
	err := conn.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&clock)
	return clock.UTC(), err
}

func RunSeeded(ctx context.Context, dsn, kafka, mode string, manifest []ManifestRow, diagnostics bool,
	recordActivation func(time.Time) error) (output SeedRun, retErr error) {
	if mode != "off" && mode != "on" {
		return output, errors.New("invalid seeded arm mode")
	}
	db, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return output, errors.New("connect to isolated seeded observation database")
	}
	defer db.Close(ctx)
	store, err := state.NewFromURL(ctx, dsn)
	if err != nil {
		return output, errors.New("connect to isolated seeded relay database")
	}
	defer store.Close()
	broker, err := transport.NewKafkaBroker([]string{kafka}, state.EventTopic)
	if err != nil {
		return output, err
	}
	defer broker.Close()
	metrics := telemetry.NewWithStageTimings("relay", true)
	store.SetTelemetry(metrics)
	output.Evidence.Mode = mode
	output.Evidence.Initial, err = initialClaimable(ctx, db)
	if err != nil || len(manifest) != FixtureRows || !slices.Equal(output.Evidence.Initial, manifest) {
		return output, fmt.Errorf("initial seeded manifest invalid: %w", err)
	}
	var previous int
	if err := db.QueryRow(ctx, "SELECT count(*) FROM engine.outbox_publications").Scan(&previous); err != nil || previous != 0 {
		return output, errors.New("seeded publication history is not empty")
	}
	topics := []string{state.EventTopic, state.TaskTopic}
	output.StartBroker, _, err = BrokerCut(ctx, kafka, topics, false)
	if err != nil {
		return output, err
	}
	output.Before = metrics.Render()
	baseline, err := sampleResources(ctx, db)
	if err != nil {
		return output, err
	}
	output.Resources = append(output.Resources, baseline)
	var observations SeedRun
	relay := newWitnessedRelay(store, broker, metrics, mode, &observations)
	first := make(chan struct{})
	observe := relay.Config.ObserveStage
	relay.Config.ObserveStage = func(stage telemetry.Stage, elapsed time.Duration) {
		observe(stage, elapsed)
		if stage == telemetry.StageRelayStartup {
			close(first)
		}
	}
	c := &output.Evidence.Clock
	c.Activation, err = dbClock(ctx, db)
	if err != nil {
		return output, err
	}
	if err := recordActivation(c.Activation); err != nil {
		return output, err
	}
	c.Lower, err = dbClock(ctx, db)
	if err != nil {
		return output, err
	}
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	drain := make(chan struct{})
	relay.Config.Drain = drain
	done := make(chan error, 1)
	go func() { done <- relay.Run(runCtx) }()
	joined := false
	defer func() {
		cancel()
		if !joined {
			<-done
		}
		output.Stage = observations.Stage
		output.PassErrors = observations.PassErrors
		output.Evidence.Starts = observations.Evidence.Starts
		output.Evidence.Wakeups = observations.Evidence.Wakeups
	}()
	select {
	case <-first:
	case <-runCtx.Done():
		return output, runCtx.Err()
	}
	c.Upper, err = dbClock(ctx, db)
	if err != nil || c.Upper.Sub(c.Activation) > ReleaseBound {
		return output, fmt.Errorf("startup release exceeded the registered DB-clock bracket: %w", err)
	}
	type response struct {
		profiles Profiles
		err      error
	}
	var profileResult chan response
	if diagnostics {
		profileResult = make(chan response, 1)
		go func() {
			captureCtx, stop := context.WithTimeout(runCtx, 13*time.Second)
			defer stop()
			profiles, err := captureProfiles(captureCtx, dsn)
			profileResult <- response{profiles, err}
		}()
	}
	waitCtx, stopWait := context.WithTimeout(ctx, Cutoff)
	err = waitSeeded(waitCtx, db, c.Activation.Add(Cutoff), &output.Resources)
	stopWait()
	if err != nil {
		return output, err
	}
	close(drain)
	select {
	case err = <-done:
	case <-time.After(5 * time.Second):
		cancel()
		err = <-done
	}
	joined = true
	if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		return output, err
	}
	if profileResult != nil {
		captured := <-profileResult
		output.Profiles = &captured.profiles
		if captured.err != nil {
			return output, captured.err
		}
	}
	output.After = metrics.Render()
	ending, err := sampleResources(ctx, db)
	if err != nil {
		return output, err
	}
	output.Resources = append(output.Resources, ending)
	c.Cut, output.Evidence.Final, err = finalSeeded(ctx, db)
	if err != nil {
		return output, err
	}
	output.EndBroker, output.Evidence.Broker, err = BrokerCut(ctx, kafka, topics, true)
	if err != nil {
		return output, err
	}
	if len(observations.PassErrors) != 0 {
		return output, errors.New("healthy seeded relay observed a pass error")
	}
	return output, nil
}

func newWitnessedRelay(store *state.Store, broker transport.Broker, metrics *telemetry.Metrics, mode string, output *SeedRun) *transport.Relay {
	pass := 0
	return transport.NewRelay(store, broker, transport.RelayConfig{
		Metrics: metrics, FullBatchLoop: mode == "on",
		OnError: func(error) { output.PassErrors = append(output.PassErrors, "relay pass error") },
		ObserveStage: func(stage telemetry.Stage, elapsed time.Duration) {
			if len(output.Stage) < FixtureRows*12 {
				output.Stage = append(output.Stage, StageSample{stage, elapsed})
			}
			switch stage {
			case telemetry.StageRelayClaim:
				pass++
			case telemetry.StageRelayStartup:
				output.Evidence.Wakeups.Startup++
			case telemetry.StageRelayWaitPoll:
				output.Evidence.Wakeups.Poll++
			case telemetry.StageRelayWaitNotify:
				output.Evidence.Wakeups.Notify++
			}
		},
		AfterClaimBoundary: func(boundary string, event state.OutboxEvent) error {
			if boundary == "before_publish" {
				output.Evidence.Starts = append(output.Evidence.Starts, Start{event.EventID, pass})
			}
			return nil
		},
	})
}

func waitSeeded(ctx context.Context, db *pgx.Conn, cutoff time.Time, samples *[]ResourceSample) error {
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		var finished bool
		err := db.QueryRow(ctx, `SELECT clock_timestamp() >= $1 OR NOT EXISTS
			(SELECT 1 FROM engine.outbox WHERE publish_state <> 'PUBLISHED')`, cutoff).Scan(&finished)
		if ctx.Err() == context.DeadlineExceeded {
			return nil
		}
		if err != nil || finished {
			return err
		}
		if time.Since((*samples)[len(*samples)-1].DBAt) >= time.Second {
			record, err := sampleResources(ctx, db)
			if ctx.Err() == context.DeadlineExceeded {
				return nil
			}
			if err != nil {
				return err
			}
			*samples = append(*samples, record)
		}
		select {
		case <-ctx.Done():
			if ctx.Err() == context.DeadlineExceeded {
				return nil
			}
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func finalSeeded(ctx context.Context, db *pgx.Conn) (time.Time, []Publication, error) {
	tx, err := db.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return time.Time{}, nil, err
	}
	defer tx.Rollback(ctx)
	var clock time.Time
	if err := tx.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&clock); err != nil {
		return time.Time{}, nil, err
	}
	rows, err := tx.Query(ctx, `SELECT o.event_id::text, o.publish_state, o.published_at, o.relay_attempts,
		(SELECT count(*) FROM engine.outbox_publications p WHERE p.event_id=o.event_id AND broker_acknowledged)
		FROM engine.outbox o ORDER BY o.created_at, o.event_id`)
	if err != nil {
		return time.Time{}, nil, err
	}
	defer rows.Close()
	var result []Publication
	for rows.Next() {
		var row Publication
		if err := rows.Scan(&row.ID, &row.State, &row.At, &row.Attempts, &row.Acked); err != nil {
			return time.Time{}, nil, err
		}
		result = append(result, row)
	}
	if err := rows.Err(); err != nil {
		return time.Time{}, nil, err
	}
	return clock.UTC(), result, tx.Commit(ctx)
}

func PrintActivation(output io.Writer, dbTime time.Time) error {
	return json.NewEncoder(output).Encode(map[string]time.Time{"activation": dbTime})
}

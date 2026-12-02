// Command j9a-harness prepares the sealed fixture and verifies J9a evidence.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"strconv"
	"time"

	"durable-agent-execution-engine/internal/j9aharness"
	"github.com/jackc/pgx/v5"
)

func printJSON(value any) error {
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetEscapeHTML(false)
	return encoder.Encode(value)
}

func run(ctx context.Context, args []string) error {
	switch {
	case len(args) == 2 && args[0] == "fixture":
		fixture, err := j9aharness.FixtureFromGrid(args[1])
		if err != nil {
			return err
		}
		return printJSON(fixture)
	case len(args) == 1 && args[0] == "dry-run":
		for _, kind := range []string{"qualification", j9aharness.ObserverQualification, "pair", "bridge", "tuning-pair"} {
			stages, capMinutes, _ := j9aharness.Plan(kind)
			remaining, err := j9aharness.Forecast(kind, 0, 0, nil)
			if err != nil {
				return err
			}
			entry := map[string]any{
				"kind": kind, "forecast_minutes": remaining / 60, "cap_minutes": capMinutes, "stages": stages,
				"arm_order": j9aharness.Orders, "seeded_rows": j9aharness.FixtureRows,
				"cutoff_seconds": j9aharness.Cutoff.Seconds(), "quiet_seconds": j9aharness.Quiet.Seconds(),
				"source_archive": j9aharness.GridArchiveURL, "source_archive_sha256": j9aharness.GridArchiveSHA,
			}
			if kind == j9aharness.ObserverQualification {
				entry["job"], entry["arm_order"], entry["seeded_rows"] = 0, j9aharness.Orders[0], 0
				entry["workflow_checks"], entry["measured_pairs"] = 2, 0
				entry["offered_per_arm"], entry["load_seed_job"] = j9aharness.ABound, 1
				delete(entry, "source_archive")
				delete(entry, "source_archive_sha256")
			}
			if err := printJSON(entry); err != nil {
				return err
			}
		}
		return nil
	case len(args) == 4 && args[0] == "forecast":
		elapsed, err := strconv.Atoi(args[2])
		if err != nil {
			return err
		}
		completed, err := strconv.Atoi(args[3])
		if err != nil {
			return err
		}
		var observed map[string]int
		if err := json.NewDecoder(os.Stdin).Decode(&observed); err != nil {
			return err
		}
		reserved, err := j9aharness.Forecast(args[1], elapsed, completed, observed)
		if err != nil {
			return err
		}
		return printJSON(map[string]int{"remaining_seconds": reserved})
	case len(args) == 1 && args[0] == "restore":
		return restore(ctx)
	case len(args) == 1 && args[0] == "park":
		<-ctx.Done()
		return ctx.Err()
	case len(args) == 2 && args[0] == "activation":
		file, err := os.Open(args[1])
		if err != nil {
			return err
		}
		defer file.Close()
		_, err = io.Copy(os.Stdout, io.LimitReader(file, 4096))
		return err
	case len(args) == 3 && args[0] == "seeded":
		return seeded(ctx, args[1], args[2], false)
	case len(args) == 3 && args[0] == "diagnostic":
		return seeded(ctx, args[1], args[2], true)
	case len(args) == 2 && args[0] == "control":
		result, err := j9aharness.RunControl(ctx, os.Getenv("DATABASE_URL"), args[1])
		if writeErr := printJSON(result); err == nil {
			err = writeErr
		}
		return err
	case len(args) == 3 && args[0] == "replay":
		result, err := j9aharness.ReplayBundle(args[1], args[2])
		if err != nil {
			return err
		}
		return printJSON(result)
	case len(args) == 2 && args[0] == "seal":
		index, err := j9aharness.SealBundle(args[1])
		if err != nil {
			return err
		}
		return printJSON(index)
	case len(args) == 1 && args[0] == "campaign":
		var input struct {
			Pairs  []j9aharness.BundleResult `json:"pairs"`
			Bridge j9aharness.BundleResult   `json:"bridge"`
		}
		if err := json.NewDecoder(os.Stdin).Decode(&input); err != nil {
			return err
		}
		return printJSON(map[string]any{"registered_gain": j9aharness.CampaignGain(input.Pairs, input.Bridge),
			"pairs": input.Pairs, "bridge": input.Bridge, "completed_pair_ratio_range": j9aharness.CampaignRatioRange(input.Pairs)})
	default:
		return errors.New("expected fixture, dry-run, forecast, restore, seeded, control or replay")
	}
}

func restore(ctx context.Context) error {
	var fixture j9aharness.Fixture
	if err := json.NewDecoder(os.Stdin).Decode(&fixture); err != nil {
		return err
	}
	conn, err := pgx.Connect(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		return errors.New("cannot connect to the isolated fixture database")
	}
	defer conn.Close(ctx)
	return j9aharness.RestoreFixture(ctx, conn, fixture)
}

func seeded(ctx context.Context, mode, marker string, diagnostics bool) error {
	value := "0"
	if mode == "on" {
		value = "1"
	}
	if os.Getenv("RUNTIME_RELAY_FULL_BATCH_LOOP") != value || os.Getenv("RUNTIME_J9A_STAGE_TIMINGS") != "1" {
		return errors.New("seeded arm lacks its explicit registered runtime mode and timing switch")
	}
	var manifest []j9aharness.ManifestRow
	if err := json.NewDecoder(os.Stdin).Decode(&manifest); err != nil {
		return err
	}
	result, err := j9aharness.RunSeeded(ctx, os.Getenv("DATABASE_URL"), os.Getenv("KAFKA_BOOTSTRAP_SERVERS"),
		mode, manifest, diagnostics, func(at time.Time) error {
			file, err := os.OpenFile(marker, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
			if err != nil {
				return err
			}
			defer file.Close()
			if err := j9aharness.PrintActivation(file, at); err != nil {
				return err
			}
			return file.Sync()
		})
	if writeErr := printJSON(result); err == nil {
		err = writeErr
	}
	return err
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
	defer cancel()
	if err := run(ctx, os.Args[1:]); err != nil {
		_, _ = io.WriteString(os.Stderr, err.Error()+"\n")
		os.Exit(1)
	}
}

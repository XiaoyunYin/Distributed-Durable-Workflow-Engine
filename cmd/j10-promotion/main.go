// j10-promotion plans or verifies the PostgreSQL promotion drill offline.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"durable-agent-execution-engine/internal/j10promotion"
)

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string, out io.Writer) error {
	if len(args) == 0 {
		return errors.New("expected dry-run, admit, index, or verify-drill")
	}
	cmd := args[0]
	flags := flag.NewFlagSet(cmd, flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	switch cmd {
	case "dry-run", "admit", "reseal", "check-candidate":
		root := flags.String("root", ".", "repository root")
		if err := parse(flags, args[1:]); err != nil {
			return err
		}
		if cmd == "reseal" {
			return j10promotion.ResealCandidate(*root)
		}
		if cmd == "check-candidate" {
			_, err := j10promotion.CheckCandidate(*root)
			return err
		}
		admission := j10promotion.CheckAdmission(*root)
		if cmd == "admit" {
			return admission
		}
		return dryRun(*root, admission, out)
	case "index", "verify-drill":
		dir := flags.String("dir", "", "absolute evidence directory")
		var seal string
		if cmd == "verify-drill" {
			flags.StringVar(&seal, "index-sha256", "", "independently retained index SHA256")
		}
		if err := parse(flags, args[1:]); err != nil {
			return err
		}
		if *dir == "" {
			return errors.New("--dir is required")
		}
		if cmd == "index" {
			data, err := j10promotion.Manifest(*dir)
			if err != nil {
				return err
			}
			_, err = out.Write(data)
			return err
		}
		verdict, err := j10promotion.Verify(*dir, seal)
		return errors.Join(json.NewEncoder(out).Encode(verdict), err)
	default:
		return fmt.Errorf("unknown subcommand %q", cmd)
	}
}

func parse(flags *flag.FlagSet, args []string) error {
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("unexpected positional arguments")
	}
	return nil
}

type dryPlan struct {
	Schema                string                      `json:"schema"`
	Admission             string                      `json:"admission"`
	QualificationForecast int                         `json:"qualification_forecast_min"`
	MeasurementForecast   int                         `json:"measurement_forecast_min"`
	Cap                   int                         `json:"job_cap_min"`
	Qualification         []j10promotion.TopologyPlan `json:"qualification"`
	Measurement           []j10promotion.TopologyPlan `json:"measurement"`
}

func dryRun(root string, admission error, out io.Writer) error {
	image, err := j10promotion.ReadPostgresImage(root)
	if err != nil {
		return err
	}
	t := j10promotion.Topology{Schema: "j10.topology.v1", Image: image, Network: "j10-fixture-net", KindNodes: 1,
		Primary: j10promotion.Node{Name: "j10-fixture-primary", Volume: "j10-primary-volume", Endpoint: "j10-primary-service", ID: strings.Repeat("1", 64)},
		Standby: j10promotion.Node{Name: "j10-fixture-standby", Volume: "j10-standby-volume", Endpoint: "j10-standby-service", ID: strings.Repeat("2", 64)}}
	report := dryPlan{Schema: "j10.dry-run.v1", Admission: "eligible", Cap: j10promotion.JobCapMinutes}
	if admission != nil {
		report.Admission = admission.Error()
	}
	for _, qualification := range []bool{true, false} {
		n, err := j10promotion.Forecast(qualification, false, 0, 0, j10promotion.Minutes{})
		if err != nil {
			return err
		}
		var plans []j10promotion.TopologyPlan
		for _, c := range j10promotion.Cells(qualification) {
			p, err := j10promotion.PlanTopology(t, c, "/run/j10/private")
			if err != nil {
				return err
			}
			plans = append(plans, p)
		}
		if qualification {
			report.QualificationForecast, report.Qualification = n, plans
		} else {
			report.MeasurementForecast, report.Measurement = n, plans
		}
	}
	enc := json.NewEncoder(out)
	enc.SetIndent("", "  ")
	return enc.Encode(report)
}

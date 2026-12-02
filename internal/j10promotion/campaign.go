package j10promotion

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"time"

	"durable-agent-execution-engine/internal/restoreledger"
)

type RunIdentity struct {
	Mode, Campaign, Run, Revision, Candidate, Main string
}
type CellResult struct {
	ID                   string   `json:"id"`
	Status               string   `json:"status"`
	Stage                string   `json:"stage,omitempty"`
	SubStep              CellStep `json:"sub_step,omitempty"`
	Reason               string   `json:"reason,omitempty"`
	Forecast             int      `json:"forecast_minutes,omitempty"`
	VerdictSHA           string   `json:"verdict_sha256,omitempty"`
	IndexSHA             string   `json:"index_sha256,omitempty"`
	ResourceSHA          string   `json:"resource_sha256,omitempty"`
	Cleanup              bool     `json:"cleanup_verified"`
	BrokerSHA            string   `json:"broker_sha256,omitempty"`
	CleanupSHA           string   `json:"cleanup_sha256,omitempty"`
	MarkerDiagnosticsSHA string   `json:"marker_diagnostics_sha256,omitempty"`
}
type CampaignReport struct {
	Schema           string            `json:"schema"`
	Identity         RunIdentity       `json:"identity"`
	Status           string            `json:"status"`
	Stage            string            `json:"stage"`
	Cells            []CellResult      `json:"cells"`
	Fencing          string            `json:"fencing"`
	InitialForecast  int               `json:"initial_forecast_minutes"`
	JobCap           int               `json:"job_cap_minutes"`
	Cleanup          bool              `json:"cleanup_verified"`
	BootstrapFailure *BootstrapFailure `json:"bootstrap_failure,omitempty"`
}
type Qualification struct {
	Schema   string       `json:"schema"`
	Identity RunIdentity  `json:"identity"`
	Cells    []CellResult `json:"cells"`
}

var runName = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,31}$`)
var revisionName = regexp.MustCompile(`^[a-f0-9]{40}$`)

func (r RunIdentity) Valid() bool {
	n, err := strconv.ParseUint(r.Run, 10, 64)
	return (r.Mode == "qualification" || r.Mode == "measurement") && runName.MatchString(r.Campaign) &&
		err == nil && n > 0 && strconv.FormatUint(n, 10) == r.Run && revisionName.MatchString(r.Revision) &&
		revisionName.MatchString(r.Main) && restoreledger.IsSHA256(r.Candidate)
}

func CheckQualification(path, run string, r RunIdentity) error {
	raw, err := readFile(filepath.Dir(path), filepath.Base(path))
	if err != nil {
		return errors.New("J10_QUALIFICATION: passing receipt is unavailable")
	}
	var q Qualification
	if readObject(raw, &q) != nil || q.Schema != "j10.qualification.v1" || !q.Identity.Valid() || q.Identity.Mode != "qualification" ||
		q.Identity.Run != run || q.Identity.Run == r.Run || q.Identity.Revision != r.Revision || q.Identity.Candidate != r.Candidate ||
		len(q.Cells) != 2 {
		return errors.New("J10_QUALIFICATION: reviewed receipt differs from the exact candidate or run")
	}
	for i, c := range q.Cells {
		if !cellPassed(c, Cells(true)[i]) {
			return errors.New("J10_QUALIFICATION: incomplete qualification cell evidence")
		}
	}
	return nil
}

func cellPassed(r CellResult, c Cell) bool {
	return r.ID == c.ID && r.Status == "PASS" && r.Cleanup && restoreledger.IsSHA256(r.VerdictSHA) &&
		restoreledger.IsSHA256(r.IndexSHA) && restoreledger.IsSHA256(r.ResourceSHA) &&
		restoreledger.IsSHA256(r.BrokerSHA) && restoreledger.IsSHA256(r.CleanupSHA)
}

// CampaignBackend owns the one-node fixture and receipts. Cell must attempt
// its resource teardown even after cancellation and preserve its partial result.
type CampaignBackend interface {
	Bootstrap(context.Context) error
	Cell(context.Context, Cell) (CellResult, Verdict, error)
	Between(context.Context) error
	Teardown(context.Context) error
}

func RunCampaign(ctx context.Context, now restoreledger.Clock, start int64, id RunIdentity, retained string, b CampaignBackend) (err error) {
	if !id.Valid() || start <= 0 || now == nil || b == nil {
		return errors.New("invalid J10 campaign invocation")
	}
	qualify := id.Mode == "qualification"
	cells := Cells(qualify)
	initial, _ := Forecast(qualify, false, 0, 0, Minutes{})
	report := CampaignReport{Schema: "j10.campaign.v1", Identity: id, Status: "STOPPED", Stage: "bootstrap", InitialForecast: initial, JobCap: JobCapMinutes, Fencing: "UNTESTED_OPEN"}
	for _, c := range cells {
		report.Cells = append(report.Cells, CellResult{ID: c.ID, Status: "UNPERFORMED"})
	}
	save := func() error { return replaceJSON(retained, "campaign.json", report) }
	if err = save(); err != nil {
		return errors.New("J10 campaign status could not be retained")
	}
	var verdicts []Verdict
	defer func() {
		teardown, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
		defer cancel()
		report.Cleanup = b.Teardown(teardown) == nil
		if !report.Cleanup {
			if err == nil {
				report.Stage = "cleanup"
			}
			err = errors.Join(err, errors.New("J10 owned cleanup could not be verified"))
		}
		report.Fencing = CampaignFencing(verdicts)
		if err == nil && qualify {
			err = replaceJSON(retained, "qualification.json", Qualification{"j10.qualification.v1", id, report.Cells})
			if err != nil {
				report.Stage = "qualification-seal"
			}
		}
		if err == nil {
			report.Status, report.Stage = "PASS", "complete"
		} else {
			report.Status = "STOPPED"
		}
		if saveErr := save(); saveErr != nil {
			err = errors.Join(err, errors.New("J10 campaign status could not be retained"))
		}
	}()
	elapsed := func() (int64, error) {
		mark, err := now()
		if err != nil || mark < start {
			return 0, errors.New("J10 monotonic campaign clock is invalid")
		}
		return mark - start, nil
	}
	ceilMinutes := func(ns int64) int { return int((ns + int64(time.Minute) - 1) / int64(time.Minute)) }
	used, e := elapsed()
	if e != nil {
		return e
	}
	if _, e = Forecast(qualify, false, ceilMinutes(used), 0, Minutes{}); e != nil {
		return e
	}
	left := time.Duration(JobCapMinutes-35)*time.Minute - time.Duration(used)
	work, cancel := context.WithTimeout(ctx, left)
	defer cancel()
	bootCtx, revoke := context.WithTimeout(work, 35*time.Minute)
	err = b.Bootstrap(bootCtx)
	revoke()
	if err != nil {
		failure := publicBootstrapError(err)
		report.BootstrapFailure = &failure.failure
		return fmt.Errorf("J10 bootstrap failed (%s): %w", failure.failure.Stage, failure)
	}
	elapsedBoot, e := elapsed()
	if e != nil {
		return e
	}
	observed := Minutes{Bootstrap: ceilMinutes(elapsedBoot)}
	for i, c := range cells {
		report.Stage = "forecast"
		before, e := elapsed()
		if e != nil {
			return e
		}
		forecast, e := Forecast(qualify, true, ceilMinutes(before), i, observed)
		if e != nil {
			return e
		}
		report.Cells[i] = CellResult{ID: c.ID, Status: "STARTED", Forecast: forecast}
		report.Stage = "cell"
		if e = save(); e != nil {
			return e
		}
		got, v, e := b.Cell(work, c)
		got.ID, got.Forecast = c.ID, forecast
		if got.Status == "" {
			got.Status = "STOPPED"
		}
		verdicts = append(verdicts, v)
		cellFailed := e != nil || !cellPassed(got, c) || v.Status != "PASS" || v.Cell != c || v.Campaign != id.Campaign || v.Revision != id.Revision
		if cellFailed {
			report.Stage = got.Stage
			if report.Stage == "" {
				report.Stage = "cell"
			}
			if got.SubStep == "" {
				got.SubStep = CellExecute
			}
			got.Reason = FailureMessage("cell execution or evidence was incomplete", e)
		}
		report.Cells[i] = got
		if cellFailed {
			return &operationError{
				message: fmt.Sprintf("J10 cell %s stopped at %s (%s): %s", c.ID, report.Stage, got.SubStep, got.Reason),
				cause:   e,
			}
		}
		after, e := elapsed()
		if e != nil {
			return e
		}
		observed.Cell = max(observed.Cell, ceilMinutes(after-before))
		if e = save(); e != nil {
			return e
		}
		if i+1 == len(cells) {
			break
		}
		report.Stage = "between"
		if e = b.Between(work); e != nil {
			return errors.New("J10 between-cell resources failed")
		}
		between, e := elapsed()
		if e != nil {
			return e
		}
		observed.Between = max(observed.Between, ceilMinutes(between-after))
	}
	return nil
}

func replaceJSON(dir, name string, value any) error {
	raw, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".j10-report-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(append(raw, '\n'))
	if err = errors.Join(err, f.Sync(), f.Close()); err != nil {
		return err
	}
	if err = os.Rename(f.Name(), filepath.Join(dir, name)); err != nil {
		return err
	}
	handle, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer handle.Close()
	// Windows supports offline candidate and campaign fixtures; directory fsync
	// is required on the hosted Linux boundary.
	return syncReportDirectory(handle)
}

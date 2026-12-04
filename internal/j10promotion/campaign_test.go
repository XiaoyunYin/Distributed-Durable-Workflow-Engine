package j10promotion

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"durable-agent-execution-engine/internal/restoreledger"
)

type campaignClock struct{ at int64 }

func (c *campaignClock) now() (int64, error) { c.at++; return c.at, nil }
func (c *campaignClock) advance(m int)       { c.at += int64(m) * int64(time.Minute) }

type fakeBackend struct {
	clock     *campaignClock
	bootstrap int
	cellMin   int
	betweenM  int
	failCell  string
	failBoot  error
	failTear  error
	failStep  string
	calls     []string
	cells     []string
}

func (b *fakeBackend) Bootstrap(context.Context) error {
	b.calls = append(b.calls, "bootstrap")
	b.clock.advance(b.bootstrap)
	return b.failBoot
}

func (b *fakeBackend) Cell(_ context.Context, c Cell) (CellResult, Verdict, error) {
	b.calls = append(b.calls, "cell:"+c.ID)
	b.cells = append(b.cells, c.ID)
	b.clock.advance(b.cellMin)
	digest := restoreledger.SHA256([]byte(c.ID))
	r := CellResult{ID: c.ID, Status: "PASS", VerdictSHA: digest, IndexSHA: digest, ResourceSHA: digest, BrokerSHA: digest, CleanupSHA: digest, Cleanup: true}
	v := Verdict{Schema: "j10.verdict.v1", Status: "PASS", Cell: c, Campaign: "j10-first", Revision: strings.Repeat("b", 40)}
	if c.ID == b.failCell {
		r.Status, r.Stage = "STOPPED", b.failStep
		v.Status = "INVALID"
		return r, v, errors.New("stage failed")
	}
	return r, v, nil
}

func (b *fakeBackend) Between(context.Context) error {
	b.calls = append(b.calls, "between")
	b.clock.advance(b.betweenM)
	return nil
}

func (b *fakeBackend) Teardown(context.Context) error {
	b.calls = append(b.calls, "teardown")
	return b.failTear
}

func campaignIdentity(mode string) RunIdentity {
	return RunIdentity{Mode: mode, Campaign: "j10-first", Run: "123456", Revision: strings.Repeat("b", 40),
		Candidate: restoreledger.SHA256([]byte("candidate")), Main: strings.Repeat("c", 40)}
}

func readCampaign(t *testing.T, dir string) CampaignReport {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(dir, "campaign.json"))
	if err != nil {
		t.Fatal(err)
	}
	var r CampaignReport
	if err = json.Unmarshal(raw, &r); err != nil {
		t.Fatal(err)
	}
	return r
}

func TestRunIdentityRejectsUnboundInputs(t *testing.T) {
	good := campaignIdentity("qualification")
	if !good.Valid() {
		t.Fatal("registered identity was rejected")
	}
	for name, mutate := range map[string]func(*RunIdentity){
		"mode":      func(r *RunIdentity) { r.Mode = "tooling" },
		"campaign":  func(r *RunIdentity) { r.Campaign = "Upper" },
		"empty run": func(r *RunIdentity) { r.Run = "" },
		"zero run":  func(r *RunIdentity) { r.Run = "0" },
		"padded":    func(r *RunIdentity) { r.Run = "0123" },
		"revision":  func(r *RunIdentity) { r.Revision = "abc" },
		"candidate": func(r *RunIdentity) { r.Candidate = "xyz" },
		"main":      func(r *RunIdentity) { r.Main = strings.Repeat("g", 40) },
	} {
		bad := good
		mutate(&bad)
		if bad.Valid() {
			t.Fatalf("%s mutation was accepted", name)
		}
	}
}

func TestQualificationCampaignPassesAndSealsReceipt(t *testing.T) {
	dir := t.TempDir()
	clock := &campaignClock{at: int64(time.Minute)}
	b := &fakeBackend{clock: clock, bootstrap: 10, cellMin: 12, betweenM: 2}
	id := campaignIdentity("qualification")
	if err := RunCampaign(t.Context(), clock.now, int64(time.Minute), id, dir, b); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(b.calls, ","); got != "bootstrap,cell:q-sync,between,cell:q-async,teardown" {
		t.Fatal(got)
	}
	r := readCampaign(t, dir)
	if r.Status != "PASS" || r.Stage != "complete" || r.BootstrapFailure != nil || !r.Cleanup || r.Fencing != "UNTESTED_OPEN" || r.JobCap != JobCapMinutes ||
		r.InitialForecast != 115 || len(r.Cells) != 2 {
		t.Fatal(r)
	}
	for _, c := range r.Cells {
		if c.Status != "PASS" || !c.Cleanup || c.Forecast <= 0 {
			t.Fatal(c)
		}
	}
	raw, err := os.ReadFile(filepath.Join(dir, "qualification.json"))
	if err != nil {
		t.Fatal(err)
	}
	var q Qualification
	if err = json.Unmarshal(raw, &q); err != nil || q.Schema != "j10.qualification.v1" || q.Identity != id || len(q.Cells) != 2 {
		t.Fatal(q, err)
	}
	for _, mode := range []string{ModeMeasurement, ModeLostTakeover} {
		measure := id
		measure.Mode, measure.Run = mode, "123457"
		if err = CheckQualification(filepath.Join(dir, "qualification.json"), id.Run, measure); err != nil {
			t.Fatalf("%s rejected the exact candidate's qualification: %v", mode, err)
		}
	}
}

func TestLostTakeoverCampaignCells(t *testing.T) {
	want := []Cell{{"lost-different", Async, LostDifferent}, {"lost-same", Async, LostSame}}
	if got := CampaignCells(ModeLostTakeover); !slices.Equal(got, want) {
		t.Fatalf("lost-takeover cells = %v, want %v", got, want)
	}
}

func TestLostTakeoverCampaign(t *testing.T) {
	for _, tc := range []struct {
		name, failedCell, status, fencing string
		used                              int
		calls, cells                      []string
		forecasts                         []int
	}{
		{"pass", "", "PASS", "D15_REVIEW", 0,
			[]string{"bootstrap", "cell:lost-different", "between", "cell:lost-same", "teardown"},
			[]string{"PASS", "PASS"}, []int{80, 55}},
		{"cell stop", "lost-different", "STOPPED", "UNTESTED_OPEN", 0,
			[]string{"bootstrap", "cell:lost-different", "teardown"},
			[]string{"STOPPED", "UNPERFORMED"}, []int{80, 0}},
		{"forecast stop", "", "STOPPED", "UNTESTED_OPEN", 236,
			[]string{"teardown"}, []string{"UNPERFORMED", "UNPERFORMED"}, []int{0, 0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			start := int64(time.Minute)
			clock := &campaignClock{at: start}
			clock.advance(tc.used)
			b := &fakeBackend{clock: clock, bootstrap: 10, cellMin: 12, betweenM: 2, failCell: tc.failedCell}
			err := RunCampaign(t.Context(), clock.now, start, campaignIdentity(ModeLostTakeover), dir, b)
			if (err == nil) != (tc.status == "PASS") || !slices.Equal(b.calls, tc.calls) {
				t.Fatalf("campaign calls = %v, want %v, error = %v", b.calls, tc.calls, err)
			}
			r := readCampaign(t, dir)
			if r.Status != tc.status || r.Fencing != tc.fencing || r.InitialForecast != 115 || r.JobCap != 350 ||
				!r.Cleanup || len(r.Cells) != 2 {
				t.Fatal(r)
			}
			for i, id := range []string{"lost-different", "lost-same"} {
				c := r.Cells[i]
				if c.ID != id || c.Status != tc.cells[i] || c.Forecast != tc.forecasts[i] {
					t.Fatalf("cell %d = %+v, want %s %s with forecast %d", i, c, id, tc.cells[i], tc.forecasts[i])
				}
			}
			if _, err = os.Stat(filepath.Join(dir, "qualification.json")); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("lost-takeover produced a qualification receipt")
			}
		})
	}
}

func TestCheckQualificationRejectsEveryUnboundInput(t *testing.T) {
	dir := t.TempDir()
	clock := &campaignClock{at: int64(time.Minute)}
	id := campaignIdentity("qualification")
	if err := RunCampaign(t.Context(), clock.now, int64(time.Minute), id,
		dir, &fakeBackend{clock: clock, bootstrap: 5, cellMin: 5, betweenM: 1}); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "qualification.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	measure := id
	measure.Mode, measure.Run = ModeLostTakeover, "123457"
	if err = CheckQualification(path, id.Run, measure); err != nil {
		t.Fatal(err)
	}
	if err = CheckQualification(path, "999", measure); err == nil {
		t.Fatal("receipt from another run id was accepted")
	}
	same := measure
	same.Run = id.Run
	if err = CheckQualification(path, id.Run, same); err == nil {
		t.Fatal("qualification and measurement may not share a run")
	}
	for name, mutate := range map[string]func(*Qualification){
		"schema":          func(q *Qualification) { q.Schema = "j10.qualification.v0" },
		"mode":            func(q *Qualification) { q.Identity.Mode = "measurement" },
		"revision":        func(q *Qualification) { q.Identity.Revision = strings.Repeat("d", 40) },
		"candidate":       func(q *Qualification) { q.Identity.Candidate = restoreledger.SHA256([]byte("other")) },
		"cell count":      func(q *Qualification) { q.Cells = q.Cells[:1] },
		"cell order":      func(q *Qualification) { q.Cells[0], q.Cells[1] = q.Cells[1], q.Cells[0] },
		"status":          func(q *Qualification) { q.Cells[1].Status = "STOPPED" },
		"cleanup":         func(q *Qualification) { q.Cells[0].Cleanup = false },
		"verdict digest":  func(q *Qualification) { q.Cells[0].VerdictSHA = "" },
		"index digest":    func(q *Qualification) { q.Cells[1].IndexSHA = "nope" },
		"resource digest": func(q *Qualification) { q.Cells[1].ResourceSHA = "" },
	} {
		var q Qualification
		if err = json.Unmarshal(raw, &q); err != nil {
			t.Fatal(err)
		}
		mutate(&q)
		mutated, err := json.Marshal(q)
		if err != nil {
			t.Fatal(err)
		}
		bad := filepath.Join(t.TempDir(), "qualification.json")
		if err = os.WriteFile(bad, mutated, 0o600); err != nil {
			t.Fatal(err)
		}
		if err = CheckQualification(bad, id.Run, measure); err == nil {
			t.Fatalf("%s mutation was accepted", name)
		}
	}
	if err = CheckQualification(filepath.Join(t.TempDir(), "qualification.json"), id.Run, measure); err == nil {
		t.Fatal("missing receipt was accepted")
	}
}

func TestCampaignStopsAtFailedCellAndRetainsFullRecord(t *testing.T) {
	dir := t.TempDir()
	clock := &campaignClock{at: int64(time.Minute)}
	b := &fakeBackend{clock: clock, bootstrap: 10, cellMin: 12, betweenM: 2, failCell: "q-sync", failStep: "kill-primary"}
	err := RunCampaign(t.Context(), clock.now, int64(time.Minute), campaignIdentity("qualification"), dir, b)
	if err == nil || !strings.Contains(err.Error(), "stopped at kill-primary") {
		t.Fatal(err)
	}
	if got := strings.Join(b.calls, ","); got != "bootstrap,cell:q-sync,teardown" {
		t.Fatal("campaign continued after a stage failure: " + got)
	}
	r := readCampaign(t, dir)
	if r.Status != "STOPPED" || r.Stage != "kill-primary" || !r.Cleanup || r.Cells[0].Status != "STOPPED" || r.Cells[1].Status != "UNPERFORMED" {
		t.Fatal(r)
	}
	if _, err = os.Stat(filepath.Join(dir, "qualification.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("a stopped qualification produced a passing receipt")
	}
}

func TestCampaignCleanupFailureIsNotAPass(t *testing.T) {
	dir := t.TempDir()
	clock := &campaignClock{at: int64(time.Minute)}
	b := &fakeBackend{clock: clock, bootstrap: 5, cellMin: 5, betweenM: 1, failTear: errors.New("residual volume")}
	err := RunCampaign(t.Context(), clock.now, int64(time.Minute), campaignIdentity("qualification"), dir, b)
	if err == nil || !strings.Contains(err.Error(), "cleanup") {
		t.Fatal(err)
	}
	r := readCampaign(t, dir)
	if r.Status != "STOPPED" || r.Cleanup {
		t.Fatal(r)
	}
	if _, err = os.Stat(filepath.Join(dir, "qualification.json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("a campaign with unverified cleanup sealed a qualification receipt")
	}
}

func TestCampaignBootstrapFailureStillTearsDown(t *testing.T) {
	dir := t.TempDir()
	clock := &campaignClock{at: int64(time.Minute)}
	cause := errors.New("untrusted output with token")
	b := &fakeBackend{clock: clock, bootstrap: 5, failBoot: cause}
	err := RunCampaign(t.Context(), clock.now, int64(time.Minute), campaignIdentity("measurement"), dir, b)
	if !errors.Is(err, cause) || strings.Contains(err.Error(), cause.Error()) {
		t.Fatalf("untyped bootstrap error was lost or exposed: %v", err)
	}
	if got := strings.Join(b.calls, ","); got != "bootstrap,teardown" {
		t.Fatal(got)
	}
	r := readCampaign(t, dir)
	if r.Status != "STOPPED" || r.Stage != "bootstrap" || len(r.Cells) != 10 ||
		r.BootstrapFailure == nil || r.BootstrapFailure.Stage != BootstrapUnknown ||
		r.BootstrapFailure.Message != "unclassified bootstrap failure" {
		t.Fatal(r)
	}
	for _, c := range r.Cells {
		if c.Status != "UNPERFORMED" {
			t.Fatal(c)
		}
	}
}

func TestCampaignRetainsBootstrapCause(t *testing.T) {
	for _, stage := range []BootstrapStage{BootstrapCapacity, BootstrapTools, BootstrapImages, BootstrapCluster, BootstrapFixtureImage, BootstrapWitness} {
		t.Run(string(stage), func(t *testing.T) {
			const secret = "private-env-value-or-token"
			dir := t.TempDir()
			clock := &campaignClock{at: int64(time.Minute)}
			cause := &os.PathError{Op: "open", Path: secret, Err: os.ErrPermission}
			failure := BootstrapFailure{Stage: stage, Message: "injected bootstrap operation"}
			want := "injected bootstrap operation: permission denied"
			if stage == BootstrapCapacity {
				failure.Capacity = &CapacitySample{CPUs: 4, InstalledKiB: 16 << 20, AvailableKiB: 3 << 20,
					Filesystems: map[string]int64{"workspace": 5 << 20, "docker": 7 << 20}}
			}
			if stage == BootstrapTools {
				failure.Message = "\xff" + strings.Repeat("界", 2048)
				// The 2 KiB boundary cuts the next rune in the middle.
				want = "\uFFFD" + strings.Repeat("界", 681)
			}
			b := &fakeBackend{clock: clock, failBoot: errors.Join(failure.Wrap(cause), errors.New("cleanup detail: "+secret))}
			err := RunCampaign(t.Context(), clock.now, int64(time.Minute), campaignIdentity("qualification"), dir, b)
			if !errors.Is(err, cause) || !strings.Contains(err.Error(), want) || strings.Contains(err.Error(), secret) {
				t.Fatalf("bootstrap error chain or public rendering differs: %v", err)
			}
			r := readCampaign(t, dir)
			got := r.BootstrapFailure
			if got == nil || got.Stage != stage || got.Message != want {
				t.Fatalf("J10_BOOTSTRAP_CAUSE_MISSING: stage %s retained %#v", stage, got)
			}
			if !utf8.ValidString(got.Message) || len(got.Message) > 2048 {
				t.Fatalf("unsafe message length %d", len(got.Message))
			}
			if stage == BootstrapCapacity {
				if got.Capacity == nil || got.Capacity.CPUs != 4 || got.Capacity.InstalledKiB != 16<<20 ||
					got.Capacity.AvailableKiB != 3<<20 || got.Capacity.Filesystems["workspace"] != 5<<20 ||
					got.Capacity.Filesystems["docker"] != 7<<20 {
					t.Fatalf("missing capacity sample: %#v", got.Capacity)
				}
			}
			if r.Status != "STOPPED" || r.Stage != "bootstrap" || !r.Cleanup || len(r.Cells) != 2 ||
				r.Cells[0].Status != "UNPERFORMED" || r.Cells[1].Status != "UNPERFORMED" {
				t.Fatalf("bootstrap failure changed stop or cleanup: %#v", r)
			}
			if _, err = os.Stat(filepath.Join(dir, "qualification.json")); !errors.Is(err, os.ErrNotExist) {
				t.Fatal("bootstrap failure produced a qualification receipt")
			}
		})
	}
}

func TestCampaignRefusesWhenTheForecastExceedsTheCap(t *testing.T) {
	// 240 min already used leaves less than the 115 min qualification forecast.
	dir := t.TempDir()
	clock := &campaignClock{at: int64(time.Minute)}
	clock.advance(240)
	b := &fakeBackend{clock: clock}
	err := RunCampaign(t.Context(), clock.now, int64(time.Minute), campaignIdentity("qualification"), dir, b)
	if err == nil || !strings.Contains(err.Error(), "J10_FORECAST") {
		t.Fatal(err)
	}
	if strings.Contains(strings.Join(b.calls, ","), "bootstrap") {
		t.Fatal("bootstrap ran after the forecast was refused")
	}
	if r := readCampaign(t, dir); r.Status != "STOPPED" || r.Stage != "bootstrap" {
		t.Fatal(r)
	}
}

func TestMeasurementForecastUsesObservedCellTimeBeforeEachCell(t *testing.T) {
	// The registered measurement forecast is 315 min. A cell that takes much
	// longer than the 20 min allowance must stop the campaign before the next
	// cell starts, leaving the 35 min final reserve intact.
	dir := t.TempDir()
	clock := &campaignClock{at: int64(time.Minute)}
	b := &fakeBackend{clock: clock, bootstrap: 10, cellMin: 40, betweenM: 5}
	err := RunCampaign(t.Context(), clock.now, int64(time.Minute), campaignIdentity("measurement"), dir, b)
	if err == nil || !strings.Contains(err.Error(), "J10_FORECAST") {
		t.Fatal(err)
	}
	if len(b.cells) == 0 || len(b.cells) >= 10 {
		t.Fatal(b.cells)
	}
	r := readCampaign(t, dir)
	if r.Status != "STOPPED" || r.Cells[len(b.cells)].Status != "UNPERFORMED" || r.Fencing != "UNTESTED_OPEN" {
		t.Fatal(r)
	}
	var run int
	for _, c := range r.Cells {
		if c.Status == "PASS" {
			run++
		}
	}
	if run != len(b.cells) {
		t.Fatal(run, b.cells)
	}
}

func TestForecastMatchesRegisteredAllowances(t *testing.T) {
	qualification, measurement := Cells(true), Cells(false)
	q, err := Forecast(qualification, false, 0, 0, Minutes{})
	if err != nil || q != 115 {
		t.Fatal(q, err)
	}
	m, err := Forecast(measurement, false, 0, 0, Minutes{})
	if err != nil || m != 315 {
		t.Fatal(m, err)
	}
	if _, err = Forecast(measurement, true, 40, 3, Minutes{Cell: 60}); err == nil {
		t.Fatal("observed times above the allowances did not tighten the forecast")
	}
	for name, call := range map[string]func() (int, error){
		"empty roster":     func() (int, error) { return Forecast(nil, false, 0, 0, Minutes{}) },
		"negative elapsed": func() (int, error) { return Forecast(qualification, false, -1, 0, Minutes{}) },
		"over cap":         func() (int, error) { return Forecast(qualification, false, 351, 0, Minutes{}) },
		"too many cells":   func() (int, error) { return Forecast(qualification, true, 0, 3, Minutes{}) },
		"unbooted cells":   func() (int, error) { return Forecast(qualification, false, 0, 1, Minutes{}) },
	} {
		if _, err := call(); err == nil {
			t.Fatalf("%s was accepted", name)
		}
	}
}

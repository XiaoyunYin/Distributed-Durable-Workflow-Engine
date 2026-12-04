package j9aharness

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"durable-agent-execution-engine/internal/telemetry"
)

var exampleTime = time.Date(2026, 11, 29, 0, 0, 0, 0, time.UTC)

func fixtureRows() []ManifestRow {
	rows := make([]ManifestRow, 0, FixtureRows)
	for i := range FixtureRows {
		rows = append(rows, ManifestRow{fmt.Sprintf("row-%04d", i), "workflow.created", "events", 1,
			strings.Repeat("a", 64), exampleTime.Add(-time.Hour).Add(time.Duration(i) * time.Microsecond)})
	}
	return rows
}

func syntheticSeeded(manifest []ManifestRow, mode string, elapsed time.Duration) SeedRun {
	start := exampleTime
	cut := start.Add(elapsed + time.Second)
	run := SeedRun{
		Evidence:    Seeded{Mode: mode, Initial: manifest, Clock: Anchor{start, start, start.Add(time.Millisecond), cut}},
		StartBroker: []PartitionCut{{"events", 0, 0, 0}},
		EndBroker:   []PartitionCut{{"events", 0, 0, FixtureRows + 1}},
	}
	metrics := telemetry.NewWithStageTimings("relay", true)
	run.Before = metrics.Render()
	sample := func(stage telemetry.Stage, duration time.Duration) {
		metrics.RecordStage(stage, duration)
		run.Stage = append(run.Stage, StageSample{stage, duration})
	}
	sample(telemetry.StageRelayStartup, 0)
	run.Evidence.Wakeups.Startup = 1
	for i, row := range manifest {
		if i%10 == 0 {
			if mode == "off" && i != 0 {
				sample(telemetry.StageRelayWaitPoll, time.Second)
				run.Evidence.Wakeups.Poll++
			}
			sample(telemetry.StageRelayClaim, time.Millisecond)
		}
		sample(telemetry.StageRelayCaptureStart, time.Microsecond)
		sample(telemetry.StageRelayBrokerPublish, 2*time.Millisecond)
		sample(telemetry.StageRelayFinalize, time.Millisecond)
		at := start.Add(elapsed * time.Duration(i+1) / FixtureRows)
		run.Evidence.Final = append(run.Evidence.Final, Publication{row.ID, "PUBLISHED", &at, 1, 1})
		run.Evidence.Starts = append(run.Evidence.Starts, Start{row.ID, i/10 + 1})
		run.Evidence.Broker = append(run.Evidence.Broker, BrokerRecord{row.ID, row.Type, row.Topic, row.PayloadSHA,
			0, int64(i)})
	}
	duplicate := run.Evidence.Broker[0]
	duplicate.Offset = FixtureRows
	run.Evidence.Broker = append(run.Evidence.Broker, duplicate)
	for at := start; !at.After(cut); at = at.Add(time.Second) {
		run.Resources = append(run.Resources, ResourceSample{at, json.RawMessage("{}"), 0,
			json.RawMessage("{}"), json.RawMessage("{}"), "usage_usec 10\nnr_throttled 0\nthrottled_usec 0\n"})
	}
	run.After = metrics.Render()
	return run
}

func put(t *testing.T, root, path string, v any) {
	t.Helper()
	file := filepath.Join(root, filepath.FromSlash(path))
	if err := os.MkdirAll(filepath.Dir(file), 0700); err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, data, 0600); err != nil {
		t.Fatal(err)
	}
}

func seal(t *testing.T, root string) string {
	t.Helper()
	index, err := SealBundle(root)
	if err != nil {
		t.Fatal(err)
	}
	put(t, root, "index.json", index)
	digest, err := fileSHA(filepath.Join(root, "index.json"))
	if err != nil {
		t.Fatal(err)
	}
	return digest
}

func syntheticJob(t *testing.T, root, kind string, job int) {
	t.Helper()
	syntheticCampaignJob(t, root, kind, job, "")
}

// syntheticCampaignJob binds the job to j9a-<version>-<head8>. An empty version keeps the historical
// defaults: the q7 identity for observer qualifications and a non-registered ID for everything else.
func syntheticCampaignJob(t *testing.T, root, kind string, job int, version string) {
	rows := fixtureRows()
	modes := []string{"off"}
	head, campaign := strings.Repeat("b", 40), "j9a-synthetic"
	if version != "" {
		campaign = "j9a-" + version + "-" + head[:8]
	}
	if kind == "pair" {
		modes = Orders[job-1][:]
		put(t, root, "manifest.json", rows)
	}
	if kind == ObserverQualification {
		modes = []string{"off", "on"}
		if version == "" {
			campaign = "j9a-q7-" + head[:8]
		}
		put(t, root, "registered-seeds.json", map[string]int{"1": 25})
	}
	put(t, root, "profile/cleanup.json", map[string]string{"status": "PASS"})
	digest := strings.Repeat("a", 64)
	var arms []ArmIdentity
	for i, mode := range modes {
		suffix := fmt.Sprint(i + 1)
		runtime := "sha256:" + digest
		arm := ArmIdentity{mode, runtime, runtime, fmt.Sprintf("runner-%d", job), 25, true, digest, digest,
			"namespace-" + suffix, "database-" + suffix, "topic-" + suffix}
		if kind == "bridge" {
			arm.Runtime, arm.Worker, arm.Timings = BridgeRuntime, BridgeWorker, false
		} else if kind != ObserverQualification {
			duration := 360 * time.Second
			if mode == "on" {
				duration = 100 * time.Second
			}
			put(t, root, "seed-identity-"+suffix+".json", arm)
			put(t, root, "seeded-"+suffix+".json", syntheticSeeded(rows, mode, duration))
			put(t, root, "activation-"+suffix+".json", map[string]time.Time{"activation": exampleTime})
		}
		arms = append(arms, arm)
		path := "workflow-arm-" + suffix
		w := WorkflowEvidence{Mode: mode, Seed: 25, RunID: fmt.Sprintf("run-%d-%s", job, suffix), PlanSHA: digest,
			OriginNS: exampleTime.Add(time.Duration(i) * time.Hour).UnixNano(), CheckedPopulation: ABound,
			Admitted: ABound, Succeeded: ABound, CoverageOK: true, ValidSender: true,
			Checked: true, Replay: true, Drain: "pass", DrainNS: int64(60 * time.Second),
			QuietNS: int64(30 * time.Second), Step: "pass", RawDir: path}
		w.StopNS = w.OriginNS + int64(2220*time.Second)
		if kind == ObserverQualification {
			path = "profile/" + path
			w.RawDir = path
			w.RunID = fmt.Sprintf("j9a-%s-1-%s-observer-qualification", campaign, mode)
			for _, name := range []string{"exporter-attempts.jsonl", "exporter-attempt-capture.json",
				"step-coverage.json", "prometheus-samples.json", "cell-scrape-evidence.json",
				"pre-traffic-telemetry.json"} {
				put(t, root, path+"/"+name, map[string]any{})
			}
		}
		put(t, root, "workflow-"+suffix+".json", w)
		put(t, root, path+"/schedule.json", rawSchedule{
			RunID: w.RunID, Seed: w.Seed, OriginNS: w.OriginNS, WarmupNS: w.OriginNS + int64(120*time.Second),
			HoldNS: w.OriginNS + int64(1920*time.Second), StopNS: w.StopNS, Count: ABound, Bound: ABound,
			Cap: 16, Timeout: "10s", Journal: "j2.dispatch-journal.v1",
			Periods: []period{{"7.136100570066256", 1920, 13702}, {"24.33102566649034", 300, 7300}},
		})
		put(t, root, path+"/drain-result.json", rawDrain{Status: "PASS", Admitted: ABound, Succeeded: ABound,
			Seconds: 60, StartQuiet: 1, EndQuiet: 1 + int64(Quiet)})
		var snap rawSnapshot
		checker := rawChecker{Status: "PASS", Valid: true}
		snap.Snapshot.Workflows.Count = ABound
		for row := range ABound {
			id := fmt.Sprintf("work-%d", row)
			checker.IDs = append(checker.IDs, id)
			snap.Snapshot.Workflows.Rows = append(snap.Snapshot.Workflows.Rows, struct {
				ID    string `json:"workflow_id"`
				State string `json:"state"`
			}{id, "SUCCEEDED"})
		}
		put(t, root, path+"/snapshot.json", snap)
		put(t, root, path+"/recomputed-snapshot.json", snap)
		put(t, root, path+"/live-checker.json", checker)
		put(t, root, path+"/recomputed-checker.json", checker)
		put(t, root, path+"/independent-checker.json", map[string]string{"verdict": "PASS"})
		put(t, root, path+"/phase-rows.json", []string{})
		for _, name := range []string{"workflow.prom", "relay-before.prom", "relay-after.prom"} {
			put(t, root, path+"/"+name, "stage sample")
		}
	}
	used, err := Forecast(kind, 0, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	put(t, root, "job.json", JobMeta{Campaign: campaign, Head: head, Kind: kind, Job: job,
		Attempt: 1, RunID: "123", Workflow: ".github/workflows/j9a.yml", Arms: arms, Cleaned: true, Used: used})
}

func TestObserverQualificationJobAndReplay(t *testing.T) {
	for _, version := range []string{"q7", "q8"} {
		t.Run(version, func(t *testing.T) { observerQualificationJobAndReplay(t, version) })
	}
}

func observerQualificationJobAndReplay(t *testing.T, version string) {
	root := t.TempDir()
	syntheticCampaignJob(t, root, ObserverQualification, 0, version)
	index := seal(t, root)
	result, err := ReplayBundle(root, index)
	if err != nil || len(result.Drain) != 2 || len(result.Rates) != 0 || result.Gain || result.Ratio != nil {
		t.Fatalf("observer replay must check two workflow-only arms: %+v (%v)", result, err)
	}
	for _, tc := range []struct {
		name string
		edit func(*JobMeta)
	}{
		{"nonzero job", func(m *JobMeta) { m.Job = 1 }},
		{"second attempt", func(m *JobMeta) { m.Attempt = 2 }},
		{"wrong workflow", func(m *JobMeta) { m.Workflow = ".github/workflows/other.yml" }},
		{"wrong head", func(m *JobMeta) { m.Head = strings.Repeat("c", 40) }},
		{"missing run", func(m *JobMeta) { m.RunID = "" }},
		{"reverse order", func(m *JobMeta) { m.Arms[0], m.Arms[1] = m.Arms[1], m.Arms[0] }},
		{"other runner", func(m *JobMeta) { m.Arms[1].Runner = "other" }},
		{"same database", func(m *JobMeta) { m.Arms[1].Database = m.Arms[0].Database }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var meta JobMeta
			if err := getMember(root, "job.json", &meta); err != nil {
				t.Fatal(err)
			}
			tc.edit(&meta)
			if err := verifyMeta(meta); err == nil {
				t.Fatal("J9A_MUT_OBSERVER_JOB: accepted wrong observer job identity")
			}
		})
	}
	var original JobMeta
	if err := getMember(root, "job.json", &original); err != nil {
		t.Fatal(err)
	}
	swapped := original
	swapped.Campaign = otherVersion(original.Campaign)
	put(t, root, "job.json", swapped)
	if _, err := ReplayBundle(root, seal(t, root)); err == nil ||
		!strings.Contains(err.Error(), "observer qualification episode identity differs") {
		t.Fatalf("J9A_MUT_CAMPAIGN_VERSION: relabelled %s as %s: %v", original.Campaign, swapped.Campaign, err)
	}
	put(t, root, "job.json", original)
	put(t, root, "registered-seeds.json", map[string]int{"1": 26})
	if _, err := ReplayBundle(root, seal(t, root)); err == nil ||
		!strings.Contains(err.Error(), "observer qualification episode identity differs") {
		t.Fatalf("accepted substituted observer seed: %v", err)
	}
	put(t, root, "registered-seeds.json", map[string]int{"1": 25})
	if err := os.Remove(filepath.Join(root, "profile/workflow-arm-2/exporter-attempts.jsonl")); err != nil {
		t.Fatal(err)
	}
	if _, err := ReplayBundle(root, seal(t, root)); err == nil ||
		!strings.Contains(err.Error(), "missing candidate observer member exporter-attempts.jsonl") {
		t.Fatalf("J9A_MUT_OBSERVER_MEMBER: accepted partial observer evidence: %v", err)
	}
}

func otherVersion(campaign string) string {
	if strings.HasPrefix(campaign, "j9a-q8-") {
		return "j9a-q7-" + strings.TrimPrefix(campaign, "j9a-q8-")
	}
	return "j9a-q8-" + strings.TrimPrefix(campaign, "j9a-q7-")
}

func TestCandidateCampaignIsExactlyQ7AndQ8(t *testing.T) {
	head := strings.Repeat("b", 40)
	for campaign, want := range map[string]bool{
		"j9a-q7-" + head[:8]: true, "j9a-q8-" + head[:8]: true,
		"j9a-q6-" + head[:8]: false, "j9a-q9-" + head[:8]: false, "j9a-q10-" + head[:8]: false,
		"j9a-synthetic": false, "q8-" + head[:8]: false, "": false,
	} {
		if got := candidateCampaign(campaign); got != want {
			t.Errorf("candidateCampaign(%q) = %v, want %v", campaign, got, want)
		}
		if got := campaignMatchesHead(campaign, head); got != want {
			t.Errorf("campaignMatchesHead(%q) = %v, want %v", campaign, got, want)
		}
	}
	if campaignMatchesHead("j9a-q8-"+head[:8], strings.Repeat("c", 40)) || campaignMatchesHead("j9a-q8-bbbbbbbb", "bbb") {
		t.Fatal("campaign bound to a different or short head")
	}
}

func TestCandidateCampaignReplayRequiresObserverMembers(t *testing.T) {
	manifest, err := json.Marshal(fixtureRows())
	if err != nil {
		t.Fatal(err)
	}
	members := []string{"exporter-attempts.jsonl", "exporter-attempt-capture.json",
		"step-coverage.json", "prometheus-samples.json", "cell-scrape-evidence.json", "pre-traffic-telemetry.json"}
	for _, version := range []string{"q7", "q8"} {
		t.Run(version, func(t *testing.T) {
			root := t.TempDir()
			syntheticCampaignJob(t, root, "pair", 1, version)
			_, err := replayBundle(root, seal(t, root), rowDigest(manifest))
			if err == nil || !strings.Contains(err.Error(), "missing candidate observer member") {
				t.Fatalf("J9A_MUT_CAMPAIGN_VERSION: %s pair replayed without its candidate members: %v", version, err)
			}
			for _, arm := range []string{"workflow-arm-1", "workflow-arm-2"} {
				for _, name := range members {
					put(t, root, arm+"/"+name, map[string]any{})
				}
			}
			result, err := replayBundle(root, seal(t, root), rowDigest(manifest))
			if err != nil || !result.Gain {
				t.Fatalf("%s pair with its candidate members = %+v (%v)", version, result, err)
			}
			bridge := t.TempDir()
			syntheticCampaignJob(t, bridge, "bridge", 0, version)
			if _, err := replayBundle(bridge, seal(t, bridge), rowDigest(manifest)); err != nil {
				t.Fatalf("%s bridge keeps J2's observer and needs no candidate members: %v", version, err)
			}
		})
	}
	t.Run("historical q6 is not a candidate campaign", func(t *testing.T) {
		root := t.TempDir()
		syntheticCampaignJob(t, root, "pair", 1, "q6")
		if _, err := replayBundle(root, seal(t, root), rowDigest(manifest)); err != nil {
			t.Fatalf("q6 replay changed: %v", err)
		}
	})
	t.Run("unregistered version observer is rejected", func(t *testing.T) {
		root := t.TempDir()
		syntheticCampaignJob(t, root, ObserverQualification, 0, "q9")
		if _, err := ReplayBundle(root, seal(t, root)); err == nil ||
			!strings.Contains(err.Error(), "observer campaign differs from the reviewed head") {
			t.Fatalf("q9 observer qualification accepted: %v", err)
		}
	})
	t.Run("candidate campaign bound to another head", func(t *testing.T) {
		root := t.TempDir()
		syntheticCampaignJob(t, root, "pair", 1, "q8")
		var meta JobMeta
		if err := getMember(root, "job.json", &meta); err != nil {
			t.Fatal(err)
		}
		meta.Head = strings.Repeat("c", 40)
		if err := verifyMeta(meta); err == nil || !strings.Contains(err.Error(), "candidate-campaign bundle differs") {
			t.Fatalf("q8 campaign accepted on a different head: %v", err)
		}
	})
}

func TestObserverForecastUsesComparableDurations(t *testing.T) {
	observed := map[string]int{"load": 38 * 60, "reset-and-verification": 3 * 60, "closeout": 16 * 60}
	reserved, err := Forecast(ObserverQualification, 0, 0, observed)
	if err != nil || reserved != 130*60 {
		t.Fatalf("J9A_MUT_OBSERVER_FORECAST: two-arm reserve = %ds (%v), want 7800", reserved, err)
	}
	remaining, err := Forecast(ObserverQualification, 0, 5, observed)
	if err != nil || remaining != 69*60 {
		t.Fatalf("second arm reserve = %ds (%v), want 4140", remaining, err)
	}
	if _, err := Forecast(ObserverQualification, 150*60-remaining, 5, observed); err != nil {
		t.Fatal(err)
	}
	if _, err := Forecast(ObserverQualification, 150*60-remaining+1, 5, observed); err == nil {
		t.Fatal("accepted observer arm one second over cap")
	}
}

func TestEqualityRecordPreservesVerdict(t *testing.T) {
	root := t.TempDir()
	syntheticJob(t, root, "bridge", 0)
	before, err := ReplayBundle(root, seal(t, root))
	if err != nil {
		t.Fatal(err)
	}
	const snapshot = "workflow-arm-1/snapshot.json"
	const alias = "workflow-arm-1/recomputed-snapshot.json"
	digest, err := fileSHA(filepath.Join(root, snapshot))
	if err != nil {
		t.Fatal(err)
	}
	records := map[string]evidenceEquality{alias: {Source: snapshot, SHA256: digest}}
	put(t, root, "equalities.json", records)
	after, err := ReplayBundle(root, seal(t, root))
	if err != nil {
		t.Fatal(err)
	}
	want, err := json.Marshal(before)
	if err != nil {
		t.Fatal(err)
	}
	got, err := json.Marshal(after)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("replayed verdict changed: %s (%v)", got, err)
	}
	records[alias] = evidenceEquality{Source: "workflow-arm-1/live-checker.json", SHA256: digest}
	put(t, root, "equalities.json", records)
	if _, err := ReplayBundle(root, seal(t, root)); err == nil ||
		!strings.Contains(err.Error(), "invalid J9a equality record") {
		t.Fatalf("resealed false equality accepted: %v", err)
	}
	put(t, root, "equalities.json", map[string]evidenceEquality{})
	if err := os.Remove(filepath.Join(root, alias)); err != nil {
		t.Fatal(err)
	}
	if _, err := ReplayBundle(root, seal(t, root)); err == nil ||
		!strings.Contains(err.Error(), "missing checked J2 member recomputed-snapshot.json") {
		t.Fatalf("resealed missing snapshot accepted: %v", err)
	}
}

func TestCompleteSyntheticPairAndPerInputMutations(t *testing.T) {
	root := t.TempDir()
	syntheticJob(t, root, "pair", 1)
	digest := seal(t, root)
	manifest, err := json.Marshal(fixtureRows())
	if err != nil {
		t.Fatal(err)
	}
	bound := rowDigest(manifest)
	result, err := replayBundle(root, digest, bound)
	if err != nil || !result.Gain || len(result.Rates) != 2 ||
		result.Rates[0].RowsPerSecond != 10 || result.Rates[0].DuplicateCopies != 1 ||
		result.Rates[1].RowsPerSecond != 36 || result.Ratio == nil || *result.Ratio != 3.6 {
		t.Fatalf("positive replay = %+v (%v)", result, err)
	}
	files, err := indexInputs(root)
	if err != nil {
		t.Fatal(err)
	}
	files["index.json"] = digest
	for name := range files {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(root, filepath.FromSlash(name))
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, append([]byte(" "), raw...), 0600); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := os.WriteFile(path, raw, 0600); err != nil {
					t.Fatal(err)
				}
			})
			if _, err := replayBundle(root, digest, bound); err == nil {
				t.Fatalf("replay accepted mutated %s", name)
			}
		})
	}
	// A resealed semantic mutation also fails independent reconstruction.
	var run SeedRun
	if err := getMember(root, "seeded-2.json", &run); err != nil {
		t.Fatal(err)
	}
	run.Evidence.Clock.Upper = run.Evidence.Clock.Activation.Add(101 * time.Millisecond)
	put(t, root, "seeded-2.json", run)
	if _, err := replayBundle(root, seal(t, root), bound); err == nil {
		t.Fatal("resealed 101ms release bracket passed")
	}
}

func TestCompleteSyntheticCampaign(t *testing.T) {
	manifest, err := json.Marshal(fixtureRows())
	if err != nil {
		t.Fatal(err)
	}
	results := make([]BundleResult, 0, 4)
	for job := range 4 {
		root := t.TempDir()
		kind := "pair"
		if job == 0 {
			kind = "bridge"
		}
		syntheticJob(t, root, kind, job)
		result, err := replayBundle(root, seal(t, root), rowDigest(manifest))
		if err != nil {
			t.Fatal(err)
		}
		results = append(results, result)
	}
	bridge, pairs := results[0], results[1:]
	if !CampaignGain(pairs, bridge) {
		t.Fatal("complete campaign with three passing pairs and a bridge did not pass")
	}
	if r := CampaignRatioRange(pairs); r == nil || r.Min != 3.6 || r.Max != 3.6 {
		t.Fatalf("completed campaign ratio range = %+v", r)
	}
	pairs[1].Drain[0].RunID = bridge.Drain[0].RunID
	if CampaignGain(pairs, bridge) {
		t.Fatal("episode ID reused by pair and bridge passed")
	}
}

func TestForecastCapsAndActualStageFloor(t *testing.T) {
	setup := []struct {
		kind         string
		minutes, cap int
	}{{"qualification", 125, 150}, {ObserverQualification, 125, 150}, {"pair", 195, 210}, {"bridge", 110, 120}, {"tuning-pair", 195, 210}}
	for _, row := range setup {
		plan, cap, err := Plan(row.kind)
		now, forecastErr := Forecast(row.kind, 0, 0, nil)
		if cap != row.cap || now != row.minutes*60 || err != nil || forecastErr != nil || len(plan) == 0 {
			t.Fatalf("unexpected plan for %+v: %v %v", row, err, forecastErr)
		}
	}
	if _, err := Forecast("pair", 65*60, 1, map[string]int{"load": 38 * 60}); err == nil {
		t.Fatal("over-cap observed remainder admitted")
	}
}

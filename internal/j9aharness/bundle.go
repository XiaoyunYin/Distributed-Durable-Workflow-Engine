package j9aharness

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
)

var hexDigest = regexp.MustCompile(`^[a-f0-9]{64}$`)
var gitDigest = regexp.MustCompile(`^[a-f0-9]{40}$`)

const BridgeRuntime = "sha256:96d4965f839475190bffcf2c812f19c726b41347bcbb0433eed33970a6a1ef7c"
const BridgeWorker = "sha256:139b0cc65e5cc2eefb7442d1129203891733a77b44adf034b493ca9d75485c20"

type ArmIdentity struct {
	Mode      string `json:"mode"`
	Runtime   string `json:"runtime"`
	Worker    string `json:"worker"`
	Runner    string `json:"runner"`
	Seed      int64  `json:"seed"`
	Timings   bool   `json:"timings"`
	SchemaSHA string `json:"schema_sha256"`
	PlanSHA   string `json:"common_overlay_sha256"`
	Namespace string `json:"namespace"`
	Database  string `json:"database"`
	Topics    string `json:"topic_generation"`
}

type JobMeta struct {
	Campaign string        `json:"campaign"`
	Head     string        `json:"head"`
	Kind     string        `json:"kind"`
	Job      int           `json:"job"`
	Attempt  int           `json:"attempt"`
	RunID    string        `json:"run_id,omitempty"`
	Workflow string        `json:"workflow,omitempty"`
	Arms     []ArmIdentity `json:"arms"`
	Cleaned  bool          `json:"cleanup_verified"`
	Used     int           `json:"elapsed_seconds"`
}

type WorkflowEvidence struct {
	Mode              string `json:"mode"`
	Seed              int64  `json:"seed"`
	RunID             string `json:"run_id"`
	PlanSHA           string `json:"normalized_slots_sha256"`
	OriginNS          int64  `json:"origin_ns"`
	StopNS            int64  `json:"stop_ns"`
	CheckedPopulation int    `json:"checked_population"`
	Admitted          int    `json:"admitted"`
	Succeeded         int    `json:"succeeded"`
	Unpublished       int    `json:"unpublished"`
	ActiveClaims      int    `json:"active_claims"`
	CoverageOK        bool   `json:"coverage_ok"`
	ValidSender       bool   `json:"sender_valid"`
	Checked           bool   `json:"checked"`
	Replay            bool   `json:"replay_verified"`
	Drain             string `json:"drain"`
	DrainNS           int64  `json:"drain_ns"`
	QuietNS           int64  `json:"quiet_ns"`
	Step              string `json:"step_verdict"`
	RawDir            string `json:"checked_episode_path"`
}

type BundleIndex struct {
	Schema string            `json:"schema"`
	Inputs map[string]string `json:"inputs"`
}

type evidenceEquality struct {
	Source string `json:"source"`
	SHA256 string `json:"sha256"`
}

type BundleResult struct {
	Meta  JobMeta            `json:"meta"`
	Rates []Rate             `json:"rates,omitempty"`
	Drain []WorkflowEvidence `json:"workflow_drain,omitempty"`
	Ratio *float64           `json:"on_to_off_rate_ratio,omitempty"`
	Gain  bool               `json:"registered_pair_gain"`
}

type RatioRange struct {
	Min float64 `json:"min"`
	Max float64 `json:"max"`
}

func evidencePath(root, name string) (string, error) {
	if name == "" || strings.Contains(name, "\\") || !filepath.IsLocal(name) || filepath.ToSlash(filepath.Clean(name)) != name {
		return "", errors.New("unsafe evidence member path")
	}
	path := root
	for _, part := range strings.Split(name, "/") {
		path = filepath.Join(path, part)
		entry, err := os.Lstat(path)
		if err != nil {
			return "", err
		}
		if entry.Mode()&os.ModeSymlink != 0 {
			return "", errors.New("evidence member uses a symlink")
		}
	}
	return path, nil
}

func indexInputs(root string) (map[string]string, error) {
	files := map[string]string{}
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			return nil
		}
		name, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		name = filepath.ToSlash(name)
		if name == "index.json" {
			return nil
		}
		if _, err := evidencePath(root, name); err != nil {
			return err
		}
		if !entry.Type().IsRegular() {
			return errors.New("evidence member is not a regular file")
		}
		files[name], err = fileSHA(path)
		return err
	})
	return files, err
}

func SealBundle(root string) (BundleIndex, error) {
	inputs, err := indexInputs(root)
	if err != nil {
		return BundleIndex{}, err
	}
	return BundleIndex{"j9a.bundle.v1", inputs}, nil
}

func ReplayBundle(root, indexSHA string) (BundleResult, error) {
	return replayBundle(root, indexSHA, GridManifestSHA)
}

func replayBundle(root, indexSHA, manifestSHA string) (BundleResult, error) {
	var result BundleResult
	digest, err := fileSHA(filepath.Join(root, "index.json"))
	if err != nil || !hexDigest.MatchString(indexSHA) || digest != indexSHA {
		return result, errors.New("external J9a evidence index hash differs")
	}
	var index BundleIndex
	if err := getMember(root, "index.json", &index); err != nil {
		return result, err
	}
	actual, err := indexInputs(root)
	if err != nil {
		return result, err
	}
	if index.Schema != "j9a.bundle.v1" || len(actual) != len(index.Inputs) {
		return result, errors.New("J9a evidence member inventory differs")
	}
	for name, want := range index.Inputs {
		if actual[name] != want || !hexDigest.MatchString(want) {
			return result, fmt.Errorf("unbound J9a evidence member %q", name)
		}
	}
	if err := verifyEqualities(root, actual); err != nil {
		return result, err
	}
	if err := getMember(root, "job.json", &result.Meta); err != nil {
		return result, err
	}
	if err := verifyMeta(result.Meta); err != nil {
		return result, err
	}
	var cleanup struct {
		Status string            `json:"status"`
		Errors map[string]string `json:"errors"`
	}
	if err := getMember(root, "profile/cleanup.json", &cleanup); err != nil {
		return result, err
	}
	if cleanup.Status != "PASS" || len(cleanup.Errors) != 0 {
		return result, errors.New("recorded J9a teardown did not pass")
	}
	return replayJob(root, result, index.Inputs, manifestSHA)
}

func verifyEqualities(root string, files map[string]string) error {
	const record = "equalities.json"
	if files[record] == "" {
		return nil
	}
	var aliases map[string]evidenceEquality
	if err := getMember(root, record, &aliases); err != nil {
		return err
	}
	if aliases == nil {
		return errors.New("invalid J9a equality record")
	}
	for alias, row := range aliases {
		_, chained := aliases[row.Source]
		if chained || alias == record || row.Source == record || alias == "status.json" ||
			row.Source == "status.json" || !hexDigest.MatchString(row.SHA256) ||
			files[alias] != row.SHA256 || files[row.Source] != row.SHA256 {
			return fmt.Errorf("invalid J9a equality record for %q", alias)
		}
	}
	return nil
}

// candidateCampaignVersions lists the two registered candidate-observer campaigns: q7, which closed
// WITHHELD and stays replayable, and q8. It is deliberately not a pattern over any qN.
var candidateCampaignVersions = [...]string{"q7", "q8"}

// candidateCampaign reports whether a campaign ID belongs to a registered candidate-observer campaign.
func candidateCampaign(campaign string) bool {
	for _, version := range candidateCampaignVersions {
		if strings.HasPrefix(campaign, "j9a-"+version+"-") {
			return true
		}
	}
	return false
}

// campaignMatchesHead reports whether the campaign is exactly a registered version bound to the head.
func campaignMatchesHead(campaign, head string) bool {
	if len(head) < 8 {
		return false
	}
	for _, version := range candidateCampaignVersions {
		if campaign == "j9a-"+version+"-"+head[:8] {
			return true
		}
	}
	return false
}

func verifyMeta(m JobMeta) error {
	_, capMinutes, err := Plan(m.Kind)
	if err != nil || m.Campaign == "" || !gitDigest.MatchString(m.Head) || m.Attempt != 1 ||
		!m.Cleaned || m.Used <= 0 || m.Used > capMinutes*60 {
		return errors.New("invalid J9a job identity, cleanup, or actual budget")
	}
	if candidateCampaign(m.Campaign) && (!campaignMatchesHead(m.Campaign, m.Head) ||
		m.Workflow != ".github/workflows/j9a.yml" || !regexp.MustCompile(`^[1-9][0-9]*$`).MatchString(m.RunID)) {
		return errors.New("candidate-campaign bundle differs from its reviewed workflow, run or head")
	}
	if m.Kind == "bridge" {
		if m.Job != 0 || len(m.Arms) != 1 || m.Arms[0].Runtime != BridgeRuntime ||
			m.Arms[0].Worker != BridgeWorker || m.Arms[0].Mode != "off" || m.Arms[0].Timings {
			return errors.New("historical bridge differs from the rebuilt J2 pins")
		}
	} else {
		order := Orders[0]
		if m.Kind != "qualification" && m.Kind != ObserverQualification {
			if m.Job < 1 || m.Job > 3 {
				return errors.New("pair job is outside the three registered jobs")
			}
			order = Orders[m.Job-1]
		} else if m.Job != 0 {
			return errors.New("unexpected qualification job number")
		}
		if len(m.Arms) != 2 || [2]string{m.Arms[0].Mode, m.Arms[1].Mode} != order {
			return errors.New("paired arm order differs")
		}
		a, b := m.Arms[0], m.Arms[1]
		if !a.Timings || !b.Timings || a.Runner != b.Runner || a.Runtime != b.Runtime || a.Worker != b.Worker ||
			a.Seed != b.Seed || a.SchemaSHA != b.SchemaSHA || a.PlanSHA != b.PlanSHA ||
			a.Namespace == b.Namespace || a.Database == b.Database || a.Topics == b.Topics {
			return errors.New("paired effective instrumentation, provenance, or reset differs")
		}
	}
	for _, arm := range m.Arms {
		if !strings.HasPrefix(arm.Runtime, "sha256:") || !hexDigest.MatchString(strings.TrimPrefix(arm.Runtime, "sha256:")) ||
			!strings.HasPrefix(arm.Worker, "sha256:") || !hexDigest.MatchString(strings.TrimPrefix(arm.Worker, "sha256:")) ||
			!hexDigest.MatchString(arm.SchemaSHA) || !hexDigest.MatchString(arm.PlanSHA) || arm.Runner == "" ||
			arm.Namespace == "" || arm.Database == "" || arm.Topics == "" || arm.Seed < 0 {
			return errors.New("incomplete J9a arm provenance")
		}
	}
	return nil
}

func replayJob(root string, result BundleResult, files map[string]string, manifestSHA string) (BundleResult, error) {
	m := result.Meta
	n := len(m.Arms)
	if m.Kind == "qualification" || m.Kind == "bridge" {
		n = 1
	}
	for i := range n {
		name := fmt.Sprintf("workflow-%d.json", i+1)
		var work WorkflowEvidence
		if err := getMember(root, name, &work); err != nil {
			return result, err
		}
		arm := m.Arms[i]
		if m.Kind == "qualification" {
			arm = m.Arms[1]
		}
		if err := verifyWorkflow(arm, work, files); err != nil {
			return result, err
		}
		if err := verifyRawWorkflow(root, work); err != nil {
			return result, err
		}
		if m.Kind == ObserverQualification || (m.Kind != "bridge" && candidateCampaign(m.Campaign)) {
			for _, member := range []string{"exporter-attempts.jsonl", "exporter-attempt-capture.json",
				"step-coverage.json", "prometheus-samples.json", "cell-scrape-evidence.json",
				"pre-traffic-telemetry.json"} {
				if files[work.RawDir+"/"+member] == "" {
					return result, fmt.Errorf("missing candidate observer member %s", member)
				}
			}
		}
		result.Drain = append(result.Drain, work)
	}
	if n == 2 && (result.Drain[0].PlanSHA != result.Drain[1].PlanSHA ||
		result.Drain[0].RunID == result.Drain[1].RunID || result.Drain[0].OriginNS == result.Drain[1].OriginNS) {
		return result, errors.New("paired sender plans or episode identity differ")
	}
	if m.Kind == ObserverQualification {
		if !campaignMatchesHead(m.Campaign, m.Head) {
			return result, errors.New("observer campaign differs from the reviewed head")
		}
		var seeds map[string]int64
		if err := getMember(root, "registered-seeds.json", &seeds); err != nil {
			return result, err
		}
		seed, ok := seeds["1"]
		for i, episode := range result.Drain {
			if !ok || episode.Seed != seed || episode.RawDir != fmt.Sprintf("profile/workflow-arm-%d", i+1) ||
				episode.RunID != fmt.Sprintf("j9a-%s-1-%s-observer-qualification", m.Campaign, episode.Mode) {
				return result, errors.New("observer qualification episode identity differs")
			}
		}
		return result, nil
	}
	if m.Kind == "bridge" {
		return result, nil
	}
	var manifest []ManifestRow
	if err := getMember(root, "manifest.json", &manifest); err != nil {
		return result, err
	}
	if err := requireManifestDigest(manifest, manifestSHA); err != nil {
		return result, err
	}
	var pairs [2]Seeded
	seedMeta := m
	seedMeta.Arms = nil
	for i := range pairs {
		var identity ArmIdentity
		if err := getMember(root, fmt.Sprintf("seed-identity-%d.json", i+1), &identity); err != nil {
			return result, err
		}
		w := m.Arms[i]
		if identity.Mode != w.Mode || identity.Runtime != w.Runtime || identity.Worker != w.Worker ||
			identity.Runner != w.Runner || identity.Seed != w.Seed || identity.SchemaSHA != w.SchemaSHA {
			return result, errors.New("seeded and workflow arm identities disagree")
		}
		seedMeta.Arms = append(seedMeta.Arms, identity)
		var raw SeedRun
		if err := getMember(root, fmt.Sprintf("seeded-%d.json", i+1), &raw); err != nil {
			return result, err
		}
		var marker struct {
			At time.Time `json:"activation"`
		}
		if err := getMember(root, fmt.Sprintf("activation-%d.json", i+1), &marker); err != nil {
			return result, err
		}
		if !marker.At.Equal(raw.Evidence.Clock.Activation) {
			return result, errors.New("durable startup marker differs from DB-clock bracket")
		}
		rate, err := SeedReplay(manifest, raw)
		if err != nil {
			return result, err
		}
		result.Rates = append(result.Rates, rate)
		pairs[i] = raw.Evidence
	}
	if err := verifyMeta(seedMeta); err != nil {
		return result, err
	}
	job := m.Job
	if m.Kind == "qualification" {
		job = 1
		if err := replayQualification(root, files); err != nil {
			return result, err
		}
	}
	var err error
	_, result.Gain, err = ReplayPair(job, manifest, pairs)
	off, on := result.Rates[0], result.Rates[1]
	if pairs[0].Mode == "on" {
		on, off = off, on
	}
	if err == nil && off.Completed && on.Completed {
		ratio := float64(off.ActiveNS) / float64(on.ActiveNS)
		result.Ratio = &ratio
	}
	return result, err
}

func verifyWorkflow(arm ArmIdentity, w WorkflowEvidence, files map[string]string) error {
	if !w.ValidSender || !w.CoverageOK || !w.Checked || !w.Replay || w.Mode != arm.Mode || w.Seed != arm.Seed ||
		w.OriginNS <= 0 || w.StopNS-w.OriginNS != 2220_000_000_000 || w.CheckedPopulation != ABound ||
		w.Admitted != ABound || w.Succeeded < 0 || w.Succeeded > w.Admitted || w.Unpublished < 0 || w.ActiveClaims < 0 ||
		!hexDigest.MatchString(w.PlanSHA) || w.RunID == "" || !filepath.IsLocal(w.RawDir) {
		return errors.New("invalid matched workflow coverage, sender, or registered schedule")
	}
	if w.Step != "pass" && w.Step != "failed_gate" && w.Step != "overload_unconfirmed" {
		return errors.New("missing or invalid registered J2 step verdict")
	}
	for _, member := range []string{
		"schedule.json", "drain-result.json", "snapshot.json", "live-checker.json",
		"recomputed-snapshot.json", "recomputed-checker.json", "independent-checker.json",
		"phase-rows.json", "workflow.prom", "relay-before.prom", "relay-after.prom",
	} {
		if files[w.RawDir+"/"+member] == "" {
			return fmt.Errorf("missing checked J2 member %s", member)
		}
	}
	if files[w.RawDir+"/recomputed-snapshot.json"] != files[w.RawDir+"/snapshot.json"] {
		return errors.New("recomputed J2 snapshot differs from the live export")
	}
	switch w.Drain {
	case "pass":
		if w.DrainNS <= 0 || w.DrainNS > int64(Cutoff) || w.QuietNS < int64(Quiet) ||
			w.QuietNS > w.DrainNS || w.Succeeded != w.Admitted || w.Unpublished != 0 || w.ActiveClaims != 0 {
			return errors.New("passing workflow drain lacks the checked 30s quiet window")
		}
	case "drain_failure":
		if w.DrainNS != int64(Cutoff) || w.QuietNS != 0 {
			return errors.New("checked workflow expiry does not bind the registered deadline")
		}
	default:
		return errors.New("unknown workflow drain outcome")
	}
	return nil
}

func replayQualification(root string, files map[string]string) error {
	for _, name := range Controls {
		var row ControlEvidence
		if err := getMember(root, "controls/"+name+".json", &row); err != nil {
			return err
		}
		if row.Name != name {
			return errors.New("qualification control identity differs")
		}
		if err := ReplayControl(row); err != nil {
			return err
		}
	}
	for _, mode := range []string{"off", "on"} {
		var window ProfileWindow
		if err := getMember(root, "profiles/"+mode+"/window.json", &window); err != nil {
			return err
		}
		if window.RequestedS != 5 || window.Before <= 0 || window.After <= 0 ||
			window.DurationNS < 5_000_000_000 || !window.CPUStart.Before(window.CPUEnd) {
			return errors.New("pprof witness lacks a five-second nonempty-backlog window")
		}
		for _, name := range []string{"cpu.pprof", "goroutine-before.pprof", "goroutine-after.pprof", "window.json"} {
			if files["profiles/"+mode+"/"+name] == "" {
				return fmt.Errorf("incomplete private pprof evidence for %s", mode)
			}
		}
	}
	return nil
}

func getMember(root, name string, value any) error {
	path, err := evidencePath(root, name)
	if err != nil {
		return err
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return json.NewDecoder(f).Decode(value)
}

func CampaignGain(pairs []BundleResult, bridge BundleResult) bool {
	if len(pairs) != 3 || bridge.Meta.Kind != "bridge" || len(bridge.Drain) != 1 || len(bridge.Meta.Arms) != 1 {
		return false
	}
	sorted := slices.Clone(pairs)
	slices.SortFunc(sorted, func(a, b BundleResult) int { return a.Meta.Job - b.Meta.Job })
	if len(sorted[0].Meta.Arms) != 2 || len(sorted[0].Drain) != 2 {
		return false
	}
	first := sorted[0].Meta.Arms[0]
	runIDs := map[string]bool{bridge.Drain[0].RunID: true}
	runners := map[string]bool{bridge.Meta.Arms[0].Runner: true}
	for i, pair := range sorted {
		if pair.Meta.Job != i+1 || len(pair.Meta.Arms) != 2 || len(pair.Drain) != 2 || !pair.Gain ||
			pair.Meta.Kind != "pair" || pair.Meta.Campaign != bridge.Meta.Campaign || pair.Meta.Head != bridge.Meta.Head ||
			pair.Meta.Arms[0].Runtime != first.Runtime || pair.Meta.Arms[0].Worker != first.Worker {
			return false
		}
		runner := pair.Meta.Arms[0].Runner
		if runners[runner] {
			return false
		}
		runners[runner] = true
		for _, episode := range pair.Drain {
			if runIDs[episode.RunID] {
				return false
			}
			runIDs[episode.RunID] = true
		}
	}
	return bridge.Meta.Arms[0].Seed == first.Seed && bridge.Drain[0].PlanSHA == sorted[0].Drain[0].PlanSHA
}

func CampaignRatioRange(pairs []BundleResult) *RatioRange {
	var result *RatioRange
	for _, pair := range pairs {
		if pair.Ratio == nil {
			continue
		}
		ratio := *pair.Ratio
		if result == nil {
			result = &RatioRange{ratio, ratio}
		} else {
			result.Min = min(result.Min, ratio)
			result.Max = max(result.Max, ratio)
		}
	}
	return result
}

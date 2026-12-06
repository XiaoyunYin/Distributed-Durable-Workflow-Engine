package main

import (
	"bytes"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
)

// The J6 mode (Amendment 3) is opt-in, reports its accepted cases and needs a
// campaign; TestLegacyParity pins the bytes of every run without the flag.
func TestJ6SupersededClaimsFlag(t *testing.T) {
	dir := t.TempDir()
	archived := "../../experiments/portfolio/k8s-recovery/k2-prerequisites-v1/compose-prerequisites/short/"
	var checker struct {
		Trace json.RawMessage `json:"trace"`
	}
	if err := json.Unmarshal(getFile(t, archived+"checker.json"), &checker); err != nil || len(checker.Trace) == 0 {
		t.Fatal("missing campaign fixture trace", err)
	}
	trace := filepath.Join(dir, "trace.json")
	putFile(t, trace, checker.Trace)
	witness := filepath.Join(dir, "witness.json")
	putFile(t, witness, legacyCampaignWitness(t, archived+"witness-export.json"))
	campaign := []string{"-snapshot", trace, "-arrivals", archived + "arrivals.json", "-witness-export", witness, "-require-terminal"}

	off := parityProcess(t, currentParityProcess(t, campaign), false)
	on := parityProcess(t, currentParityProcess(t, append(campaign, "-j6-superseded-claims")), false)
	if off.exit != 0 || on.exit != 0 || bytes.Contains(off.stdout, []byte("j6_superseded_claims")) {
		t.Fatalf("J6 mode changed a healthy campaign or leaked into the default report: off=%d on=%d", off.exit, on.exit)
	}
	var report struct {
		Valid    bool `json:"valid"`
		Campaign struct {
			J6 *struct {
				Unexecuted []string `json:"unexecuted_claims"`
				Unfinished []string `json:"unfinished_invocations"`
			} `json:"j6_superseded_claims"`
		} `json:"campaign"`
	}
	if err := json.Unmarshal(on.stdout, &report); err != nil || !report.Valid || report.Campaign.J6 == nil ||
		report.Campaign.J6.Unexecuted == nil || len(report.Campaign.J6.Unexecuted) != 0 || report.Campaign.J6.Unfinished == nil || len(report.Campaign.J6.Unfinished) != 0 {
		t.Fatalf("J6 mode must report its (empty) accepted cases: %v %s", err, on.stdout)
	}
	alone := parityProcess(t, currentParityProcess(t, []string{"-snapshot", trace, "-j6-superseded-claims"}), false)
	if alone.exit == 0 || !strings.Contains(string(alone.stderr), "j6-superseded-claims requires arrivals") {
		t.Fatalf("J6 mode without a campaign must fail: %d %s", alone.exit, alone.stderr)
	}
}

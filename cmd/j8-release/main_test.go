package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"durable-agent-execution-engine/internal/j8release"
)

func TestJ8ProvenanceGrantSubjects(t *testing.T) {
	binding := j8release.Binding{
		Repository: "owner/project", CandidateSHA: strings.Repeat("a", 40), WorkflowSHA: strings.Repeat("b", 40),
		Tag: "v1.2.3", Run: "42", Attempt: "1",
	}
	seal := j8release.SealRef{Binding: binding, ArtifactID: "137"}
	seal.Run = "41"
	digests := map[string]string{"runtime": "sha256:" + strings.Repeat("c", 64), "worker": "sha256:" + strings.Repeat("d", 64)}
	images := map[string]j8release.Image{}
	for role, digest := range digests {
		images[role] = j8release.Image{Name: j8release.Package(binding.Repository, role), Digest: digest}
	}
	for _, tc := range []struct {
		name string
		edit func(*j8release.BuildReceipt, *j8release.Grant, *string)
		pass bool
	}{
		{"approved-exact-digests", nil, true},
		{"approved-derivation-rule", func(_ *j8release.BuildReceipt, grant *j8release.Grant, _ *string) {
			grant.Images = nil
			grant.ImageRule = j8release.ImageRule
		}, true},
		{"missing-registry-receipt", func(_ *j8release.BuildReceipt, _ *j8release.Grant, hash *string) {
			*hash = ""
		}, false},
		{"substituted-receipt", func(_ *j8release.BuildReceipt, _ *j8release.Grant, hash *string) {
			*hash = strings.Repeat("e", 64)
		}, false},
		{"unapproved-digest", func(_ *j8release.BuildReceipt, grant *j8release.Grant, _ *string) {
			grant.Images["runtime"] = "sha256:" + strings.Repeat("e", 64)
		}, false},
		{"swapped-subjects", func(receipt *j8release.BuildReceipt, _ *j8release.Grant, _ *string) {
			receipt.Images["runtime"], receipt.Images["worker"] = receipt.Images["worker"], receipt.Images["runtime"]
		}, false},
		{"wrong-run", func(receipt *j8release.BuildReceipt, _ *j8release.Grant, _ *string) {
			receipt.Run = "43"
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			receipt := j8release.BuildReceipt{Binding: seal.Binding, Images: maps.Clone(images)}
			grant := j8release.Grant{Images: maps.Clone(digests), Seal: seal}
			registrySHA := "use-fixture-checksum"
			if tc.edit != nil {
				tc.edit(&receipt, &grant, &registrySHA)
			}
			data, err := json.Marshal(receipt)
			if err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(t.TempDir(), "build.json")
			if err := os.WriteFile(path, data, 0600); err != nil {
				t.Fatal(err)
			}
			grant.Seal.ManifestSHA256 = fmt.Sprintf("%x", sha256.Sum256(data))
			if registrySHA == "use-fixture-checksum" {
				registrySHA = grant.Seal.ManifestSHA256
			}
			got, err := provenanceSubjects(path, registrySHA, grant, binding)
			if tc.pass {
				if err != nil || len(got) != 2 || got["runtime"].Digest != digests["runtime"] || got["worker"].Digest != digests["worker"] {
					t.Fatalf("approved subjects were not returned: %+v %v", got, err)
				}
			} else if err == nil || got != nil {
				t.Fatalf("unapproved subjects were returned: %+v %v", got, err)
			}
		})
	}
}

// Actionlint checks YAML syntax. This guard checks the four grant-bearing job
// blocks and the source of the inputs to the two attestation actions.
func TestJ8WorkflowGrantGates(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", ".github", "workflows", "j8.yml"))
	if err != nil {
		t.Fatal(err)
	}
	_, jobs, ok := strings.Cut(string(data), "\njobs:\n")
	if !ok {
		t.Fatal("workflow has no jobs")
	}
	header := regexp.MustCompile(`(?m)^  ([a-z][a-z0-9_]*):\n`)
	condition := regexp.MustCompile(`(?m)^    if: (.+)$`)
	blocks := header.Split(jobs, -1)[1:]
	headers := header.FindAllStringSubmatch(jobs, -1)
	const authorized = "needs.evaluate.outputs.authorized == 'true'"
	var gated []string
	for i, block := range blocks {
		name := headers[i][1]
		if !strings.Contains(block, "secrets.J8_RELEASE_GRANT") || name == "evaluate" {
			continue
		}
		gated = append(gated, name)
		jobIf := condition.FindStringSubmatch(block)
		if len(jobIf) != 2 || !strings.Contains(jobIf[1], authorized) ||
			!strings.Contains(block, "needs.evaluate.outputs.grant_hash") ||
			!strings.Contains(block, "needs.evaluate.outputs.evaluation_sha") {
			t.Errorf("%s lacks the admission grant gate", name)
		}
		if name == "provenance" {
			gate := strings.Index(block, "bash deploy/j8/publish.sh provenance ")
			firstAttestation := strings.Index(block, "uses: actions/attest@")
			if gate < 0 || firstAttestation < gate || strings.Count(block, "uses: actions/attest@") != 2 ||
				!strings.Contains(block, "needs.registry.outputs.build_receipt_sha") ||
				strings.Count(block, "predicate-type: "+j8release.SealedBuildPredicateType) != 2 ||
				!strings.Contains(block, "bash deploy/j8/publish.sh time ") {
				t.Error("provenance actions must follow validation of the registry-verified build receipt")
			}
			for _, role := range []string{"runtime", "worker"} {
				for _, field := range []string{"name", "digest"} {
					want := fmt.Sprintf("subject-%s: ${{ steps.images.outputs.%s_%s }}", field, role, field)
					if !strings.Contains(block, want) {
						t.Errorf("attestation subject is missing verified input %q", want)
					}
				}
			}
		}
	}
	if want := []string{"registry", "provenance", "tag", "release_publish"}; !slices.Equal(gated, want) {
		t.Fatalf("grant-bearing publication jobs = %v, want %v", gated, want)
	}
}

func TestJ8BuildOnceWorkflow(t *testing.T) {
	read := func(name string) string {
		t.Helper()
		data, err := os.ReadFile(filepath.Join("..", "..", name))
		if err != nil {
			t.Fatal(err)
		}
		return string(data)
	}
	workflow := read(".github/workflows/j8.yml")
	_, after, ok := strings.Cut(workflow, "\n  evaluate:\n")
	before, eval, ok2 := strings.Cut(workflow, "\n  registry:\n")
	if !ok || !ok2 || !strings.Contains(before, "name: j8-seal-") ||
		strings.Count(workflow, "bash deploy/j8/supply.sh build ") != 1 ||
		strings.Contains(after, "setup-buildx-action") || !strings.Contains(eval, "artifact-ids:") {
		t.Fatal("workflow no longer builds once and passes the original artifact to release")
	}
	evaluationBlock, _, _ := strings.Cut(after, "\n  registry:\n")
	if !strings.Contains(evaluationBlock, "inputs.mode == 'release'") ||
		!strings.Contains(evaluationBlock, "bash deploy/j8/publish.sh evaluate ") {
		t.Fatal("evaluation is not confined to the release dispatch")
	}
	_, buildBlock, _ := strings.Cut(before, "\n  build_scan:\n")
	buildBlock, _, _ = strings.Cut(buildBlock, "\n  evaluate:\n")
	collect := strings.Index(buildBlock, "python3 -B scripts/j8_mutation_index.py ")
	scan := strings.Index(buildBlock, "bash deploy/j8/supply.sh build ")
	if collect < 0 || scan <= collect || strings.Count(workflow, "scripts/j8_mutation_index.py \"$GITHUB_REPOSITORY\"") != 1 ||
		!strings.Contains(buildBlock, "actions: read") || !strings.Contains(buildBlock, ".ci_run | tostring") {
		t.Fatal("mutation evidence must be captured from the reviewed CI run in build_scan before sealing")
	}
	publish := read("deploy/j8/publish.sh")
	controls := []string{"seal-origin", "/zip", "sha256sum --check --status", "scan-policy -root"}
	position := -1
	for _, token := range controls {
		index := strings.Index(publish, token)
		if index <= position {
			t.Fatalf("cross-run verification order is missing %q", token)
		}
		position = index
	}
	_, tagStage, _ := strings.Cut(publish, "\n  tag)\n")
	inventory := strings.Index(tagStage, `check_gate "" assets`)
	if inventory < 0 || strings.Index(tagStage, "git ls-remote") <= inventory ||
		!strings.Contains(publish, "$work/seal/mutation-index.json") {
		t.Fatal("tagging must check the staged inventory from the original seal")
	}
	output := read("deploy/j8/qualify-assets.sh")
	if !strings.Contains(output, "scan_dispositions:$evaluation[0].Scan") ||
		!strings.Contains(output, "(https://github.com/%s/releases/download/%s/release-evidence.json)") {
		t.Fatal("release notes or asset lost the full scan evidence path")
	}
}

func TestJ8RemainingTimeAtOutwardGates(t *testing.T) {
	start := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	binding := j8release.Binding{Repository: "owner/project", CandidateSHA: strings.Repeat("a", 40),
		WorkflowSHA: strings.Repeat("b", 40), Tag: "v1.2.3", Run: "42", Attempt: "1"}
	seal := j8release.SealRef{Binding: binding, ArtifactID: "137", ManifestSHA256: strings.Repeat("c", 64)}
	seal.Run = "41"
	expiry := start.Add(time.Minute)
	grant := j8release.Grant{Seal: seal, Owner: "owner", ScanReviewSHA256: strings.Repeat("a", 64),
		ApprovedAt: start.Add(-time.Hour), HighAcceptances: []j8release.HighAcceptance{{GroupID: "high", ExpiresAt: expiry}}}
	grantHash := strings.Repeat("e", 64)
	receipt := j8release.EvaluationReceipt{Release: binding, GrantSHA256: grantHash, Scan: j8release.ScanDispositions{
		Seal: seal, ReviewSHA256: grant.ScanReviewSHA256, Policy: j8release.ScanPolicy,
		Owner: grant.Owner, OwnerApprovedAt: grant.ApprovedAt, ReviewedAt: start.Add(-2 * time.Hour),
		ValidFrom: start.Add(-time.Hour), ExpiresAt: start.Add(3 * time.Minute),
		DB: j8release.DBIdentity{Built: start.Add(-time.Hour), Schema: "6.1.10", Checksum: strings.Repeat("d", 64),
			Source: "https://grype.anchore.io/databases"},
		Decisions: []j8release.ScanDecision{{ID: "high", Kind: "exception", ExpiresAt: &expiry}},
	}}
	dir := t.TempDir()
	data, err := json.Marshal(receipt)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "evaluation.json"), data, 0600); err != nil {
		t.Fatal(err)
	}
	hash := fmt.Sprintf("%x", sha256.Sum256(data))
	if err := checkGate(context.Background(), "time", dir, "", hash, grantHash, grant, binding,
		func() time.Time { return start }); err != nil {
		t.Fatalf("current receipt failed: %v", err)
	}
	for _, stage := range []string{"registry", "provenance", "tag", "publish"} {
		t.Run(stage, func(t *testing.T) {
			err := checkGate(context.Background(), stage, dir, "", hash, grantHash, grant, binding,
				func() time.Time { return expiry })
			if err == nil || !strings.Contains(err.Error(), "decision high expired") {
				t.Fatalf("expired receipt reached %s operands: %v", stage, err)
			}
		})
	}
	receipt.Scan.DB.Built = start.Add(-72*time.Hour + 10*time.Second)
	data, err = json.Marshal(receipt)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "evaluation.json"), data, 0600); err != nil {
		t.Fatal(err)
	}
	hash = fmt.Sprintf("%x", sha256.Sum256(data))
	for _, stage := range []string{"registry", "provenance", "tag", "publish"} {
		t.Run(stage+"/stale-db", func(t *testing.T) {
			err := checkGate(context.Background(), stage, dir, "", hash, grantHash, grant, binding,
				func() time.Time { return start.Add(11 * time.Second) })
			if err == nil || !strings.Contains(err.Error(), "stale") {
				t.Fatalf("stale database reached %s operands: %v", stage, err)
			}
		})
	}
}

// The replay and supply scripts take positional operands. Each script names
// its helper slot as helper=$N; every workflow call must pass the built helper
// there (R490: replay build once received the verifier source in that slot).
func TestJ8WorkflowScriptHelperOperands(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("..", "..", ".github", "workflows", "j8.yml"))
	if err != nil {
		t.Fatal(err)
	}
	call := regexp.MustCompile(`bash deploy/j8/(replay|supply)\.sh ([a-z]+)((?: "[^"]*")+)`)
	operand := regexp.MustCompile(`"[^"]*"`)
	slot := map[string]int{}
	for _, script := range []string{"replay", "supply"} {
		source, err := os.ReadFile(filepath.Join("..", "..", "deploy", "j8", script+".sh"))
		if err != nil {
			t.Fatal(err)
		}
		m := regexp.MustCompile(`(?m)^helper=\$([2-9])$`).FindStringSubmatch(string(source))
		if m == nil {
			t.Fatalf("%s.sh does not declare a positional helper", script)
		}
		slot[script] = int(m[1][0]-'0') - 2 // operands after the mode
	}
	found := map[string]int{}
	for _, m := range call.FindAllStringSubmatch(string(data), -1) {
		operands := operand.FindAllString(m[3], -1)
		if i := slot[m[1]]; len(operands) <= i || operands[i] != `"$RUNNER_TEMP/j8-release"` {
			t.Errorf("%s.sh %s passes %v; the built helper belongs in operand %d", m[1], m[2], operands, i+1)
		}
		found[m[1]+" "+m[2]]++
	}
	for _, want := range []string{"replay build", "replay verify", "supply build", "supply rescan"} {
		if found[want] == 0 {
			t.Errorf("workflow has no %s invocation", want)
		}
	}
}

package main

import (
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

	"durable-agent-execution-engine/internal/j8release"
)

func TestJ8ProvenanceGrantSubjects(t *testing.T) {
	binding := j8release.Binding{
		Repository: "owner/project", CandidateSHA: strings.Repeat("a", 40), WorkflowSHA: strings.Repeat("b", 40),
		Tag: "v1.2.3", Run: "42", Attempt: "1",
	}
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
		{"blocked-scan", func(receipt *j8release.BuildReceipt, _ *j8release.Grant, _ *string) {
			receipt.DispositionsPass = false
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			receipt := j8release.BuildReceipt{Binding: binding, Images: maps.Clone(images), DispositionsPass: true}
			grant := j8release.Grant{Images: maps.Clone(digests)}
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
			if registrySHA == "use-fixture-checksum" {
				registrySHA = fmt.Sprintf("%x", sha256.Sum256(data))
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
	const authorized = "needs.admission.outputs.authorized == 'true'"
	var gated []string
	for i, block := range blocks {
		name := headers[i][1]
		if !strings.Contains(block, "secrets.J8_RELEASE_GRANT") || name == "admission" {
			continue
		}
		gated = append(gated, name)
		jobIf := condition.FindStringSubmatch(block)
		if len(jobIf) != 2 || !strings.Contains(jobIf[1], authorized) ||
			!strings.Contains(block, "needs.admission.outputs.grant_hash") {
			t.Errorf("%s lacks the admission grant gate", name)
		}
		if name == "provenance" {
			gate := strings.Index(block, "bash deploy/j8/publish.sh provenance ")
			firstAttestation := strings.Index(block, "uses: actions/attest@")
			if gate < 0 || firstAttestation < gate || strings.Count(block, "uses: actions/attest@") != 2 ||
				!strings.Contains(block, "needs.registry.outputs.build_receipt_sha") {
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

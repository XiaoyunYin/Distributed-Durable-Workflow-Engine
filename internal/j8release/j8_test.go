package j8release

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestJ8ProfileAdmission(t *testing.T) {
	root := filepath.Join("..", "..")
	files, err := Profile(root, false)
	if err != nil || len(files) != 24 {
		t.Fatalf("migration inventory: %v %v", files, err)
	}
	if filepath.ToSlash(files[23]) != "../../"+requester {
		t.Fatalf("last migration %s", files[23])
	}
	r, err := ReadJSON[registry](filepath.Join(root, "deploy", "runtime-switches.json"))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name                        string
		row, reader, hooked, expect bool
	}{
		{"missing-row", false, true, true, false}, {"missing-reader", true, false, true, false},
		{"missing-hook", true, true, false, false}, {"registered", true, true, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scratch := t.TempDir()
			for _, dir := range []string{"deploy", "migrations/j12", "cmd/runtime"} {
				if err := os.MkdirAll(filepath.Join(scratch, dir), 0755); err != nil {
					t.Fatal(err)
				}
			}
			for _, file := range files {
				relative, err := filepath.Rel(root, file)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(scratch, relative), []byte("-- inventory fixture"), 0644); err != nil {
					t.Fatal(err)
				}
			}
			delete(r.Switches, Relay)
			if tc.row {
				r.Switches[Relay] = switchRow{Task: "J9a", Default: "0", Profiles: []string{"J8"}, Values: map[string]string{"1": "repaired"}}
			}
			raw, err := json.Marshal(r)
			if err != nil {
				t.Fatal(err)
			}
			file := func(name string, data []byte) {
				t.Helper()
				if err := os.WriteFile(filepath.Join(scratch, name), data, 0600); err != nil {
					t.Fatal(err)
				}
			}
			file("deploy/runtime-switches.json", raw)
			if tc.reader {
				file("cmd/runtime/relay_mode.go", []byte(`const relayFullBatchLoopEnv = "RUNTIME_RELAY_FULL_BATCH_LOOP"
os.LookupEnv(relayFullBatchLoopEnv)`))
			}
			if tc.hooked {
				file("cmd/runtime/lifecycle.go", []byte("runtimeRelayConfigFromEnvironment()"))
			}
			got, err := Profile(scratch, true)
			if tc.expect {
				if err != nil || len(got) != 24 {
					t.Fatalf("expected admission: %v", err)
				}
			} else if err == nil || !strings.Contains(err.Error(), "J9A_ADMISSION") {
				t.Fatalf("expected relay admission error, got %v", err)
			}
		})
	}
}

func TestJ8FrozenDispositionPolicy(t *testing.T) {
	now := time.Now().UTC()
	image := "sha256:" + strings.Repeat("1", 64)
	for _, tc := range []struct {
		name, severity, fix, decision string
		expired, valid                bool
	}{
		{"critical", "Critical", "not-fixed", "exception", false, false},
		{"fixable-high", "High", "fixed", "exception", false, false},
		{"unfixed-high", "High", "not-fixed", "exception", false, true},
		{"expired-high", "High", "not-fixed", "exception", true, false},
		{"unresolved-high", "High", "unknown", "exception", false, false},
		{"triaged-medium", "Medium", "fixed", "triage", false, true},
		{"triaged-low", "Low", "not-fixed", "triage", false, true},
		{"unknown", "Unknown", "not-fixed", "triage", false, false},
		{"unaffected", "High", "fixed", "unaffected", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := Finding{Advisory: "review-fixture", Namespace: "fixture", Package: "pkg:golang/example", Version: "1", Severity: tc.severity, FixState: tc.fix}
			d := Disposition{Digest: image, Advisory: f.Advisory, Namespace: f.Namespace, Package: f.Package, Version: f.Version,
				Decision: tc.decision, Owner: "owner", Reviewer: "independent", Tracking: "tracking", Evidence: "sealed study",
				Rationale: "bounded fixture rationale", Exposure: "risk scope", Control: "fixture mitigation", ReviewRecord: "round",
				Approved: now.Add(-time.Hour), Expires: now.Add(time.Hour)}
			if tc.expired {
				d.Expires = now.Add(-time.Minute)
			}
			if errors := DispositionErrors(image, []Finding{f}, []Disposition{d}, now); (len(errors) == 0) != tc.valid {
				t.Fatal(errors)
			}
			if errors := DispositionErrors("sha256:"+strings.Repeat("2", 64), []Finding{f}, []Disposition{d}, now); len(errors) != 1 {
				t.Fatal("accepted unrelated disposition")
			}
		})
	}
	db := DBIdentity{Built: now.Add(-time.Hour), Schema: "6.1.10", Checksum: strings.Repeat("a", 64), Source: "https://grype.anchore.io/databases"}
	if err := db.Validate(now); err != nil {
		t.Fatal(err)
	}
	if err := db.Validate(now.Add(72 * time.Hour)); err == nil {
		t.Fatal("accepted stale database")
	}
}

func TestJ8ProvenanceSubstitutedDigestOffline(t *testing.T) {
	roleA := []byte(`{"schemaVersion":2,"role":"runtime-fixture"}`)
	roleB := []byte(`{"schemaVersion":2,"role":"worker-fixture"}`)
	// Exercise the same subject check used after gh verification. A local
	// fixture signature is used only to bind the fixture statement.
	public, private, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	var statement Statement
	raw := []byte(`{"_type":"https://in-toto.io/Statement/v1","predicateType":"https://slsa.dev/provenance/v1","subject":[{"name":"fixture-runtime","digest":{"sha256":"` + strings.TrimPrefix(digestOf(roleA), "sha256:") + `"}}]}`)
	signature := ed25519.Sign(private, raw)
	if !ed25519.Verify(public, raw, signature) || json.Unmarshal(raw, &statement) != nil {
		t.Fatal("fixture signature or statement failed")
	}
	if err := VerifySubject(statement, "fixture-runtime", digestOf(roleA)); err != nil {
		t.Fatal(err)
	}
	if err := VerifySubject(statement, "fixture-runtime", digestOf(roleB)); !errors.Is(err, ErrSubject) {
		t.Fatalf("wrong negative result %v", err)
	}
}

func TestJ8OCISealedBlobs(t *testing.T) {
	revision := strings.Repeat("a", 40)
	var layer bytes.Buffer
	gzipWriter := gzip.NewWriter(&layer)
	tarWriter := tar.NewWriter(gzipWriter)
	appendFile := func(w *tar.Writer, name string, data []byte) {
		t.Helper()
		if err := w.WriteHeader(&tar.Header{Name: name, Mode: 0644, Size: int64(len(data))}); err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write(data); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"app/python/workers/__main__.py", "app/requirements-worker.txt", "var/lib/dpkg/status"} {
		appendFile(tarWriter, name, []byte("worker inventory fixture"))
	}
	if err := errors.Join(tarWriter.Close(), gzipWriter.Close()); err != nil {
		t.Fatal(err)
	}
	marshal := func(value any) []byte {
		t.Helper()
		raw, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	desc := func(kind string, contents []byte) Descriptor {
		return Descriptor{"application/vnd.oci.image." + kind, digestOf(contents), int64(len(contents))}
	}
	config := marshal(map[string]any{"os": "linux", "architecture": "amd64", "config": map[string]any{
		"User": "65532:65532", "Entrypoint": []string{"python", "-m", "workers"},
		"Labels": map[string]string{"org.opencontainers.image.revision": revision},
	}})
	cd, ld := desc("config.v1+json", config), desc("layer.v1.tar+gzip", layer.Bytes())
	manifest := marshal(map[string]any{"schemaVersion": 2, "config": cd, "layers": []Descriptor{ld}})
	md := desc("manifest.v1+json", manifest)
	for _, bad := range []bool{false, true} {
		var archive bytes.Buffer
		w := tar.NewWriter(&archive)
		appendFile(w, "index.json", marshal(map[string]any{"schemaVersion": 2, "manifests": []Descriptor{md}}))
		appendFile(w, blob(md), manifest)
		appendFile(w, blob(cd), config)
		content := bytes.Clone(layer.Bytes())
		if bad {
			// Change one byte without changing the manifest or blob name.
			content[len(content)-1] ^= 1
		}
		appendFile(w, blob(ld), content)
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
		file := filepath.Join(t.TempDir(), "worker.tar")
		if err := os.WriteFile(file, archive.Bytes(), 0600); err != nil {
			t.Fatal(err)
		}
		image, err := InspectOCI(file, "worker", revision, "fixture-worker")
		if bad {
			if err == nil {
				t.Fatal("the corrupted OCI layer passed verification")
			}
		} else if err != nil || image.Digest != md.Digest || image.Config != cd.Digest {
			t.Fatalf("valid OCI fixture: %+v %v", image, err)
		}
	}
}

func TestJ8SingleGrant(t *testing.T) {
	candidate := strings.Repeat("a", 40)
	b := Binding{"owner/project", candidate, strings.Repeat("b", 40), "v1.2.3", "42", "1"}
	g := Grant{Schema: GrantSchema, ID: "reviewed", Repository: b.Repository, CandidateSHA: b.CandidateSHA, WorkflowSHA: b.WorkflowSHA,
		Tag: b.Tag, ImageRule: ImageRule, ReviewRecord: "REVIEW.md Round fixture"}
	root := t.TempDir()
	for name, producer := range RequiredAssets {
		if err := os.WriteFile(filepath.Join(root, name), []byte(name), 0600); err != nil {
			t.Fatal(err)
		}
		g.Assets = append(g.Assets, Asset{Name: name, Producer: producer, SHA256: strings.TrimPrefix(digestOf([]byte(name)), "sha256:")})
	}
	tag := TagReceipt{Binding: b, Object: strings.Repeat("c", 40), Type: "tag", Target: candidate}
	draft := DraftReceipt{Binding: b, ID: "813", TagObject: tag.Object, Unpublished: true}
	build := BuildReceipt{Binding: b, Images: map[string]Image{}, DispositionsPass: true}
	actual := map[string]Image{}
	for _, role := range []string{"runtime", "worker"} {
		image := Image{Name: Package(b.Repository, role), Digest: digestOf([]byte(role)), Config: digestOf([]byte(role + "-config")), Archive: strings.Repeat("a", 64)}
		actual[role], build.Images[role] = image, image
	}
	checkRelease := func(actualID string, assets []Asset) error {
		return g.CheckRelease(b, tag, draft, actualID, b.Tag, tag.Object, candidate, true, assets, root)
	}
	for _, tc := range []struct {
		name     string
		expected bool
		check    func() error
	}{
		{"valid-grant", true, func() error { return g.Check(b, "reviewed") }},
		{"missing-grant", false, func() error { return (Grant{}).Check(b, "") }},
		{"workflow-mismatch", false, func() error { bad := b; bad.WorkflowSHA = candidate; return g.Check(bad, g.ID) }},
		{"wrong-record", false, func() error { return g.Check(b, "caller-supplied") }},
		{"actual-digests", true, func() error { return g.CheckImages(b, build, actual) }},
		{"swapped-digest", false, func() error {
			bad := map[string]Image{"runtime": actual["worker"], "worker": actual["runtime"]}
			return g.CheckImages(b, build, bad)
		}},
		{"tag-object", true, func() error { return CheckTag(b, tag, tag.Object, b.Tag, "tag", candidate) }},
		{"wrong-tag-object", false, func() error { return CheckTag(b, tag, candidate, b.Tag, "tag", candidate) }},
		{"draft-assets", true, func() error { return checkRelease(draft.ID, g.Assets) }},
		{"wrong-draft", false, func() error { return checkRelease("814", g.Assets) }},
		{"missing-asset", false, func() error { return checkRelease(draft.ID, g.Assets[1:]) }},
		{"corrupt-asset", false, func() error {
			changed := slices.Clone(g.Assets)
			changed[0].SHA256 = strings.Repeat("0", 64)
			return checkRelease(draft.ID, changed)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.check(); (err == nil) != tc.expected {
				t.Fatalf("verdict mismatch: %v", err)
			}
		})
	}
}

func TestJ8ComposeOnlyTokenReviewFixture(t *testing.T) {
	root := filepath.Join(t.TempDir(), "identity")
	if err := FixtureFiles(root); err != nil {
		t.Fatal(err)
	}
	read := func(name string) []byte {
		t.Helper()
		raw, err := os.ReadFile(filepath.Join(root, name))
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	key, err := ParseReviewKey(read("worker.pem"))
	if err != nil {
		t.Fatal(err)
	}
	h := Review{Public: key, Reviewer: string(read("reviewer.token"))}
	for _, tc := range []struct {
		name, token, reviewer string
		status                int
		identity              bool
	}{
		{"worker-a", string(read("worker-a.token")), h.Reviewer, 201, true},
		{"worker-b", string(read("worker-b.token")), h.Reviewer, 201, true},
		{"tenant", string(read("tenant.token")), h.Reviewer, 201, false},
		{"wrong-reviewer", string(read("worker-a.token")), "bogus", 401, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data, err := json.Marshal(map[string]any{"apiVersion": "authentication.k8s.io/v1", "kind": "TokenReview",
				"spec": map[string]any{"token": tc.token, "audiences": []string{ReviewAudience}}})
			if err != nil {
				t.Fatal(err)
			}
			req := httptest.NewRequest("POST", reviewPath, bytes.NewReader(data))
			req.Header.Set("Authorization", "Bearer "+tc.reviewer)
			res := httptest.NewRecorder()
			h.ServeHTTP(res, req)
			if res.Code != tc.status || strings.Contains(res.Body.String(), `"authenticated":true`) != tc.identity {
				t.Fatalf("fixture returned %d", res.Code)
			}
		})
	}
}

func TestJ8OfflineArchiveRejectsUnsafeMember(t *testing.T) {
	root := t.TempDir()
	bundle := filepath.Join(root, ReplayFile)
	out, err := os.Create(bundle)
	if err != nil {
		t.Fatal(err)
	}
	z := gzip.NewWriter(out)
	w := tar.NewWriter(z)
	for _, err := range []error{w.WriteHeader(&tar.Header{Name: "../outside", Mode: 0644, Size: 1}),
		func() error { _, err := io.WriteString(w, "x"); return err }(), w.Close(), z.Close(), out.Close()} {
		if err != nil {
			t.Fatal(err)
		}
	}
	sum, err := FileSHA(bundle)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(bundle+".sha256", []byte(sum+"  "+ReplayFile+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := ExtractReplay(bundle, filepath.Join(root, "out")); err == nil {
		t.Fatal("archive traversal was accepted")
	}
	if err := CheckReplayVerdicts(ReplayVerdict{Valid: true, Runs: 1}, ReplayVerdict{Runs: 1, Violations: replayFailures}); err != nil {
		t.Fatal(err)
	}
	if err := CheckReplayVerdicts(ReplayVerdict{Valid: true, Runs: 1}, ReplayVerdict{Runs: 1, Violations: []string{"unrelated"}}); err == nil {
		t.Fatal("wrong semantic negative was accepted")
	}
}

func TestJ8DependencyCoverage(t *testing.T) {
	root := filepath.Join("..", "..")
	type update struct {
		Ecosystem   string `json:"package-ecosystem"`
		Directory   string
		Directories []string
		Schedule    map[string]string
	}
	dependabot, err := ReadJSON[struct {
		Version int
		Updates []update
	}](filepath.Join(root, ".github", "dependabot.yml"))
	if err != nil || dependabot.Version != 2 {
		t.Fatalf("Dependabot configuration: %v", err)
	}
	want := map[string]map[string][]string{
		"gomod": {"/": {"go.mod", "go.sum"}}, "uv": {"/": {"pyproject.toml", "uv.lock"}}, "pip": {"/": {"requirements-worker.txt"}},
		"github-actions": {"/": {".github/workflows/j8.yml"}},
		"docker":         {"/deploy/local": {"Dockerfile.runtime", "Dockerfile.worker"}, "/deploy/k8s": {"Dockerfile", "Dockerfile.k6-worker", "tools.lock.json"}},
	}
	for _, entry := range dependabot.Updates {
		dirs := entry.Directories
		if entry.Directory != "" {
			dirs = append(dirs, entry.Directory)
		}
		for _, dir := range dirs {
			manifests := want[entry.Ecosystem][dir]
			if len(manifests) == 0 || entry.Schedule["interval"] != "weekly" {
				t.Fatalf("unexpected dependency updater %s %s", entry.Ecosystem, dir)
			}
			for _, manifest := range manifests {
				if _, err := os.Stat(filepath.Join(root, strings.TrimPrefix(dir, "/"), manifest)); err != nil {
					t.Fatal(err)
				}
			}
			delete(want[entry.Ecosystem], dir)
		}
	}
	for ecosystem, missing := range want {
		if len(missing) != 0 {
			t.Fatalf("missing %s entries %+v", ecosystem, missing)
		}
	}
	if _, err := os.Stat(filepath.Join(root, "SECURITY.md")); err != nil {
		t.Fatal(err)
	}
}

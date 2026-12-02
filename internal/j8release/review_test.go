package j8release

import (
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type scanFixture struct {
	build   BuildReceipt
	review  ScanReview
	grant   Grant
	release Binding
	reports map[string]GrypeReport
	now     time.Time
}

func fixtureJSON(t *testing.T, value any) []byte {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func bindMembers(d *ScanDecision, rows ...RawMatch) {
	d.Members, d.Count = rows, len(rows)
	d.Multiplicity, d.MembershipSHA256 = MatchMembership(rows)
}

func makeScanFixture(t *testing.T) scanFixture {
	t.Helper()
	dir := t.TempDir()
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	release := Binding{"owner/project", strings.Repeat("a", 40), strings.Repeat("b", 40), "v1.2.3", "42", "1"}
	seal := SealRef{Binding: release, ArtifactID: "137", ManifestSHA256: strings.Repeat("c", 64)}
	seal.Run = "41"
	build := BuildReceipt{
		Binding: seal.Binding, Schema: sealSchema, Mode: "seal", Images: map[string]Image{}, Files: map[string]string{},
		DB: DBIdentity{Built: now.Add(-time.Hour), Schema: "6.1.10", Checksum: strings.Repeat("d", 64),
			Source: "https://grype.anchore.io/databases"},
	}
	build.Files["database.json"] = checksum(fixtureJSON(t, build.DB))
	review := ScanReview{
		Schema: ScanReviewSchema, Policy: ScanPolicy, Seal: seal, Images: map[string]ReviewedImage{},
		DB: build.DB, DBMetadataSHA256: build.Files["database.json"], Reviewer: "Claude", ReviewRecord: "REVIEW.md fixture",
		ReviewedAt: now.Add(-2 * time.Hour), ValidFrom: now.Add(-2 * time.Hour), ExpiresAt: now.Add(8 * time.Hour),
	}
	reports := map[string]GrypeReport{}
	match := func(id, sev, state, name string) string {
		return fmt.Sprintf(`{"vulnerability":{"id":%q,"namespace":"debian:distro:debian:13","severity":%q,"fix":{"state":%q}}, "artifact":{"name":%q,"version":"2.0-1+b1","type":"deb","upstreams":[{"name":"family","version":"2.0-1"}]}}`,
			id, sev, state, name)
	}
	high := match("CVE-2026-0001", "High", "wont-fix", "libfamily")
	rows := map[string][]string{
		"runtime": {match("CVE-2026-0002", "Critical", "wont-fix", "libfamily2")},
		"worker":  {high, high, match("CVE-2026-0003", "Unknown", "not-fixed", "family-doc")},
	}
	for _, role := range imageRoles {
		path := filepath.Join(dir, role+".grype.json")
		data := fmt.Sprintf(`{"source":{"type":"sbom","target":{}},"descriptor":{"name":"grype","version":"0.122.0","db":{}},"matches":[%s]}`,
			strings.Join(rows[role], ","))
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		report, err := ReadJSON[GrypeReport](path)
		if err != nil {
			t.Fatal(err)
		}
		reports[role] = report
		build.Images[role] = Image{Name: Package(release.Repository, role), Digest: digestOf([]byte(role)), Archive: checksum([]byte("archive-" + role))}
		files := []string{role + ".grype.json", role + ".spdx.json", role + ".syft.json"}
		build.Files[files[0]], err = FileSHA(path)
		if err != nil || build.Files[files[0]] != checksum([]byte(data)) {
			t.Fatal("fixture report differs from sealed bytes", err)
		}
		build.Files[files[1]], build.Files[files[2]] = checksum([]byte(files[1])), checksum([]byte(files[2]))
		review.Images[role] = ReviewedImage{build.Images[role].Digest, build.Images[role].Archive,
			build.Files[files[1]], build.Files[files[2]], build.Files[files[0]]}
	}
	runtime, err := reports["runtime"].Occurrences("runtime")
	if err != nil {
		t.Fatal(err)
	}
	worker, err := reports["worker"].Occurrences("worker")
	if err != nil {
		t.Fatal(err)
	}
	expires, reviewBy := now.Add(time.Hour), now.Add(2*time.Hour)
	clear := ScanDecision{ID: "clear", Kind: "unaffected", Rationale: "independent image review", Evidence: "unreachable fixture component"}
	highGroup := ScanDecision{ID: "high", Kind: "exception", Scope: "advisory", Key: worker[0].Advisory,
		Rationale: "shared exposure", Evidence: "vendor decision", Owner: "remediation-owner", Tracking: "issue-9",
		Exposure: "fixture exposure", Control: "fixture control", ExpiresAt: &expires}
	triage := ScanDecision{ID: "triage", Kind: "triage", Scope: "family", Key: "deb:family",
		Rationale: "package-family triage", Owner: "triage-owner", Tracking: "issue-10", ReviewBy: &reviewBy}
	bindMembers(&clear, runtime[0].RawMatch)
	bindMembers(&highGroup, worker[0].RawMatch, worker[1].RawMatch)
	bindMembers(&triage, worker[2].RawMatch)
	review.Decisions = []ScanDecision{clear, highGroup, triage}
	review.Classifications = []Classification{{Match: worker[2].RawMatch, Severity: "Medium", Rationale: "vendor classification", Evidence: "vendor advisory"}}
	grant := Grant{Seal: seal, ScanReviewSHA256: checksum(fixtureJSON(t, review)), Owner: "owner", ApprovedAt: now.Add(-time.Hour),
		HighAcceptances: []HighAcceptance{{GroupID: "high", ExpiresAt: expires}}}
	return scanFixture{build, review, grant, release, reports, now}
}

func (f scanFixture) evaluate(t *testing.T) (EvaluationReceipt, []FixRequest, error) {
	t.Helper()
	return EvaluateScan(f.build, f.review, checksum(fixtureJSON(t, f.review)), f.grant, f.release,
		checksum([]byte("grant")), f.reports, f.now)
}

func (f scanFixture) replaceReport(t *testing.T, role string, report GrypeReport) []Occurrence {
	t.Helper()
	f.reports[role] = report
	hash := checksum(fixtureJSON(t, report))
	f.build.Files[role+".grype.json"] = hash
	image := f.review.Images[role]
	image.ReportSHA256 = hash
	f.review.Images[role] = image
	rows, err := report.Occurrences(role)
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

func TestJ8BuildOnceSealedReview(t *testing.T) {
	f := makeScanFixture(t)
	receipt, requests, err := f.evaluate(t)
	if err != nil {
		t.Fatal(err)
	}
	if receipt.Release.Run == receipt.Scan.Seal.Run || receipt.Scan.Seal != f.review.Seal ||
		len(receipt.Scan.RawMatches) != 4 || len(requests) != 2 || len(receipt.Scan.AcceptedExposures) != 1 {
		t.Fatalf("evaluation lost original seal, decisions or multiplicity: %+v", receipt)
	}
	unknown := receipt.Scan.RawMatches[3]
	if unknown.Severity != "Unknown" || unknown.Classification == nil || unknown.Classification.Severity != "Medium" ||
		receipt.Scan.Totals["worker"].Severity["High"] != 2 || requests[0].Match.Hash != requests[1].Match.Hash {
		t.Fatalf("duplicate or original Unknown was lost: %+v", receipt.Scan)
	}
	var checks []FixCheck
	for _, request := range requests {
		checks = append(checks, FixCheck{Request: request, CheckedAt: f.now, Sources: []string{"fixture"}, Detail: "source remains open"})
	}
	if err := ValidateFixChecks(requests, checks, f.now, f.now); err != nil {
		t.Fatal(err)
	}
	t.Run("newly-available-fix", func(t *testing.T) {
		checks[1].Applicable = true
		if err := ValidateFixChecks(requests, checks, f.now, f.now); err == nil || !strings.Contains(err.Error(), "applicable fix invalidates") {
			t.Fatalf("newly available fix did not invalidate the High group: %v", err)
		}
	})
}

func TestJ8CriticalClassificationGate(t *testing.T) {
	for _, severity := range []string{"Critical", "High", "Medium", "Low", "Negligible", "Unknown"} {
		t.Run("reject-known-"+severity, func(t *testing.T) {
			f := makeScanFixture(t)
			c := Classification{Match: f.review.Decisions[0].Members[0], Severity: severity, Rationale: "reviewed", Evidence: "vendor"}
			f.review.Classifications = append(f.review.Classifications, c)
			f.grant.ScanReviewSHA256 = checksum(fixtureJSON(t, f.review))
			if _, _, err := f.evaluate(t); err == nil || !strings.Contains(err.Error(), "individual severity classification requires") {
				t.Fatalf("accepted a severity override for a known Critical: %v", err)
			}
		})
	}

	for _, kind := range []string{"triage", "false-positive", "unaffected"} {
		t.Run("disputed-"+kind, func(t *testing.T) {
			f := makeScanFixture(t)
			report := f.reports["runtime"]
			row := string(report.Matches[0])
			report.Matches[0] = []byte(strings.TrimSuffix(row, "}") + `,"matchDetails":[{"type":"cpe-match"}]}`)
			match := f.replaceReport(t, "runtime", report)[0].RawMatch
			f.review.Classifications = append(f.review.Classifications, Classification{
				Match: match, Severity: "Low", Rationale: "vendor classification", Evidence: "fixture advisory",
			})
			d := &f.review.Decisions[0]
			d.Kind = kind
			if kind == "triage" {
				d.Scope, d.Key, d.Owner, d.Tracking = "family", "deb:family", "owner", "issue-11"
				d.ReviewBy = f.review.Decisions[2].ReviewBy
			}
			bindMembers(d, match)
			f.grant.ScanReviewSHA256 = checksum(fixtureJSON(t, f.review))
			_, _, err := f.evaluate(t)
			if kind == "triage" {
				if err == nil || !strings.Contains(err.Error(), "Critical or blocking finding") {
					t.Fatalf("accepted triage of a scanner Critical after classification: %v", err)
				}
			} else if err != nil {
				t.Fatalf("individual Critical clearance rejected: %v", err)
			}
		})
	}
}

func TestJ8UnknownLowTriage(t *testing.T) {
	f := makeScanFixture(t)
	f.review.Classifications[0].Severity = "Low"
	f.grant.ScanReviewSHA256 = checksum(fixtureJSON(t, f.review))
	receipt, _, err := f.evaluate(t)
	if err != nil {
		t.Fatal(err)
	}
	unknown := receipt.Scan.RawMatches[3]
	if unknown.Severity != "Unknown" || unknown.DecisionID != "triage" ||
		unknown.Classification == nil || unknown.Classification.Severity != "Low" {
		t.Fatalf("did not retain the resolved Unknown in its triage group: %+v", unknown)
	}
}

func TestJ8DisputedBinaryAttribution(t *testing.T) {
	f := makeScanFixture(t)
	report := f.reports["worker"]
	report.Matches = append(report.Matches, json.RawMessage(`{
		"vulnerability":{"id":"CVE-2026-0001","namespace":"nvd:cpe","severity":"High","fix":{"state":"wont-fix"}},
		"artifact":{"name":"family-bin","version":"2.0-1","type":"binary"},
		"matchDetails":[{"type":"cpe-match"}]
	}`))
	rows := f.replaceReport(t, "worker", report)
	binary, target := rows[3].RawMatch, rows[0].RawMatch
	f.review.Classifications = append(f.review.Classifications, Classification{
		Match: binary, Attribution: &target, Severity: "High", Rationale: "binary belongs to libfamily", Evidence: "sealed package inventory",
	})
	bindMembers(&f.review.Decisions[1], target, rows[1].RawMatch, binary)
	f.grant.ScanReviewSHA256 = checksum(fixtureJSON(t, f.review))
	receipt, requests, err := f.evaluate(t)
	if err != nil {
		t.Fatal(err)
	}
	disputed := receipt.Scan.RawMatches[4]
	if !disputed.Disputed || disputed.Type != "binary" || disputed.DecisionID != "high" ||
		disputed.Classification == nil || disputed.Classification.Attribution == nil ||
		len(requests) != 3 || requests[2].Match.Hash != binary.Hash || requests[2].Ecosystem != "deb" ||
		requests[2].Source != "family" || requests[2].Name != "libfamily" {
		t.Fatalf("attributed binary lost its raw identity or live fix check: %+v, %+v", disputed, requests)
	}
}

func TestJ8KnownHighDisputedFixRequiresLiveCheck(t *testing.T) {
	f := makeScanFixture(t)
	report := f.reports["worker"]
	report.Matches[0] = []byte(strings.Replace(string(report.Matches[0]), `"state":"wont-fix"`,
		`"state":"fixed","versions":["2.1-1"]`, 1))
	rows := f.replaceReport(t, "worker", report)
	bindMembers(&f.review.Decisions[1], rows[0].RawMatch, rows[1].RawMatch)
	f.review.Classifications = append(f.review.Classifications, Classification{
		Match: rows[0].RawMatch, FixDisputed: true, Rationale: "fix is for another Debian suite", Evidence: "vendor advisory",
	})
	f.grant.ScanReviewSHA256 = checksum(fixtureJSON(t, f.review))
	_, requests, err := f.evaluate(t)
	if err != nil || len(requests) != 2 || len(requests[0].ReportedFixed) != 1 || requests[0].ReportedFixed[0] != "2.1-1" {
		t.Fatalf("fix-only classification lost the High live fix check: %+v, %v", requests, err)
	}
	checks := []FixCheck{{Request: requests[1], CheckedAt: f.now, Sources: []string{"fixture"}, Detail: "source remains open"}}
	if err := ValidateFixChecks(requests, checks, f.now, f.now); err == nil || !strings.Contains(err.Error(), "incomplete live fix-availability") {
		t.Fatalf("accepted a fix dispute without its live check: %v", err)
	}
	checks = append([]FixCheck{{Request: requests[0], CheckedAt: f.now, Sources: []string{"fixture"},
		Detail: "fixed binary is available", Applicable: true}}, checks...)
	if err := ValidateFixChecks(requests, checks, f.now, f.now); err == nil || !strings.Contains(err.Error(), "applicable fix invalidates") {
		t.Fatalf("accepted a fix dispute despite an applicable fix: %v", err)
	}
	checks[0].Applicable = false
	checks[0].Detail = "fixed binary is outside the supported suite"
	if err := ValidateFixChecks(requests, checks, f.now, f.now); err != nil {
		t.Fatalf("rejected a fix dispute with a complete no-fix check: %v", err)
	}
}

func TestHostedJ8SealedOCIPositive(t *testing.T) {
	source := os.Getenv("J8_HOSTED_BUILD")
	if source == "" {
		t.Skip("requires original OCI archives from the hosted build_scan job")
	}
	original, err := ReadJSON[BuildReceipt](filepath.Join(source, "build.json"))
	if err != nil {
		t.Fatal(err)
	}
	base := makeScanFixture(t)
	// Keep the hosted OCI, inventory and database bytes. Use fixture findings
	// and grant data so this read-only PR control can exercise acceptance.
	now := time.Now().UTC()
	release := original.Binding
	release.Run, release.Attempt, release.Tag = "42", "1", "v1.2.3"
	original.Tag, original.Mode = release.Tag, "seal"
	dir := t.TempDir()
	link := func(name string) {
		t.Helper()
		if err := os.Symlink(filepath.Join(source, name), filepath.Join(dir, name)); err != nil {
			t.Fatal(err)
		}
	}
	put := func(name string, data []byte) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), data, 0600); err != nil {
			t.Fatal(err)
		}
		original.Files[name] = checksum(data)
	}
	for _, name := range []string{"worker-base.json", "build-inputs.json", "database.json", "grype-latest.json", "grype-db.tar.zst"} {
		link(name)
	}
	for _, name := range []string{"admission.json", "migrations.sha256.json", "j8-release-linux-amd64.tar.gz"} {
		put(name, []byte("qualification fixture"))
	}
	for _, role := range imageRoles {
		for _, name := range []string{role + ".tar", role + ".image.json", role + ".syft.json", role + ".spdx.json"} {
			link(name)
		}
		report := base.reports[role]
		put(role+".grype.json", fixtureJSON(t, report))
		matches, err := report.Occurrences(role)
		if err != nil {
			t.Fatal(err)
		}
		put(role+".matches.json", fixtureJSON(t, matches))
	}
	manifest := fixtureJSON(t, original)
	put("build.json", manifest)
	seal := SealRef{Binding: original.Binding, ArtifactID: "137", ManifestSHA256: checksum(manifest)}
	build, err := VerifySeal(dir, seal, now)
	if err != nil {
		t.Fatal(err)
	}
	r := base.review
	r.Seal, r.DB, r.DBMetadataSHA256 = seal, build.DB, build.Files["database.json"]
	r.ReviewedAt, r.ValidFrom, r.ExpiresAt = now.Add(-time.Minute), now.Add(-time.Minute), now.Add(3*time.Hour)
	expires, reviewBy := now.Add(time.Hour), now.Add(2*time.Hour)
	r.Decisions[1].ExpiresAt, r.Decisions[2].ReviewBy = &expires, &reviewBy
	for _, role := range imageRoles {
		image := build.Images[role]
		r.Images[role] = ReviewedImage{image.Digest, image.Archive, build.Files[role+".spdx.json"],
			build.Files[role+".syft.json"], build.Files[role+".grype.json"]}
	}
	reviewBytes := fixtureJSON(t, r)
	put("review.json", reviewBytes)
	review, reviewHash, err := ReadScanReview(filepath.Join(dir, "review.json"))
	if err != nil {
		t.Fatal(err)
	}
	g := base.grant
	g.Seal, g.ScanReviewSHA256, g.ApprovedAt = seal, reviewHash, now
	g.HighAcceptances[0].ExpiresAt = expires
	sealedReports := map[string]GrypeReport{}
	for _, role := range imageRoles {
		report, err := ReadJSON[GrypeReport](filepath.Join(dir, role+".grype.json"))
		if err != nil {
			t.Fatal(err)
		}
		sealedReports[role] = report
	}
	receipt, requests, err := EvaluateScan(build, review, reviewHash, g, release, checksum([]byte("fixture grant")), sealedReports, now)
	if err != nil {
		t.Fatal(err)
	}
	if receipt.Scan.Images["worker"].Digest != original.Images["worker"].Digest || len(receipt.Scan.RawMatches) != 4 {
		t.Fatal("evaluation lost the original worker digest or report mapping")
	}
	checks := []FixCheck{}
	for _, request := range requests {
		checks = append(checks, FixCheck{Request: request, CheckedAt: now, Sources: []string{"fixture"}, Detail: "source remains open"})
	}
	if err := ValidateFixChecks(requests, checks, now, now); err != nil {
		t.Fatal(err)
	}
	put("worker.grype.json", []byte("{}"))
	if _, err := VerifySeal(dir, seal, now); err == nil || !strings.Contains(err.Error(), "worker.grype.json") {
		t.Fatalf("altered report reached evaluation: %v", err)
	}
}

func TestJ8ScanReviewNegativeControls(t *testing.T) {
	for _, tc := range []struct {
		name     string
		edit     func(*scanFixture)
		contains string
		rehash   bool
	}{
		{"changed-digest", func(f *scanFixture) {
			worker := f.review.Images["worker"]
			worker.Digest = digestOf([]byte("substituted"))
			f.review.Images["worker"] = worker
		}, "digest mismatch for worker", true},
		{"omitted-member", func(f *scanFixture) {
			group := &f.review.Decisions[1]
			bindMembers(group, group.Members[0])
		}, "omitted match", true},
		{"overlapping-groups", func(f *scanFixture) {
			second := f.review.Decisions[1]
			second.ID, second.Scope, second.Key = "source-high", "source", "deb:family"
			f.review.Decisions = append(f.review.Decisions, second)
			f.grant.HighAcceptances = append(f.grant.HighAcceptances, HighAcceptance{second.ID, *second.ExpiresAt})
		}, "overlapping", true},
		{"known-high-severity-downgrade", func(f *scanFixture) {
			high, triage := f.review.Decisions[1], f.review.Decisions[2]
			for _, member := range high.Members {
				f.review.Classifications = append(f.review.Classifications, Classification{
					Match: member, Severity: "Medium", Rationale: "claimed lower severity", Evidence: "fixture advisory",
				})
			}
			bindMembers(&triage, append(high.Members, triage.Members...)...)
			f.review.Decisions = []ScanDecision{f.review.Decisions[0], triage}
			f.grant.HighAcceptances = []HighAcceptance{}
		}, "individual severity classification requires", true},
		{"known-high-reattribution", func(f *scanFixture) {
			members := f.review.Decisions[1].Members
			f.review.Classifications = append(f.review.Classifications, Classification{
				Match: members[0], Attribution: &members[1], FixDisputed: true, Rationale: "claimed other package", Evidence: "fixture advisory",
			})
		}, "invalid package attribution", true},
		{"broader-high-scope", func(f *scanFixture) {
			f.review.Decisions[1].Scope, f.review.Decisions[1].Key = "family", "deb:family"
		}, "do not share the declared scope", true},
		{"broader-high-source-key", func(f *scanFixture) {
			f.review.Decisions[1].Scope, f.review.Decisions[1].Key = "source", "deb"
		}, "do not share the declared scope", true},
		{"broader-triage-key", func(f *scanFixture) { f.review.Decisions[2].Key = "deb" }, "requires exact package-family triage", true},
		{"unresolved-unknown", func(f *scanFixture) { f.review.Classifications = []Classification{} }, "unresolved Unknown", true},
		{"expired-exception", func(f *scanFixture) {
			expired := f.now.Add(-time.Minute)
			f.review.Decisions[1].ExpiresAt = &expired
			f.grant.HighAcceptances[0].ExpiresAt = expired
		}, "expired", true},
		{"stale-db", func(f *scanFixture) {
			f.build.DB.Built = f.now.Add(-72*time.Hour - time.Second)
			f.review.DB = f.build.DB
		}, "stale", true},
		{"pre-review-grant", func(f *scanFixture) { f.grant.ApprovedAt = f.review.ReviewedAt.Add(-time.Second) }, "approval window", true},
		{"mismatched-grant", func(f *scanFixture) { f.grant.HighAcceptances[0].GroupID = "wrong" }, "mismatched owner acceptance", true},
		{"changed-review", func(f *scanFixture) { f.review.ReviewRecord = "rewritten" }, "does not bind", false},
		{"critical-blocks", func(f *scanFixture) { f.review.Decisions[0].Kind = "block" }, "Critical", true},
		{"tampered-multiplicity", func(f *scanFixture) {
			group := &f.review.Decisions[1]
			group.Multiplicity["worker:"+group.Members[0].Hash] = 1
		}, "multiplicity", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := makeScanFixture(t)
			tc.edit(&f)
			if tc.rehash {
				f.grant.ScanReviewSHA256 = checksum(fixtureJSON(t, f.review))
			}
			if _, _, err := f.evaluate(t); err == nil || !strings.Contains(err.Error(), tc.contains) {
				t.Fatalf("expected %q rejection, got %v", tc.contains, err)
			}
		})
	}
}

func TestJ8TruncatedReviewRecord(t *testing.T) {
	f := makeScanFixture(t)
	raw := fixtureJSON(t, f.review)
	var compressed bytes.Buffer
	zip := gzip.NewWriter(&compressed)
	if _, err := zip.Write(raw); err != nil {
		t.Fatal(err)
	}
	if err := zip.Close(); err != nil {
		t.Fatal(err)
	}
	encoded := base64.StdEncoding.EncodeToString(compressed.Bytes())
	parts := []string{encoded[:len(encoded)/2], encoded[len(encoded)/2:]}
	manifest := fmt.Sprintf(`{"Encoding":"gzip+base64","Chunks":2,"SHA256":"%s"}`, checksum(raw))
	decode := func() ([]byte, error) { return DecodeReview(manifest, func(i int) string { return parts[i-1] }) }
	got, err := decode()
	if err != nil || !bytes.Equal(got, raw) {
		t.Fatalf("complete chunks did not reassemble: %v", err)
	}
	parts[1] = parts[1][:len(parts[1])-4]
	if _, err := decode(); err == nil || !strings.Contains(err.Error(), "truncated or mismatched") {
		t.Fatalf("truncated chunks were not rejected: %v", err)
	}
	parts[1] = ""
	if _, err := decode(); err == nil || !strings.Contains(err.Error(), "missing or invalid") {
		t.Fatalf("missing chunk was not rejected: %v", err)
	}
}

func TestJ8CrossRunSubstitution(t *testing.T) {
	f := makeScanFixture(t)
	ref := f.review.Seal
	run := fmt.Sprintf(`{"id":41,"run_attempt":1,"head_sha":%q,"head_branch":"main","path":".github/workflows/j8.yml","event":"workflow_dispatch","status":"completed","conclusion":"success","repository":{"id":16,"full_name":"owner/project"},"head_repository":{"id":16,"full_name":"owner/project"}}`, ref.CandidateSHA)
	artifact := fmt.Sprintf(`{"id":137,"name":"j8-seal-1","digest":%q,"expired":false,"expires_at":%q,"workflow_run":{"id":41,"repository_id":16,"head_repository_id":16,"head_branch":"main","head_sha":%q}}`,
		digestOf([]byte("zip")), f.now.Add(time.Hour).Format(time.RFC3339), ref.CandidateSHA)
	if err := CheckActionsOrigin(ref, []byte(run), []byte(artifact), f.now); err != nil {
		t.Fatalf("valid cross-run origin rejected: %v", err)
	}
	for _, edit := range []struct{ name, old, new string }{
		{"run", `"id":41`, `"id":40`},
		{"attempt", "j8-seal-1", "j8-seal-2"},
		{"artifact", "137", "138"},
		{"source", ref.CandidateSHA, strings.Repeat("f", 40)},
		{"repository", `"repository_id":16`, `"repository_id":17`},
		{"expiry", `"expired":false`, `"expired":true`},
	} {
		t.Run(edit.name, func(t *testing.T) {
			if err := CheckActionsOrigin(ref, []byte(run), []byte(strings.Replace(artifact, edit.old, edit.new, 1)), f.now); err == nil {
				t.Fatal("accepted substituted cross-run artifact")
			}
		})
	}
}

func TestJ8SealedBuildPredicateBindings(t *testing.T) {
	f := makeScanFixture(t)
	predicate := SealedBuildPredicate{f.review.Seal, f.release, checksum([]byte("evaluation"))}
	image := f.build.Images["runtime"]
	raw := fmt.Sprintf(`{"_type":"https://in-toto.io/Statement/v1","predicateType":%q,"subject":[{"name":%q,"digest":{"sha256":%q}}],"predicate":%s}`,
		SealedBuildPredicateType, image.Name, strings.TrimPrefix(image.Digest, "sha256:"), fixtureJSON(t, predicate))
	var statement Statement
	if err := json.Unmarshal([]byte(raw), &statement); err != nil {
		t.Fatal(err)
	}
	if err := VerifySealedBuild(statement, image.Name, image.Digest, predicate); err != nil {
		t.Fatal(err)
	}
	for _, edit := range []func(*SealedBuildPredicate){
		func(p *SealedBuildPredicate) { p.Build.Attempt = "2" },
		func(p *SealedBuildPredicate) { p.Build.ArtifactID = "138" },
		func(p *SealedBuildPredicate) { p.Release.Run = "43" },
		func(p *SealedBuildPredicate) { p.EvaluationSHA256 = strings.Repeat("0", 64) },
	} {
		substituted := predicate
		edit(&substituted)
		bad := statement
		bad.Body = fixtureJSON(t, substituted)
		if err := VerifySealedBuild(bad, image.Name, image.Digest, predicate); err == nil || !strings.Contains(err.Error(), "predicate binding") {
			t.Fatalf("wrong predicate result: %v", err)
		}
	}
	if err := VerifySealedBuild(statement, image.Name, f.build.Images["worker"].Digest, predicate); !errors.Is(err, ErrSubject) {
		t.Fatalf("wrong digest substitution result: %v", err)
	}
}

package j8release

import (
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const SealedBuildPredicateType = "https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/attestations/j8/sealed-build/v1"
const ScanReviewSchema = "j8.scan-review.v1"
const ScanPolicy = "j8.scan-policy.r504-r505.v1"
const sealSchema = "j8.seal.v1"
const maxReviewBytes = 8 << 20

var imageRoles = []string{"runtime", "worker"}

type SealRef struct {
	Binding
	ArtifactID, ManifestSHA256 string
}

func (s SealRef) Check(release Binding) error {
	if s.Repository != release.Repository || s.CandidateSHA != release.CandidateSHA ||
		s.WorkflowSHA != release.WorkflowSHA || s.Tag != release.Tag || s.Run == release.Run ||
		!runPattern.MatchString(s.Run) || !runPattern.MatchString(s.Attempt) ||
		!runPattern.MatchString(s.ArtifactID) || !sha.MatchString(s.ManifestSHA256) {
		return errors.New("seal is not bound to this release and a distinct build run")
	}
	return nil
}

// ActionsOrigin verifies the GitHub API identities before accepting any
// cross-run bytes. The artifact name is produced only by the seal dispatch.
func CheckActionsOrigin(ref SealRef, runJSON, artifactJSON []byte, now time.Time) error {
	var run struct {
		ID                              json.Number
		Attempt                         json.Number `json:"run_attempt"`
		HeadSHA                         string      `json:"head_sha"`
		HeadBranch                      string      `json:"head_branch"`
		Path, Event, Status, Conclusion string
		Repository                      struct {
			ID       json.Number
			FullName string `json:"full_name"`
		}
		HeadRepository struct {
			ID       json.Number
			FullName string `json:"full_name"`
		} `json:"head_repository"`
	}
	var artifact struct {
		ID        json.Number
		Name      string
		Digest    string
		Expired   bool
		ExpiresAt time.Time `json:"expires_at"`
		Run       struct {
			ID               json.Number
			RepositoryID     json.Number `json:"repository_id"`
			HeadRepositoryID json.Number `json:"head_repository_id"`
			HeadBranch       string      `json:"head_branch"`
			HeadSHA          string      `json:"head_sha"`
		} `json:"workflow_run"`
	}
	if json.Unmarshal(runJSON, &run) != nil || json.Unmarshal(artifactJSON, &artifact) != nil {
		return errors.New("invalid Actions origin metadata")
	}
	if string(run.ID) != ref.Run || string(run.Attempt) != ref.Attempt ||
		run.HeadSHA != ref.CandidateSHA || run.HeadBranch != "main" ||
		(run.Path != ".github/workflows/j8.yml" && run.Path != ".github/workflows/j8.yml@refs/heads/main") ||
		run.Event != "workflow_dispatch" || run.Status != "completed" || run.Conclusion != "success" ||
		run.Repository.FullName != ref.Repository || run.HeadRepository.FullName != ref.Repository ||
		!runPattern.MatchString(string(run.Repository.ID)) || run.HeadRepository.ID != run.Repository.ID ||
		string(artifact.ID) != ref.ArtifactID || artifact.Name != "j8-seal-"+ref.Attempt ||
		artifact.Expired || !now.Before(artifact.ExpiresAt) || !digest.MatchString(artifact.Digest) ||
		artifact.Run.ID != run.ID || artifact.Run.RepositoryID != run.Repository.ID ||
		artifact.Run.HeadRepositoryID != run.Repository.ID || artifact.Run.HeadBranch != "main" ||
		artifact.Run.HeadSHA != run.HeadSHA {
		return errors.New("mismatched, expired or untrusted Actions seal origin")
	}
	return nil
}

func (s BuildReceipt) CheckFiles(dir string, files ...string) error {
	for _, file := range files {
		got, err := FileSHA(filepath.Join(dir, file))
		if err != nil || !sha.MatchString(s.Files[file]) || got != s.Files[file] {
			return fmt.Errorf("sealed file hash mismatch: %s", file)
		}
	}
	return nil
}

func VerifySeal(dir string, ref SealRef, now time.Time) (BuildReceipt, error) {
	manifest := filepath.Join(dir, "build.json")
	hash, err := FileSHA(manifest)
	if err != nil || hash != ref.ManifestSHA256 {
		return BuildReceipt{}, errors.New("seal manifest hash mismatch")
	}
	build, err := ReadJSON[BuildReceipt](manifest)
	if err != nil || build.Schema != sealSchema || build.Mode != "seal" || build.Binding != ref.Binding {
		return BuildReceipt{}, errors.New("unbound or incomplete seal manifest")
	}
	if err := build.DB.Validate(now); err != nil {
		return BuildReceipt{}, err
	}
	if err := build.CheckFiles(dir, "admission.json", "migrations.sha256.json", "build-inputs.json",
		"worker-base.json", "database.json", "grype-latest.json", "grype-db.tar.zst", "j8-release-linux-amd64.tar.gz"); err != nil {
		return BuildReceipt{}, err
	}
	db, err := ReadJSON[DBIdentity](filepath.Join(dir, "database.json"))
	if err != nil || db != build.DB || build.Files["grype-db.tar.zst"] != build.DB.Checksum {
		return BuildReceipt{}, errors.New("sealed database identity mismatch")
	}
	if len(build.Images) != len(imageRoles) {
		return BuildReceipt{}, errors.New("seal must contain exactly the two application images")
	}
	for _, role := range imageRoles {
		if err := build.CheckFiles(dir, role+".syft.json", role+".spdx.json", role+".grype.json", role+".image.json", role+".matches.json"); err != nil {
			return BuildReceipt{}, err
		}
		want := build.Images[role]
		metadata, err := ReadJSON[Image](filepath.Join(dir, role+".image.json"))
		if err != nil || !sameImage(want, metadata) {
			return BuildReceipt{}, fmt.Errorf("sealed %s image metadata differs from build manifest", role)
		}
		actual, err := InspectOCI(filepath.Join(dir, role+".tar"), role, ref.CandidateSHA, Package(ref.Repository, role))
		if err != nil || !sameImage(want, actual) || actual.Archive != build.Files[role+".tar"] {
			return BuildReceipt{}, fmt.Errorf("sealed %s archive differs from its image identity: %v", role, err)
		}
	}
	return build, nil
}

func DecodeReview(header string, chunk func(int) string) ([]byte, error) {
	if header == "" || len(header) > 48<<10 {
		return nil, errors.New("missing or oversized protected scan review")
	}
	var manifest struct {
		Encoding, SHA256 string
		Chunks           int
	}
	if err := json.Unmarshal([]byte(header), &manifest); err != nil {
		return nil, errors.New("invalid protected scan review envelope")
	}
	if manifest.Encoding == "" {
		return []byte(header), nil
	}
	if manifest.Encoding != "gzip+base64" || !sha.MatchString(manifest.SHA256) || manifest.Chunks < 1 || manifest.Chunks > 16 {
		return nil, errors.New("invalid scan review chunk manifest")
	}
	var encoded strings.Builder
	for i := 1; i <= manifest.Chunks; i++ {
		part := chunk(i)
		if part == "" || len(part) > 48<<10 || strings.ContainsAny(part, "\r\n") {
			return nil, errors.New("missing or invalid scan review chunk")
		}
		encoded.WriteString(part)
	}
	compressed, err := base64.StdEncoding.Strict().DecodeString(encoded.String())
	if err != nil {
		return nil, errors.New("invalid scan review chunk encoding")
	}
	stream := bytes.NewReader(compressed)
	reader, err := gzip.NewReader(stream)
	if err != nil {
		return nil, errors.New("invalid compressed scan review")
	}
	defer reader.Close()
	reader.Multistream(false)
	data, err := io.ReadAll(io.LimitReader(reader, maxReviewBytes+1))
	if err != nil || len(data) > maxReviewBytes || stream.Len() != 0 || checksum(data) != manifest.SHA256 {
		return nil, errors.New("truncated or mismatched scan review")
	}
	return data, nil
}

func ReadScanReview(file string) (ScanReview, string, error) {
	data, err := os.ReadFile(file)
	if err != nil || len(data) > maxReviewBytes {
		return ScanReview{}, "", errors.New("protected scan review is unavailable")
	}
	var review ScanReview
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&review); err != nil || decoder.Decode(new(any)) != io.EOF || review.Schema != ScanReviewSchema {
		return ScanReview{}, "", errors.New("invalid protected scan review schema")
	}
	return review, checksum(data), nil
}

type SealedBuildPredicate struct {
	Build            SealRef
	Release          Binding
	EvaluationSHA256 string
}

func (p SealedBuildPredicate) Check() error {
	if err := p.Build.Check(p.Release); err != nil {
		return err
	}
	if !sha.MatchString(p.EvaluationSHA256) {
		return errors.New("missing predicate evaluation hash")
	}
	return nil
}

func VerifySealedBuild(statement Statement, name, actual string, expected SealedBuildPredicate) error {
	if err := verifySubject(statement, SealedBuildPredicateType, name, actual); err != nil {
		return err
	}
	if err := expected.Check(); err != nil {
		return err
	}
	var got SealedBuildPredicate
	if json.Unmarshal(statement.Body, &got) != nil || got != expected {
		return errors.New("sealed-build predicate binding mismatch")
	}
	return nil
}

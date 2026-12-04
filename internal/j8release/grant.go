package j8release

import (
	"errors"
	"fmt"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
)

const GrantSchema = "j8.release-grant.v2"
const ImageRule = "sealed-j8-linux-amd64-oci-v1"
const MutationIndexFile = "mutation-index.json"
const mutationIndexProducer = "build_scan"

var tagPattern = regexp.MustCompile("^v(0|[1-9][0-9]*)\\.(0|[1-9][0-9]*)\\.(0|[1-9][0-9]*)$")
var repoPattern = regexp.MustCompile("^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$")
var recordPattern = regexp.MustCompile("^[A-Za-z0-9._-]{1,80}$")
var runPattern = regexp.MustCompile("^[1-9][0-9]{0,17}$")

type Asset struct {
	Name, Producer, SHA256 string
}

var RequiredAssets = map[string]string{
	"j8-release-linux-amd64.tar.gz": "build",
	ReplayFile:                      "replay",
	ReplayFile + ".sha256":          "replay",
	"runtime.spdx.json":             "build", "worker.spdx.json": "build",
	"runtime.syft.json": "build", "worker.syft.json": "build",
	"runtime.grype.json": "build", "worker.grype.json": "build",
	"runtime.provenance.json": "provenance", "worker.provenance.json": "provenance",
	"release-evidence.json": "qualification",
	MutationIndexFile:       mutationIndexProducer,
}

type Grant struct {
	Schema, ID, Repository, CandidateSHA, WorkflowSHA, Tag, ImageRule, ReviewRecord string
	Images                                                                          map[string]string
	Assets                                                                          []Asset
	Seal                                                                            SealRef
	ScanReviewSHA256, Owner                                                         string
	ApprovedAt                                                                      time.Time
	HighAcceptances                                                                 []HighAcceptance
}

type HighAcceptance struct {
	GroupID   string
	ExpiresAt time.Time
}

type Binding struct{ Repository, CandidateSHA, WorkflowSHA, Tag, Run, Attempt string }

type BuildReceipt struct {
	Binding
	Schema, Mode string
	Images       map[string]Image
	DB           DBIdentity
	Files        map[string]string
}

type TagReceipt struct {
	Binding
	Object, Type, Target string
}

type DraftReceipt struct {
	Binding
	ID, TagObject string
	Unpublished   bool
}

func (g Grant) Check(binding Binding, id string) error {
	if g.Schema != GrantSchema || !recordPattern.MatchString(id) || id != g.ID || g.ReviewRecord == "" ||
		!repoPattern.MatchString(binding.Repository) || !oid.MatchString(binding.CandidateSHA) ||
		!oid.MatchString(binding.WorkflowSHA) || !tagPattern.MatchString(binding.Tag) ||
		!runPattern.MatchString(binding.Run) || !runPattern.MatchString(binding.Attempt) ||
		g.Repository != binding.Repository || g.CandidateSHA != binding.CandidateSHA ||
		g.WorkflowSHA != binding.WorkflowSHA || g.Tag != binding.Tag {
		return errors.New("missing or mismatched Claude-recorded release grant")
	}
	if g.ImageRule != "" && g.ImageRule != ImageRule {
		return errors.New("unregistered image derivation rule")
	}
	if err := g.Seal.Check(binding); err != nil {
		return err
	}
	if !sha.MatchString(g.ScanReviewSHA256) || strings.TrimSpace(g.Owner) == "" || g.ApprovedAt.IsZero() || g.HighAcceptances == nil {
		return errors.New("grant predates or omits the sealed scan review")
	}
	groups := map[string]bool{}
	for _, a := range g.HighAcceptances {
		if !recordPattern.MatchString(a.GroupID) || groups[a.GroupID] || !a.ExpiresAt.After(g.ApprovedAt) ||
			a.ExpiresAt.Sub(g.ApprovedAt) > 14*24*time.Hour {
			return errors.New("invalid or duplicate High exception in the grant")
		}
		groups[a.GroupID] = true
	}
	if len(g.Images) != 0 && (len(g.Images) != 2 || !digest.MatchString(g.Images["runtime"]) || !digest.MatchString(g.Images["worker"])) {
		return errors.New("invalid exact image digests in grant")
	}
	if len(g.Images) == 0 && g.ImageRule != ImageRule {
		return errors.New("grant requires image digests or the registered build rule")
	}
	assets, err := assetInventory(g.Assets)
	if err != nil {
		return err
	}
	if !sha.MatchString(assets[MutationIndexFile].SHA256) {
		return errors.New("grant requires the exact sealed mutation index SHA-256")
	}
	return nil
}

func assetInventory(assets []Asset) (map[string]Asset, error) {
	byName := make(map[string]Asset, len(assets))
	for _, a := range assets {
		if byName[a.Name].Name != "" {
			return nil, fmt.Errorf("duplicate release asset %q", a.Name)
		}
		if RequiredAssets[a.Name] == "" || RequiredAssets[a.Name] != a.Producer ||
			(a.SHA256 != "" && !sha.MatchString(a.SHA256)) {
			return nil, fmt.Errorf("invalid release asset or producer for %q", a.Name)
		}
		byName[a.Name] = a
	}
	if len(byName) != len(RequiredAssets) {
		return nil, errors.New("incomplete registered release asset inventory")
	}
	return byName, nil
}

func (g Grant) CheckMutationIndex(dir string) error {
	path := filepath.Join(dir, "build.json")
	hash, err := FileSHA(path)
	if err != nil || hash != g.Seal.ManifestSHA256 {
		return errors.New("mutation index requires the approved build manifest")
	}
	build, err := ReadJSON[BuildReceipt](path)
	if err != nil {
		return err
	}
	if err := build.CheckFiles(dir, MutationIndexFile); err != nil {
		return err
	}
	index, err := ReadJSON[struct {
		Schema, Producer, Repository, Tag string
		CandidateSHA                      string `json:"candidate_sha"`
	}](filepath.Join(dir, MutationIndexFile))
	if err != nil || index.Schema != "j8.mutation-index.v1" || index.Producer != mutationIndexProducer ||
		index.Repository != g.Repository || index.CandidateSHA != g.CandidateSHA || index.Tag != g.Tag {
		return errors.New("mutation index does not match the release candidate, producer and tag")
	}
	for _, a := range g.Assets {
		if a.Name == MutationIndexFile && a.SHA256 == build.Files[MutationIndexFile] {
			return nil
		}
	}
	return errors.New("sealed mutation index SHA-256 differs from the grant")
}

func Package(repository, role string) string {
	owner, _, _ := strings.Cut(strings.ToLower(repository), "/")
	return "ghcr.io/" + owner + "/distributed-durable-workflow-engine-" + role
}

func (g Grant) CheckImageReceipt(binding Binding, build BuildReceipt) error {
	if err := g.Seal.Check(binding); err != nil {
		return err
	}
	if build.Binding != g.Seal.Binding || len(build.Images) != len(imageRoles) {
		return errors.New("unbound build receipt")
	}
	for _, role := range imageRoles {
		image := build.Images[role]
		if image.Name != Package(binding.Repository, role) || !digest.MatchString(image.Digest) ||
			(len(g.Images) > 0 && g.Images[role] != image.Digest) {
			return fmt.Errorf("sealed %s subject differs from the grant", role)
		}
	}
	if build.Images["runtime"].Digest == build.Images["worker"].Digest {
		return errors.New("release image digests must differ")
	}
	return nil
}

func (g Grant) CheckImages(binding Binding, build BuildReceipt, actual map[string]Image) error {
	if err := g.CheckImageReceipt(binding, build); err != nil {
		return err
	}
	if len(actual) != 2 {
		return errors.New("expected exactly two actual release images")
	}
	for _, role := range imageRoles {
		got, want := actual[role], build.Images[role]
		if !sameImage(want, got) {
			return fmt.Errorf("actual %s OCI image differs from the grant or sealed build", role)
		}
	}
	return nil
}

func sameImage(want, got Image) bool {
	return got.Name == want.Name && digest.MatchString(got.Digest) && digest.MatchString(got.Config) && sha.MatchString(got.Archive) &&
		got.Digest == want.Digest && got.Config == want.Config && got.Archive == want.Archive && slices.Equal(got.Layers, want.Layers)
}

func CheckTag(binding Binding, tag TagReceipt, actualObject, actualTag, actualType, actualTarget string) error {
	if tag.Binding != binding || !oid.MatchString(tag.Object) || tag.Object != actualObject ||
		tag.Type != "tag" || actualType != tag.Type || tag.Target != actualTarget ||
		tag.Target != binding.CandidateSHA || actualTag != binding.Tag {
		return errors.New("actual annotated tag object differs from the release grant")
	}
	return nil
}

func (g Grant) CheckRelease(binding Binding, tag TagReceipt, draft DraftReceipt, actualID, actualTag, object, target string, unpublished bool, sealed []Asset, root string) error {
	if err := CheckTag(binding, tag, object, actualTag, "tag", target); err != nil {
		return err
	}
	if draft.Binding != binding || !runPattern.MatchString(draft.ID) || draft.ID != actualID ||
		draft.TagObject != object || !draft.Unpublished || !unpublished {
		return errors.New("actual draft does not match the reviewed same-run receipt")
	}
	return g.CheckAssets(sealed, root)
}

func (g Grant) CheckAssets(sealed []Asset, root string) error {
	byName, err := assetInventory(sealed)
	if err != nil {
		return err
	}
	if len(sealed) != len(g.Assets) {
		return errors.New("unexpected release attachment count")
	}
	for _, want := range g.Assets {
		got := byName[want.Name]
		hash, err := FileSHA(filepath.Join(root, want.Name))
		if err != nil || got.Producer != want.Producer || got.SHA256 != hash || !sha.MatchString(hash) ||
			(want.SHA256 != "" && want.SHA256 != hash) {
			return fmt.Errorf("attachment %s differs from approved inventory or sealed bytes", want.Name)
		}
	}
	return nil
}

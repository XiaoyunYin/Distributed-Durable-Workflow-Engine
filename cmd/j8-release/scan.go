package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"time"

	"durable-agent-execution-engine/internal/j8release"
)

func protectedScanInputs(grantFile, reviewFile, id string, binding j8release.Binding) (j8release.Grant, string, j8release.ScanReview, string, error) {
	g, err := j8release.ReadJSON[j8release.Grant](grantFile)
	if err != nil {
		return g, "", j8release.ScanReview{}, "", errors.New("protected grant is unavailable")
	}
	if err := g.Check(binding, id); err != nil {
		return g, "", j8release.ScanReview{}, "", err
	}
	grantHash, err := j8release.FileSHA(grantFile)
	if err != nil {
		return g, "", j8release.ScanReview{}, "", err
	}
	review, reviewHash, err := j8release.ReadScanReview(reviewFile)
	if err == nil && (reviewHash != g.ScanReviewSHA256 || review.Seal != g.Seal) {
		err = errors.New("protected grant does not match the detached scan review")
	}
	return g, grantHash, review, reviewHash, err
}

func evaluatePolicy(ctx context.Context, dir, reviewFile, grantFile, id string, binding j8release.Binding) error {
	grant, grantHash, review, reviewHash, err := protectedScanInputs(grantFile, reviewFile, id, binding)
	if err != nil {
		return err
	}
	build, err := j8release.VerifySeal(dir, grant.Seal, time.Now())
	if err != nil {
		return err
	}
	reports := map[string]j8release.GrypeReport{}
	for _, role := range []string{"runtime", "worker"} {
		report, err := j8release.ReadJSON[j8release.GrypeReport](filepath.Join(dir, role+".grype.json"))
		if err != nil {
			return err
		}
		reports[role] = report
	}
	receipt, requests, err := j8release.EvaluateScan(build, review, reviewHash, grant, binding, grantHash, reports, time.Now())
	if err != nil {
		return err
	}
	receipt.Scan.FixChecks, err = liveFixChecks(ctx, requests)
	if err != nil {
		return err
	}
	if err := receipt.Check(grant, binding, grantHash, time.Now()); err != nil {
		return err
	}
	return write(receipt)
}

func liveFixChecks(ctx context.Context, requests []j8release.FixRequest) ([]j8release.FixCheck, error) {
	checks := []j8release.FixCheck{}
	if len(requests) == 0 {
		return checks, nil
	}
	input, err := json.Marshal(requests)
	if err != nil {
		return nil, err
	}
	since := time.Now()
	command := exec.CommandContext(ctx, "uv", "run", "--frozen", "--only-group", "dev", "python", "-I", "deploy/j8/fixes.py")
	command.Stdin, command.Stderr = bytes.NewReader(input), os.Stderr
	output, err := command.Output()
	if err != nil {
		return nil, errors.New("live fix availability could not be established")
	}
	if err := json.Unmarshal(output, &checks); err != nil {
		return nil, errors.New("invalid live fix availability output")
	}
	return checks, j8release.ValidateFixChecks(requests, checks, since, time.Now())
}

func evaluationReceipt(dir, expectedHash string) (j8release.EvaluationReceipt, error) {
	path := filepath.Join(dir, "evaluation.json")
	hash, err := j8release.FileSHA(path)
	if err != nil || hash != expectedHash {
		return j8release.EvaluationReceipt{}, errors.New("evaluation receipt hash mismatch")
	}
	return j8release.ReadJSON[j8release.EvaluationReceipt](path)
}

func checkGate(ctx context.Context, stage, dir, observed, expectedHash, grantHash string,
	g j8release.Grant, b j8release.Binding, now func() time.Time) error {
	receipt, err := evaluationReceipt(dir, expectedHash)
	if err != nil {
		return err
	}
	if err := receipt.Check(g, b, grantHash, now()); err != nil {
		return err
	}
	switch stage {
	case "time":
		return nil
	case "registry":
		build, err := j8release.VerifySeal(dir, g.Seal, now())
		if err != nil {
			return err
		}
		return g.CheckImageReceipt(b, build)
	case "provenance":
		images, err := provenanceSubjects(filepath.Join(dir, "build.json"), observed, g, b)
		if err != nil {
			return err
		}
		return write(images)
	case "tag":
		tag, err := j8release.ReadJSON[j8release.TagReceipt](filepath.Join(dir, "tag.json"))
		if err != nil {
			return err
		}
		a, err := j8release.ReadJSON[observedTag](observed)
		if err != nil {
			return err
		}
		return j8release.CheckTag(b, tag, a.Object, a.Tag, a.Type, a.Target)
	case "publish":
		if err := checkPublication(dir, observed, g, b, receipt, expectedHash); err != nil {
			return err
		}
		requests := make([]j8release.FixRequest, 0, len(receipt.Scan.FixChecks))
		for _, check := range receipt.Scan.FixChecks {
			requests = append(requests, check.Request)
		}
		checks, err := liveFixChecks(ctx, requests)
		if checks != nil {
			if writeErr := write(checks); writeErr != nil {
				return writeErr
			}
		}
		if err != nil {
			return err
		}
		return receipt.Check(g, b, grantHash, now())
	default:
		return errors.New("invalid grant gate stage")
	}
}

func checkPublication(dir, observed string, g j8release.Grant, b j8release.Binding, receipt j8release.EvaluationReceipt, hash string) error {
	evidence, err := j8release.ReadJSON[struct {
		Candidate   j8release.BuildReceipt
		SealedBuild j8release.SealedBuildPredicate `json:"sealed_build"`
		Scan        j8release.ScanDispositions     `json:"scan_dispositions"`
	}](filepath.Join(dir, "assets", "release-evidence.json"))
	if err != nil || evidence.SealedBuild != receipt.Predicate(hash) || evidence.Candidate.Binding != g.Seal.Binding ||
		!reflect.DeepEqual(evidence.Scan, receipt.Scan) {
		return errors.New("publication evidence does not match the evaluated seal")
	}
	tag, err := j8release.ReadJSON[j8release.TagReceipt](filepath.Join(dir, "tag.json"))
	if err != nil {
		return err
	}
	draft, err := j8release.ReadJSON[j8release.DraftReceipt](filepath.Join(dir, "draft.json"))
	if err != nil {
		return err
	}
	assets, err := j8release.ReadJSON[[]j8release.Asset](filepath.Join(dir, "assets.json"))
	if err != nil {
		return err
	}
	a, err := j8release.ReadJSON[observedDraft](observed)
	if err != nil {
		return err
	}
	return g.CheckRelease(b, tag, draft, a.ID, a.Tag, a.Object, a.Target, a.Unpublished, assets, filepath.Join(dir, "assets"))
}

func provenanceSubjects(path, registrySHA string, grant j8release.Grant, binding j8release.Binding) (map[string]j8release.Image, error) {
	hash, err := j8release.FileSHA(path)
	if err != nil || hash != registrySHA || hash != grant.Seal.ManifestSHA256 {
		return nil, errors.New("provenance receipt differs from the registry-verified build")
	}
	build, err := j8release.ReadJSON[j8release.BuildReceipt](path)
	if err != nil {
		return nil, err
	}
	if err := grant.CheckImageReceipt(binding, build); err != nil {
		return nil, err
	}
	return build.Images, nil
}

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	j10 "durable-agent-execution-engine/internal/j10promotion"
	"durable-agent-execution-engine/internal/restoreledger"
)

type promotionHost struct {
	fixtureHost
	id       j10.RunIdentity
	retained string
	now      restoreledger.Clock
	boot     string
	swap     int64
}

func runHostedPromotion(ctx context.Context, args []string, out io.Writer) error {
	if len(args) != 1 {
		return errors.New("hosted-promotion uses the reviewed workflow environment")
	}
	env := os.Getenv
	if runtime.GOOS != "linux" || env("GITHUB_ACTIONS") != "true" || env("RUNNER_ENVIRONMENT") != "github-hosted" ||
		env("RUNNER_OS") != "Linux" || env("GITHUB_EVENT_NAME") != "workflow_dispatch" || env("GITHUB_RUN_ATTEMPT") != "1" {
		return errors.New("J10 requires a public GitHub-hosted Linux dispatch, attempt 1")
	}
	root, scratch := env("GITHUB_WORKSPACE"), env("RUNNER_TEMP")
	private, retained := filepath.Join(scratch, "j10-private"), filepath.Join(scratch, "j10-retained")
	for _, p := range []string{root, scratch, private, retained} {
		if err := checkedEvidenceDir(p); err != nil {
			return err
		}
	}
	event, err := os.ReadFile(env("GITHUB_EVENT_PATH"))
	var dispatch struct {
		Repository struct {
			Private    *bool
			Visibility string
		}
	}
	if err != nil || json.Unmarshal(event, &dispatch) != nil || dispatch.Repository.Private == nil || *dispatch.Repository.Private || dispatch.Repository.Visibility != "public" {
		return errors.New("J10 requires the public repository dispatch payload")
	}
	head := env("GITHUB_SHA")
	checked, err := execTool(ctx, "git", "-C", root, "rev-parse", "HEAD")
	if err != nil || strings.TrimSpace(string(checked)) != head || env("J10_REVIEWED_HEAD") != head {
		return errors.New("J10 exact reviewed checkout could not be witnessed")
	}
	if err := j10.CheckAdmission(root); err != nil {
		return err
	}
	if err := j10.CheckAdmission(filepath.Join(private, "main-prerequisite")); err != nil {
		return err
	}
	candidate, err := j10.CheckCandidate(root)
	if err != nil {
		return err
	}
	id := j10.RunIdentity{Mode: env("J10_MODE"), Campaign: env("J10_CAMPAIGN"), Run: env("GITHUB_RUN_ID"), Revision: head, Candidate: candidate, Main: env("J10_J9A_MAIN")}
	if !id.Valid() {
		return errors.New("missing reviewed J10 campaign identity")
	}
	if err := checkPromotionQualification(id, filepath.Join(private, "qualification.json"), env("J10_QUALIFICATION_RUN")); err != nil {
		return err
	}
	plan, err := readControllerPlan(root)
	if err != nil {
		return err
	}
	plan.Target.Environment = map[string]string{j10.RelaySwitch: "1"}
	clock, boot, err := restoreledger.HostClock()
	if err != nil {
		return err
	}
	startSeconds, err := strconv.ParseInt(env("J10_JOB_START"), 10, 64)
	if err != nil || startSeconds <= 0 || startSeconds > int64((1<<63-1)/int64(time.Second)) {
		return errors.New("runner budget has no anchor")
	}
	host := &promotionHost{fixtureHost: fixtureHost{root: root, private: private, cluster: "j10-" + id.Run + "-1", kubeconfig: filepath.Join(private, "kubeconfig"),
		meminfo: hostMeminfo, runID: id.Run, campaign: id.Campaign, plan: plan, run: execTool, promotion: true}, id: id, retained: retained, now: clock, boot: boot}
	manifest, err := os.ReadFile(filepath.Join(root, j10.CandidatePath))
	if err != nil || restoreledger.SHA256(manifest) != candidate {
		return errors.New("J10 candidate changed at admission")
	}
	if err = secureWrite(filepath.Join(retained, "candidate.json"), manifest, 0600); err != nil {
		return err
	}
	err = j10.RunCampaign(ctx, clock, startSeconds*int64(time.Second), id, retained, host)
	if err == nil {
		_, err = fmt.Fprintln(out, "J10 campaign observation and cleanup passed")
	}
	return err
}

func checkPromotionQualification(id j10.RunIdentity, path, run string) error {
	if id.Mode == j10.ModeQualification {
		return nil
	}
	return j10.CheckQualification(path, run, id)
}

func (h *promotionHost) Bootstrap(ctx context.Context) error {
	cap, err := h.hostCapacity(ctx, true)
	if err != nil {
		return err
	}
	h.swap = cap.SwapKiB
	if err = h.bootstrap(ctx, h.now, h.boot, h.id.Candidate, h.id.Revision); err != nil {
		return err
	}
	var witness bootstrapWitness
	raw, err := evidenceFile(h.private, "bootstrap.json")
	if err != nil {
		return bootstrapProblem(j10.BootstrapWitness, "read private bootstrap witness", err)
	}
	if err = evidenceJSON(raw, &witness); err != nil {
		return bootstrapProblem(j10.BootstrapWitness, "decode private bootstrap witness", err)
	}
	if witness.Boot != h.boot || witness.CandidateSHA != h.id.Candidate {
		return bootstrapProblem(j10.BootstrapWitness, "verify the bootstrap witness boot and candidate", nil)
	}
	if err = writeControllerJSON(filepath.Join(h.retained, "bootstrap.json"), witness); err != nil {
		return bootstrapProblem(j10.BootstrapWitness, "retain bootstrap witness", err)
	}
	return nil
}
func (h *promotionHost) Between(ctx context.Context) error {
	_, err := h.hostCapacity(ctx, false)
	return err
}
func (h *promotionHost) Teardown(ctx context.Context) error {
	w, err := h.observeTeardown(ctx, "")
	return errors.Join(err, writeControllerJSON(filepath.Join(h.retained, "cleanup.json"), w))
}

func (h *promotionHost) validCell(id string) bool { return h.fixtureHost.validCell(id) }

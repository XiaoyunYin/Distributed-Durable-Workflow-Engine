// j8-release provides the independent evidence checks and release-only helpers.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"durable-agent-execution-engine/internal/j8contract"
	"durable-agent-execution-engine/internal/j8release"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func write(value any) error { return json.NewEncoder(os.Stdout).Encode(value) }

func readKey(file string) (string, error) {
	b, err := os.ReadFile(file)
	return strings.TrimSpace(string(b)), err
}

func run(args []string) error {
	if len(args) == 0 {
		return errors.New("j8-release requires a command")
	}
	command := args[0]
	f := flag.NewFlagSet(command, flag.ContinueOnError)
	root := f.String("root", ".", "candidate or release root")
	input := f.String("in", "", "input file")
	out := f.String("out", "", "output file or directory")
	role := f.String("role", "", "release image role")
	name := f.String("name", "", "image name or grant record ID")
	revision := f.String("source", "", "source SHA")
	workflow := f.String("workflow", "", "workflow SHA")
	repository := f.String("repo", "", "repository")
	tag := f.String("tag", "", "release tag")
	runID := f.String("run", "", "workflow run ID")
	attempt := f.String("attempt", "", "workflow run attempt")
	stage := f.String("stage", "", "release gate stage")
	bearer := f.String("token-file", "", "credential file")
	base := f.String("base", "", "HTTP origin")
	id := f.String("id", "", "workflow ID or draft ID")
	second := f.String("other", "", "secondary file")
	digest := f.String("digest", "", "actual manifest digest")
	evaluationHash := f.String("evaluation-sha", "", "trusted evaluation receipt SHA-256")
	requireRelay := f.Bool("relay", false, "require reviewed repaired relay")
	if err := f.Parse(args[1:]); err != nil {
		return err
	}
	if f.NArg() != 0 {
		return errors.New("unexpected command arguments")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 170*time.Second)
	defer cancel()
	binding := j8release.Binding{Repository: *repository, CandidateSHA: *revision, WorkflowSHA: *workflow, Tag: *tag, Run: *runID, Attempt: *attempt}
	switch command {
	case "profile":
		files, err := j8release.Profile(*root, *requireRelay)
		if err != nil {
			return err
		}
		hashes := map[string]string{}
		for _, file := range files {
			relative, err := filepath.Rel(*root, file)
			if err != nil {
				return err
			}
			hash, err := j8release.FileSHA(file)
			if err != nil {
				return err
			}
			hashes[filepath.ToSlash(relative)] = hash
		}
		return write(hashes)
	case "migrate":
		ledger, err := j8release.Migrate(ctx, os.Getenv("DATABASE_URL"), *root)
		if err != nil {
			return err
		}
		return write(ledger)
	case "seed":
		return j8release.Seed(ctx, os.Getenv("DATABASE_URL"))
	case "fixtures":
		return j8release.FixtureFiles(*out)
	case "review":
		key, err := os.ReadFile(filepath.Join(*root, "worker.pem"))
		if err != nil {
			return err
		}
		pub, err := j8release.ParseReviewKey(key)
		if err != nil {
			return err
		}
		token, err := readKey(filepath.Join(*root, "reviewer.token"))
		if err != nil {
			return err
		}
		server := http.Server{Addr: ":8443", Handler: j8release.Review{Public: pub, Reviewer: token}, ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second}
		return server.ListenAndServeTLS(filepath.Join(*root, "tls.pem"), filepath.Join(*root, "tls-key.pem"))
	case "worker-probe":
		for _, item := range []struct {
			file   string
			status int
		}{{*bearer, 400}, {*second, 401}} {
			token, err := readKey(item.file)
			if err != nil {
				return err
			}
			response, err := j8contract.Call(ctx, *base, token, "POST", "/v1/worker-deliveries", map[string]any{})
			if err != nil || response.Status != item.status {
				return fmt.Errorf("%s worker probe status=%d expected=%d: %w", j8release.FixtureLabel, response.Status, item.status, err)
			}
		}
		return write(map[string]any{"identity": j8release.FixtureLabel, "authorized_fixture_worker": 400, "denied_tenant": 401})
	case "http":
		token, err := readKey(*bearer)
		if err != nil {
			return err
		}
		rev, err := j8release.QuickHTTP(ctx, *base, token, *id)
		if err != nil {
			return err
		}
		return write(map[string]any{"workflow_id": *id, "state": "SUCCEEDED", "revision": rev})
	case "witness":
		w, err := j8release.QuickWitness(ctx, os.Getenv("DATABASE_URL"), *id)
		if err != nil {
			return err
		}
		return write(w)
	case "contract":
		conf, err := j8release.ReadJSON[j8contract.Fixture](*input)
		if err != nil {
			return err
		}
		spec, err := j8contract.Load(filepath.Join(*root, "api"))
		if err != nil {
			return err
		}
		observations, err := j8contract.Run(ctx, conf, spec)
		if writeErr := write(observations); writeErr != nil {
			return writeErr
		}
		return err
	case "image":
		image, err := j8release.InspectOCI(*input, *role, *revision, j8release.Package(*repository, *role))
		if err != nil {
			return err
		}
		return write(image)
	case "scan-policy":
		grant, err := j8release.ReadJSON[j8release.Grant](*second)
		if err != nil {
			return errors.New("protected grant is unavailable")
		}
		if err := grant.CheckMutationIndex(*root); err != nil {
			return err
		}
		return evaluatePolicy(ctx, *root, *input, *second, *name, binding)
	case "scan-matches":
		report, err := j8release.ReadJSON[j8release.GrypeReport](*input)
		if err != nil {
			return err
		}
		matches, err := report.Occurrences(*role)
		if err != nil {
			return err
		}
		return write(matches)
	case "scan-members":
		members, err := j8release.ReadJSON[[]j8release.RawMatch](*input)
		if err != nil {
			return err
		}
		multiplicity, hash := j8release.MatchMembership(members)
		return write(j8release.ScanDecision{Members: members, Count: len(members), Multiplicity: multiplicity, MembershipSHA256: hash})
	case "scan-review-draft-check":
		return checkScanReviewDraft(*root, *input)
	case "unpack-review":
		data, err := j8release.DecodeReview(os.Getenv("J8_SCAN_REVIEW"), func(part int) string {
			return os.Getenv(fmt.Sprintf("J8_SCAN_REVIEW_%02d", part))
		})
		if err != nil {
			return err
		}
		return os.WriteFile(*out, data, 0600)
	case "seal-request":
		grant, _, review, _, err := protectedScanInputs(*input, *second, *name, binding)
		if err != nil {
			return err
		}
		if grant.ApprovedAt.Before(review.ReviewedAt) || grant.ApprovedAt.After(time.Now()) {
			return errors.New("owner grant predates the detached review or has a future approval time")
		}
		return write(grant.Seal)
	case "seal-origin":
		ref, err := j8release.ReadJSON[j8release.SealRef](*root)
		if err != nil {
			return err
		}
		run, err := os.ReadFile(*input)
		if err != nil {
			return err
		}
		artifact, err := os.ReadFile(*second)
		if err != nil {
			return err
		}
		return j8release.CheckActionsOrigin(ref, run, artifact, time.Now())
	case "sealed-predicate":
		receipt, err := j8release.ReadJSON[j8release.EvaluationReceipt](*input)
		if err != nil {
			return err
		}
		hash, err := j8release.FileSHA(*input)
		if err != nil || hash != *evaluationHash {
			return errors.New("evaluation hash mismatch while preparing provenance")
		}
		predicate := receipt.Predicate(hash)
		if err := predicate.Check(); err != nil {
			return err
		}
		return write(predicate)
	case "database":
		db, err := j8release.ReadJSON[j8release.DBIdentity](*input)
		if err != nil {
			return err
		}
		return db.Validate(time.Now())
	case "provenance":
		statement, err := j8release.ReadJSON[j8release.Statement](*input)
		if err != nil {
			return err
		}
		if *second == "" {
			return j8release.VerifySubject(statement, *name, *digest)
		}
		expected, err := j8release.ReadJSON[j8release.SealedBuildPredicate](*second)
		if err != nil {
			return err
		}
		return j8release.VerifySealedBuild(statement, *name, *digest, expected)
	case "replay-build":
		return j8release.BuildReplay(*root, *input, *out)
	case "replay-extract":
		return j8release.ExtractReplay(*input, *out)
	case "replay-verdict":
		positive, err := j8release.ReadJSON[j8release.ReplayVerdict](*input)
		if err != nil {
			return err
		}
		negative, err := j8release.ReadJSON[j8release.ReplayVerdict](*second)
		if err != nil {
			return err
		}
		return j8release.CheckReplayVerdicts(positive, negative)
	case "measure":
		return measure(*input, *out)
	case "grant":
		grant, err := j8release.ReadJSON[j8release.Grant](*input)
		if err != nil {
			return errors.New("protected grant is unavailable")
		}
		if err := grant.Check(binding, *name); err != nil {
			return err
		}
		if *stage == "admission" {
			return nil
		}
		if *stage == "assets" {
			assets, err := j8release.ReadJSON[[]j8release.Asset](filepath.Join(*root, "assets.json"))
			if err != nil {
				return err
			}
			return grant.CheckAssets(assets, filepath.Join(*root, "assets"))
		}
		hash, err := j8release.FileSHA(*input)
		if err != nil {
			return err
		}
		return checkGate(ctx, *stage, *root, *second, *evaluationHash, hash, grant, binding, time.Now)
	default:
		return fmt.Errorf("unknown command %q", command)
	}
}

type observedTag struct{ Object, Tag, Type, Target string }
type observedDraft struct {
	ID, Tag, Object, Target string
	Unpublished             bool
}

func measure(script, out string) error {
	start := time.Now()
	pullMS, startMS := int64(-1), int64(-1)
	verdict, stage := "invalid", "pull"
	defer func() {
		result, _ := json.Marshal(map[string]any{"verdict": verdict, "stage": stage, "pull_ms": pullMS, "start_to_check_ms": startMS,
			"total_ms": time.Since(start).Milliseconds(), "identity": j8release.FixtureLabel})
		if err := os.WriteFile(out, append(result, '\n'), 0644); err != nil {
			fmt.Fprintln(os.Stderr, err)
		}
	}()
	for i, phase := range []struct {
		name  string
		bound time.Duration
	}{{"pull", 300 * time.Second}, {"start", 180 * time.Second}} {
		stage = phase.name
		at := time.Now()
		ctx, cancel := context.WithTimeout(context.Background(), phase.bound)
		cmd := exec.CommandContext(ctx, "bash", script, phase.name)
		cmd.WaitDelay = 3 * time.Second
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		err := cmd.Run()
		expired := ctx.Err() != nil
		cancel()
		elapsed := time.Since(at)
		if i == 0 {
			pullMS = elapsed.Milliseconds()
		} else {
			startMS = elapsed.Milliseconds()
		}
		if expired || elapsed > phase.bound {
			verdict = "fail"
			return errors.New(phase.name + " exceeded " + strconv.Itoa(int(phase.bound.Seconds())) + " seconds")
		}
		if err != nil {
			return err
		}
	}
	if time.Since(start) > 480*time.Second {
		verdict = "fail"
		return errors.New("combined cold cutoff exceeded")
	}
	stage, verdict = "complete", "pass"
	return nil
}

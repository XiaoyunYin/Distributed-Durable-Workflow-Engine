package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	j10 "durable-agent-execution-engine/internal/j10promotion"
	"durable-agent-execution-engine/internal/restoreledger"
)

func TestHostedPromotionRetainsBootstrapFailure(t *testing.T) {
	for _, tc := range []struct {
		name, fail, message string
		stage               j10.BootstrapStage
	}{
		{"cpu", "cpu", "J7_CAPACITY: runner logical CPU floor", j10.BootstrapCapacity},
		{"memory", "memory", "J7_CAPACITY: runner available memory floor", j10.BootstrapCapacity},
		{"workspace disk", "workspace", "J7_CAPACITY: runner workspace filesystem floor (6291456 KiB required)", j10.BootstrapCapacity},
		{"Docker disk", "docker", "J7_CAPACITY: runner docker filesystem floor (6291456 KiB required)", j10.BootstrapCapacity},
		{"bin already exists", "bin", "create private bootstrap bin directory: already exists", j10.BootstrapTools},
		{"tool download", "curl", "download pinned kind with curl: exit status 22", j10.BootstrapTools},
		{"tool digest", "digest", "pinned tooling digest mismatch for kind", j10.BootstrapTools},
		{"image pull", "pull", "pull pinned kind node image: exit status 22", j10.BootstrapImages},
		{"cluster creation", "cluster", "create the sealed one-node kind cluster: exit status 22", j10.BootstrapCluster},
		{"fixture build", "build", "build fixture runtime binary: exit status 22", j10.BootstrapFixtureImage},
		{"witness publication", "witness", "retain bootstrap witness: already exists", j10.BootstrapWitness},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const secret = "unauthorized-test-env-value-or-token"
			t.Setenv("J10_BOOTSTRAP_TEST_TOKEN", secret)
			cause := bootstrapTestExit{errors.New(os.Getenv("J10_BOOTSTRAP_TEST_TOKEN"))}
			h, sample := newBootstrapTestHost(t, tc.fail, cause)
			err := j10.RunCampaign(t.Context(), h.now, int64(time.Minute), h.id, h.retained, h)
			var stderr bytes.Buffer
			if code := commandExitCode([]string{"hosted-promotion"}, &stderr, err); code != 1 {
				t.Fatalf("bootstrap failure exited %d", code)
			}
			wantLine := fmt.Sprintf("J10 bootstrap failed (%s): %s\n", tc.stage, tc.message)
			if stderr.String() != wantLine {
				t.Fatalf("unexpected stderr: %q", stderr.String())
			}
			if slices.Contains([]string{"curl", "pull", "cluster", "build"}, tc.fail) && !errors.Is(err, cause) {
				t.Fatal("command error was lost from the chain")
			}
			raw, err := os.ReadFile(filepath.Join(h.retained, "campaign.json"))
			if err != nil {
				t.Fatal(err)
			}
			var report j10.CampaignReport
			if err = json.Unmarshal(raw, &report); err != nil {
				t.Fatal(err)
			}
			failure := report.BootstrapFailure
			if failure == nil || failure.Stage != tc.stage || failure.Message != tc.message || bytes.Contains(raw, []byte(secret)) {
				t.Fatalf("incorrect retained failure: %s", raw)
			}
			if tc.stage == j10.BootstrapCapacity {
				got := failure.Capacity
				if got == nil || got.CPUs != sample.CPUs || got.InstalledKiB != sample.InstalledKiB ||
					got.AvailableKiB != sample.AvailableKiB || got.SwapKiB != sample.SwapKiB ||
					got.Filesystems["workspace"] != sample.Filesystems["workspace"] || got.Filesystems["docker"] != sample.Filesystems["docker"] {
					t.Fatalf("incorrect retained capacity: %#v, want %#v", got, sample)
				}
			}
			if !report.Cleanup || report.Status != "STOPPED" || report.Stage != "bootstrap" ||
				len(report.Cells) != 2 || report.Cells[0].Status != "UNPERFORMED" || report.Cells[1].Status != "UNPERFORMED" {
				t.Fatalf("bootstrap failure changed cleanup or cell execution: %s", raw)
			}
		})
	}
}

func TestHostedBootstrapStillPublishesWitness(t *testing.T) {
	for _, name := range []string{"J7", "J10"} {
		t.Run(name, func(t *testing.T) {
			h, _ := newBootstrapTestHost(t, "", nil)
			parent := h.retained
			if name == "J7" {
				h.promotion = false
				h.cluster = "j7-" + h.runID + "-1"
				parent = h.private
				if err := h.bootstrap(t.Context(), h.now, h.boot, h.id.Candidate, h.id.Revision); err != nil {
					t.Fatal(err)
				}
			} else if err := h.Bootstrap(t.Context()); err != nil {
				t.Fatal(err)
			}
			var w bootstrapWitness
			if _, err := readFaultJSON(filepath.Join(parent, "bootstrap.json"), &w); err != nil {
				t.Fatal(err)
			}
			if w.Schema != "j7.bootstrap.v1" || w.Boot != h.boot || w.CandidateSHA != h.id.Candidate ||
				w.ControlPlane != "node/"+h.cluster+"-control-plane" || len(w.Images) != 3 || w.EndNS <= w.StartNS {
				t.Fatalf("invalid successful bootstrap witness: %#v", w)
			}
		})
	}
}

func TestJ7BootstrapAcceptsWorkspaceAboveItsDiskFloor(t *testing.T) {
	h, _ := newBootstrapTestHost(t, "workspace", nil)
	h.promotion = false
	got, err := h.hostCapacity(t.Context(), true)
	if err != nil || got.Filesystems["workspace"] != 5<<20 {
		t.Fatalf("J7 rejected 5 GiB during bootstrap: %#v, %v", got, err)
	}
}

type bootstrapTestExit struct{ error }

func (bootstrapTestExit) ExitCode() int { return 22 }

func newBootstrapTestHost(t *testing.T, fail string, cause error) (*promotionHost, runnerCapacity) {
	t.Helper()
	root, private, retained := controllerTestRoot(t), t.TempDir(), t.TempDir()
	plan, err := readControllerPlan(root)
	if err != nil {
		t.Fatal(err)
	}
	const addon = "image: docker.io/calico/node:v3.29.3\nimage: docker.io/calico/cni:v3.29.3\nimage: docker.io/calico/kube-controllers:v3.29.3\n"
	for _, name := range []string{"kind", "kubectl"} {
		d := plan.Lock.Tools[name]
		d.Digest = restoreledger.SHA256([]byte(name))
		plan.Lock.Tools[name] = d
	}
	d := plan.Lock.Addons["calico"]
	d.Digest = restoreledger.SHA256([]byte(addon))
	plan.Lock.Addons["calico"] = d
	id := j10.RunIdentity{Mode: "qualification", Campaign: "bootstrap-test", Run: "123",
		Revision: strings.Repeat("b", 40), Main: strings.Repeat("c", 40), Candidate: strings.Repeat("d", 64)}
	meminfo := filepath.Join(private, "meminfo")
	sample := runnerCapacity{CPUs: 4, InstalledKiB: 16 << 20, AvailableKiB: 3 << 20, SwapKiB: 1,
		Filesystems: map[string]int64{"workspace": 16 << 20, "docker": 16 << 20}}
	switch fail {
	case "cpu":
		sample.CPUs = 3
	case "memory":
		sample.AvailableKiB = 1 << 20
	case "workspace", "docker":
		sample.Filesystems[fail] = 5 << 20
	case "bin":
		if err := os.Mkdir(filepath.Join(private, "bin"), 0o700); err != nil {
			t.Fatal(err)
		}
	case "witness":
		if err := os.WriteFile(filepath.Join(retained, "bootstrap.json"), []byte("existing receipt"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	memory := fmt.Sprintf("MemTotal: %d kB\nMemAvailable: %d kB\nSwapTotal: %d kB\nSwapFree: 0 kB\n",
		sample.InstalledKiB, sample.AvailableKiB, sample.SwapKiB)
	for path, data := range map[string]string{meminfo: memory, filepath.Join(private, "j7-media"): "controller"} {
		if err := os.WriteFile(path, []byte(data), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	now := int64(time.Minute)
	h := &promotionHost{fixtureHost: fixtureHost{root: root, private: private, cluster: "j10-123-1",
		kubeconfig: filepath.Join(private, "kubeconfig"), meminfo: meminfo, runID: id.Run, campaign: id.Campaign,
		plan: plan, promotion: true}, retained: retained, boot: "test-boot", id: id,
		now: func() (int64, error) { now++; return now, nil }}
	h.run = func(_ context.Context, program string, args ...string) ([]byte, error) {
		switch {
		case program == "nproc":
			return []byte(fmt.Sprintln(sample.CPUs)), nil
		case program == "df":
			role := "workspace"
			if args[len(args)-1] == "/var/lib/docker" {
				role = "docker"
			}
			return []byte(fmt.Sprintf("Filesystem 1024-blocks Used Available Capacity Mounted on\nfixture 0 0 %d 0%% /\n", sample.Filesystems[role])), nil
		case program == "curl":
			if fail == "curl" {
				return nil, cause
			}
			path := args[slices.Index(args, "--output")+1]
			data := filepath.Base(path)
			if data == "calico.yaml" {
				data = addon
			}
			if fail == "digest" {
				data = "wrong download"
			}
			return nil, os.WriteFile(path, []byte(data), 0o600)
		case program == "docker":
			switch strings.Join(args[1:3], " ") {
			case "image pull":
				if fail == "pull" {
					return nil, cause
				}
			case "image inspect":
				return []byte("sha256:" + strings.Repeat("a", 64)), nil
			case "container ls", "volume ls", "image ls", "build --network=none":
				// An empty owned inventory also lets the real teardown verify absence.
			default:
				t.Fatalf("unexpected Docker command: %v", args)
			}
			return nil, nil
		case program == "env" && slices.Contains(args, filepath.Join(private, "bin", "kind")):
			if fail == "cluster" && slices.Contains(args, "create") {
				return nil, cause
			}
			return nil, nil
		case program == "env" && args[0] == "CGO_ENABLED=0":
			if fail == "build" {
				return nil, cause
			}
			return nil, os.WriteFile(args[slices.Index(args, "-o")+1], []byte("fixture"), 0o700)
		case program == "env" && args[0] == repairedRelaySwitch+"=j7-admission-probe":
			return nil, &exec.ExitError{Stderr: []byte(repairedRelaySwitch + " must be 0 or 1")}
		case program == filepath.Join(private, "bin", "kubectl"):
			if slices.Contains(args, "get") {
				return []byte("node/" + h.cluster + "-control-plane\n"), nil
			}
			return nil, nil
		default:
			t.Fatalf("unexpected tool command: %s %v", program, args)
			return nil, nil
		}
	}
	return h, sample
}

package j10promotion

import (
	"bytes"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"durable-agent-execution-engine/internal/invariants"
)

func TestAdmissionRequiresReviewedInputs(t *testing.T) {
	root := t.TempDir()
	if err := CheckAdmission(root); err == nil || !strings.Contains(err.Error(), "J9A_ADMISSION") {
		t.Fatal(err)
	}
	makeDir := func(parts ...string) string {
		dir := filepath.Join(append([]string{root}, parts...)...)
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
		return dir
	}
	write := func(dir, name, value string) {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(value), 0600); err != nil {
			t.Fatal(err)
		}
	}
	dep, cmd := makeDir("deploy"), makeDir("cmd", "runtime")
	registry := `{"schema_version":1,"switches":{"RUNTIME_RELAY_FULL_BATCH_LOOP":{"task":"J9a","unset_default":"0","values":{"0":"one","1":"full batch"},"permitted_enabled_profiles":["J10"],"required_unset_profiles":["K6_Phase_G"]}}}`
	write(dep, "runtime-switches.json", registry)
	if err := CheckAdmission(root); err == nil || !strings.Contains(err.Error(), "reader") {
		t.Fatal(err)
	}
	write(cmd, "relay_mode.go", `package main; const relay = "RUNTIME_RELAY_FULL_BATCH_LOOP"`)
	if err := CheckAdmission(root); err != nil {
		t.Fatal(err)
	}
	write(dep, "runtime-switches.json", strings.Replace(registry, `"K6_Phase_G"`, `"J10"`, 1))
	if err := CheckAdmission(root); err == nil {
		t.Fatal("required unset J10 was admitted")
	}
}

func TestTopologyStagesAndForecast(t *testing.T) {
	src := fixtureTopology()
	for _, c := range Cells(false) {
		plan, err := PlanTopology(src, c, "/run/j10/private")
		if err != nil {
			t.Fatal(err)
		}
		if plan.Relay[RelaySwitch] != "1" || plan.Primary != c.PrimaryPolicy() || plan.Promoted != PromotedPolicy() ||
			plan.Stages[0] != "admit-j9a" || plan.Stages[len(plan.Stages)-1] != "owned-teardown" {
			t.Fatal(plan)
		}
		commands := map[string][]string{}
		for _, cmd := range plan.Commands {
			if len(cmd.Argv) < 4 || cmd.Argv[0] != "docker" || cmd.Argv[1] != "--host=unix:///var/run/docker.sock" {
				t.Fatal(cmd)
			}
			commands[cmd.Stage] = cmd.Argv
		}
		if !reflect.DeepEqual(commands["kill-primary"][2:], []string{"container", "kill", "--signal=KILL", src.Primary.ID}) ||
			!strings.Contains(strings.Join(commands["seed-standby"], " "), "--wal-method=stream") ||
			!strings.Contains(strings.Join(commands["create-primary"], " "), "max_wal_senders=2") ||
			!strings.Contains(strings.Join(commands["create-standby"], " "), "--restart=no") ||
			!strings.Contains(strings.Join(commands["promote-standby"], " "), src.Standby.ID) {
			t.Fatal(commands)
		}
	}
	f := newFixture(t, Cells(false)[0], false, false, false)
	if endpoint, err := EndpointSwitch(src, f.e.phases); err != nil || endpoint != src.Standby.Endpoint {
		t.Fatal(endpoint, err)
	}
	f.e.phases.WriterCommit.Commit = "off"
	if endpoint, err := EndpointSwitch(src, f.e.phases); err == nil || endpoint != "" {
		t.Fatal(endpoint, err)
	}
	if _, err := PlanTopology(src, Cells(false)[0], "/run/../root"); err == nil {
		t.Fatal("unclean mount allowed")
	}
	for qualification, want := range map[bool]int{true: 115, false: 315} {
		got, err := Forecast(Cells(qualification), false, 0, 0, Minutes{})
		if err != nil || got != want {
			t.Fatal(got, err)
		}
	}
	if n, err := Forecast(Cells(false), true, 60, 1, Minutes{Cell: 30}); err == nil || n+60 <= JobCapMinutes {
		t.Fatal(n, err)
	}
}

func TestProbeStageOrder(t *testing.T) {
	for _, c := range append(Cells(false), Cells(true)...) {
		order := StageOrder(c)
		at := slices.Index(order, "challenge-old-owner") + 1
		if at == 0 || at >= len(order) {
			t.Fatalf("%s has no stage after the owner challenge: %v", c.ID, order)
		}
		next := StageCompleteProbe
		if c.lost() {
			next = "challenge-old-worker"
		}
		if order[at] != next || slices.Contains(order, StageCompleteProbe) == c.lost() ||
			slices.Contains(order, "check-effect-admission") != c.NeedsEffect() {
			t.Fatalf("%s has incorrect probe/effect stage order: %v", c.ID, order)
		}
	}
}

func TestPublicTraceFingerprintsMatchAndRetainPrivateSource(t *testing.T) {
	trace := fixtureTrace()
	trace.Attempts = []invariants.AttemptRecord{{ClaimToken: "private-worker-token"}}
	appendRaw(&trace, "engine.activity_attempts", map[string]any{"claim_token": "private-worker-token"})
	public, err := PublishTrace(trace)
	if err != nil {
		t.Fatal(err)
	}
	raw := mustJSON(public)
	fingerprint := tokenPrefix + hash("private-worker-token")
	if bytes.Contains(raw, []byte("private-worker-token")) || bytes.Count(raw, []byte(fingerprint)) != 2 || trace.Attempts[0].ClaimToken == fingerprint ||
		invariants.SnapshotIntegrity(public) != nil {
		t.Fatal(string(raw))
	}
	repeated, err := PublishTrace(public)
	if err != nil || !reflect.DeepEqual(public, repeated) {
		t.Fatal(err)
	}
}

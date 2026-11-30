package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestSampleCgroupRechecksSourceWriter(t *testing.T) {
	for _, tc := range []struct {
		name, pod, role                string
		freezing, retiringAPI, allowed bool
		recheck                        string
		presentScope                   bool
	}{
		{name: "terminated_writer", pod: "source-worker-1", role: "worker-1", freezing: true, recheck: "terminated", allowed: true},
		{name: "before_freeze", pod: "source-worker-1", role: "worker-1", recheck: "terminated"},
		{name: "non_writer", pod: "source-api", role: "api", freezing: true, recheck: "terminated"},
		{name: "retired_api", pod: "source-api", role: "api", freezing: true, retiringAPI: true, recheck: "terminated", allowed: true},
		{name: "target_writer", pod: "target-worker-1", role: "worker-1", freezing: true, recheck: "terminated"},
		{name: "still_running", pod: "source-worker-1", role: "worker-1", freezing: true, recheck: "running"},
		{name: "oom", pod: "source-worker-1", role: "worker-1", freezing: true, recheck: "oom"},
		{name: "absent_writer", pod: "source-worker-1", role: "worker-1", freezing: true, recheck: "absent", allowed: true},
		{name: "counter_disappears", pod: "source-worker-1", role: "worker-1", freezing: true, recheck: "terminated", allowed: true, presentScope: true},
		{name: "intact_scope", pod: "source-worker-1", role: "worker-1", presentScope: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id := strings.Repeat("a", 64)
			root := t.TempDir()
			if tc.presentScope {
				writeSampleScope(t, root, "cri-containerd-"+id+".scope", tc.recheck == "")
			}
			d := liveDrill{id: "q1", h: fixtureHost{plan: controllerPlan{Work: controllerWorkload{Roles: j7RoleLimits}}}}
			d.freezing.Store(tc.freezing)
			d.sourceAPIRetiring.Store(tc.retiringAPI)
			listCalls, rechecks := 0, 0
			d.h.run = func(_ context.Context, _ string, args ...string) ([]byte, error) {
				switch {
				case slices.Equal(args[4:], []string{"get", "pods", "-A", "--field-selector=metadata.namespace=j7-q1", "-o", "json"}):
					listCalls++
					parent := map[string]any{"items": []json.RawMessage{samplePodJSON(tc.pod, tc.role, id, "running")}}
					return json.Marshal(parent)
				case slices.Equal(args[4:], []string{"-n", "j7-q1", "get", "pod", tc.pod, "--ignore-not-found=true", "-o", "json"}):
					rechecks++
					if tc.recheck == "absent" {
						return nil, nil
					}
					return samplePodJSON(tc.pod, tc.role, id, tc.recheck), nil
				default:
					t.Fatalf("unexpected Kubernetes invocation: %v", args)
					return nil, nil
				}
			}
			var sample resourceSample
			active := map[string]sampledResource{}
			if err := d.samplePods(t.Context(), active, &sample); err != nil {
				t.Fatal(err)
			}
			err := d.sampleCgroups(t.Context(), root, active, &sample)
			if tc.recheck == "" {
				if err != nil || listCalls != 1 || rechecks != 0 || len(sample.EndedDuringSample) != 0 || sample.CPUUsageNS != 2000 {
					t.Fatalf("intact scope was not sampled: %+v (%v)", sample, err)
				}
				return
			}
			assertEndedSample(t, sample, err, tc.role, tc.allowed)
			if listCalls != 1 || rechecks != 1 {
				t.Fatalf("inventory calls=%d, rechecks=%d", listCalls, rechecks)
			}
			if tc.allowed && len(active) != 0 {
				t.Fatalf("ended ID is still eligible for session sampling: %v", active)
			}
		})
	}
}

func samplePodJSON(name, role, id, status string) json.RawMessage {
	cpu, memory := "500m", "512Mi"
	if role == "api" {
		cpu, memory = "250m", "128Mi"
	}
	state := `{"running":{}}`
	switch status {
	case "terminated":
		state = `{"terminated":{"exitCode":143,"reason":"Error"}}`
	case "oom":
		state = `{"terminated":{"exitCode":137,"reason":"OOMKilled"}}`
	}
	return json.RawMessage(fmt.Sprintf(`{"metadata":{"name":%q,"uid":"fixture-uid","labels":{"j7-role":%q}},
		"spec":{"containers":[{"resources":{"limits":{"cpu":%q,"memory":%q}}}]},
		"status":{"containerStatuses":[{"containerID":"containerd://%s","state":%s}]}}`, name, role, cpu, memory, id, state))
}

func assertEndedSample(t *testing.T, sample resourceSample, err error, role string, allowed bool) {
	t.Helper()
	if allowed {
		if err != nil || !slices.Equal(sample.EndedDuringSample, []string{role}) || sample.UnexpectedKills != 0 ||
			sample.CPUUsageNS != 0 || sample.CPUThrottledNS != 0 || sample.WorkingSetBytes != 0 {
			t.Fatalf("allowed exit was not accounted for: %+v, %v", sample, err)
		}
	} else if !errors.Is(err, errMissingCgroup) || len(sample.EndedDuringSample) != 0 {
		t.Fatalf("unproved cgroup loss was accepted: %+v, %v", sample, err)
	}
}

func writeSampleScope(t *testing.T, root, name string, complete bool) {
	t.Helper()
	dir := filepath.Join(root, name)
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	for name, value := range map[string]string{
		"cpu.stat":       "usage_usec 2\nthrottled_usec 1\n",
		"memory.current": "50\n",
		"memory.events":  "oom_kill 0\n",
		"io.stat":        "0:1 rbytes=10 wbytes=11\n",
		"memory.stat":    "inactive_file 5\n",
	} {
		if !complete && name == "memory.stat" {
			continue
		}
		if err := os.WriteFile(filepath.Join(dir, name), []byte(value), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func TestSampleCgroupRechecksDockerRetirement(t *testing.T) {
	for _, tc := range []struct {
		name, role                              string
		requested, retiredTarget, gone, allowed bool
		recheckCode                             int
	}{
		{name: "database_before_kill_request", role: sourceRole, recheckCode: 137},
		{name: "database_after_kill_request", role: sourceRole, recheckCode: 137, requested: true, allowed: true},
		{name: "database_removed_after_kill_request", role: sourceRole, requested: true, gone: true, allowed: true},
		{name: "database_wrong_exit", role: sourceRole, requested: true, recheckCode: 1},
		{name: "kafka_before_kill_request", role: sourceKafkaRole, recheckCode: 143},
		{name: "kafka_after_kill_request", role: sourceKafkaRole, recheckCode: 143, requested: true, allowed: true},
		{name: "sink_disappears", role: "sink-db", requested: true, gone: true},
		{name: "isolated_target_retired", role: targetRole, retiredTarget: true, gone: true, allowed: true},
		{name: "networked_target_not_retired", role: targetRole, gone: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id := strings.Repeat("b", 64)
			d := liveDrill{id: "q1", h: fixtureHost{runID: "7", campaign: "campaign",
				plan: controllerPlan{Work: controllerWorkload{Roles: j7RoleLimits}}}}
			// Entering the outage phase does not authorize a kill.
			d.depPhase.Store(2)
			if tc.role == targetRole {
				retiredID := strings.Repeat("c", 64)
				if tc.retiredTarget {
					retiredID = id
				}
				d.retiringIsolatedTarget.Store(&retiredID)
			}
			limit := "engine-db"
			if tc.role == sourceKafkaRole {
				limit = "kafka"
			} else if tc.role == "sink-db" {
				limit = tc.role
			}
			q := j7RoleLimits[limit]
			c := sampledContainer{ID: id, State: containerState{Status: "running", Running: true, Pid: 100}}
			c.Config.Labels = d.h.dependencyLabels("q1", tc.role)
			c.HostConfig.Memory, c.HostConfig.NanoCpus = q.Bytes, int64(q.MilliCPU)*1_000_000
			lists, inspections, scoped := 0, 0, 0
			d.h.run = func(_ context.Context, binary string, args ...string) ([]byte, error) {
				if binary != "docker" || args[0] != "--host=unix:///var/run/docker.sock" || args[1] != "container" {
					t.Fatalf("unexpected Docker invocation: %v", args)
				}
				switch args[2] {
				case "ls":
					if lists == 0 && inspections == 0 {
						lists++
						return []byte(id), nil
					}
					scoped++
					if !slices.Equal(args[3:], []string{"--all", "--no-trunc", "--filter", "id=" + id, "--format", "{{.ID}}"}) {
						t.Fatalf("absence was not checked by exact container ID: %v", args)
					}
					return nil, nil
				case "inspect":
					if !slices.Equal(args[3:], []string{id}) {
						t.Fatalf("inspected unrelated containers: %v", args)
					}
					inspections++
					if inspections == 2 {
						if tc.gone {
							return nil, errors.New("no such container")
						}
						c.State = containerState{Status: "exited", ExitCode: tc.recheckCode}
					}
					return json.Marshal([]sampledContainer{c})
				default:
					t.Fatalf("unexpected Docker invocation: %v", args)
					return nil, nil
				}
			}
			var sample resourceSample
			active := map[string]sampledResource{}
			if err := d.sampleContainers(t.Context(), active, &sample); err != nil {
				t.Fatal(err)
			}
			if tc.requested {
				d.sourceKillRequestedNS.Store(100)
			}
			err := d.sampleCgroups(t.Context(), t.TempDir(), active, &sample)
			assertEndedSample(t, sample, err, tc.role, tc.allowed)
			if lists != 1 || inspections != 2 || (scoped == 1) != tc.gone {
				t.Fatalf("unexpected listing and recheck counts %d/%d/%d", lists, inspections, scoped)
			}
		})
	}
}

func TestSampleCgroupBindsSinkReplacementToRetiringUID(t *testing.T) {
	oldID, newID := strings.Repeat("a", 64), strings.Repeat("b", 64)
	ref := sampledResource{role: "sink", podName: "j7-sink", podUID: "old-uid"}
	d := liveDrill{id: "q1"}
	d.h.run = func(_ context.Context, _ string, _ ...string) ([]byte, error) {
		return samplePodJSON("j7-sink", "sink", newID, "running"), nil
	}
	for _, uid := range []string{"other-uid", ref.podUID} {
		t.Run(uid, func(t *testing.T) {
			d.retiringSinkPod.Store(&uid)
			active := map[string]sampledResource{oldID: ref}
			var sample resourceSample
			err := d.sampleCgroups(t.Context(), t.TempDir(), active, &sample)
			assertEndedSample(t, sample, err, ref.role, uid == ref.podUID)
		})
	}
}

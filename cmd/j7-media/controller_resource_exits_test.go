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
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	j10 "durable-agent-execution-engine/internal/j10promotion"
)

func TestSampleCgroupRechecksSourceWriter(t *testing.T) {
	for _, tc := range []struct {
		name, pod, role                              string
		freezing, retiringAPI, retiringSink, allowed bool
		recheck                                      string
		outcome                                      cgroupExitOutcome
		wantRechecks                                 int
		presentScope                                 bool
	}{
		{name: "terminated_writer", pod: "source-worker-1", role: "worker-1", freezing: true, recheck: "terminated", allowed: true, wantRechecks: 1},
		{name: "unarmed_status_catches_up", pod: "source-worker-1", role: "worker-1", recheck: "then_terminated", outcome: cgroupUnarmed, wantRechecks: 2},
		{name: "unarmed_scope_recovers", pod: "source-worker-1", role: "worker-1", recheck: "recovers", wantRechecks: 2},
		{name: "unarmed_remains_running", pod: "source-worker-1", role: "worker-1", recheck: "running", outcome: cgroupStatusLagExhausted, wantRechecks: 15},
		{name: "non_writer", pod: "source-api", role: "api", freezing: true, recheck: "terminated", outcome: cgroupUnarmed, wantRechecks: 1},
		{name: "retired_api", pod: "source-api", role: "api", retiringAPI: true, recheck: "then_terminated", allowed: true, wantRechecks: 2},
		{name: "retired_writer", pod: "source-worker-1", role: "worker-1", freezing: true, recheck: "then_terminated", allowed: true, wantRechecks: 2},
		{name: "target_writer", pod: "target-worker-1", role: "worker-1", freezing: true, recheck: "terminated", outcome: cgroupUnarmed, wantRechecks: 1},
		{name: "still_running_at_bound", pod: "source-worker-1", role: "worker-1", freezing: true, recheck: "running", outcome: cgroupStatusLagExhausted, wantRechecks: 15},
		{name: "oom", pod: "source-worker-1", role: "worker-1", recheck: "then_oom", outcome: cgroupOOM, wantRechecks: 2},
		{name: "restarted", pod: "source-api", role: "api", retiringAPI: true, recheck: "restarted", outcome: cgroupRestarted, wantRechecks: 1},
		{name: "different_uid", pod: "source-api", role: "api", retiringAPI: true, recheck: "different_uid", outcome: cgroupDifferentObject, wantRechecks: 1},
		{name: "different_id", pod: "source-worker-1", role: "worker-1", recheck: "different_id", outcome: cgroupDifferentObject, wantRechecks: 1},
		{name: "different_label", pod: "source-worker-1", role: "worker-1", recheck: "different_label", outcome: cgroupDifferentObject, wantRechecks: 1},
		{name: "sink_clean_exit", pod: "j7-sink", role: "sink", retiringSink: true, recheck: "clean_exit", allowed: true, wantRechecks: 1},
		{name: "unarmed_sink_clean_exit", pod: "j7-sink", role: "sink", recheck: "clean_exit", outcome: cgroupUnarmed, wantRechecks: 1},
		{name: "sink_failed_exit", pod: "j7-sink", role: "sink", retiringSink: true, recheck: "terminated", outcome: cgroupUnexpectedExit, wantRechecks: 1},
		{name: "no_termination_state", pod: "source-api", role: "api", retiringAPI: true, recheck: "waiting", outcome: cgroupUnexpectedExit, wantRechecks: 1},
		{name: "absent_writer", pod: "source-worker-1", role: "worker-1", freezing: true, recheck: "absent", allowed: true, wantRechecks: 1},
		{name: "unarmed_absent_writer", pod: "source-worker-1", role: "worker-1", recheck: "absent", outcome: cgroupUnarmed, wantRechecks: 1},
		{name: "writer_disappears", pod: "source-worker-1", role: "worker-1", freezing: true, recheck: "then_absent", allowed: true, wantRechecks: 2},
		{name: "counter_disappears", pod: "source-worker-1", role: "worker-1", freezing: true, recheck: "terminated", allowed: true, presentScope: true, wantRechecks: 1},
		{name: "intact_scope", pod: "source-worker-1", role: "worker-1", presentScope: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				id := strings.Repeat("a", 64)
				root := t.TempDir()
				if tc.presentScope {
					writeSampleScope(t, root, "cri-containerd-"+id+".scope", tc.recheck == "")
				}
				d := liveDrill{id: "q1", h: fixtureHost{plan: controllerPlan{Work: controllerWorkload{Roles: j7RoleLimits}}}}
				d.freezing.Store(tc.freezing)
				d.sourceAPIRetiring.Store(tc.retiringAPI)
				if tc.retiringSink {
					uid := "fixture-uid"
					d.retiringSinkPod.Store(&uid)
				}
				listCalls, rechecks := 0, 0
				d.h.run = func(_ context.Context, _ string, args ...string) ([]byte, error) {
					switch {
					case slices.Equal(args[4:], []string{"get", "pods", "-A", "--field-selector=metadata.namespace=j7-q1", "-o", "json"}):
						listCalls++
						parent := map[string]any{"items": []json.RawMessage{samplePodJSON(tc.pod, tc.role, id, "running")}}
						return json.Marshal(parent)
					case slices.Equal(args[4:], []string{"-n", "j7-q1", "get", "pod", tc.pod, "--ignore-not-found=true", "-o", "json"}):
						rechecks++
						status := tc.recheck
						if after, ok := strings.CutPrefix(status, "then_"); ok {
							status = "running"
							if rechecks > 1 {
								status = after
							}
						}
						if status == "absent" {
							return nil, nil
						}
						if status == "recovers" && rechecks == 2 {
							writeSampleScope(t, root, "cri-containerd-"+id+".scope", true)
						}
						return samplePodJSON(tc.pod, tc.role, id, status), nil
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
				begin := time.Now()
				err := d.sampleCgroups(t.Context(), root, active, &sample)
				if tc.recheck == "" || tc.recheck == "recovers" {
					if err != nil || listCalls != 1 || rechecks != tc.wantRechecks || len(sample.EndedDuringSample) != 0 ||
						len(active) != 1 || sample.CPUUsageNS != 2000 || sample.WorkingSetBytes != 45 ||
						sample.IOReadBytes != 10 || sample.IOWrittenBytes != 11 {
						t.Fatalf("intact scope was not sampled: %+v (%v)", sample, err)
					}
					return
				}
				assertEndedSample(t, sample, err, tc.role, tc.allowed)
				if !tc.allowed {
					assertCgroupOutcome(t, err, id, "role: "+tc.role+" pod: "+tc.pod, tc.outcome)
				}
				if tc.outcome == cgroupStatusLagExhausted && time.Since(begin) != podStatusLagLimit {
					t.Fatalf("status lag took %v, want %v", time.Since(begin), podStatusLagLimit)
				}
				if listCalls != 1 || rechecks != tc.wantRechecks {
					t.Fatalf("inventory calls=%d, rechecks=%d", listCalls, rechecks)
				}
				if tc.allowed && len(active) != 0 {
					t.Fatalf("ended ID is still eligible for session sampling: %v", active)
				}
			})
		})
	}
}

func TestSampleCgroupRechecksSourceEffectRetirement(t *testing.T) {
	for _, tc := range []struct {
		name, previousUID string
		ended             bool
	}{
		{name: "armed", ended: true},
		{name: "unarmed"},
		{name: "recreated", previousUID: "old-uid"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id := strings.Repeat("a", 64)
			root := t.TempDir()
			writeSampleScope(t, root, "cri-containerd-"+id+".scope", true)
			d := promotionCell{apps: liveApps{ns: "j7-q1"}}
			deleted := false
			h := fixtureHost{plan: controllerPlan{Work: controllerWorkload{Roles: j7RoleLimits}}}
			h.run = func(_ context.Context, _ string, args ...string) ([]byte, error) {
				switch {
				case slices.Equal(args[4:], []string{"get", "pods", "-A", "--field-selector=metadata.namespace=j7-q1", "-o", "json"}):
					pod := samplePodJSON("source-effect", "scheduler", id, "running")
					return json.Marshal(map[string][]json.RawMessage{"items": {pod}})
				case slices.Equal(args[4:], []string{"-n", "j7-q1", "get", "pod", "source-effect", "-o", "jsonpath={.metadata.uid}"}):
					return []byte("fixture-uid"), nil
				case slices.Equal(args[4:], []string{"-n", "j7-q1", "delete", "pod/source-effect", "--wait=true", "--timeout=20s"}):
					if uid := d.resourceProbe.retiringEffectPod.Load(); uid == nil || *uid != "fixture-uid" {
						t.Fatal("source-effect delete ran without the API UID armed")
					}
					deleted = true
					return nil, nil
				case slices.Equal(args[4:], []string{"-n", "j7-q1", "get", "pod", "source-effect", "--ignore-not-found=true", "-o", "json"}):
					return nil, nil
				default:
					t.Fatalf("unexpected Kubernetes invocation: %v", args)
					return nil, nil
				}
			}
			d.h = &promotionHost{fixtureHost: h}
			d.resourceProbe.h, d.resourceProbe.id = h, "q1"
			if tc.previousUID != "" {
				d.resourceProbe.retiringEffectPod.Store(&tc.previousUID)
			}
			var sample resourceSample
			active := map[string]sampledResource{}
			if err := d.resourceProbe.samplePods(t.Context(), active, &sample); err != nil {
				t.Fatal(err)
			}
			if tc.ended {
				if err := d.retireSourceEffect(t.Context()); err != nil {
					t.Fatal(err)
				}
				if !deleted {
					t.Fatal("source-effect delete did not run")
				}
			}
			err := d.resourceProbe.sampleCgroupsWithReader(t.Context(), root, active, &sample, func(path string) ([]byte, error) {
				if filepath.Base(path) != "cpu.stat" {
					t.Fatalf("unexpected cgroup read: %s", path)
				}
				return nil, &os.PathError{Op: "read", Path: path, Err: syscall.ENOENT}
			})
			assertEndedSample(t, sample, err, "scheduler", tc.ended)
			if tc.ended && len(active) != 0 {
				t.Fatalf("retired pod is still active: %v", active)
			}
			if !tc.ended {
				assertCgroupOutcome(t, err, id, "role: scheduler pod: source-effect", cgroupUnarmed)
				if !errors.Is(err, syscall.ENOENT) {
					t.Fatalf("missing cpu.stat cause was lost: %v", err)
				}
			}
		})
	}
}

func TestSamplePodsCountsUnexpectedEffectExit(t *testing.T) {
	for _, tc := range []struct {
		name, pod, role, retiringUID string
		kills                        int
	}{
		{name: "armed", pod: "source-effect", role: "scheduler", retiringUID: "fixture-uid"},
		{name: "unarmed", pod: "source-effect", role: "scheduler", kills: 1},
		{name: "recreated", pod: "source-effect", role: "scheduler", retiringUID: "old-uid", kills: 1},
		{name: "wrong_role", pod: "source-effect", role: "api", retiringUID: "fixture-uid", kills: 1},
		{name: "target", pod: "target-effect", role: "scheduler", retiringUID: "fixture-uid", kills: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := liveDrill{id: "q1", h: fixtureHost{plan: controllerPlan{Work: controllerWorkload{Roles: j7RoleLimits}}}}
			if tc.retiringUID != "" {
				d.retiringEffectPod.Store(&tc.retiringUID)
			}
			d.h.run = func(_ context.Context, _ string, args ...string) ([]byte, error) {
				if !slices.Equal(args[4:], []string{"get", "pods", "-A", "--field-selector=metadata.namespace=j7-q1", "-o", "json"}) {
					t.Fatalf("unexpected Kubernetes invocation: %v", args)
				}
				pod := samplePodJSON(tc.pod, tc.role, strings.Repeat("a", 64), "terminated")
				return json.Marshal(map[string][]json.RawMessage{"items": {pod}})
			}
			var sample resourceSample
			if err := d.samplePods(t.Context(), map[string]sampledResource{}, &sample); err != nil {
				t.Fatal(err)
			}
			if sample.UnexpectedKills != tc.kills {
				t.Fatalf("SIGTERM exit counted as %d unexpected kills, want %d", sample.UnexpectedKills, tc.kills)
			}
		})
	}
}

func samplePodJSON(name, role, id, status string) json.RawMessage {
	cpu, memory := "500m", "512Mi"
	if role == "api" {
		cpu, memory = "250m", "128Mi"
	}
	if role == "scheduler" {
		memory = "256Mi"
	}
	state := `{"running":{}}`
	uid, app, restarts := "fixture-uid", name, 0
	switch status {
	case "terminated":
		state = `{"terminated":{"exitCode":143,"reason":"Error"}}`
	case "clean_exit":
		state = `{"terminated":{"exitCode":0,"reason":"Completed"}}`
	case "oom":
		state = `{"terminated":{"exitCode":137,"reason":"OOMKilled"}}`
	case "restarted":
		restarts = 1
	case "different_uid":
		uid = "replacement-uid"
	case "different_id":
		id = strings.Repeat("f", 64)
	case "different_label":
		app = "other-pod"
	case "waiting":
		state = `{"waiting":{}}`
	}
	return json.RawMessage(fmt.Sprintf(`{"metadata":{"name":%q,"uid":%q,"labels":{"j7-role":%q,"app":%q}},
		"spec":{"containers":[{"resources":{"limits":{"cpu":%q,"memory":%q}}}]},
		"status":{"containerStatuses":[{"containerID":"containerd://%s","restartCount":%d,"state":%s}]}}`, name, uid, role, app, cpu, memory, id, restarts, state))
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

func assertCgroupOutcome(t *testing.T, err error, id, subject string, outcome cgroupExitOutcome) {
	t.Helper()
	var detail *cgroupSampleError
	if !errors.Is(err, errMissingCgroup) || !errors.As(err, &detail) || detail.outcome != outcome ||
		!strings.Contains(err.Error(), subject) || strings.Contains(err.Error(), id) ||
		strings.Contains(err.Error(), "-uid") || !diagnosticLineSafe(err.Error()) {
		t.Fatalf("got %v, want safe cgroup detail for %q with outcome %s", err, subject, outcome)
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
		outcome                                 cgroupExitOutcome
	}{
		{name: "database_before_kill_request", role: sourceRole, recheckCode: 137},
		{name: "database_after_kill_request", role: sourceRole, recheckCode: 137, requested: true, allowed: true},
		{name: "database_removed_after_kill_request", role: sourceRole, requested: true, gone: true, allowed: true},
		{name: "database_wrong_exit", role: sourceRole, requested: true, recheckCode: 1, outcome: cgroupUnexpectedExit},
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
			if !tc.allowed {
				outcome := tc.outcome
				if outcome == "" {
					outcome = cgroupUnarmed
				}
				assertCgroupOutcome(t, err, id, "docker role: "+tc.role, outcome)
			}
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

func TestPromotionSampleBindsPrimaryExit(t *testing.T) {
	for _, tc := range []struct {
		name    string
		outcome cgroupExitOutcome
	}{
		{name: "already-exited"}, {name: "kill-during-read"},
		{name: "wrong-id", outcome: cgroupDifferentObject},
		{name: "wrong-label", outcome: cgroupDifferentObject},
		{name: "wrong-exit", outcome: cgroupUnexpectedExit},
		{name: "restart-policy", outcome: cgroupUnexpectedExit},
		{name: "oom", outcome: cgroupOOM},
		{name: "restarted", outcome: cgroupRestarted},
		{name: "wrong-primary", outcome: cgroupUnarmed},
		{name: "primary-absent", outcome: cgroupUnexpectedExit},
		{name: "kafka-exit", outcome: cgroupUnarmed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id, otherID := strings.Repeat("a", 64), strings.Repeat("b", 64)
			h, _ := newBootstrapTestHost(t, "", nil)
			d, err := h.newCell(j10.Cells(true)[0])
			if err != nil {
				t.Fatal(err)
			}
			role, limit := sourceRole, "engine-db"
			if tc.name == "kafka-exit" {
				role, limit = sourceKafkaRole, "kafka"
			}
			c := sampledContainer{ID: id, State: containerState{Status: "running", Running: true, Pid: 123}}
			c.Config.Labels = h.dependencyLabels(d.cell.ID, role)
			q := h.plan.Work.Roles[limit]
			c.HostConfig.Memory, c.HostConfig.NanoCpus = q.Bytes, int64(q.MilliCPU)*1_000_000
			c.HostConfig.RestartPolicy.Name = "no"
			primaryID := id
			if tc.name == "wrong-primary" || tc.name == "kafka-exit" {
				primaryID = otherID
			}
			d.resourceProbe.promotionPrimaryID.Store(&primaryID)
			d.resourceProbe.sourceKillRequestedNS.Store(1)
			if tc.name == "already-exited" {
				c.State = containerState{Status: "exited", ExitCode: 137}
			}
			inspections := 0
			inspectErr := errors.New("private inspect output")
			h.run = func(_ context.Context, _ string, args ...string) ([]byte, error) {
				if args[2] == "ls" {
					if inspections == 0 {
						return []byte(id), nil
					}
					if tc.name != "primary-absent" || !slices.Contains(args, "id="+id) {
						t.Fatalf("unexpected absence check %v", args)
					}
					return nil, nil
				}
				if args[2] != "inspect" || !slices.Equal(args[3:], []string{id}) {
					t.Fatalf("unexpected inspect %v", args)
				}
				inspections++
				if tc.name == "primary-absent" && inspections == 2 {
					return nil, inspectErr
				}
				return json.Marshal([]sampledContainer{c})
			}
			d.resourceProbe.h.run = h.run
			root := t.TempDir()
			writeSampleScope(t, root, "docker-"+id+".scope", true)
			active := map[string]sampledResource{}
			var sample resourceSample
			if err := d.sampleContainers(t.Context(), active, &sample); err != nil {
				t.Fatal(err)
			}
			if tc.name == "already-exited" {
				if err := d.resourceProbe.sampleCgroups(t.Context(), root, active, &sample); err != nil ||
					len(active) != 0 || inspections != 1 || sample.UnexpectedKills != 0 || sample.CPUUsageNS != 0 {
					t.Fatalf("fresh sample included stopped primary: %+v, %v", sample, err)
				}
				return
			}
			err = d.resourceProbe.sampleCgroupsWithReader(t.Context(), root, active, &sample, func(path string) ([]byte, error) {
				if filepath.Base(path) != "io.stat" {
					return os.ReadFile(path)
				}
				c.State = containerState{Status: "exited", ExitCode: 137}
				switch tc.name {
				case "wrong-id":
					c.ID = otherID
				case "wrong-label":
					c.Config.Labels[roleLabel] = "other-role"
				case "wrong-exit":
					c.State.ExitCode = 1
				case "restart-policy":
					c.HostConfig.RestartPolicy.Name = "always"
				case "oom":
					c.State.OOMKilled = true
				case "restarted":
					c.RestartCount = 1
				case "kafka-exit":
					c.State.ExitCode = 143
				}
				return nil, &os.PathError{Op: "read", Path: path, Err: syscall.ENODEV}
			})
			assertEndedSample(t, sample, err, role, tc.outcome == cgroupEnded)
			if tc.outcome != cgroupEnded {
				assertCgroupOutcome(t, err, id, "docker role: "+role, tc.outcome)
				if !errors.Is(err, syscall.ENODEV) || (tc.name == "primary-absent" && !errors.Is(err, inspectErr)) {
					t.Fatalf("disappearance or inspection cause lost: %v", err)
				}
			}
		})
	}
}

func TestSampleCgroupRetriesCompleteCounters(t *testing.T) {
	for _, cause := range []syscall.Errno{syscall.ENOENT, syscall.ENODEV, syscall.EBUSY, syscall.EACCES} {
		for _, persistent := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/persistent=%t", cgroupCauseClass(cause), persistent), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					id := strings.Repeat("a", 64)
					d := liveDrill{id: "q1"}
					c := sampledContainer{ID: id, State: containerState{Status: "running", Running: true}}
					c.Config.Labels = d.h.dependencyLabels(d.id, sourceKafkaRole)
					d.h.run = func(_ context.Context, _ string, args ...string) ([]byte, error) {
						if !slices.Equal(args[1:], []string{"container", "inspect", id}) {
							t.Fatalf("unexpected check %v", args)
						}
						return json.Marshal([]sampledContainer{c})
					}
					root := t.TempDir()
					writeSampleScope(t, root, "docker-"+id+".scope", true)
					ctx, cancel := context.WithTimeout(t.Context(), 450*time.Millisecond)
					defer cancel()
					begin := time.Now()
					var sample resourceSample
					var cpuReads, ioReads int
					active := map[string]sampledResource{id: {role: sourceKafkaRole}}
					err := d.sampleCgroupsWithReader(ctx, root, active, &sample, func(path string) ([]byte, error) {
						switch filepath.Base(path) {
						case "cpu.stat":
							cpuReads++
						case "io.stat":
							ioReads++
							if persistent || ioReads == 1 {
								return nil, &os.PathError{Op: "read", Path: path, Err: cause}
							}
						}
						return os.ReadFile(path)
					})
					if cause == syscall.EACCES || persistent {
						var detail *cgroupSampleError
						wantReads, wantDuration := 1, time.Duration(0)
						if cause != syscall.EACCES {
							wantReads, wantDuration = 3, 450*time.Millisecond
						}
						if !errors.As(err, &detail) || !errors.Is(err, cause) || detail.counter != "io.stat" ||
							sample.CPUUsageNS != 0 || sample.IOReadBytes != 0 || sample.WorkingSetBytes != 0 ||
							cpuReads != wantReads || ioReads != wantReads || time.Since(begin) != wantDuration {
							t.Fatalf("failure accepted or accumulated counters, sample=%+v reads=%d/%d time=%v err=%v",
								sample, cpuReads, ioReads, time.Since(begin), err)
						}
						return
					}
					if err != nil || cpuReads != 2 || ioReads != 2 || sample.CPUUsageNS != 2000 ||
						sample.CPUThrottledNS != 1000 || sample.IOReadBytes != 10 || sample.IOWrittenBytes != 11 || sample.WorkingSetBytes != 45 {
						t.Fatalf("incomplete reread, sample=%+v reads=%d/%d err=%v", sample, cpuReads, ioReads, err)
					}
				})
			})
		}
	}
}

func TestSampleCgroupRejectsDuplicateAndMalformedCounters(t *testing.T) {
	for _, tc := range []struct {
		name    string
		op      cgroupOperation
		outcome cgroupExitOutcome
	}{
		{"duplicate", cgroupWalk, cgroupDuplicateScope},
		{"malformed", cgroupParse, cgroupInvalidCounter},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root, id := t.TempDir(), strings.Repeat("a", 64)
			name := "docker-" + id + ".scope"
			writeSampleScope(t, root, name, true)
			if tc.name == "duplicate" {
				writeSampleScope(t, root, id, true)
			} else if err := os.WriteFile(filepath.Join(root, name, "io.stat"), []byte("0:1 rbytes=10 wbytes=bad"), 0600); err != nil {
				t.Fatal(err)
			}
			d := liveDrill{}
			sample := resourceSample{CPUUsageNS: 11, IOReadBytes: 22}
			err := d.sampleCgroups(t.Context(), root, map[string]sampledResource{id: {role: sourceRole}}, &sample)
			var detail *cgroupSampleError
			if !errors.As(err, &detail) || detail.operation != tc.op || detail.outcome != tc.outcome ||
				sample.CPUUsageNS != 11 || sample.IOReadBytes != 22 {
				t.Fatalf("bad cgroup accepted or accumulated partial counters: %+v, %v", sample, err)
			}
		})
	}
}

func TestSampleCgroupStatusLagSharesOneSampleBudget(t *testing.T) {
	for _, limit := range []time.Duration{3 * time.Second, 2900 * time.Millisecond} {
		t.Run(limit.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d := liveDrill{id: "q1"}
				d.freezing.Store(true)
				active := map[string]sampledResource{
					strings.Repeat("a", 64): {role: "worker-1", podName: "source-worker-1", podUID: "fixture-uid"},
					strings.Repeat("b", 64): {role: "worker-2", podName: "source-worker-2", podUID: "fixture-uid"},
				}
				root := t.TempDir()
				ctx, cancel := context.WithTimeout(t.Context(), limit)
				defer cancel()
				begin := time.Now()
				var first string
				d.h.run = func(_ context.Context, _ string, args ...string) ([]byte, error) {
					pod := args[8]
					if first == "" {
						first = pod
					}
					for id, resource := range active {
						if resource.podName == pod {
							status := "running"
							if pod == first && time.Since(begin) >= 2800*time.Millisecond {
								status = "terminated"
							}
							return samplePodJSON(pod, resource.role, id, status), nil
						}
					}
					t.Fatalf("rechecked unrelated pod %q", pod)
					return nil, nil
				}
				var sample resourceSample
				err := d.sampleCgroups(ctx, root, active, &sample)
				if !errors.Is(err, errMissingCgroup) || !strings.Contains(err.Error(), "outcome: status-lag-exhausted") ||
					time.Since(begin) != limit || len(sample.EndedDuringSample) != 1 {
					t.Fatalf("shared budget elapsed %v, ended %v, error %v", time.Since(begin), sample.EndedDuringSample, err)
				}
				for _, resource := range active {
					if resource.podName == first {
						t.Fatal("first pod was not removed from the active sample")
					}
				}
			})
		})
	}
}

func TestRetireSourceAPIKeepsDeleteCause(t *testing.T) {
	for _, interrupted := range []bool{false, true} {
		t.Run(fmt.Sprintf("canceled=%v", interrupted), func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			d := liveDrill{apps: liveApps{ns: "j7-q1"}}
			deleteErr := errors.New("kubectl delete failed")
			d.h.run = func(_ context.Context, _ string, args ...string) ([]byte, error) {
				if !slices.Equal(args[4:], []string{"-n", "j7-q1", "delete", "pod/source-api", "--grace-period=1", "--wait=true", "--timeout=6s"}) ||
					!d.sourceAPIRetiring.Load() {
					t.Fatalf("source API deletion ran without the expected argv and gate: %v", args)
				}
				if interrupted {
					cancel()
				}
				return nil, deleteErr
			}
			err := d.retireSourceAPI(ctx)
			want := deleteErr
			if interrupted {
				want = context.Canceled
			}
			if !errors.Is(err, want) || err.Error() != "source request listener was not retired before restoring the target: "+want.Error() {
				t.Fatalf("source API retirement returned %v, want cause %v", err, want)
			}
		})
	}
}

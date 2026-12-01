package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"slices"
	"strings"
	"time"
)

type sampledResource struct {
	role, podName, podUID string
}

var errMissingCgroup = errors.New("J7_CAPACITY: missing owned container cgroup accounting")

const (
	podStatusPoll     = 200 * time.Millisecond
	podStatusLagLimit = 3 * time.Second
)

type cgroupExitOutcome string

const (
	cgroupEnded              cgroupExitOutcome = ""
	cgroupUnarmed            cgroupExitOutcome = "unarmed"
	cgroupStillRunning       cgroupExitOutcome = "still-running"
	cgroupStatusLagExhausted cgroupExitOutcome = "status-lag-exhausted"
	cgroupDifferentObject    cgroupExitOutcome = "different-object"
	cgroupRestarted          cgroupExitOutcome = "restarted"
	cgroupOOM                cgroupExitOutcome = "oom"
	cgroupUnexpectedExit     cgroupExitOutcome = "unexpected-exit"
)

func cgroupSampleError(resource sampledResource, outcome cgroupExitOutcome) error {
	safeName := func(name string) string {
		if fixtureName.MatchString(name) && diagnosticLineSafe(name) {
			return name
		}
		return "[withheld]"
	}
	subject := "docker role: " + safeName(resource.role)
	if resource.podName != "" {
		subject = "role: " + safeName(resource.role) + " pod: " + safeName(resource.podName)
	}
	return fmt.Errorf("%w: %s outcome: %s", errMissingCgroup, subject, outcome)
}

func (d *liveDrill) sampleCgroups(ctx context.Context, root string, active map[string]sampledResource, r *resourceSample) error {
	paths, err := findControllerCgroups(root, active)
	if err != nil {
		return err
	}
	// Keep one status-lag budget per sample, even when several writers
	// are being deleted together. The sampler's outer deadline still applies.
	var lagCtx context.Context
	for id, resource := range active {
		if path := paths[id]; path != "" {
			// Commit counters only after all reads succeed. A cgroup can
			// disappear during the read as well as during the tree walk.
			var counters resourceSample
			err := addCgroupStats(path, &counters)
			if err == nil {
				r.CPUUsageNS += counters.CPUUsageNS
				r.CPUThrottledNS += counters.CPUThrottledNS
				r.WorkingSetBytes += counters.WorkingSetBytes
				r.IOReadBytes += counters.IOReadBytes
				r.IOWrittenBytes += counters.IOWrittenBytes
				r.OOM += counters.OOM
				continue
			}
			if !errors.Is(err, fs.ErrNotExist) {
				return err
			}
		}
		var outcome cgroupExitOutcome
		if resource.podName != "" {
			outcome = d.sampledPodExit(ctx, id, resource)
			if outcome == cgroupStillRunning {
				if lagCtx == nil {
					var cancel context.CancelFunc
					lagCtx, cancel = context.WithTimeout(ctx, podStatusLagLimit)
					defer cancel()
				}
				outcome = d.pollSampledPodExit(lagCtx, id, resource)
			}
		} else {
			outcome = d.sampledDockerExit(ctx, id, resource.role)
		}
		if outcome != cgroupEnded {
			return errors.Join(cgroupSampleError(resource, outcome), ctx.Err())
		}
		delete(active, id)
		r.EndedDuringSample = append(r.EndedDuringSample, resource.role)
	}
	slices.Sort(r.EndedDuringSample)
	return nil
}

func (d *liveDrill) dockerRetirementArmed(id, role string) bool {
	switch role {
	case sourceRole:
		return d.sourceKillRequestedNS.Load() > 0
	case sourceKafkaRole:
		return !d.h.promotion && d.sourceKillRequestedNS.Load() > 0
	case "target-backup-stage":
		return d.targetBackupStaging.Load()
	case targetRole:
		retiring := d.retiringIsolatedTarget.Load()
		return retiring != nil && *retiring == id
	default:
		return false
	}
}

func (d *liveDrill) expectedDockerExit(id, role string, exitCode int) bool {
	if !d.dockerRetirementArmed(id, role) {
		return false
	}
	switch role {
	case sourceRole:
		return exitCode == 137
	case sourceKafkaRole:
		return exitCode == 0 || exitCode == 143
	default:
		return exitCode == 0
	}
}

func (d *liveDrill) sampledDockerExit(ctx context.Context, id, role string) cgroupExitOutcome {
	raw, inspectErr := d.h.docker(ctx, "container", "inspect", id)
	if inspectErr != nil {
		// An inspect error does not establish absence. Ask the daemon
		// for this exact full ID, without an owner-label filter.
		out, err := d.h.docker(ctx, "container", "ls", "--all", "--no-trunc", "--filter", "id="+id, "--format", "{{.ID}}")
		if err != nil || len(strings.Fields(string(out))) != 0 {
			return cgroupUnexpectedExit
		}
		if !d.dockerRetirementArmed(id, role) {
			return cgroupUnarmed
		}
		return cgroupEnded
	}
	var c sampledContainer
	if err := decodeInspection(raw, &c); err != nil || c.ID != id ||
		!matchesLabels(c.Config.Labels, d.h.dependencyLabels(d.id, role)) {
		return cgroupDifferentObject
	}
	s := c.State
	switch {
	case s.OOMKilled:
		return cgroupOOM
	case s.Restarting || c.RestartCount != 0:
		return cgroupRestarted
	case s.Running:
		return cgroupStillRunning
	case !d.dockerRetirementArmed(id, role):
		return cgroupUnarmed
	case s.Status != "exited" || s.Paused || s.Pid != 0 || !d.expectedDockerExit(id, role, s.ExitCode):
		return cgroupUnexpectedExit
	default:
		return cgroupEnded
	}
}

func (d *liveDrill) podRetirementArmed(resource sampledResource) bool {
	if d.freezing.Load() && slices.Contains(sourceWriterPods, resource.podName) {
		return resource.role == strings.TrimPrefix(resource.podName, "source-")
	}
	switch resource.podName {
	case "source-api":
		return resource.role == "api" && d.sourceAPIRetiring.Load()
	case "cut-api":
		return d.h.promotion && resource.role == "api" && d.sourceAPIRetiring.Load()
	case "j7-sink":
		retiring := d.retiringSinkPod.Load()
		return resource.role == "sink" && retiring != nil && *retiring == resource.podUID
	default:
		return false
	}
}

func (d *liveDrill) sampledPodExit(ctx context.Context, id string, resource sampledResource) cgroupExitOutcome {
	if !d.podRetirementArmed(resource) {
		return cgroupUnarmed
	}
	raw, err := d.h.kubectl(ctx, "-n", kubeNamespace(d.id), "get", "pod", resource.podName, "--ignore-not-found=true", "-o", "json")
	if err != nil {
		return cgroupUnexpectedExit
	}
	if len(strings.TrimSpace(string(raw))) == 0 {
		return cgroupEnded
	}
	var pod sampledPod
	if err := json.Unmarshal(raw, &pod); err != nil || pod.Metadata.Name != resource.podName ||
		pod.Metadata.UID == "" || pod.Metadata.Labels["j7-role"] != resource.role {
		return cgroupDifferentObject
	}
	for _, status := range pod.Status.ContainerStatuses {
		if status.ContainerID != "containerd://"+id {
			continue
		}
		ended := status.State.Terminated
		switch {
		case pod.Metadata.UID != resource.podUID:
			return cgroupDifferentObject
		case ended != nil && ended.Reason == "OOMKilled":
			return cgroupOOM
		case status.RestartCount != 0:
			return cgroupRestarted
		case status.State.Running != nil && ended == nil:
			return cgroupStillRunning
		case status.State.Running != nil || ended == nil || (resource.role == "sink" && ended.ExitCode != 0):
			return cgroupUnexpectedExit
		default:
			return cgroupEnded
		}
	}
	// A replacement can reuse the sink name. Its UID must differ from
	// the authorized retiring pod, and it cannot match the old container.
	if resource.podName == "j7-sink" && pod.Metadata.UID != resource.podUID {
		return cgroupEnded
	}
	return cgroupDifferentObject
}

func (d *liveDrill) pollSampledPodExit(ctx context.Context, id string, resource sampledResource) cgroupExitOutcome {
	deadline, _ := ctx.Deadline()
	tick := time.NewTicker(podStatusPoll)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return cgroupStatusLagExhausted
		case <-tick.C:
			if ctx.Err() != nil || !time.Now().Before(deadline) {
				return cgroupStatusLagExhausted
			}
			outcome := d.sampledPodExit(ctx, id, resource)
			if ctx.Err() != nil || !time.Now().Before(deadline) {
				return cgroupStatusLagExhausted
			}
			if outcome != cgroupStillRunning {
				return outcome
			}
		}
	}
}

package main

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"slices"
	"strings"
)

type sampledResource struct {
	role, podName, podUID string
}

var errMissingCgroup = errors.New("missing owned container cgroup accounting")

func (d *liveDrill) sampleCgroups(ctx context.Context, root string, active map[string]sampledResource, r *resourceSample) error {
	paths, err := findControllerCgroups(root, active)
	if err != nil {
		return err
	}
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
		var ended bool
		var err error
		if resource.podName != "" {
			ended, err = d.sampledPodEnded(ctx, id, resource)
		} else {
			ended, err = d.sampledDockerEnded(ctx, id, resource.role)
		}
		if err != nil || !ended {
			return errors.Join(errMissingCgroup, err)
		}
		delete(active, id)
		r.EndedDuringSample = append(r.EndedDuringSample, resource.role)
	}
	slices.Sort(r.EndedDuringSample)
	return nil
}

func (d *liveDrill) dockerRetirementArmed(id, role string) bool {
	switch role {
	case sourceRole, sourceKafkaRole:
		return d.sourceKillRequestedNS.Load() > 0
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

func (d *liveDrill) sampledDockerEnded(ctx context.Context, id, role string) (bool, error) {
	raw, inspectErr := d.h.docker(ctx, "container", "inspect", id)
	if inspectErr != nil {
		// An inspect error does not establish absence. Ask the daemon
		// for this exact full ID, without an owner-label filter.
		out, err := d.h.docker(ctx, "container", "ls", "--all", "--no-trunc", "--filter", "id="+id, "--format", "{{.ID}}")
		if err != nil {
			return false, errors.Join(inspectErr, err)
		}
		return len(strings.Fields(string(out))) == 0 && d.dockerRetirementArmed(id, role), nil
	}
	var c sampledContainer
	if err := decodeInspection(raw, &c); err != nil || c.ID != id ||
		!matchesLabels(c.Config.Labels, d.h.dependencyLabels(d.id, role)) {
		return false, errors.New("missing cgroup recheck returned a different Docker container")
	}
	s := c.State
	return s.Status == "exited" && !s.Running && !s.Restarting && !s.Paused && s.Pid == 0 &&
		!s.OOMKilled && c.RestartCount == 0 && d.expectedDockerExit(id, role, s.ExitCode), nil
}

func (d *liveDrill) podRetirementArmed(resource sampledResource) bool {
	if d.freezing.Load() && slices.Contains(sourceWriterPods, resource.podName) {
		return resource.role == strings.TrimPrefix(resource.podName, "source-")
	}
	switch resource.podName {
	case "source-api":
		return resource.role == "api" && d.sourceAPIRetiring.Load()
	case "j7-sink":
		retiring := d.retiringSinkPod.Load()
		return resource.role == "sink" && retiring != nil && *retiring == resource.podUID
	default:
		return false
	}
}

func (d *liveDrill) sampledPodEnded(ctx context.Context, id string, resource sampledResource) (bool, error) {
	raw, err := d.h.kubectl(ctx, "-n", kubeNamespace(d.id), "get", "pod", resource.podName, "--ignore-not-found=true", "-o", "json")
	if err != nil {
		return false, err
	}
	if len(strings.TrimSpace(string(raw))) == 0 {
		return d.podRetirementArmed(resource), nil
	}
	var pod sampledPod
	if err := json.Unmarshal(raw, &pod); err != nil || pod.Metadata.Name != resource.podName ||
		pod.Metadata.UID == "" || pod.Metadata.Labels["j7-role"] != resource.role {
		return false, errors.New("missing cgroup recheck returned a different fixture pod")
	}
	armed := d.podRetirementArmed(resource)
	for _, status := range pod.Status.ContainerStatuses {
		if status.ContainerID == "containerd://"+id {
			ended := status.State.Terminated
			return armed && pod.Metadata.UID == resource.podUID && status.State.Running == nil && ended != nil &&
				status.RestartCount == 0 && ended.Reason != "OOMKilled" && (resource.role != "sink" || ended.ExitCode == 0), nil
		}
	}
	// A replacement can reuse the sink name. Its UID must differ from
	// the authorized retiring pod, and it cannot match the old container.
	return armed && resource.podName == "j7-sink" && pod.Metadata.UID != resource.podUID, nil
}

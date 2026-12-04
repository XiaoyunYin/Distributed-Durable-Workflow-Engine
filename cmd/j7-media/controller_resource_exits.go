package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"slices"
	"strings"
	"syscall"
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
	cgroupUnobservable       cgroupExitOutcome = "unobservable"
	cgroupDuplicateScope     cgroupExitOutcome = "duplicate-scope"
	cgroupInvalidCounter     cgroupExitOutcome = "invalid-counter"
)

type cgroupOperation string

const (
	cgroupWalk          cgroupOperation = "walk"
	cgroupRead          cgroupOperation = "read"
	cgroupParse         cgroupOperation = "parse"
	cgroupDockerRecheck cgroupOperation = "docker-recheck"
	cgroupPodRecheck    cgroupOperation = "pod-recheck"
)

type cgroupSampleError struct {
	operation cgroupOperation
	resource  sampledResource
	outcome   cgroupExitOutcome
	counter   string
	class     string
	cause     error
}

func (e *cgroupSampleError) Error() string {
	safeName := func(name string) string {
		if fixtureName.MatchString(name) && diagnosticLineSafe(name) {
			return name
		}
		return "[withheld]"
	}
	subject := "cgroup tree"
	if e.resource.podName != "" {
		subject = "role: " + safeName(e.resource.role) + " pod: " + safeName(e.resource.podName)
	} else if e.resource.role != "" {
		subject = "docker role: " + safeName(e.resource.role)
	}
	class := e.class
	if class == "" {
		class = cgroupCauseClass(e.cause)
	}
	message := fmt.Sprintf("J7_CAPACITY: %s operation: %s outcome: %s cause: %s", subject, e.operation, e.outcome, class)
	if e.counter != "" {
		message += " counter: " + e.counter
	}
	return message
}

func (e *cgroupSampleError) Unwrap() error { return e.cause }

func cgroupCheckFailure(operation cgroupOperation, check string, cause error) error {
	return &cgroupSampleError{operation: operation, outcome: cgroupUnobservable,
		class: check + "(" + cgroupCauseClass(cause) + ")", cause: cause}
}

func cgroupCauseClass(err error) string {
	var exit interface{ ExitCode() int }
	var errno syscall.Errno
	switch {
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline-exceeded"
	case errors.Is(err, syscall.ENOENT):
		return "ENOENT"
	case errors.Is(err, syscall.ENODEV):
		return "ENODEV"
	case errors.Is(err, syscall.EBUSY):
		return "EBUSY"
	case errors.Is(err, syscall.EACCES):
		return "EACCES"
	case errors.Is(err, syscall.EPERM):
		return "EPERM"
	case errors.Is(err, syscall.EIO):
		return "EIO"
	case errors.Is(err, fs.ErrNotExist):
		return "missing"
	case errors.Is(err, fs.ErrPermission):
		return "permission-denied"
	case errors.Is(err, errMissingCgroup):
		return "missing-scope"
	case errors.As(err, &exit):
		return fmt.Sprintf("exit-status-%d", exit.ExitCode())
	case errors.As(err, &errno):
		return fmt.Sprintf("errno-%d", errno)
	default:
		return "error"
	}
}

func cgroupDisappeared(err error) bool {
	return errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENODEV) || errors.Is(err, syscall.EBUSY)
}

func (d *liveDrill) sampleCgroups(ctx context.Context, root string, active map[string]sampledResource, r *resourceSample) error {
	return d.sampleCgroupsWithReader(ctx, root, active, r, os.ReadFile)
}

func (d *liveDrill) sampleCgroupsWithReader(ctx context.Context, root string, active map[string]sampledResource, r *resourceSample, read func(string) ([]byte, error)) error {
	paths, walkErr := findControllerCgroups(ctx, root, active)
	if walkErr != nil && cgroupDisappeared(walkErr) && ctx.Err() == nil {
		// Retry the whole walk. The failed walk's map can omit active IDs.
		paths, walkErr = findControllerCgroups(ctx, root, active)
	}
	if walkErr != nil {
		return walkErr
	}
	// Share one retry budget for all IDs, inside the sampler deadline.
	var retryCtx context.Context
	for id, resource := range active {
		readErr := sampleCgroupCounters(ctx, resource, paths[id], r, read)
		if readErr == nil {
			continue
		}
		if !cgroupDisappeared(readErr) && !errors.Is(readErr, errMissingCgroup) {
			return readErr
		}
		status := d.recheckSampledExit(ctx, id, resource)
		if status.outcome == cgroupStillRunning {
			if retryCtx == nil {
				var cancel context.CancelFunc
				retryCtx, cancel = context.WithTimeout(ctx, podStatusLagLimit)
				defer cancel()
			}
			ended, err := d.retrySampledCgroup(retryCtx, root, id, resource, r, read, readErr)
			if err != nil {
				return err
			}
			if !ended {
				continue
			}
		} else if status.outcome != cgroupEnded {
			return status.sampleError(resource, readErr)
		}
		delete(active, id)
		r.EndedDuringSample = append(r.EndedDuringSample, resource.role)
	}
	slices.Sort(r.EndedDuringSample)
	return nil
}

func sampleCgroupCounters(ctx context.Context, resource sampledResource, path string, r *resourceSample, read func(string) ([]byte, error)) *cgroupSampleError {
	if path == "" {
		return &cgroupSampleError{operation: cgroupRead, resource: resource, outcome: cgroupUnobservable, cause: errMissingCgroup}
	}
	if err := addCgroupStats(path, r, func(path string) ([]byte, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		raw, err := read(path)
		return raw, errors.Join(err, ctx.Err())
	}); err != nil {
		err.resource = resource
		return err
	}
	return nil
}

type cgroupExitStatus struct {
	outcome cgroupExitOutcome
	class   string
	cause   error
}

func (s cgroupExitStatus) sampleError(resource sampledResource, readErr *cgroupSampleError) error {
	op := cgroupDockerRecheck
	if resource.podName != "" {
		op = cgroupPodRecheck
	}
	class := s.class
	if class == "" {
		class = cgroupCauseClass(readErr.cause)
	}
	return &cgroupSampleError{operation: op, resource: resource, outcome: s.outcome, counter: readErr.counter,
		class: class, cause: errors.Join(errMissingCgroup, readErr, s.cause)}
}

func (d *liveDrill) recheckSampledExit(ctx context.Context, id string, resource sampledResource) cgroupExitStatus {
	if err := ctx.Err(); err != nil {
		return cgroupExitStatus{outcome: cgroupStatusLagExhausted, cause: err}
	}
	var status cgroupExitStatus
	if resource.podName != "" {
		status = d.sampledPodExit(ctx, id, resource)
	} else {
		status = d.sampledDockerExit(ctx, id, resource.role)
	}
	if err := ctx.Err(); err != nil {
		status.cause = errors.Join(status.cause, err)
		if status.outcome == cgroupEnded || status.outcome == cgroupStillRunning {
			status.outcome = cgroupStatusLagExhausted
		}
	}
	return status
}

func (d *liveDrill) retrySampledCgroup(ctx context.Context, root, id string, resource sampledResource, r *resourceSample,
	read func(string) ([]byte, error), readErr *cgroupSampleError,
) (ended bool, err error) {
	tick := time.NewTicker(podStatusPoll)
	defer tick.Stop()
	deadline, _ := ctx.Deadline()
	exhausted := func() error {
		cause := ctx.Err()
		if cause == nil {
			cause = context.DeadlineExceeded
		}
		status := cgroupExitStatus{outcome: cgroupStatusLagExhausted, cause: cause}
		return status.sampleError(resource, readErr)
	}
	for {
		select {
		case <-ctx.Done():
			return false, exhausted()
		case <-tick.C:
			if !time.Now().Before(deadline) {
				return false, exhausted()
			}
			status := d.recheckSampledExit(ctx, id, resource)
			if status.outcome == cgroupEnded {
				return true, nil
			}
			if status.outcome != cgroupStillRunning {
				return false, status.sampleError(resource, readErr)
			}
			paths, walkErr := findControllerCgroups(ctx, root, map[string]sampledResource{id: resource})
			if walkErr != nil {
				if cgroupDisappeared(walkErr) {
					readErr = walkErr
					continue
				}
				return false, walkErr
			}
			next := sampleCgroupCounters(ctx, resource, paths[id], r, read)
			if next == nil {
				return false, nil
			}
			if !cgroupDisappeared(next) && !errors.Is(next, errMissingCgroup) {
				return false, next
			}
			readErr = next
		}
	}
}

func (d *liveDrill) dockerRetirementArmed(id, role string) bool {
	switch role {
	case sourceRole:
		if d.sourceKillRequestedNS.Load() == 0 {
			return false
		}
		primary := d.promotionPrimaryID.Load()
		return !d.h.promotion || (primary != nil && *primary == id)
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

func (d *liveDrill) sampledDockerExit(ctx context.Context, id, role string) cgroupExitStatus {
	raw, inspectErr := d.h.docker(ctx, "container", "inspect", id)
	if inspectErr != nil {
		// An inspect error does not establish absence. Ask the daemon
		// for this exact full ID, without an owner-label filter.
		out, err := d.h.docker(ctx, "container", "ls", "--all", "--no-trunc", "--filter", "id="+id, "--format", "{{.ID}}")
		class := "docker-inspect(" + cgroupCauseClass(inspectErr) + ")"
		switch {
		case err != nil:
			return cgroupExitStatus{cgroupUnexpectedExit, class + "+docker-list(" + cgroupCauseClass(err) + ")", errors.Join(inspectErr, err)}
		case len(strings.Fields(string(out))) != 0:
			return cgroupExitStatus{cgroupUnexpectedExit, class + "+docker-list(present)", inspectErr}
		case !d.dockerRetirementArmed(id, role):
			return cgroupExitStatus{cgroupUnarmed, class + "+docker-list(absent)", inspectErr}
		case d.h.promotion && role == sourceRole:
			// Absence cannot prove exit 137, OOM state or restart policy.
			return cgroupExitStatus{cgroupUnexpectedExit, class + "+docker-list(absent)", inspectErr}
		default:
			return cgroupExitStatus{outcome: cgroupEnded}
		}
	}
	var rows []sampledContainer
	if err := json.Unmarshal(raw, &rows); err != nil {
		return cgroupExitStatus{cgroupDifferentObject, "docker-inspect(invalid-response)", err}
	}
	if len(rows) != 1 {
		return cgroupExitStatus{outcome: cgroupDifferentObject, class: "docker-inspect(wrong-object-count)"}
	}
	c := rows[0]
	if c.ID != id || !matchesLabels(c.Config.Labels, d.h.dependencyLabels(d.id, role)) {
		return cgroupExitStatus{outcome: cgroupDifferentObject}
	}
	s := c.State
	switch {
	case s.OOMKilled:
		return cgroupExitStatus{outcome: cgroupOOM}
	case s.Restarting || c.RestartCount != 0:
		return cgroupExitStatus{outcome: cgroupRestarted}
	case s.Paused:
		return cgroupExitStatus{outcome: cgroupUnexpectedExit, class: "paused"}
	case s.Running:
		return cgroupExitStatus{outcome: cgroupStillRunning}
	case !d.dockerRetirementArmed(id, role):
		return cgroupExitStatus{outcome: cgroupUnarmed}
	case s.Status != "exited" || s.Pid != 0 || !d.expectedDockerExit(id, role, s.ExitCode):
		return cgroupExitStatus{outcome: cgroupUnexpectedExit}
	case d.h.promotion && role == sourceRole && c.HostConfig.RestartPolicy.Name != "no":
		return cgroupExitStatus{outcome: cgroupUnexpectedExit, class: "restart-policy"}
	default:
		return cgroupExitStatus{outcome: cgroupEnded}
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
	case "source-effect":
		retiring := d.retiringEffectPod.Load()
		return resource.role == "scheduler" && retiring != nil && *retiring == resource.podUID
	default:
		return false
	}
}

func (d *liveDrill) sampledPodExit(ctx context.Context, id string, resource sampledResource) cgroupExitStatus {
	raw, err := d.h.kubectl(ctx, "-n", kubeNamespace(d.id), "get", "pod", resource.podName, "--ignore-not-found=true", "-o", "json")
	if err != nil {
		return cgroupExitStatus{cgroupUnexpectedExit, "kubectl-get(" + cgroupCauseClass(err) + ")", err}
	}
	armed := d.podRetirementArmed(resource)
	if len(strings.TrimSpace(string(raw))) == 0 {
		if !armed {
			return cgroupExitStatus{outcome: cgroupUnarmed}
		}
		return cgroupExitStatus{outcome: cgroupEnded}
	}
	var pod sampledPod
	if err := json.Unmarshal(raw, &pod); err != nil {
		return cgroupExitStatus{cgroupDifferentObject, "kubectl-get(invalid-response)", err}
	}
	if pod.Metadata.Name != resource.podName || pod.Metadata.UID == "" ||
		pod.Metadata.Labels["j7-role"] != resource.role || pod.Metadata.Labels["app"] != resource.podName {
		return cgroupExitStatus{outcome: cgroupDifferentObject}
	}
	for _, status := range pod.Status.ContainerStatuses {
		if status.ContainerID != "containerd://"+id {
			continue
		}
		ended := status.State.Terminated
		switch {
		case pod.Metadata.UID != resource.podUID:
			return cgroupExitStatus{outcome: cgroupDifferentObject}
		case ended != nil && ended.Reason == "OOMKilled":
			return cgroupExitStatus{outcome: cgroupOOM}
		case status.RestartCount != 0:
			return cgroupExitStatus{outcome: cgroupRestarted}
		case status.State.Running != nil && ended == nil:
			return cgroupExitStatus{outcome: cgroupStillRunning}
		case status.State.Running != nil || ended == nil || (resource.role == "sink" && ended.ExitCode != 0):
			return cgroupExitStatus{outcome: cgroupUnexpectedExit}
		case !armed:
			return cgroupExitStatus{outcome: cgroupUnarmed}
		default:
			return cgroupExitStatus{outcome: cgroupEnded}
		}
	}
	// A replacement can reuse the sink name. Its UID must differ from
	// the authorized retiring pod, and it cannot match the old container.
	if armed && resource.podName == "j7-sink" && pod.Metadata.UID != resource.podUID {
		return cgroupExitStatus{outcome: cgroupEnded}
	}
	return cgroupExitStatus{outcome: cgroupDifferentObject}
}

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

	j10 "durable-agent-execution-engine/internal/j10promotion"
)

func (h fixtureHost) ownedResources(ctx context.Context, kind, drill string) ([]string, error) {
	args := []string{kind, "ls", "-q"}
	switch kind {
	case "container":
		args = append(args, "--all", "--no-trunc")
	case "volume":
	default:
		return nil, errors.New("unsupported J7 cleanup resource")
	}
	args = append(args, "--filter", "label=j7.restore.run="+h.runID,
		"--filter", "label=j7.restore.attempt=1", "--filter", "label=j7.restore.campaign="+h.campaign)
	if drill != "" {
		args = append(args, "--filter", "label=j7.restore.drill="+drill)
	}
	raw, err := h.docker(ctx, args...)
	if err != nil {
		if h.promotion {
			err = j10.OperationError("Docker "+kind+" inventory command failed", err)
		}
		return nil, err
	}
	list := strings.Fields(string(raw))
	var promotionVolumes map[string]bool
	if kind == "volume" && h.promotion {
		promotionVolumes = make(map[string]bool)
		for _, cell := range append(j10.Cells(true), j10.Cells(false)...) {
			if drill == "" || cell.ID == drill {
				for _, dependency := range h.dependencies(cell.ID) {
					promotionVolumes[dependency.Volume] = true
				}
			}
		}
	}
	for _, id := range list {
		valid := dockerID.MatchString(id)
		switch {
		case promotionVolumes != nil:
			valid = promotionVolumes[id]
		case kind == "volume":
			valid = volumeName.MatchString(id)
		}
		if !valid {
			message := fmt.Sprintf("unexpected ID returned by Docker %s listing", kind)
			err := errors.New(message)
			if h.promotion {
				err = j10.OperationError(message, err)
			}
			return nil, err
		}
	}
	return list, nil
}

func (h fixtureHost) recordCleanupCause(w *hostTeardown, operation, message string, err error) {
	if !h.promotion || err == nil {
		return
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		for _, cause := range joined.Unwrap() {
			h.recordCleanupCause(w, operation, message, cause)
		}
		return
	}
	w.Causes = append(w.Causes, cleanupFailure{Operation: operation, Cause: j10.FailureMessage(message, err)})
}

func (h fixtureHost) observeTeardown(ctx context.Context, drill string) (hostTeardown, error) {
	w := hostTeardown{Residuals: []string{}}
	var failures []error
	attempt := func(operation, message string, err error) {
		if err != nil {
			if h.promotion {
				err = j10.OperationError(message, err)
			}
			failures = append(failures, err)
			h.recordCleanupCause(&w, operation, message, err)
		}
	}
	if drill == "" {
		nodes, err := h.docker(ctx, "container", "ls", "-aq", "--filter", "label=io.x-k8s.kind.cluster="+h.cluster)
		attempt("kind-inventory", "list the owned kind cluster containers", err)
		if err == nil && len(strings.Fields(string(nodes))) > 0 {
			_, err := h.kind(ctx, "delete", "cluster", "--kubeconfig", h.kubeconfig)
			attempt("kind-delete", "delete the owned kind cluster", err)
		}
	}
	// Dependent containers go first. Attempt remaining removals even if one
	// daemon call fails, then query the complete owned inventory again.
	for _, kind := range []string{"container", "volume"} {
		ids, err := h.ownedResources(ctx, kind, drill)
		attempt(kind+"-inventory-before-removal", "list owned Docker "+kind+" resources before removal", err)
		for _, id := range ids {
			if kind == "container" {
				running, err := h.docker(ctx, "container", "inspect", "--format", "{{.State.Running}}", id)
				attempt("container-inspect", "inspect the owned container state", err)
				switch strings.TrimSpace(string(running)) {
				case "true":
					_, err = h.docker(ctx, "container", "stop", "--timeout=5", id)
					attempt("container-stop", "stop the owned container", err)
				case "false":
				default:
					const message = "could not prove owned container state"
					attempt("container-state", message, errors.New(message))
				}
			}
			_, err := h.docker(ctx, kind, "rm", id)
			attempt(kind+"-remove", "remove an owned Docker "+kind, err)
		}
	}
	for _, kind := range []string{"container", "volume"} {
		ids, err := h.ownedResources(ctx, kind, drill)
		attempt(kind+"-inventory-unavailable", "verify the owned Docker "+kind+" inventory after removal", err)
		if err != nil {
			w.Residuals = append(w.Residuals, kind+"-inventory-unavailable")
		}
		for _, id := range ids {
			w.Residuals = append(w.Residuals, kind+":"+id)
		}
	}
	if drill == "" {
		if err := h.removeFixtureImage(ctx); err != nil {
			w.Residuals = append(w.Residuals, "image:"+fixtureImage(h))
			attempt("image-remove", "remove and verify the owned fixture image", err)
		}
		if err := h.checkClusterAbsent(ctx); err != nil {
			w.Residuals = append(w.Residuals, "kind:"+h.cluster)
			attempt("kind-absence", "verify the owned kind cluster is absent", err)
		}
	}
	slices.Sort(w.Residuals)
	w.Verified = len(w.Residuals) == 0
	if !w.Verified {
		const message = "J7 cleanup left resources or could not verify absence"
		attempt("verify-absence", message, errors.New(message))
	}
	return w, errors.Join(failures...)
}

func (h fixtureHost) teardown(ctx context.Context, drill string) error {
	w, teardownErr := h.observeTeardown(ctx, drill)
	name := "cleanup.json"
	if drill != "" {
		name = drill + "-cleanup.json"
	}
	// Bootstrap recovery can write an earlier teardown receipt. Leave each
	// attempt intact and atomically publish the last observed inventory.
	tmp, err := os.CreateTemp(h.private, ".cleanup-*.json")
	if err != nil {
		return errors.Join(teardownErr, err)
	}
	src := tmp.Name()
	if err := tmp.Close(); err != nil {
		return errors.Join(teardownErr, err)
	}
	defer os.Remove(src)
	if err := os.Remove(src); err != nil {
		return errors.Join(teardownErr, err)
	}
	if err := writeControllerJSON(src, w); err != nil {
		return errors.Join(teardownErr, err)
	}
	if err := os.Rename(src, filepath.Join(h.private, name)); err != nil {
		return errors.Join(teardownErr, err)
	}
	return errors.Join(teardownErr, syncDirectory(h.private))
}

func (h fixtureHost) removeFixtureImage(ctx context.Context) error {
	problem := func(message string, cause error) error {
		if h.promotion {
			return j10.OperationError(message, cause)
		}
		return cause
	}
	filter := "reference=" + fixtureImage(h)
	list := func() ([]byte, error) { return h.docker(ctx, "image", "ls", "--filter", filter, "--format", "{{.ID}}") }
	raw, err := list()
	if err != nil {
		return problem("list the owned fixture image", err)
	}
	if len(strings.Fields(string(raw))) == 0 {
		return nil
	}
	labels, err := h.docker(ctx, "image", "inspect", "--format", "{{json .Config.Labels}}", fixtureImage(h))
	if err != nil && h.promotion {
		return problem("inspect the fixture image ownership labels", err)
	}
	var inventory map[string]string
	if err != nil || json.Unmarshal(labels, &inventory) != nil ||
		!matchesLabels(inventory, map[string]string{"j7.restore.run": h.runID, "j7.restore.attempt": "1", "j7.restore.campaign": h.campaign}) {
		const message = "fixture application image is not bound to this run"
		return problem(message, errors.New(message))
	}
	if _, err := h.docker(ctx, "image", "rm", fixtureImage(h)); err != nil {
		return problem("remove the owned fixture image", err)
	}
	raw, err = list()
	if err != nil && h.promotion {
		return problem("verify the owned fixture image is absent", err)
	}
	if err != nil || len(strings.Fields(string(raw))) != 0 {
		const message = "fixture image is still present"
		return problem(message, errors.New(message))
	}
	return nil
}

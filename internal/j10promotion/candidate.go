package j10promotion

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"durable-agent-execution-engine/internal/restoreledger"
)

const CandidatePath = "deploy/j10/candidate.json"

var hostedFiles = []string{".github/workflows/j10.yml", "deploy/j10/controller", "deploy/j7/kind.json", "deploy/j7/source-overlay.json",
	"deploy/j7/target-overlay.json", "deploy/j7/workload.json", "deploy/k8s/tools.lock.json", "deploy/runtime-switches.json",
	"experiments/portfolio/postgres-promotion/protocol.md", "go.mod", "go.sum"}
var hostedDirs = []string{"cmd/j10-promotion", "cmd/j7-media", "cmd/runtime", "cmd/dur053-sink", "internal/j10promotion", "internal/j7fences",
	"internal/j7markers", "internal/restoreledger", "internal/invariants", "internal/engine", "internal/state", "internal/api",
	"internal/transport", "internal/effects/k6sink", "internal/k6auth", "internal/k6ingress", "internal/k6receipt", "migrations", "sink-migrations"}

type candidate struct {
	Schema  string            `json:"schema"`
	Runtime map[string]string `json:"runtime_switches"`
	Files   map[string]string `json:"files"`
}

func Candidate(root string) ([]byte, error) {
	c := candidate{Schema: "j10.candidate.v1", Runtime: map[string]string{RelaySwitch: "1"}, Files: map[string]string{}}
	add := func(name string) error {
		rel := filepath.ToSlash(name)
		data, err := readFile(root, name)
		if err != nil {
			return fmt.Errorf("J10 candidate %s: %w", rel, err)
		}
		// The repository stores these text inputs with LF endings. Normalizing
		// keeps a Windows checkout's seal identical to the Linux runner's.
		c.Files[rel] = restoreledger.SHA256(bytes.ReplaceAll(data, []byte("\r\n"), []byte("\n")))
		return nil
	}
	for _, name := range hostedFiles {
		if err := add(filepath.FromSlash(name)); err != nil {
			return nil, err
		}
	}
	for _, prefix := range hostedDirs {
		count := 0
		err := filepath.WalkDir(filepath.Join(root, filepath.FromSlash(prefix)), func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.Type()&fs.ModeSymlink != 0 {
				return errors.New("candidate input is symbolic")
			}
			if d.IsDir() {
				return nil
			}
			if !strings.HasSuffix(path, ".go") && !strings.HasSuffix(path, ".up.sql") {
				return nil
			}
			name, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			count++
			return add(name)
		})
		if err != nil {
			return nil, err
		}
		if count == 0 {
			return nil, fmt.Errorf("candidate input inventory empty at %s", prefix)
		}
	}
	// The approved prerequisite may be absent while tooling and review run.
	reader := filepath.FromSlash("cmd/runtime/relay_mode.go")
	if _, err := os.Lstat(filepath.Join(root, reader)); err == nil {
		if err = add(reader); err != nil {
			return nil, err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	raw, err := json.MarshalIndent(c, "", "  ")
	return append(raw, '\n'), err
}

func CheckCandidate(root string) (string, error) {
	want, err := Candidate(root)
	if err != nil {
		return "", err
	}
	actual, err := readFile(root, filepath.FromSlash(CandidatePath))
	if err != nil || !bytes.Equal(want, actual) {
		return "", errors.New("J10_CANDIDATE: candidate differs from tracked inputs; run the reseal command")
	}
	return restoreledger.SHA256(actual), nil
}

func ResealCandidate(root string) error {
	data, err := Candidate(root)
	if err != nil {
		return err
	}
	path := filepath.Join(root, filepath.FromSlash(CandidatePath))
	if info, err := os.Lstat(path); err == nil && !info.Mode().IsRegular() {
		return errors.New("candidate destination is not a regular file")
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".candidate-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	_, writeErr := tmp.Write(data)
	if err = errors.Join(writeErr, tmp.Sync(), tmp.Close()); err != nil {
		return err
	}
	if err = os.Chmod(tmp.Name(), 0644); err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		return err
	}
	parent, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	return errors.Join(syncReportDirectory(parent), parent.Close())
}

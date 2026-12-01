package j10promotion

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"durable-agent-execution-engine/internal/invariants"
	"durable-agent-execution-engine/internal/j7markers"
	"durable-agent-execution-engine/internal/restoreledger"
)

var inputFiles = []string{"policy.json", "topology.json", "marker-plan.json", "ack.jsonl", "wal.json", "phases.json",
	"visibility.json", "fences.json", "effects.json", "engine.json"}

const maxInputBytes = 32 << 20

type manifest struct {
	Schema string            `json:"schema"`
	Files  map[string]string `json:"files"`
}
type PromotionClock struct {
	AtNS int64     `json:"monotonic_ns"`
	UTC  time.Time `json:"utc"`
}
type Engine struct {
	Schema  string           `json:"schema"`
	Markers invariants.Trace `json:"markers"`
	Probe   invariants.Trace `json:"probe"`
}
type evidence struct {
	policy   Policy
	topology Topology
	plan     j7markers.Plan
	journal  restoreledger.Report
	wal      WAL
	phases   Phases
	visible  Visibility
	fences   Fences
	effects  Effects
	engine   Engine
	digests  map[string]string
}

func readObject(data []byte, v any) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(v); err != nil {
		return err
	}
	if decoder.Decode(new(any)) != io.EOF {
		return errors.New("expected one JSON object")
	}
	return nil
}
func readFile(dir, name string) ([]byte, error) {
	file := filepath.Join(dir, name)
	info, err := os.Lstat(file)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() <= 0 || info.Size() > maxInputBytes {
		return nil, errors.New("expected a bounded regular input file")
	}
	f, err := os.Open(file)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	actual, err := f.Stat()
	if err != nil || !os.SameFile(info, actual) {
		return nil, errors.New("evidence identity changed during open")
	}
	data, err := io.ReadAll(io.LimitReader(f, maxInputBytes+1))
	if err != nil || len(data) > maxInputBytes || len(data) == 0 {
		return nil, errors.New("could not read the complete bounded evidence file")
	}
	return data, nil
}

// Manifest builds the canonical allowlisted inventory without copying inputs or
// writing files. Its output must be retained independently of the bundle.
func Manifest(dir string) ([]byte, error) {
	files := make(map[string]string, len(inputFiles))
	for _, name := range inputFiles {
		data, err := readFile(dir, name)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", name, err)
		}
		files[name] = restoreledger.SHA256(data)
	}
	return json.Marshal(manifest{"j10.index.v1", files})
}

func openEvidence(dir, expected string) (evidence, error) {
	var e evidence
	dir = filepath.Clean(dir)
	actual, err := filepath.EvalSymlinks(dir)
	if err != nil || !filepath.IsAbs(dir) || actual != dir {
		return e, errors.New("J10 evidence requires an absolute directory without symbolic links")
	}
	index, err := readFile(dir, "index.json")
	if err != nil {
		return e, err
	}
	if !restoreledger.IsSHA256(expected) || restoreledger.SHA256(index) != expected {
		return e, errors.New("index does not match its independent seal")
	}
	var m manifest
	if err := readObject(index, &m); err != nil {
		return e, fmt.Errorf("invalid evidence index: %w", err)
	}
	if m.Schema != "j10.index.v1" || len(m.Files) != len(inputFiles) {
		return e, errors.New("unexpected J10 evidence inventory")
	}
	e.digests = m.Files
	targets := map[string]any{"policy.json": &e.policy, "topology.json": &e.topology, "marker-plan.json": &e.plan,
		"wal.json": &e.wal, "phases.json": &e.phases, "visibility.json": &e.visible, "fences.json": &e.fences,
		"effects.json": &e.effects, "engine.json": &e.engine}
	for _, name := range inputFiles {
		raw, err := readFile(dir, name)
		if err != nil {
			return e, fmt.Errorf("%s: %w", name, err)
		}
		if !restoreledger.IsSHA256(m.Files[name]) || restoreledger.SHA256(raw) != m.Files[name] {
			return e, fmt.Errorf("J10 input digest differs: %s", name)
		}
		if name == "engine.json" {
			value, decodeErr := decodeValue(raw)
			if decodeErr != nil || !inspectValue(value, false) {
				return e, errors.New("engine.json contains unpublishable or malformed evidence")
			}
		}
		if name == "ack.jsonl" {
			e.journal, err = restoreledger.Read(bytes.NewReader(raw), m.Files[name], false)
		} else {
			err = readObject(raw, targets[name])
		}
		if err != nil {
			return e, fmt.Errorf("%s: %w", name, err)
		}
	}
	return e, nil
}

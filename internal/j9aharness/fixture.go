// Package j9aharness implements the registered relay comparison and its replay.
package j9aharness

import (
	"archive/zip"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"time"
)

const (
	FixtureWorkflows = 600
	FixtureRows      = FixtureWorkflows * 6
	GridArchiveSHA   = "70c61feb4504e2ed26ed6c0a02b74ba456c13fce75e792178d865e10e79a7ebc"
	GridManifestSHA  = "4bc691961defc24b24eb11a90353b3fb15184f751891352253e6e3f136148cce"
	GridArchiveURL   = "https://github.com/XiaoyunYin/Distributed-Durable-Workflow-Engine/releases/download/j2-load-envelope-v1-evidence/j2-load-envelope-v1--r46167877628--a1--job-1--grid-A--artifact-15272458585.zip"
)

type Event struct {
	ID        string          `json:"event_id"`
	Workflow  string          `json:"workflow_id"`
	Type      string          `json:"event_type"`
	Topic     string          `json:"topic"`
	Revision  int64           `json:"aggregate_revision"`
	CreatedAt time.Time       `json:"created_at"`
	Payload   json.RawMessage `json:"payload"`
	Version   int             `json:"schema_version"`
	Trace     string          `json:"traceparent"`
}

type ManifestRow struct {
	ID         string    `json:"event_id"`
	Type       string    `json:"event_type"`
	Topic      string    `json:"topic"`
	Revision   int64     `json:"aggregate_revision"`
	PayloadSHA string    `json:"payload_sha256"`
	CreatedAt  time.Time `json:"created_at"`
}

type Fixture struct {
	SourceSHA   string            `json:"source_archive_sha256"`
	Definitions []json.RawMessage `json:"definitions"`
	Workflows   []json.RawMessage `json:"workflows"`
	Events      []Event           `json:"events"`
	Manifest    []ManifestRow     `json:"ordered_manifest"`
}

func fileSHA(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	_, err = io.Copy(h, f)
	return hex.EncodeToString(h.Sum(nil)), err
}

func rowDigest(data []byte) string { return fmt.Sprintf("%x", sha256.Sum256(data)) }

func payloadDigest(data []byte) (string, error) {
	d := json.NewDecoder(bytes.NewReader(data))
	d.UseNumber()
	var value any
	if err := d.Decode(&value); err != nil {
		return "", err
	}
	data, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	return rowDigest(data), nil
}

func readMember(z *zip.ReadCloser, name string, v any) error {
	var file *zip.File
	for _, item := range z.File {
		if item.Name == name {
			if file != nil {
				return fmt.Errorf("duplicate J2 member %s", name)
			}
			file = item
		}
	}
	if file == nil || file.UncompressedSize64 > 150*1024*1024 {
		return fmt.Errorf("missing or oversized J2 member %s", name)
	}
	f, err := file.Open()
	if err != nil {
		return err
	}
	defer f.Close()
	return json.NewDecoder(f).Decode(v)
}

type sourceWorkflow struct {
	ID         string `json:"workflow_id"`
	State      string `json:"state"`
	Definition string `json:"definition_id"`
	Version    int    `json:"definition_version"`
}

type sourceDefinition struct {
	ID      string `json:"definition_id"`
	Version int    `json:"version"`
}

// FixtureFromGrid selects the first 600 independently reconciled workflow IDs
// in the accepted J2 job-1 A cell. The registered archive hash binds the inputs.
func FixtureFromGrid(path string) (Fixture, error) {
	digest, err := fileSHA(path)
	if err != nil {
		return Fixture{}, err
	}
	if digest != GridArchiveSHA {
		return Fixture{}, errors.New("grid-A evidence differs from the registered J2 archive")
	}
	z, err := zip.OpenReader(path)
	if err != nil {
		return Fixture{}, err
	}
	defer z.Close()
	var drain struct {
		Status      string `json:"status"`
		Admitted    int    `json:"admitted"`
		Succeeded   int    `json:"succeeded"`
		Claimed     int    `json:"claimed"`
		Unpublished int    `json:"unpublished"`
	}
	if err := readMember(z, "drain-result.json", &drain); err != nil {
		return Fixture{}, err
	}
	if drain.Status != "PASS" || drain.Admitted != 5138 || drain.Succeeded != 5138 ||
		drain.Claimed != 0 || drain.Unpublished != 0 {
		return Fixture{}, errors.New("source is not the checked J2 grid-A drain")
	}
	var phases []struct {
		ID string `json:"workflow_id"`
	}
	if err := readMember(z, "phase-rows.json", &phases); err != nil {
		return Fixture{}, err
	}
	if len(phases) != drain.Succeeded {
		return Fixture{}, errors.New("phase rows differ from the reconciled population")
	}
	ids := make([]string, 0, len(phases))
	for _, phase := range phases {
		ids = append(ids, phase.ID)
	}
	slices.Sort(ids)
	if ids[0] == "" || len(slices.Compact(slices.Clone(ids))) != len(ids) {
		return Fixture{}, errors.New("invalid or repeated reconciled workflow identity")
	}
	selected := make(map[string]bool, FixtureWorkflows)
	for _, id := range ids[:FixtureWorkflows] {
		selected[id] = true
	}
	var cut struct {
		Snapshot map[string]struct {
			Rows []json.RawMessage `json:"rows"`
		} `json:"Snapshot"`
	}
	if err := readMember(z, "snapshot.json", &cut); err != nil {
		return Fixture{}, err
	}
	fixture, err := makeFixture(cut.Snapshot["engine.workflow_definitions"].Rows,
		cut.Snapshot["engine.workflow_executions"].Rows, cut.Snapshot["engine.outbox"].Rows, selected)
	if err != nil {
		return Fixture{}, err
	}
	if err := requireManifestDigest(fixture.Manifest, GridManifestSHA); err != nil {
		return Fixture{}, err
	}
	return fixture, nil
}

func requireManifestDigest(rows []ManifestRow, digest string) error {
	data, err := json.Marshal(rows)
	if err != nil {
		return err
	}
	if rowDigest(data) != digest {
		return errors.New("ordered claimable manifest differs from the sealed fixture")
	}
	return nil
}

func makeFixture(defs, workflows, outbox []json.RawMessage, selected map[string]bool) (Fixture, error) {
	fixture := Fixture{SourceSHA: GridArchiveSHA}
	needed := map[sourceDefinition]bool{}
	for _, raw := range workflows {
		var wf sourceWorkflow
		if err := json.Unmarshal(raw, &wf); err != nil {
			return Fixture{}, err
		}
		if !selected[wf.ID] {
			continue
		}
		if wf.State != "SUCCEEDED" {
			return Fixture{}, fmt.Errorf("fixture workflow %q is not reconciled", wf.ID)
		}
		fixture.Workflows = append(fixture.Workflows, raw)
		needed[sourceDefinition{wf.Definition, wf.Version}] = true
	}
	for _, raw := range defs {
		var def sourceDefinition
		if err := json.Unmarshal(raw, &def); err != nil {
			return Fixture{}, err
		}
		if needed[def] {
			fixture.Definitions = append(fixture.Definitions, raw)
			delete(needed, def)
		}
	}
	if len(needed) != 0 || len(fixture.Workflows) != FixtureWorkflows {
		return Fixture{}, errors.New("fixture workflow or definition population differs")
	}
	seen, population := map[string]bool{}, map[string]int{}
	for _, raw := range outbox {
		var row struct {
			Event
			State     string     `json:"publish_state"`
			Published *time.Time `json:"published_at"`
		}
		if err := json.Unmarshal(raw, &row); err != nil {
			return Fixture{}, err
		}
		if !selected[row.Workflow] {
			continue
		}
		if row.ID == "" || seen[row.ID] || row.State != "PUBLISHED" || row.Published == nil ||
			row.CreatedAt.IsZero() || row.Type == "" || row.Topic == "" {
			return Fixture{}, fmt.Errorf("invalid source outbox row %q", row.ID)
		}
		seen[row.ID] = true
		population[row.Workflow]++
		row.CreatedAt = row.CreatedAt.UTC()
		fixture.Events = append(fixture.Events, row.Event)
	}
	for id := range selected {
		if population[id] != 6 {
			return Fixture{}, fmt.Errorf("workflow %q has %d source outbox rows", id, population[id])
		}
	}
	slices.SortFunc(fixture.Events, func(a, b Event) int {
		if order := a.CreatedAt.Compare(b.CreatedAt); order != 0 {
			return order
		}
		if a.ID < b.ID {
			return -1
		}
		if a.ID > b.ID {
			return 1
		}
		return 0
	})
	for _, e := range fixture.Events {
		digest, err := payloadDigest(e.Payload)
		if err != nil {
			return Fixture{}, err
		}
		fixture.Manifest = append(fixture.Manifest, ManifestRow{
			e.ID, e.Type, e.Topic, e.Revision, digest, e.CreatedAt,
		})
	}
	return fixture, nil
}

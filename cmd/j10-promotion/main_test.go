package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"durable-agent-execution-engine/internal/j10promotion"
)

func TestDryRunWithoutDockerAndAdmissionClosed(t *testing.T) {
	root := t.TempDir()
	tools := filepath.Join(root, "deploy", "k8s")
	if err := os.MkdirAll(tools, 0700); err != nil {
		t.Fatal(err)
	}
	image := `{"postgres":"postgres:18.6-bookworm@sha256:` + strings.Repeat("a", 64) + `"}`
	if err := os.WriteFile(filepath.Join(tools, "tools.lock.json"), []byte(image), 0600); err != nil {
		t.Fatal(err)
	}
	var b bytes.Buffer
	if err := run([]string{"dry-run", "--root", root}, &b); err != nil {
		t.Fatal(err)
	}
	var p dryPlan
	if err := json.Unmarshal(b.Bytes(), &p); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(p.Admission, "J9A_ADMISSION:") || p.Cap != 350 || p.QualificationForecast != 115 ||
		p.MeasurementForecast != 315 || len(p.Qualification) != 2 || len(p.Measurement) != 10 ||
		p.Measurement[9].Relay[j10promotion.RelaySwitch] != "1" {
		t.Fatal(p)
	}
	if p.LostTakeoverForecast != 115 || len(p.LostTakeover) != 2 ||
		!reflect.DeepEqual(p.LostTakeover, p.Measurement[8:]) ||
		p.LostTakeover[0].Cell.ID != "lost-different" || p.LostTakeover[1].Cell.ID != "lost-same" {
		t.Fatalf("lost-takeover dry run has forecast %d and %d cells, expected the two registered lost-takeover plans", p.LostTakeoverForecast, len(p.LostTakeover))
	}
	if err := run([]string{"admit", "--root", root}, &b); err == nil || !strings.HasPrefix(err.Error(), "J9A_ADMISSION:") {
		t.Fatal(err)
	}
}

func TestVerifyRequiresAnIndependentSeal(t *testing.T) {
	var b bytes.Buffer
	if err := run([]string{"verify-drill", "--dir", t.TempDir()}, &b); err == nil {
		t.Fatal("unsealed inputs were admitted")
	}
	var v j10promotion.Verdict
	if err := json.Unmarshal(b.Bytes(), &v); err != nil || v.Status != "INVALID" {
		t.Fatal(b.String(), err)
	}
}

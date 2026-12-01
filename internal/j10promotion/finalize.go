package j10promotion

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"

	"durable-agent-execution-engine/internal/j7markers"
	"durable-agent-execution-engine/internal/restoreledger"
)

// Inputs are the final structured observations. The ledger was opened before
// the first offer and already binds policy, topology, and the marker plan.
type Inputs struct {
	Policy   Policy
	Topology Topology
	Plan     j7markers.Plan
	WAL      WAL
	Phases   Phases
	Visible  Visibility
	Fences   Fences
	Effects  Effects
	Engine   Engine
}

func StartLedger(dir string, h restoreledger.Header, policy Policy, t Topology, plan j7markers.Plan) (*restoreledger.Writer, error) {
	var err error
	if h.MarkersSHA256, err = plan.Digest(); err != nil {
		return nil, err
	}
	for _, x := range []struct {
		name   string
		value  any
		digest *string
	}{
		{"policy.json", policy, &h.PolicySHA256}, {"topology.json", t, &h.TopologySHA256}, {"marker-plan.json", plan, &h.WorkloadSHA256},
	} {
		*x.digest, err = writeInput(dir, x.name, x.value)
		if err != nil {
			return nil, err
		}
	}
	return restoreledger.Create(filepath.Join(dir, "ack.jsonl"), h)
}

func Finalize(dir string, ledger *restoreledger.Writer, in Inputs) (Verdict, string, error) {
	work := evidence{policy: in.Policy, topology: in.Topology, plan: in.Plan, wal: in.WAL, phases: in.Phases, visible: in.Visible,
		fences: in.Fences, effects: in.Effects, engine: in.Engine, digests: map[string]string{}, journal: restoreledger.Report{Header: ledger.Header()}}
	for _, x := range []struct {
		name  string
		value any
	}{
		{"wal.json", in.WAL}, {"phases.json", in.Phases}, {"visibility.json", in.Visible}, {"fences.json", in.Fences}, {"effects.json", in.Effects}, {"engine.json", in.Engine},
	} {
		digest, err := writeInput(dir, x.name, x.value)
		if err != nil {
			return Verdict{}, "", err
		}
		work.digests[x.name] = digest
	}
	for _, w := range work.witnesses() {
		if err := ledger.RecordWitness(w); err != nil {
			return Verdict{}, "", err
		}
	}
	if _, err := ledger.Seal(); err != nil {
		return Verdict{}, "", err
	}
	data, err := Manifest(dir)
	if err != nil {
		return Verdict{}, "", err
	}
	if err = writeBytes(filepath.Join(dir, "index.json"), data); err != nil {
		return Verdict{}, "", err
	}
	seal := restoreledger.SHA256(data)
	v, err := Verify(dir, seal)
	return v, seal, err
}

func writeInput(dir, name string, v any) (string, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	return restoreledger.SHA256(raw), writeBytes(filepath.Join(dir, name), raw)
}
func writeBytes(path string, raw []byte) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	_, err = f.Write(raw)
	return errors.Join(err, f.Sync(), f.Close())
}

// RetainBundle checks all digests again and copies only the public inventory.
// Private tokens, DSNs, media, and logs are outside this allowlist.
func RetainBundle(src, dst, seal string) error {
	if _, err := openEvidence(src, seal); err != nil {
		return err
	}
	if err := os.Mkdir(dst, 0700); err != nil {
		return err
	}
	for _, name := range append(append([]string{}, inputFiles...), "index.json") {
		raw, err := readFile(src, name)
		if err != nil {
			return err
		}
		if err = writeBytes(filepath.Join(dst, name), raw); err != nil {
			return err
		}
	}
	_, err := openEvidence(dst, seal)
	return err
}

// RetainLedgerPrefix exports only successfully parsed client observations.
func RetainLedgerPrefix(src, dst string) error {
	raw, err := readFile(filepath.Dir(src), filepath.Base(src))
	if err != nil {
		return err
	}
	report, err := restoreledger.Read(bytes.NewReader(raw), "", true)
	if err != nil {
		return err
	}
	return writeBytes(dst+"-"+report.Digest+".jsonl", raw)
}

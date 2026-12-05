package j8release

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"debug/buildinfo"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

const ReplaySource = "bd5664f660a4f23a1b239edc4bd484c6ea1c54d8"
const ReplayFile = "j8-offline-replay-linux-amd64.tar.gz"
const replayTrace = "experiments/m5/traces/F01-response-loss-seed11.jsonl"
const replaySnapshot = "experiments/m5/durable/F01-response-loss-seed11.json"
const traceSHA = "42a94b548191cbbccdb6014674f175f01c8588601f2641f309ad7b0760885922"
const snapshotSHA = "3a4c0d3672e4cfc7af07917af5fa70efa4a69ab54f19d2bfdb46ce5eea2c1235"

var replayFailures = []string{
	"outbox event references unknown workflow: 83ebf40e-cee6-4603-b63a-d30878e14730",
	"submission boundary has no durable submission: m5-fixture-F01-response-loss-c7e0ea1bce5047559512f80c14c69e3d-11",
}

type replayMember struct {
	Name, SHA256 string
	Executable   bool
}
type replayManifest struct {
	Source, Toolchain string
	Members           []replayMember
}
type ReplayVerdict struct {
	Valid      bool
	Runs       int
	Violations []string
}

func CheckReplayVerdicts(positive, negative ReplayVerdict) error {
	if !positive.Valid || positive.Runs != 1 || len(positive.Violations) != 0 ||
		negative.Valid || negative.Runs != 1 || !slices.Equal(negative.Violations, replayFailures) {
		return errors.New("unexpected F01 offline replay verdicts")
	}
	return nil
}

func BuildReplay(root, verifier, output string) error {
	trace, err := os.ReadFile(filepath.Join(root, replayTrace))
	if err != nil || digestOf(trace) != "sha256:"+traceSHA {
		return errors.New("historical trace digest mismatch")
	}
	raw, err := os.ReadFile(filepath.Join(root, replaySnapshot))
	if err != nil || digestOf(raw) != "sha256:"+snapshotSHA {
		return errors.New("historical snapshot digest mismatch")
	}
	var snapshot map[string]json.RawMessage
	if err := json.Unmarshal(raw, &snapshot); err != nil {
		return err
	}
	var rows []json.RawMessage
	if err := json.Unmarshal(snapshot["Submissions"], &rows); err != nil || len(rows) != 1 {
		return errors.New("expected the original single submission")
	}
	snapshot["Submissions"] = json.RawMessage("[]")
	mutant, err := json.Marshal(snapshot)
	if err != nil {
		return err
	}
	binary, err := os.ReadFile(verifier)
	if err != nil {
		return err
	}
	info, err := buildinfo.Read(bytes.NewReader(binary))
	if err != nil || info.GoVersion != "go1.27.4" || info.Path != "durable-agent-execution-engine/cmd/fault-checker" {
		return errors.New("unexpected replay verifier build")
	}
	settings := map[string]string{}
	for _, s := range info.Settings {
		settings[s.Key] = s.Value
	}
	if settings["GOOS"] != "linux" || settings["GOARCH"] != "amd64" || settings["CGO_ENABLED"] != "0" || settings["-tags"] != "" {
		return errors.New("expected an untagged static linux/amd64 verifier")
	}
	expected, _ := json.MarshalIndent(map[string]ReplayVerdict{"positive": {Valid: true, Runs: 1}, "negative": {Runs: 1, Violations: replayFailures}}, "", "  ")
	payload := map[string][]byte{
		"README":                               []byte(replayREADME),
		"fault-checker":                        binary,
		"fixtures/F01.jsonl":                   trace,
		"fixtures/F01.json":                    raw,
		"fixtures/F01-missing-submission.json": mutant,
		"expected.json":                        append(expected, '\n'),
	}
	inventory := replayManifest{Source: ReplaySource, Toolchain: "go1.27.4"}
	for name, body := range payload {
		inventory.Members = append(inventory.Members, replayMember{name, strings.TrimPrefix(digestOf(body), "sha256:"), name == "fault-checker"})
	}
	slices.SortFunc(inventory.Members, func(a, b replayMember) int { return strings.Compare(a.Name, b.Name) })
	inventoryJSON, _ := json.MarshalIndent(inventory, "", "  ")
	payload["inventory.json"] = append(inventoryJSON, '\n')
	var checksums strings.Builder
	for _, member := range inventory.Members {
		fmt.Fprintf(&checksums, "%s  %s\n", member.SHA256, member.Name)
	}
	fmt.Fprintf(&checksums, "%s  inventory.json\n", strings.TrimPrefix(digestOf(payload["inventory.json"]), "sha256:"))
	payload["SHA256SUMS"] = []byte(checksums.String())
	f, err := os.Create(output)
	if err != nil {
		return err
	}
	zip := gzip.NewWriter(f)
	tarWriter := tar.NewWriter(zip)
	var names []string
	for name := range payload {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		mode := int64(0644)
		if name == "fault-checker" {
			mode = 0755
		}
		b := payload[name]
		if err := tarWriter.WriteHeader(&tar.Header{Name: name, Mode: mode, Size: int64(len(b)), Typeflag: tar.TypeReg, Format: tar.FormatUSTAR}); err != nil {
			_ = f.Close()
			return err
		}
		if _, err := tarWriter.Write(b); err != nil {
			_ = f.Close()
			return err
		}
	}
	if err := errors.Join(tarWriter.Close(), zip.Close(), f.Close()); err != nil {
		return err
	}
	sum, err := FileSHA(output)
	if err != nil {
		return err
	}
	return os.WriteFile(output+".sha256", fmt.Appendf(nil, "%s  %s\n", sum, filepath.Base(output)), 0644)
}

// ExtractReplay rejects unexpected paths and duplicates and verifies the outer,
// inventory and member checksums before writing to a newly created directory.
func ExtractReplay(archive, output string) error {
	sum, err := FileSHA(archive)
	sidecar, readErr := os.ReadFile(archive + ".sha256")
	if err != nil || readErr != nil || string(sidecar) != fmt.Sprintf("%s  %s\n", sum, filepath.Base(archive)) {
		return errors.New("offline archive checksum mismatch")
	}
	f, err := os.Open(archive)
	if err != nil {
		return err
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		return err
	}
	defer gz.Close()
	t := tar.NewReader(gz)
	payload := map[string][]byte{}
	names := []string{"README", "fault-checker", "fixtures/F01.jsonl", "fixtures/F01.json", "fixtures/F01-missing-submission.json", "expected.json", "inventory.json", "SHA256SUMS"}
	for {
		h, err := t.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		if !slices.Contains(names, h.Name) || payload[h.Name] != nil || h.Typeflag != tar.TypeReg || h.Size <= 0 || h.Size > 64<<20 {
			return errors.New("unsafe replay archive member")
		}
		b, err := io.ReadAll(t)
		if err != nil {
			return err
		}
		payload[h.Name] = b
	}
	if _, err := io.Copy(io.Discard, gz); err != nil {
		return err
	}
	if len(payload) != len(names) {
		return errors.New("incomplete replay archive")
	}
	var inventory replayManifest
	if json.Unmarshal(payload["inventory.json"], &inventory) != nil || inventory.Source != ReplaySource ||
		inventory.Toolchain != "go1.27.4" || len(inventory.Members) != len(names)-2 {
		return errors.New("invalid replay inventory")
	}
	if digestOf(payload["fixtures/F01.jsonl"]) != "sha256:"+traceSHA || digestOf(payload["fixtures/F01.json"]) != "sha256:"+snapshotSHA {
		return errors.New("replay fixtures differ from the registered originals")
	}
	var checksums strings.Builder
	seen := map[string]bool{}
	for _, m := range inventory.Members {
		body := payload[m.Name]
		if body == nil || seen[m.Name] || m.Name == "inventory.json" || m.Name == "SHA256SUMS" ||
			"sha256:"+m.SHA256 != digestOf(body) || m.Executable != (m.Name == "fault-checker") {
			return errors.New("replay member checksum or identity mismatch")
		}
		seen[m.Name] = true
		fmt.Fprintf(&checksums, "%s  %s\n", m.SHA256, m.Name)
	}
	fmt.Fprintf(&checksums, "%s  inventory.json\n", strings.TrimPrefix(digestOf(payload["inventory.json"]), "sha256:"))
	if checksums.String() != string(payload["SHA256SUMS"]) {
		return errors.New("replay checksum manifest mismatch")
	}
	if err := os.Mkdir(output, 0755); err != nil {
		return err
	}
	if err := os.Mkdir(filepath.Join(output, "fixtures"), 0755); err != nil {
		return err
	}
	for name, body := range payload {
		mode := os.FileMode(0644)
		if name == "fault-checker" {
			mode = 0755
		}
		if err := os.WriteFile(filepath.Join(output, name), body, mode); err != nil {
			return err
		}
	}
	return nil
}

const replayREADME = "Historical M5 F01 response-loss seed 11, corrected snapshot accepted in review Round 50.\n" +
	"Verifier source: " + ReplaySource + " (Go 1.27.4, static Linux/amd64).\n" +
	"Verify the public SHA-256 sidecar before extraction, then check SHA256SUMS.\n" +
	"Disable networking before running either case.\n" +
	"./fault-checker -offline -trace fixtures/F01.jsonl -durable-trace fixtures/F01.json\n" +
	"./fault-checker -offline -trace fixtures/F01.jsonl -durable-trace fixtures/F01-missing-submission.json\n" +
	"Expected exits: 0 for the original and 1 for the single-submission deletion. See expected.json.\n"

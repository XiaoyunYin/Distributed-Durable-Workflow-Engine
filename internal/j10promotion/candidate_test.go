package j10promotion

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func candidateTree(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	put := func(name, body string) {
		path := filepath.Join(root, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range hostedFiles {
		put(name, "input "+name+"\n")
	}
	for _, dir := range hostedDirs {
		suffix := ".go"
		if dir == "migrations" || dir == "sink-migrations" {
			suffix = ".up.sql"
		}
		put(dir+"/a"+suffix, "package a // "+dir+"\n")
		put(dir+"/nested/b"+suffix, "package b // "+dir+"\n")
	}
	return root
}

func TestCandidateResealAndCheckAreExact(t *testing.T) {
	root := candidateTree(t)
	if _, err := CheckCandidate(root); err == nil || !strings.Contains(err.Error(), "J10_CANDIDATE") {
		t.Fatal("unsealed tree was accepted", err)
	}
	if err := os.MkdirAll(filepath.Join(root, "deploy", "j10"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := ResealCandidate(root); err != nil {
		t.Fatal(err)
	}
	digest, err := CheckCandidate(root)
	if err != nil || len(digest) != 64 {
		t.Fatal(digest, err)
	}
	raw, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(CandidatePath)))
	if err != nil {
		t.Fatal(err)
	}
	var c candidate
	if err = json.Unmarshal(raw, &c); err != nil || c.Schema != "j10.candidate.v1" || c.Runtime[RelaySwitch] != "1" || len(c.Files) < len(hostedFiles)+2*len(hostedDirs) {
		t.Fatal(c, err)
	}
	if bytes.Contains(raw, []byte("\r")) || !bytes.HasSuffix(raw, []byte("}\n")) {
		t.Fatal("candidate must use LF endings")
	}
	// Resealing an unchanged tree is idempotent.
	if err = ResealCandidate(root); err != nil {
		t.Fatal(err)
	}
	again, err := CheckCandidate(root)
	if err != nil || again != digest {
		t.Fatal(again, err)
	}
}

func TestCandidateRejectsEveryChangedOrAddedInput(t *testing.T) {
	root := candidateTree(t)
	if err := os.MkdirAll(filepath.Join(root, "deploy", "j10"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := ResealCandidate(root); err != nil {
		t.Fatal(err)
	}
	var names []string
	names = append(names, hostedFiles...)
	for _, dir := range hostedDirs {
		suffix := ".go"
		if dir == "migrations" || dir == "sink-migrations" {
			suffix = ".up.sql"
		}
		names = append(names, dir+"/a"+suffix, dir+"/nested/b"+suffix)
	}
	for _, name := range names {
		path := filepath.Join(root, filepath.FromSlash(name))
		original, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(path, append(original, ' '), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err = CheckCandidate(root); err == nil {
			t.Fatalf("changed %s was accepted", name)
		}
		if err = os.WriteFile(path, original, 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err = CheckCandidate(root); err != nil {
			t.Fatalf("restoring %s did not restore the seal: %v", name, err)
		}
	}
	for _, name := range []string{"cmd/runtime/new.go", "migrations/000099_extra.up.sql", "internal/j10promotion/extra_test.go"} {
		path := filepath.Join(root, filepath.FromSlash(name))
		if err := os.WriteFile(path, []byte("extra\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := CheckCandidate(root); err == nil {
			t.Fatalf("added %s was accepted", name)
		}
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
	}
	// Non-Go, non-migration files in a covered directory are outside the seal.
	if err := os.WriteFile(filepath.Join(root, "cmd", "runtime", "notes.txt"), []byte("n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := CheckCandidate(root); err != nil {
		t.Fatal(err)
	}
}

func TestCandidateBindsTheReviewedRelayReaderOnceItExists(t *testing.T) {
	root := candidateTree(t)
	if err := os.MkdirAll(filepath.Join(root, "deploy", "j10"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := ResealCandidate(root); err != nil {
		t.Fatal(err)
	}
	reader := filepath.Join(root, "cmd", "runtime", "relay_mode.go")
	if err := os.WriteFile(reader, []byte("package main\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	// relay_mode.go sits in a covered directory, so adding it already breaks
	// the seal, and sealing again records it.
	if _, err := CheckCandidate(root); err == nil {
		t.Fatal("a newly admitted relay reader did not invalidate the seal")
	}
	if err := ResealCandidate(root); err != nil {
		t.Fatal(err)
	}
	if _, err := CheckCandidate(root); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(reader, []byte("package main // changed\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := CheckCandidate(root); err == nil {
		t.Fatal("changed relay reader was accepted")
	}
}

func TestCandidateIgnoresCheckoutLineEndings(t *testing.T) {
	root := candidateTree(t)
	if err := os.MkdirAll(filepath.Join(root, "deploy", "j10"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := ResealCandidate(root); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"go.mod", "go.sum"} {
		path := filepath.Join(root, name)
		original, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(path, bytes.ReplaceAll(original, []byte("\n"), []byte("\r\n")), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := CheckCandidate(root); err != nil {
		t.Fatal("a CRLF checkout changed the sealed identity: ", err)
	}
}

func TestCandidateRefusesIncompleteInventory(t *testing.T) {
	root := candidateTree(t)
	if err := os.RemoveAll(filepath.Join(root, "sink-migrations")); err != nil {
		t.Fatal(err)
	}
	if err := ResealCandidate(root); err == nil {
		t.Fatal("candidate was sealed without its sink migration inventory")
	}
	root = candidateTree(t)
	if err := os.Remove(filepath.Join(root, "go.sum")); err != nil {
		t.Fatal(err)
	}
	if err := ResealCandidate(root); err == nil {
		t.Fatal("candidate was sealed without go.sum")
	}
}

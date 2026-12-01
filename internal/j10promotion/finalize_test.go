package j10promotion

import (
	"os"
	"path/filepath"
	"testing"
)

func TestRetainedBundleReplaysAndExcludesPrivateInputs(t *testing.T) {
	f := newFixture(t, Cells(false)[8], true, false, false)
	raw := t.TempDir()
	seal := f.bundle(raw)
	f.write(raw, "lost-claim-token", []byte("retained privately"))
	public := filepath.Join(t.TempDir(), "retained")
	if err := RetainBundle(raw, public, seal); err != nil {
		t.Fatal(err)
	}
	v, err := Verify(public, seal)
	if err != nil || v.Status != "PASS" {
		t.Fatal(v, err)
	}
	if _, err = os.Stat(filepath.Join(public, "lost-claim-token")); !os.IsNotExist(err) {
		t.Fatal("private credential was copied")
	}
	files, err := os.ReadDir(public)
	if err != nil || len(files) != len(inputFiles)+1 {
		t.Fatal(files, err)
	}
	f.write(raw, "engine.json", []byte("{ }"))
	bad := filepath.Join(t.TempDir(), "invalid")
	if err := RetainBundle(raw, bad, seal); err == nil {
		t.Fatal("tampered public input was published")
	}
	if _, err = os.Stat(bad); !os.IsNotExist(err) {
		t.Fatal("publication began before input verification")
	}
}

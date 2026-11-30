package main

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"durable-agent-execution-engine/internal/restoreledger"
)

func TestControllerBindsOrphanTargetFromExactKindInspect(t *testing.T) {
	private := filepath.Clean(t.TempDir())
	source, isolated, target := strings.Repeat("1", 64), strings.Repeat("2", 64), strings.Repeat("3", 64)
	d := liveDrill{
		media:    stageFiles{ConfigRoot: private, Restore: testDigest},
		db:       drillDatabases{ids: map[string]string{sourceRole: source, targetRole: target}},
		restored: restoreReceipt{TargetID: isolated},
	}
	d.h.run = func(_ context.Context, program string, args ...string) ([]byte, error) {
		want := []string{"--host=unix:///var/run/docker.sock", "container", "inspect", "--format",
			`{{(index .NetworkSettings.Networks "kind").IPAddress}}`, target}
		if program != "docker" || !slices.Equal(args, want) {
			t.Fatalf("inspect argv got %q %q, want docker %q", program, args, want)
		}
		return []byte("172.18.0.3\n"), nil
	}
	if err := d.bindOrphanTarget(t.Context()); err != nil {
		t.Fatal(err)
	}
	var got orphanTargetBinding
	if _, err := readFaultJSON(d.media.config("orphan-target"), &got); err != nil ||
		!got.valid(testDigest, source, isolated) || got.ContainerID != target || got.KindAddress != "172.18.0.3" {
		t.Fatalf("unexpected reopened target binding %+v: %v", got, err)
	}
	for _, invalid := range []orphanTargetBinding{
		{ContainerID: source, KindAddress: got.KindAddress, RestoreSHA: got.RestoreSHA},
		{ContainerID: isolated, KindAddress: got.KindAddress, RestoreSHA: got.RestoreSHA},
		{ContainerID: target, KindAddress: "0.0.0.0", RestoreSHA: got.RestoreSHA},
		{ContainerID: target, KindAddress: got.KindAddress, RestoreSHA: strings.Repeat("b", 64)},
	} {
		if invalid.valid(testDigest, source, isolated) {
			t.Fatalf("accepted unbound target %+v", invalid)
		}
	}
}

func TestFailedOrphanRebindIsProjectedWithoutWitness(t *testing.T) {
	fixture := makeOrphanFixture()
	private := filepath.Clean(t.TempDir())
	evidence := filepath.Clean(t.TempDir())
	f := drillFixture{t: t, header: restoreledger.Header{Source: "source", Target: "target", BootID: "boot"}}
	f.ledger.f = &f
	i := reboundInputs{
		restored: restoreReceipt{State: targetState{SystemID: fixture.rebound.SystemID, Timeline: fixture.rebound.Timeline},
			CompletedNS: fixture.clock.StartNS + int64(90*time.Second)},
		restoreSHA: testDigest, source: orphanObservation{DB: fixture.prior}, sourceSHA: testDigest,
		target: orphanTargetBinding{ContainerID: strings.Repeat("3", 64), KindAddress: fixture.rebound.Address, RestoreSHA: testDigest},
	}
	o := orphanInputs{cfg: orphanConfig{Clock: fixture.clock, Namespace: "fixture", SinkClient: "10.1.1.7", Evidence: private},
		boot: f.header.BootID, sha: testDigest, hold: fixture.hold, header: f.header,
		now: func() (int64, error) { return fixture.rebound.EndedNS + 1, nil }}
	sample := fixture.rebound
	sample.Address = "10.1.1.99"
	sha, captureErr := o.writeRebind(i, func() (orphanDB, error) { return sample, nil })
	if captureErr == nil || captureErr.Error() != orphanRebindError+": address-not-target" || !restoreledger.IsSHA256(sha) {
		t.Fatalf("rebind capture got digest %q and %v", sha, captureErr)
	}
	if err := retainOrphanRebind(&f.ledger, private, evidence, captureErr); !errors.Is(err, captureErr) || f.ledger.rows != 0 {
		t.Fatalf("failure lost its cause or recorded a witness: %v, %d rows", err, f.ledger.rows)
	}
	if _, _, err := o.loadRebind(i); err == nil {
		t.Fatal("the orphan verifier accepted a failed rebind sample")
	}
	_, indexSHA, err := captureIndex(evidence, evidenceIndex{Revision: strings.Repeat("a", 40), Campaign: "campaign", Drill: "q1", Run: 1, Attempt: 1})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := openBundle(evidence, indexSHA)
	if err != nil {
		t.Fatal(err)
	}
	published := filepath.Join(t.TempDir(), "public")
	publicSHA, err := publishBundle(raw, published)
	if err != nil {
		t.Fatal(err)
	}
	public, err := openBundle(published, publicSHA)
	if err != nil {
		t.Fatal(err)
	}
	var got orphanObservation
	if err := public.decode(orphanRebindFile, &got); err != nil || got.RebindStatus != "failed" ||
		got.ReopenedTarget == nil || *got.ReopenedTarget != i.target || got.DB.Address != sample.Address {
		t.Fatalf("public failure sample differs: %+v (%v)", got, err)
	}
	privateBytes, err := evidenceFile(private, orphanRebindFile)
	if err != nil {
		t.Fatal(err)
	}
	publicBytes, err := public.read(orphanRebindFile)
	if err != nil || !public.index.Projection || !bytes.Equal(publicBytes, privateBytes) || public.original(orphanRebindFile) != sha {
		t.Fatalf("published sample was not bound to its exact captured bytes: %v", err)
	}
}

package main

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"durable-agent-execution-engine/internal/restoreledger"
)

// Use the complete drill fixture's snapshots and hash chain with the private
// path bindings that the live media loaders expect.
type orphanContractFixture struct {
	dir         string
	editWitness func(*restoreledger.Witness)
}

func (c orphanContractFixture) path(name string) string { return filepath.Join(c.dir, name) }

func (c orphanContractFixture) bindOrphanConfig(f *drillFixture, e *orphanFixture, namespace string) {
	for _, db := range []*orphanDB{&e.prior, &e.rebound} {
		db.Namespace = namespace
		db.Grant.Subject = "system:serviceaccount:" + namespace + ":k6-approver"
	}
	// Exercise distinct sample positions on the source and promoted timeline.
	e.rebound.FlushLSN = "0/4000100"
	f.orphanConfigSHA = f.put("orphan-config.json", orphanConfig{
		Clock: f.clock, Restore: c.path("restore-config.json"), Cohorts: c.path("cohorts.json"),
		Ledger: c.path("ack.jsonl"), SourceDSN: c.path("source-dsn"), TargetDSN: c.path("target-dsn"),
		TargetBinding: c.path("orphan-target.json"), SinkDSN: c.path("sink-dsn"), SinkClient: "10.1.1.7",
		RelayPeer: e.rows[0].RelayPeer, SinkPeer: e.rows[0].SinkPeer,
		Ingress: c.path("effect-ingress.jsonl"), Namespace: namespace, Evidence: c.path("orphan"),
	})
}

func (c orphanContractFixture) bindFaultConfig(f *drillFixture, binding *sourceBinding, backupSHA string, origin int64, effect string) {
	binding.Schema, binding.Labels = "j7.source-binding.v1", faultLabels(f.header)
	binding.Image = "sha256:" + strings.Repeat("4", 64)
	binding.Run.SourceVolume, binding.Run.TargetVolume = "j7-source", "j7-target"
	binding.Volume.Mountpoint = c.path("source-volume")
	binding.ConfigSHA256 = f.put("fault-config.json", faultFiles{
		PGBin: c.path("pg-bin"), Source: "j7-source", Archive: c.path("archive"), BackupDir: c.path("base"),
		Backup: c.path("backup.json"), BackupSHA256: backupSHA, Ledger: c.path("ack.jsonl"), Plan: c.path("marker-plan.json"),
		OriginNS: origin, Binding: c.path("source-binding.json"), Cut: c.path("cut.json"), Outage: c.path("source-loss.json"),
		EffectID: effect, Resources: binding.Run,
	})
}

func (c orphanContractFixture) bindRestoreConfig(f *drillFixture, lossSHA, key, database string) string {
	return f.put("restore-config.json", restoreConfig{
		FaultConfig: c.path("fault-config.json"), LossSHA: lossSHA, Cohorts: c.path("cohorts.json"),
		SourceProof: c.path("source-proof.json"), SinkDSNFile: c.path("sink-dsn"),
		SinkKey: key, Database: database, Evidence: c.path("restore"),
	})
}

func (c orphanContractFixture) writeInputs(f *drillFixture) {
	f.t.Helper()
	for _, dir := range []string{"archive", "base", "orphan", "restore"} {
		if err := os.Mkdir(c.path(dir), 0o700); err != nil {
			f.t.Fatal(err)
		}
	}
	for _, name := range []string{"orphan-config.json", "orphan-target.json", "restore-config.json", "fault-config.json", "cohorts.json",
		"source-proof.json", "source-binding.json", "backup.json", "marker-plan.json", "cut.json", "source-loss.json"} {
		f.write(c.dir, name, f.files[name])
	}
	for _, name := range []string{orphanSourceFile, orphanRebindFile} {
		f.write(c.path("orphan"), name, f.files[name])
	}
	for _, name := range []string{"restore.json", "sink-pre-write.json"} {
		f.write(c.path("restore"), name, f.files[name])
	}
	// The media stages consume a live journal. Its cut and loss prefixes
	// have the same bytes, including their witness rows, as the sealed ledger.
	rows := bytes.TrimSuffix(f.files["ack.jsonl"], []byte{'\n'})
	f.write(c.dir, "ack.jsonl", rows[:bytes.LastIndexByte(rows, '\n')+1])
}

func TestOrphanControllerWitnessContract(t *testing.T) {
	for _, tc := range []struct {
		name, phase, lsn string
	}{
		{name: "matching"},
		{name: "source_missing", phase: orphanSourcePhase},
		{name: "source_different", phase: orphanSourcePhase, lsn: "0/2200001"},
		{name: "rebind_missing", phase: orphanRebindPhase},
		{name: "rebind_different", phase: orphanRebindPhase, lsn: "0/4000101"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := orphanContractFixture{dir: filepath.Clean(t.TempDir()), editWitness: func(w *restoreledger.Witness) {
				if w.Phase == tc.phase {
					w.LSN = tc.lsn
				}
			}}
			f := buildDrillFixtureWithOrphanContract(t, &c)
			c.writeInputs(f)
			now := func() (int64, error) { return f.ns(100), nil }
			o, err := loadOrphanInputs(c.path("orphan-config.json"), f.header.BootID, now)
			if err != nil {
				t.Fatal(err)
			}
			i, mediaErr := o.loadRebound(restoreledger.SHA256(f.files["restore.json"]))
			wantMediaError := "E1 source hold digest is missing from the durable pre-cut ledger"
			if tc.phase != orphanSourcePhase {
				if mediaErr != nil {
					t.Fatalf("loadRebound: %v", mediaErr)
				}
				_, _, mediaErr = o.loadRebind(i)
				wantMediaError = "E1 reader rebind differs from its authority-change witness"
			}

			verdictDir := filepath.Clean(t.TempDir())
			digest := f.index(verdictDir, f.writeRaw(verdictDir))
			args := []string{"verify-drill", "--dir", verdictDir, "--index-sha256", digest}
			var verdict bytes.Buffer
			verdictErr := runDrillVerdictWithClock(args, &verdict, io.Discard, func() (restoreledger.Clock, string, error) {
				return func() (int64, error) { return f.ns(153), nil }, f.header.BootID, nil
			})
			if tc.phase == "" {
				if err := errors.Join(mediaErr, verdictErr); err != nil {
					t.Fatal(err)
				}
				return
			}
			if mediaErr == nil || mediaErr.Error() != wantMediaError {
				t.Fatalf("media witness check: got %v, want %q", mediaErr, wantMediaError)
			}
			if verdictErr == nil || !strings.Contains(verdictErr.Error(), "ledger witness does not match "+tc.phase) {
				t.Fatalf("verdict did not reject the E1 witness: %v\n%s", verdictErr, &verdict)
			}
		})
	}
}

func TestRecordOrphanWitnessRejectsInvalidFlushLSN(t *testing.T) {
	for _, phase := range []string{orphanSourcePhase, orphanRebindPhase} {
		for _, lsn := range []string{"", "0/0", "invalid"} {
			f := drillFixture{t: t}
			f.ledger.f = &f
			sample := orphanObservation{DB: orphanDB{FlushLSN: lsn}}
			err := recordOrphanWitness(&f.ledger, phase, sample, testDigest)
			if err == nil || f.ledger.rows != 0 {
				t.Fatalf("%s recorded a sample with LSN %q: %v", phase, lsn, err)
			}
		}
	}
}

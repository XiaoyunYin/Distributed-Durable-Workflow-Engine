package j10promotion

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

type cutoverFixture struct {
	p     Phases
	z     Visibility
	now   int64
	order []string
	fail  string
}

func (b *cutoverFixture) stage(name string) error {
	b.order = append(b.order, name)
	if b.fail == name {
		return errors.New("seeded " + name)
	}
	return nil
}
func (b *cutoverFixture) KillPrimary(_ context.Context, n Node) error {
	if n.ID != b.p.PrimaryID {
		return errors.New("wrong primary")
	}
	return b.stage("kill")
}
func (b *cutoverFixture) ConfirmPrimaryExit(context.Context, Node) (int, string, error) {
	b.now = b.p.ExitNS
	return b.p.ExitCode, b.p.RestartPolicy, b.stage("exit")
}
func (b *cutoverFixture) ConfirmOldRouteDown(context.Context, Node) error {
	b.now = b.p.OldDownNS
	return b.stage("down")
}
func (b *cutoverFixture) DetachPrimary(context.Context, Node) error {
	b.now = b.p.IsolatedNS
	return b.stage("detach")
}
func (b *cutoverFixture) promoted(at int64) PromotedObservation {
	b.now = at
	return PromotedObservation{StartedNS: at - 20, CompletedNS: at, SystemID: b.p.SystemID, Timeline: b.p.Timeline, Policy: PromotedPolicy()}
}
func (b *cutoverFixture) Promote(_ context.Context, n Node) (PromotedObservation, error) {
	if n.ID != b.p.StandbyID {
		return PromotedObservation{}, errors.New("wrong standby")
	}
	return b.promoted(b.p.PromotedNS), b.stage("promote")
}
func (b *cutoverFixture) DenyOldWriter(context.Context, Node, Node) error {
	b.now = b.p.OldWriterDeniedNS
	return b.stage("old-auth")
}
func (b *cutoverFixture) ExportBeforeWrites(context.Context, PromotedObservation) (Visibility, error) {
	b.now = b.p.PrewriteNS
	return b.z, b.stage("prewrite")
}
func (b *cutoverFixture) SwitchWriter(_ context.Context, n Node) (PromotedObservation, bool, error) {
	if n.Endpoint != b.p.NewEndpoint {
		return PromotedObservation{}, false, errors.New("endpoint mismatch")
	}
	return b.promoted(b.p.SwitchNS), true, b.stage("reopen")
}
func (b *cutoverFixture) VerifyFirstWrite(context.Context, PromotedObservation) (Row, error) {
	b.now = b.p.WriteNS
	return b.z.First, b.stage("write")
}
func (b *cutoverFixture) VerifyTerminal(context.Context) error {
	b.now = b.p.ReconcileNS
	return b.stage("terminal")
}

func TestCollectCutoverUsesBoundAcknowledgmentsAndOneClock(t *testing.T) {
	root := t.TempDir()
	for path, body := range map[string]string{
		"deploy/runtime-switches.json": `{"schema_version":1,"switches":{"RUNTIME_RELAY_FULL_BATCH_LOOP":{"task":"J9a","unset_default":"0","values":{"1":"full"},"permitted_enabled_profiles":["J10"]}}}`,
		"cmd/runtime/relay_mode.go":    `package main; const relay = "RUNTIME_RELAY_FULL_BATCH_LOOP"`,
	} {
		file := filepath.Join(root, path)
		if err := os.MkdirAll(filepath.Dir(file), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(file, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	f := newFixture(t, Cells(false)[6], false, true, false)
	dir := t.TempDir()
	e, err := openEvidence(dir, f.bundle(dir))
	if err != nil {
		t.Fatal(err)
	}
	// Use the durable prefix read before kill. The outstanding M07 send has
	// been fsynced and its client response has yet to be received.
	e.journal.Sealed = false
	e.journal.Exchanges = e.journal.Exchanges[:7]
	held := &e.journal.Exchanges[6]
	held.Outcome, held.OutcomeSync = nil, 0
	prepared := CutPreparation{Root: root, Topology: e.topology, Cell: e.policy.Cell, WAL: e.wal, Clock: e.phases.Clock,
		CutRequestObservedNS: e.phases.CutRequestObservedNS, Markers: e.plan, LedgerPrefix: e.journal}
	for _, name := range []string{"pass", "missing-admission", "missing-ack", "old-route-remains"} {
		t.Run(name, func(t *testing.T) {
			c := prepared
			b := &cutoverFixture{p: e.phases, z: e.visible, now: e.phases.KillNS}
			var want []string
			var reason string
			switch name {
			case "pass":
				want = []string{"kill", "exit", "down", "detach", "promote", "old-auth", "prewrite", "reopen", "write", "terminal"}
			case "missing-admission":
				c.Root = t.TempDir()
				reason = "J9A_ADMISSION"
			case "missing-ack":
				c.LedgerPrefix.Exchanges = c.LedgerPrefix.Exchanges[1:]
				reason = "sealed marker"
			case "old-route-remains":
				want = []string{"kill", "exit", "down"}
				b.fail, reason = "down", "seeded down"
			}
			p, z, err := CollectCutover(t.Context(), func() (int64, error) { return b.now, nil }, c, b)
			if !reflect.DeepEqual(b.order, want) {
				t.Fatal(b.order, err)
			}
			if reason != "" {
				if err == nil || !strings.Contains(err.Error(), reason) || p.PromotedNS != 0 {
					t.Fatal(p, err)
				}
				return
			}
			if err != nil || p != e.phases || !reflect.DeepEqual(z, e.visible) {
				t.Fatal(p, z, err)
			}
		})
	}
}

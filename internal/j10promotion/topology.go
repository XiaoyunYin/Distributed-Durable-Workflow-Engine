package j10promotion

import (
	"errors"
	"fmt"
	"path"
	"strings"
)

// Command describes owned runner operations. The offline tool never executes
// them. A hosted driver must bind each runtime ID and verify the corresponding
// observation before advancing to the next stage.
type Command struct {
	Stage string   `json:"stage"`
	Argv  []string `json:"argv"`
}

type TopologyPlan struct {
	Cell     Cell              `json:"cell"`
	Primary  CommitPolicy      `json:"primary_policy"`
	Promoted CommitPolicy      `json:"promoted_policy"`
	Relay    map[string]string `json:"runtime_switches"`
	Commands []Command         `json:"commands"`
	Checks   []string          `json:"required_observations"`
	Stages   []string          `json:"stage_order"`
}

const pgVolume = "/var/lib/postgresql"
const primaryData = pgVolume + "/18/primary"
const standbyData = pgVolume + "/18/standby"

func PlanTopology(t Topology, c Cell, private string) (TopologyPlan, error) {
	var plan TopologyPlan
	if err := t.Validate(); err != nil {
		return plan, err
	}
	if !c.Valid() || !safeMount.MatchString(private) || path.Clean(private) != private || private == "/" {
		return plan, errors.New("J10 requires a sealed cell and canonical private Linux mount path")
	}
	p, s := t.Primary, t.Standby
	d := func(stage string, a ...string) Command {
		return Command{stage, append([]string{"docker", "--host=unix:///var/run/docker.sock"}, a...)}
	}
	bind := func(dir string) string {
		return "--mount=type=bind,src=" + path.Join(private, dir) + ",dst=/j10/private,readonly"
	}
	volume := func(n Node) string { return "--mount=type=volume,src=" + n.Volume + ",dst=" + pgVolume }
	policyCommand := func(n Node, policy CommitPolicy) Command {
		return d("configure-commit-policy", "container", "exec", "--user=postgres", n.ID,
			"psql", "-X", "-v", "ON_ERROR_STOP=1", "service=j10_admin",
			"-c", fmt.Sprintf("ALTER SYSTEM SET synchronous_standby_names = '%s'", policy.StandbyNames),
			"-c", "ALTER SYSTEM SET synchronous_commit = 'on'", "-c", "SELECT pg_reload_conf()")
	}
	command := []Command{
		d("create-primary-volume", "volume", "create", "--driver=local", "--label=j10.role=primary", p.Volume),
		d("create-standby-volume", "volume", "create", "--driver=local", "--label=j10.role=standby", s.Volume),
		d("create-primary", "container", "create", "--pull=never", "--restart=no", "--name="+p.Name, "--network="+t.Network,
			"--network-alias="+p.Endpoint, "--cpus=1", "--memory=1g", volume(p), bind("primary"),
			"--env-file="+path.Join(private, "primary.env"), "--env=PGDATA="+primaryData,
			"--env=PGSERVICEFILE=/j10/private/pg_service.conf", t.Image, "postgres",
			"-c", "wal_level=replica", "-c", "max_wal_senders=2", "-c", "max_replication_slots=1",
			"-c", "wal_keep_size=128MB", "-c", "max_slot_wal_keep_size=1GB", "-c", "max_connections=100",
			"-c", "fsync=on", "-c", "full_page_writes=on"),
		d("start-primary", "container", "start", p.ID),
		d("prepare-standby-volume", "container", "run", "--rm", "--pull=never", "--user=root", "--network=none",
			volume(s), "--entrypoint=chown", t.Image, "postgres:postgres", pgVolume),
		d("seed-standby", "container", "run", "--rm", "--pull=never", "--user=postgres", "--network="+t.Network,
			"--cpus=1", "--memory=1g", volume(s), bind("standby"),
			"--env=PGSERVICEFILE=/j10/private/pg_service.conf", "--entrypoint=pg_basebackup", t.Image,
			"-D", standbyData, "--wal-method=stream", "--write-recovery-conf", "--manifest-checksums=SHA256",
			"--slot="+Slot, "--create-slot", "--dbname=service=j10_replication"),
		d("create-standby", "container", "create", "--pull=never", "--restart=no", "--name="+s.Name, "--network="+t.Network,
			"--network-alias="+s.Endpoint, "--cpus=1", "--memory=1g", "--user=postgres",
			volume(s), bind("standby"), "--env=PGSERVICEFILE=/j10/private/pg_service.conf",
			"--entrypoint=postgres", t.Image, "-D", standbyData, "-c", "hot_standby=on", "-c", "max_connections=100",
			"-c", "fsync=on", "-c", "full_page_writes=on"),
		d("start-standby", "container", "start", s.ID),
		policyCommand(p, c.PrimaryPolicy()),
		d("kill-primary", "container", "kill", "--signal=KILL", p.ID),
		d("inspect-primary-exit", "container", "inspect", "--format={{json .State}}", p.ID),
		d("detach-old-route", "network", "disconnect", "--force", t.Network, p.ID),
		d("promote-standby", "container", "exec", "--user=postgres", s.ID, "pg_ctl", "-D", standbyData, "promote", "-w", "-t", "45"),
		policyCommand(s, PromotedPolicy()),
		d("checkpoint-promoted", "container", "exec", "--user=postgres", s.ID, "psql", "-X", "-v", "ON_ERROR_STOP=1",
			"service=j10_admin", "-c", "CHECKPOINT"),
		d("remove-owned-containers", "container", "rm", "--force", p.ID, s.ID),
		d("remove-owned-volumes", "volume", "rm", p.Volume, s.Volume),
	}
	plan = TopologyPlan{Cell: c, Primary: c.PrimaryPolicy(), Promoted: PromotedPolicy(), Relay: map[string]string{RelaySwitch: "1"},
		Commands: command,
		Checks: []string{"inspect pinned images, full IDs, volumes and network", "prove initial named receiver and effective writer settings",
			"bind WAL gate and nonempty client acknowledgments", "prove old listener unavailable and old credential denied",
			"verify promoted system ID, timeline, engine migrations and writer policy",
			"export read-only population before changing the writer endpoint", "verify new write and reconcile terminal state"},
		Stages: StageOrder(c)}
	return plan, nil
}

const StageCompleteProbe = "complete-probe"

func StageOrder(c Cell) []string {
	order := []string{"admit-j9a", "qualify-owned-topology", "seed-streaming", "await-replay", "hold-baseline", "acknowledged-markers"}
	if c.stalled() {
		order = append(order, "close-wal-delivery", "observe-stall")
	}
	if c.lost() {
		order = append(order, "acknowledge-unreplicated-takeover", "capture-lost-worker-claim")
	}
	order = append(order, "offer-cut-marker", "freeze-old-admission", "kill-primary", "confirm-isolation", "promote-standby",
		"verify-promotion-policy", "snapshot-before-writes", "switch-endpoint", "verify-first-write", "challenge-old-owner")
	if c.lost() {
		order = append(order, "challenge-old-worker")
	} else {
		order = append(order, StageCompleteProbe)
	}
	if c.NeedsEffect() {
		order = append(order, "check-effect-admission")
	}
	return append(order, "reconcile-and-seal", "owned-teardown")
}

// EndpointSwitch returns the only route the application may open after a
// successful pre-write witness. The hosted caller must retire all old pools.
func EndpointSwitch(t Topology, p Phases) (string, error) {
	if err := t.Validate(); err != nil {
		return "", err
	}
	if p.BootID == "" || p.PrimaryID != t.Primary.ID || p.StandbyID != t.Standby.ID ||
		p.OldEndpoint != t.Primary.Endpoint || p.NewEndpoint != t.Standby.Endpoint || p.PromotedCommit != PromotedPolicy() || p.WriterCommit != PromotedPolicy() ||
		p.NoOldFallback == false || p.OldWriterDeniedNS < p.PromotedNS || p.PrewriteNS < p.OldWriterDeniedNS ||
		p.SwitchNS < p.PrewriteNS || p.SwitchNS <= 0 || p.ExitCode != 137 || p.RestartPolicy != "no" || !p.OldDetached ||
		p.Timeline <= p.OldTimeline || p.SystemID == 0 || strings.TrimSpace(p.BootID) != p.BootID {
		return "", errors.New("J10 target endpoint lacks isolation, promotion and pre-write admission")
	}
	return t.Standby.Endpoint, nil
}

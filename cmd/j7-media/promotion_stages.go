package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	j10 "durable-agent-execution-engine/internal/j10promotion"
	"durable-agent-execution-engine/internal/restoreledger"
)

const (
	stageCompleteProbe = j10.StageCompleteProbe

	promotionDataCap   = 512 << 20
	promotionWALCap    = 512 << 20
	replayCatchupLimit = 30 * time.Second
)

// qualifyTopology starts the owned primary, sink database, Kafka broker and
// streaming standby, then binds their full container identities.
func (d *promotionCell) qualifyTopology(ctx context.Context) error {
	return d.runTopologySteps(ctx, d.topologySteps())
}

type promotionStep struct {
	name    j10.CellStep
	message string
	run     func(context.Context) error
}

func (d *promotionCell) runTopologySteps(ctx context.Context, steps []promotionStep) error {
	for _, step := range steps {
		d.subStep = step.name
		if err := step.run(ctx); err != nil {
			return j10.OperationError(step.message, err)
		}
	}
	return nil
}

type promotionSampleError struct{ error }

func (e *promotionSampleError) Unwrap() error { return e.error }

func (d *promotionCell) stopForSamplerError(err error) {
	d.stop(&promotionSampleError{j10.OperationError("collect a background resource sample", err)})
}

func (d *promotionCell) topologySteps() []promotionStep {
	h := d.h
	var capacity runnerCapacity
	return []promotionStep{
		{j10.CellCapacity, "check runner capacity for the cell", func(ctx context.Context) error {
			var err error
			capacity, err = h.hostCapacity(ctx, false)
			return err
		}},
		{j10.CellWorkload, "build the registered cell workload", func(context.Context) error {
			start, err := h.now()
			if err != nil {
				return j10.OperationError("read the cell start clock", err)
			}
			d.stamp = orphanClock{StartUTC: time.Now().UTC().Truncate(time.Microsecond), StartNS: start}
			d.work, err = buildFixtureWorkload(h.campaign, d.cell.ID, kubeNamespace(d.cell.ID), d.stamp)
			return err
		}},
		{j10.CellCA, "generate the cell certificate authority", func(context.Context) error {
			var err error
			d.ca, err = newControllerCA(d.stamp.StartUTC)
			return err
		}},
		{j10.CellSampler, "start the resource sampler", func(ctx context.Context) error {
			d.sampler = controllerSampler{now: h.now, collect: d.sample,
				window: resourceWindow{Schema: "j10.resource-samples.v1", CPUs: capacity.CPUs, InstalledKiB: capacity.InstalledKiB,
					StartupFreeKiB: min(capacity.Filesystems["workspace"], capacity.Filesystems["docker"]),
					EngineLimit:    h.plan.Work.EngineConnections, SinkLimit: h.plan.Work.SinkConnections, RoleLimits: h.plan.Work.Roles}}
			return d.sampler.start(ctx, d.stopForSamplerError)
		}},
		{j10.CellDatabases, "start the primary, sink, standby and broker", func(ctx context.Context) error {
			return d.startDatabases(ctx, d.ca)
		}},
		{j10.CellTopologyValidate, "validate the registered primary and standby topology", func(context.Context) error {
			d.ready.Store(true)
			d.topo = j10.Topology{Schema: "j10.topology.v1", Image: h.plan.Lock.Postgres, Network: "kind", KindNodes: 1,
				Primary: j10.Node{Name: d.db.source.Endpoint + "-c", Volume: d.db.source.Volume, Endpoint: d.db.source.Endpoint, ID: d.db.ids[sourceRole]},
				Standby: j10.Node{Name: d.db.target.Endpoint + "-c", Volume: d.db.target.Volume, Endpoint: d.db.target.Endpoint, ID: d.db.ids[targetRole]}}
			return d.topo.Validate()
		}},
		{j10.CellMigrations, "verify the primary has the 23 registered migrations", func(ctx context.Context) error {
			return checkEngineMigrations(ctx, d.primary, 23)
		}},
		{j10.CellImage, "inspect the pinned PostgreSQL image ID", func(ctx context.Context) error {
			raw, err := h.docker(ctx, "image", "inspect", "--format", "{{.ID}}", h.plan.Lock.Postgres)
			if err == nil {
				d.pgImage = stringTrim(raw)
			}
			return err
		}},
		{j10.CellBinding, "verify the owned database container and volume bindings", d.verifyTopologyBinding},
		{j10.CellSampler, "collect the topology setup resource sample", func(ctx context.Context) error {
			return d.sampler.take(ctx, "setup")
		}},
	}
}

// verifyStreaming proves the sole named receiver, replication identity and
// effective primary commit policy before any workload is offered.
func (d *promotionCell) verifyStreaming(ctx context.Context) error {
	s, err := j10.ReadWAL(ctx, d.h.now, d.h.boot, d.primary, d.standby)
	if err != nil {
		return err
	}
	d.initial = s
	want := "async"
	if d.cell.Arm == j10.Sync {
		want = "sync"
	}
	if s.PrimaryPolicy != d.cell.PrimaryPolicy() || s.SyncState != want || s.Receiver != j10.StandbyName {
		return errors.New("effective commit policy or replication state differs from the registered arm")
	}
	var fsync, fpw, level string
	err = d.primary.QueryRow(ctx, `SELECT current_setting('fsync'),current_setting('full_page_writes'),current_setting('wal_level')`).
		Scan(&fsync, &fpw, &level)
	if err != nil || fsync != "on" || fpw != "on" || level != "replica" {
		return errors.New("primary durability settings differ from the registered profile")
	}
	var slot string
	err = d.primary.QueryRow(ctx, `SELECT slot_name FROM pg_replication_slots WHERE slot_name=$1 AND active AND slot_type='physical'`,
		j10.Slot).Scan(&slot)
	if err != nil {
		return errors.New("named physical replication slot is not active")
	}
	return nil
}

// awaitReplay waits until the standby replays through the primary flush
// position sampled at the start, giving later stages a healthy reference.
func (d *promotionCell) awaitReplay(ctx context.Context) error {
	first, err := j10.ReadWAL(ctx, d.h.now, d.h.boot, d.primary, d.standby)
	if err != nil {
		return err
	}
	return pollFixture(ctx, replayCatchupLimit, func(ctx context.Context) (bool, error) {
		next, err := j10.ReadWAL(ctx, d.h.now, d.h.boot, d.primary, d.standby)
		if err != nil {
			return false, nil
		}
		return walAtLeast(next.Replay, first.PrimaryFlush), nil
	})
}

func walAtLeast(have, want string) bool {
	var a, b, c, e uint32
	if _, err := fmt.Sscanf(have, "%X/%X", &a, &b); err != nil {
		return false
	}
	if _, err := fmt.Sscanf(want, "%X/%X", &c, &e); err != nil {
		return false
	}
	return uint64(a)<<32|uint64(b) >= uint64(c)<<32|uint64(e)
}

// sample is collected by a dedicated goroutine, so every database check opens
// its own short-lived connection instead of sharing the stage connections.
func (d *promotionCell) sample(ctx context.Context) (resourceSample, error) {
	var r resourceSample
	active := map[string]sampledResource{}
	if err := d.sampleContainers(ctx, active, &r); err != nil {
		return r, promotionSamplerOperation("sample the owned container states and quotas", err)
	}
	if d.workloadReady.Load() {
		if err := d.resourceProbe.samplePods(ctx, active, &r); err != nil {
			return r, promotionSamplerOperation("sample the owned Kubernetes pods", err)
		}
	}
	if err := d.resourceProbe.sampleCgroups(ctx, "/sys/fs/cgroup", active, &r); err != nil {
		return r, promotionSamplerOperation("sample the owned resource cgroups", err)
	}
	var err error
	if d.ready.Load() {
		r.PromotionVolumes, err = d.measureVolumes(ctx)
		if err != nil {
			return r, j10.OperationError("sample PostgreSQL data and WAL usage", err)
		}
		for _, dep := range []controllerDependency{d.db.source, d.db.target} {
			if dep.Role == sourceRole && d.resourceProbe.sourceKillRequestedNS.Load() > 0 {
				continue
			}
			n, err := countPGSessions(ctx, d.db.sourceAdmin.local(dep, engineDatabase, d.db.ca, true), 100)
			if err != nil && dep.Role == sourceRole && d.resourceProbe.sourceKillRequestedNS.Load() > 0 {
				continue
			}
			if err != nil {
				return r, j10.OperationError("count sessions on "+dep.Role, err)
			}
			usage := r.PromotionVolumes[dep.Role]
			usage.Sessions = n
			r.PromotionVolumes[dep.Role] = usage
			r.EngineSessions = max(r.EngineSessions, n)
		}
		r.SinkSessions, err = countPGSessions(ctx, d.db.sinkAdmin.local(d.db.sink, sinkDatabase, d.db.ca, true), 16)
		if err != nil {
			return r, j10.OperationError("count sink PostgreSQL sessions", err)
		}
	}
	r.PrivateBytes, err = d.measureBytes(ctx, d.p.evidence, d.p.secret)
	if err != nil {
		return r, j10.OperationError("measure the private cell export size", err)
	}
	capacity, err := d.h.hostCapacity(ctx, true)
	if err != nil {
		return r, err
	}
	r.FreeKiB = min(capacity.Filesystems["workspace"], capacity.Filesystems["docker"])
	r.AvailableKiB, r.SwapKiB = capacity.AvailableKiB, capacity.SwapKiB
	if r.PrivateBytes >= 256<<20 || r.SwapKiB > d.h.swap {
		return r, errors.New("J10 private export limit or swap growth")
	}
	return r, nil
}

type promotionVolumeUsage struct {
	DataBytes int64 `json:"data_bytes"`
	WALBytes  int64 `json:"wal_bytes"`
	Sessions  int   `json:"client_sessions"`
}

func (d *promotionCell) measureVolumes(ctx context.Context) (map[string]promotionVolumeUsage, error) {
	out := map[string]promotionVolumeUsage{}
	docker := localDocker{run: d.h.run}
	for _, dep := range []controllerDependency{d.db.source, d.db.target} {
		vol, err := docker.volume(ctx, dep.Volume)
		expected := filepath.Join("/var/lib/docker/volumes", dep.Volume, "_data")
		if err != nil || vol.Driver != "local" || vol.Mountpoint != expected || len(vol.Options) != 0 ||
			!matchesLabels(vol.Labels, d.h.dependencyLabels(d.cell.ID, dep.Role)) {
			return nil, errors.New("data/WAL measurement volume does not match the owned fixture")
		}
		data := filepath.Join(expected, "18", "docker")
		total, err := d.measureBytes(ctx, data)
		if err != nil {
			return nil, err
		}
		wal, err := d.measureBytes(ctx, filepath.Join(data, "pg_wal"))
		if err != nil {
			return nil, err
		}
		if total < wal || total-wal >= promotionDataCap || wal >= promotionWALCap {
			return nil, errors.New("J10 PostgreSQL data or WAL limit reached")
		}
		out[dep.Role] = promotionVolumeUsage{DataBytes: total - wal, WALBytes: wal}
	}
	return out, nil
}
func (d *promotionCell) measureBytes(ctx context.Context, paths ...string) (int64, error) {
	raw, err := d.h.run(ctx, "sudo", append([]string{"-n", "du", "-s", "-b", "--"}, paths...)...)
	if err != nil {
		return 0, errors.New("runner disk accounting unavailable")
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(lines) != len(paths) {
		return 0, errors.New("runner disk accounting returned an incomplete inventory")
	}
	var total int64
	for i, line := range lines {
		fields := strings.SplitN(strings.TrimSpace(line), "\t", 2)
		if len(fields) != 2 || fields[1] != paths[i] {
			return 0, errors.New("runner disk accounting returned a different path")
		}
		n, err := strconv.ParseInt(fields[0], 10, 64)
		if err != nil || n < 0 || n > 1<<50 {
			return 0, errors.New("invalid runner disk accounting")
		}
		total += n
	}
	return total, nil
}

func promotionSamplerOperation(message string, err error) error {
	var sampleErr *cgroupSampleError
	if errors.As(err, &sampleErr) {
		return j10.OperationDiagnostic(message+": "+sampleErr.Error(), err)
	}
	return j10.OperationError(message, err)
}

func (d *promotionCell) sampleContainers(ctx context.Context, active map[string]sampledResource, r *resourceSample) error {
	ids, err := d.h.ownedResources(ctx, "container", d.cell.ID)
	if err != nil {
		return cgroupCheckFailure(cgroupDockerRecheck, "docker-list", err)
	}
	if len(ids) == 0 {
		return nil
	}
	raw, err := d.h.docker(ctx, append([]string{"container", "inspect"}, ids...)...)
	if err != nil {
		return cgroupCheckFailure(cgroupDockerRecheck, "docker-inspect", err)
	}
	var rows []sampledContainer
	if err = json.Unmarshal(raw, &rows); err != nil {
		return &cgroupSampleError{operation: cgroupDockerRecheck, outcome: cgroupUnobservable, class: "docker-inspect(invalid-response)", cause: err}
	}
	for _, c := range rows {
		role := c.Config.Labels[roleLabel]
		limit := ""
		switch role {
		case sourceRole, targetRole:
			limit = "engine-db"
		case "sink-db":
			limit = "sink-db"
		case sourceKafkaRole:
			limit = "kafka"
		default:
			return errors.New("unregistered J10 container role")
		}
		if !slices.Contains(ids, c.ID) || !matchesLabels(c.Config.Labels, d.h.dependencyLabels(d.cell.ID, role)) {
			return &cgroupSampleError{operation: cgroupDockerRecheck, resource: sampledResource{role: role},
				outcome: cgroupDifferentObject, class: "docker-inspect(identity-mismatch)"}
		}
		q := d.h.plan.Work.Roles[limit]
		if c.HostConfig.Memory != q.Bytes || c.HostConfig.NanoCpus != int64(q.MilliCPU)*1_000_000 {
			return errors.New("owned container resource limits drifted")
		}
		if c.State.OOMKilled {
			r.OOM++
		}
		if c.State.Restarting || c.RestartCount != 0 || (c.State.Status == "exited" &&
			(!d.resourceProbe.expectedDockerExit(c.ID, role, c.State.ExitCode) || c.State.Running || c.State.Paused ||
				c.State.Pid != 0 || (role == sourceRole && c.HostConfig.RestartPolicy.Name != "no"))) {
			r.UnexpectedKills++
		}
		if c.State.Running {
			active[c.ID] = sampledResource{role: role}
		}
	}
	return nil
}

// retainResources publishes the numeric sample window of the cell.
func (d *promotionCell) retainResources(path string) (string, error) {
	d.sampler.lock.Lock()
	defer d.sampler.lock.Unlock()
	if len(d.sampler.window.Samples) == 0 {
		return "", nil
	}
	if err := writeControllerJSON(path, d.sampler.window); err != nil {
		return "", err
	}
	raw, err := evidenceFile(filepath.Dir(path), filepath.Base(path))
	if err != nil {
		return "", err
	}
	return restoreledger.SHA256(raw), nil
}

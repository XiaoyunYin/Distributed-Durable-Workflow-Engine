package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	j10 "durable-agent-execution-engine/internal/j10promotion"
	"durable-agent-execution-engine/internal/k6auth"
	"durable-agent-execution-engine/internal/state"
	"github.com/jackc/pgx/v5"
)

const promotionData = "/var/lib/postgresql/18/docker"

func (h fixtureHost) volume(ctx context.Context, cell string, d controllerDependency) error {
	owned, err := (localDocker{run: h.run}).volumes(ctx)
	if err != nil {
		return err
	}
	for _, v := range owned {
		if v == d.Volume {
			return errors.New("promotion storage already exists")
		}
	}
	args := append([]string{"volume", "create", "--driver=local"}, labelArgs(h.dependencyLabels(cell, d.Role))...)
	raw, err := h.docker(ctx, append(args, d.Volume)...)
	if err != nil {
		return j10.OperationError("create the owned standby volume", err)
	}
	if stringTrim(raw) != d.Volume {
		return errors.New("could not create an owned standby volume")
	}
	return nil
}
func stringTrim(raw []byte) string { return strings.TrimSpace(string(raw)) }
func (h fixtureHost) bridgeGateway(ctx context.Context) (string, error) {
	raw, err := h.docker(ctx, "network", "inspect", "kind", "--format", "{{json .IPAM.Config}}")
	var ips []struct{ Gateway string }
	if err != nil {
		return "", j10.OperationError("inspect the kind replication gateway", err)
	}
	if err = json.Unmarshal(raw, &ips); err != nil {
		return "", j10.OperationError("decode the kind replication gateway inventory", err)
	}
	for _, ip := range ips {
		if net.ParseIP(ip.Gateway).To4() != nil {
			return ip.Gateway, nil
		}
	}
	return "", errors.New("kind network has no IPv4 gateway")
}

func (h fixtureHost) promotionPGArgs(cell string, d controllerDependency, secret string, standby bool) []string {
	args := []string{"container", "create", "--pull=never", "--name=" + d.Endpoint + "-c", "--network=kind", "--network-alias=" + d.Endpoint,
		"--restart=no", "--cpus=1", "--memory=1073741824", "--publish=127.0.0.1:" + strconv.Itoa(d.HostPort) + ":5432",
		"--mount=type=volume,src=" + d.Volume + ",dst=/var/lib/postgresql", bindRO(filepath.Join(secret, "tls"), "/j7/tls")}
	if standby {
		args[len(args)-1] = bindRO(filepath.Join(secret, targetSecurityDir), "/j7/tls")
	}
	if standby {
		args = append(args, bindRO(filepath.Join(secret, "replication"), "/j10/replication"),
			"--env=PGSERVICEFILE=/j10/replication/pg_service.conf", "--entrypoint=postgres")
	} else {
		args = append(args, "--env-file="+filepath.Join(secret, "postgres.env"), "--env=PGDATA="+promotionData)
	}
	args = append(args, labelArgs(h.dependencyLabels(cell, d.Role))...)
	args = append(args, d.Image)
	if !standby {
		args = append(args, "postgres")
	}
	return append(args, "-D", promotionData, "-c", "max_connections=100", "-c", "hot_standby=on", "-c", "wal_level=replica",
		"-c", "max_wal_senders=2", "-c", "max_replication_slots=1", "-c", "wal_keep_size=128MB", "-c", "max_slot_wal_keep_size=1GB",
		"-c", "fsync=on", "-c", "full_page_writes=on", "-c", "ssl=on", "-c", "ssl_cert_file=/j7/tls/server.crt",
		"-c", "ssl_key_file=/j7/tls/server.key", "-c", "hba_file=/j7/tls/pg_hba.conf")
}

func (d *promotionCell) startDatabases(ctx context.Context, ca controllerCA) error {
	h, db, p := d.h, d.db, d.p
	if err := secureWrite(db.ca, ca.pem, 0600); err != nil {
		return j10.OperationError("write the database CA certificate", err)
	}
	gateway, err := h.bridgeGateway(ctx)
	if err != nil {
		return j10.OperationError("resolve the replication gateway", err)
	}
	primaryRules := hba(engineDatabase, []string{db.sourceAdmin.role, sourceWriterRole, observerRole, orphanObserverRole, k6auth.ReaderRole, k6auth.DecisionRole}, "", true)
	primaryRules = strings.Replace(primaryRules, "host all all all reject", "hostssl replication "+backupRole+" "+gateway+"/32 scram-sha-256\nhost all all all reject", 1)
	for _, item := range []struct {
		dep             controllerDependency
		login           dbLogin
		database, rules string
	}{
		{db.source, db.sourceAdmin, engineDatabase, primaryRules},
		{db.sink, db.sinkAdmin, sinkDatabase, hba(sinkDatabase, []string{db.sinkAdmin.role, db.sinkService.role, db.sinkExport.role}, "", true)},
	} {
		secret := p.cfg(item.dep.Role)
		if err = h.writeDBTLS(ctx, filepath.Join(secret, "tls"), item.dep.Endpoint, item.rules, ca); err != nil {
			return j10.OperationError("configure TLS for "+item.dep.Role, err)
		}
		env := []byte("POSTGRES_USER=" + item.login.role + "\nPOSTGRES_PASSWORD=" + item.login.pass + "\nPOSTGRES_DB=" + item.database + "\n")
		if err = secureWrite(filepath.Join(secret, "postgres.env"), env, 0600); err != nil {
			return j10.OperationError("write private PostgreSQL setup for "+item.dep.Role, err)
		}
		args := h.promotionPGArgs(d.cell.ID, item.dep, secret, false)
		if item.dep.Role == "sink-db" {
			args, err = h.postgresCommand(d.cell.ID, item.dep)
			if err != nil {
				return j10.OperationError("prepare the sink database command", err)
			}
		}
		id, err := h.createOwnedContainer(ctx, d.cell.ID, item.dep, args)
		if err != nil {
			return j10.OperationError("create and start owned "+item.dep.Role, err)
		}
		db.ids[item.dep.Role] = id
	}
	d.primary, err = waitPG(ctx, db.sourceAdmin.local(db.source, engineDatabase, db.ca, false))
	if err != nil {
		return j10.OperationError("wait for the primary PostgreSQL TLS login", err)
	}
	sink, err := waitPG(ctx, db.sinkAdmin.local(db.sink, sinkDatabase, db.ca, false))
	if err != nil {
		return j10.OperationError("wait for the sink PostgreSQL TLS login", err)
	}
	defer sink.Close(ctx)
	if err = db.migrateAndSeed(ctx, h.fixtureHost, d.primary, sink, d.work, d.stamp); err != nil {
		return j10.OperationError("migrate and seed the primary and sink", err)
	}
	if err = d.seedStandby(ctx, gateway, ca); err != nil {
		return j10.OperationError("seed and verify the streaming standby", err)
	}
	return j10.OperationError("start and qualify the owned Kafka broker", db.startBroker(ctx, h.fixtureHost, d.cell.ID))
}

func (d *promotionCell) seedStandby(ctx context.Context, gateway string, ca controllerCA) error {
	h, db := d.h, d.db
	var err error
	d.gate, err = newWALRoute(ctx, gateway, net.JoinHostPort("127.0.0.1", strconv.Itoa(db.source.HostPort)))
	if err != nil {
		return j10.OperationError("open the kind WAL route", err)
	}
	secret := d.p.cfg(db.target.Role)
	rules := hba(engineDatabase, []string{db.sourceAdmin.role, targetWriterRole, observerRole, orphanObserverRole, k6auth.ReaderRole}, "", false)
	if err = h.writeDBTLS(ctx, filepath.Join(secret, targetSecurityDir), db.target.Endpoint, rules, ca); err != nil {
		return j10.OperationError("configure standby TLS", err)
	}
	repl := filepath.Join(secret, "replication")
	if err = os.Mkdir(repl, 0700); err != nil {
		return j10.OperationError("create private standby replication configuration directory", err)
	}
	if err = secureWrite(filepath.Join(repl, "ca.crt"), ca.pem, 0600); err != nil {
		return j10.OperationError("write the standby replication CA certificate", err)
	}
	service := fmt.Sprintf("[j10_replication]\nhost=%s\nhostaddr=%s\nport=%d\nuser=%s\npassword=%s\ndbname=%s\nsslmode=verify-full\nsslrootcert=/j10/replication/ca.crt\napplication_name=%s\nconnect_timeout=2\n",
		db.source.Endpoint, gateway, d.gate.port(), db.backup.role, db.backup.pass, engineDatabase, j10.StandbyName)
	if err = secureWrite(filepath.Join(repl, "pg_service.conf"), []byte(service), 0600); err != nil {
		return j10.OperationError("write private replication service configuration", err)
	}
	if err = h.volume(ctx, d.cell.ID, db.target); err != nil {
		return j10.OperationError("allocate the owned standby volume", err)
	}
	if _, err = h.docker(ctx, "run", "--rm", "--pull=never", "--network=none", "--user=0:0",
		"--mount=type=bind,src="+repl+",dst=/j10/replication", "--entrypoint=chown", db.target.Image,
		"postgres:postgres", "/j10/replication", "/j10/replication/ca.crt", "/j10/replication/pg_service.conf"); err != nil {
		return j10.OperationError("set ownership of private replication configuration", err)
	}
	mount := "--mount=type=volume,src=" + db.target.Volume + ",dst=/var/lib/postgresql"
	if _, err = h.docker(ctx, "run", "--rm", "--pull=never", "--network=none", "--user=0:0", mount,
		"--entrypoint=chown", db.target.Image, "postgres:postgres", "/var/lib/postgresql"); err != nil {
		return j10.OperationError("set ownership of standby storage", err)
	}
	args := []string{"run", "--rm", "--pull=never", "--network=kind", "--cpus=1", "--memory=1073741824", "--user=postgres", mount,
		bindRO(repl, "/j10/replication"), "--env=PGSERVICEFILE=/j10/replication/pg_service.conf", "--entrypoint=pg_basebackup"}
	args = append(args, db.target.Image, "-D", promotionData, "--wal-method=stream", "--write-recovery-conf", "--manifest-checksums=SHA256",
		"--slot="+j10.Slot, "--create-slot", "--dbname=service=j10_replication")
	if _, err = h.docker(ctx, args...); err != nil {
		// R492: retain an allowlisted class of the captured output, never the output.
		return j10.OperationError(j10.ClassifyBaseBackup(commandStderr(err)).Message("take the physical streaming base backup"), err)
	}
	targetArgs := h.promotionPGArgs(d.cell.ID, db.target, secret, true)
	targetArgs = append(append(append([]string{}, targetArgs[:2]...), "--user=postgres"), targetArgs[2:]...)

	raw, err := h.docker(ctx, targetArgs...)
	id := stringTrim(raw)
	if err != nil {
		return j10.OperationError("create the owned streaming standby", err)
	}
	if !dockerID.MatchString(id) {
		return j10.OperationError("standby creation did not return a full Docker ID", errors.New("invalid standby ID"))
	}
	db.ids[targetRole] = id
	// Observe the standby IP after start, then pin the sole receiver. At this
	// point only the job's two database containers can reach the route.
	if _, err = h.docker(ctx, "container", "start", id); err != nil {
		return j10.OperationError("start the owned streaming standby", err)
	}
	d.standby, err = waitPG(ctx, db.sourceAdmin.local(db.target, engineDatabase, db.ca, false))
	if err != nil {
		return j10.OperationError("wait for the standby PostgreSQL TLS login", err)
	}
	ip, err := h.inspectDependencyIP(ctx, id)
	if err != nil {
		return j10.OperationError("inspect the standby address for the WAL route", err)
	}
	if err = d.gate.adopt(ip); err != nil {
		return j10.OperationError("pin the standby address on the WAL route", err)
	}
	if err = d.setPolicy(ctx, d.primary, d.cell.PrimaryPolicy()); err != nil {
		return j10.OperationError("apply the registered primary commit policy", err)
	}
	err = pollFixture(ctx, 15*time.Second, func(ctx context.Context) (bool, error) {
		_, err := j10.ReadWAL(ctx, d.h.now, d.h.boot, d.primary, d.standby)
		return err == nil, nil
	})
	return j10.OperationError("wait for readable primary and standby WAL", err)
}

// commandStderr returns the standard error a failed command captured. It is
// private diagnostic input for classification and must not be rendered.
func commandStderr(err error) []byte {
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		return exit.Stderr
	}
	return nil
}

func (d *promotionCell) setPolicy(ctx context.Context, c *pgx.Conn, want j10.CommitPolicy) error {
	if want != j10.PromotedPolicy() && want != d.cell.PrimaryPolicy() {
		return errors.New("unregistered commit policy")
	}
	for _, sql := range []string{"ALTER SYSTEM SET synchronous_standby_names='" + want.StandbyNames + "'", "ALTER SYSTEM SET synchronous_commit='on'", "SELECT pg_reload_conf()"} {
		if _, err := c.Exec(ctx, sql); err != nil {
			return err
		}
	}
	return pollFixture(ctx, 4*time.Second, func(ctx context.Context) (bool, error) {
		var names, commit string
		err := c.QueryRow(ctx, "SELECT current_setting('synchronous_standby_names'),current_setting('synchronous_commit')").Scan(&names, &commit)
		return names == want.StandbyNames && commit == want.Commit, err
	})
}

func (d *promotionCell) store(ctx context.Context, target bool) (*state.Store, error) {
	if target {
		return state.NewK6RuntimeFromURL(ctx, d.db.targetWriter.local(d.db.target, engineDatabase, d.db.ca, false))
	}
	return state.NewK6RuntimeFromURL(ctx, d.db.sourceWriter.local(d.db.source, engineDatabase, d.db.ca, false))
}

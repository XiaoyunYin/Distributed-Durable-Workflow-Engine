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
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"durable-agent-execution-engine/internal/k6auth"
	"durable-agent-execution-engine/internal/state"
	"durable-agent-execution-engine/migrations"
	"github.com/jackc/pgx/v5"
)

func TestPostgresObserverPrivileges(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	config := startObserverTestPostgres(t, ctx)
	connect := func(login dbLogin) *pgx.Conn {
		t.Helper()
		cfg := config.Copy()
		cfg.User, cfg.Password = login.role, login.pass
		conn, err := pgx.ConnectConfig(ctx, cfg)
		if err != nil {
			t.Fatalf("connect to fixture as %s: %v", login.role, err)
		}
		t.Cleanup(func() { _ = conn.Close(context.Background()) })
		return conn
	}
	adminLogin := dbLogin{role: "j7_fixture"}
	admin := connect(adminLogin)
	if err := applyFixtureMigrations(ctx, admin, migrations.SQL, migrations.BaseVersions()); err != nil {
		t.Fatal(err)
	}
	observer, e1 := newDBLogin(observerRole), newDBLogin(orphanObserverRole)
	for _, login := range []dbLogin{newDBLogin(sourceWriterRole), newDBLogin(targetWriterRole), observer, e1} {
		if err := setupLogin(ctx, admin, login, true, "NOINHERIT"); err != nil {
			t.Fatal(err)
		}
	}
	if err := grantEngineFixturePrivileges(ctx, admin); err != nil {
		t.Fatal(err)
	}
	if _, err := k6auth.Provision(ctx, admin, "j7-q1", time.Now().UTC().Truncate(time.Microsecond).Add(time.Minute),
		10*time.Millisecond, adminLogin.role, sourceWriterRole, targetWriterRole, observerRole, orphanObserverRole); err != nil {
		t.Fatal(err)
	}

	conn := connect(observer)
	checkSnapshot := func(t *testing.T, restricted bool) {
		t.Helper()
		var raw []byte
		if err := conn.QueryRow(ctx, observerSQL).Scan(&raw); err != nil {
			t.Fatalf("observerSQL as %s: %v", observerRole, err)
		}
		var got targetState
		if err := json.Unmarshal(raw, &got); err != nil {
			t.Fatal(err)
		}
		if got.Restricted != restricted || got.DataDirectory == "" || !got.ReadOnly || !got.Recovered {
			t.Fatalf("observer snapshot restricted=%v, want %v: %+v", got.Restricted, restricted, got)
		}
	}
	checkSnapshot(t, true)
	checkOtherObserverQueries(t, ctx, admin, conn)
	checkOrphanObserverQueries(t, ctx, admin, connect(e1))

	run := func(t *testing.T, sql string) {
		t.Helper()
		if _, err := admin.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	t.Run("extra_membership", func(t *testing.T) {
		run(t, "GRANT pg_stat_scan_tables TO j7_observer WITH INHERIT TRUE")
		checkSnapshot(t, false)
		run(t, "REVOKE pg_stat_scan_tables FROM j7_observer")
		checkSnapshot(t, true)
	})
	t.Run("admin_option", func(t *testing.T) {
		run(t, "GRANT pg_read_all_settings TO j7_observer WITH ADMIN OPTION")
		checkSnapshot(t, false)
	})
}

func checkOtherObserverQueries(t *testing.T, ctx context.Context, admin, observer *pgx.Conn) {
	t.Helper()
	// Compare with the admin so a masked value cannot silently lower the
	// observer's resource count. Both connections must be visible.
	var counted, expected int
	if err := errors.Join(observer.QueryRow(ctx, restoreObserverSessionSQL).Scan(&counted),
		admin.QueryRow(ctx, restoreObserverSessionSQL).Scan(&expected)); err != nil || counted != expected || counted < 2 {
		t.Fatalf("isolated session count: observer=%d admin=%d err=%v", counted, expected, err)
	}
	var ceiling, expectedCeiling int
	if err := errors.Join(observer.QueryRow(ctx, fixtureSessionSQL).Scan(&ceiling, &counted),
		admin.QueryRow(ctx, fixtureSessionSQL).Scan(&expectedCeiling, &expected)); err != nil ||
		counted != expected || counted < 2 || ceiling != expectedCeiling || ceiling <= 0 {
		t.Fatalf("reopened session count: observer=%d/%d admin=%d/%d err=%v", counted, ceiling, expected, expectedCeiling, err)
	}
	var system uint64
	var timeline uint32
	var dbTime time.Time
	var database, cluster, wal int64
	var readOnly bool
	if err := observer.QueryRow(ctx, quietSQL).Scan(&system, &timeline, &dbTime, &database, &cluster, &wal, &readOnly); err != nil || !readOnly {
		t.Fatalf("quietSQL did not return a read-only observation: %v", err)
	}
	if err := observer.QueryRow(ctx, endpointObserverSQL).Scan(&system, &timeline, &readOnly); err != nil || !readOnly {
		t.Fatalf("endpoint observerSQL did not return a read-only observation: %v", err)
	}
	if err := checkEngineMigrations(ctx, observer); err != nil {
		t.Fatal(err)
	}
}

func checkOrphanObserverQueries(t *testing.T, ctx context.Context, admin, e1 *pgx.Conn) {
	t.Helper()
	var raw []byte
	if err := e1.QueryRow(ctx, orphanSQL, "j7-q1", "absent", state.K6Activity, 0).Scan(&raw); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("orphanSQL should be permitted on the empty fixture: %v", err)
	}
	var seesBackend, settingsRole bool
	if err := e1.QueryRow(ctx, `SELECT backend_start IS NOT NULL, pg_has_role('pg_read_all_settings', 'USAGE')
		FROM pg_stat_activity WHERE pid=$1`, admin.PgConn().PID()).Scan(&seesBackend, &settingsRole); err != nil ||
		!seesBackend || settingsRole {
		t.Fatalf("unexpected E1 observer visibility: backend=%t settings=%t err=%v", seesBackend, settingsRole, err)
	}
}

func startObserverTestPostgres(t *testing.T, ctx context.Context) *pgx.ConnConfig {
	t.Helper()
	pgBin := os.Getenv("DURABLE_J7_TEST_OBSERVER_PG_BIN")
	if pgBin == "" {
		pgBin = os.Getenv("DURABLE_J7_TEST_PG_BIN")
	}
	if pgBin == "" {
		t.Skip("set DURABLE_J7_TEST_PG_BIN or DURABLE_J7_TEST_OBSERVER_PG_BIN to the PostgreSQL binaries")
	}
	if !filepath.IsAbs(pgBin) {
		t.Fatal("observer fixture requires an absolute PostgreSQL tool path")
	}
	root := t.TempDir()
	data, log := filepath.Join(root, "data"), filepath.Join(root, "postgres.log")
	host, listen, socket, port := root, "", root, 55434
	if runtime.GOOS == "windows" {
		l, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		port = l.Addr().(*net.TCPAddr).Port
		if err := l.Close(); err != nil {
			t.Fatal(err)
		}
		host, listen, socket = "127.0.0.1", "127.0.0.1", ""
	}
	command := func(ctx context.Context, name string, args ...string) ([]byte, error) {
		starting := name == "pg_ctl" && args[len(args)-1] == "start"
		if runtime.GOOS == "windows" {
			name += ".exe"
		}
		cmd := exec.CommandContext(ctx, filepath.Join(pgBin, name), args...)
		if !starting {
			return cmd.CombinedOutput()
		}
		// The Windows postmaster can retain inherited output handles. Use
		// a file rather than waiting for EOF on a pg_ctl output pipe.
		output, err := os.Create(filepath.Join(root, "pg-ctl.log"))
		if err != nil {
			return nil, err
		}
		cmd.Stdout, cmd.Stderr = output, output
		runErr := cmd.Run()
		closeErr := output.Close()
		lines, readErr := os.ReadFile(output.Name())
		return lines, errors.Join(runErr, closeErr, readErr)
	}
	pg := func(name string, args ...string) {
		t.Helper()
		if out, err := command(ctx, name, args...); err != nil {
			serverLog, _ := os.ReadFile(log)
			t.Fatalf("%s: %v\n%s\n%s", name, err, out, serverLog)
		}
	}
	pg("initdb", "--auth=trust", "--username=j7_fixture", "--no-locale", "--encoding=UTF8", "--pgdata="+data)
	settings := fmt.Sprintf("listen_addresses='%s'\nunix_socket_directories='%s'\nport=%d\n",
		listen, strings.ReplaceAll(socket, "'", "''"), port)
	if err := os.WriteFile(filepath.Join(data, "postgresql.auto.conf"), []byte(settings), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := os.Stat(filepath.Join(data, "postmaster.pid")); errors.Is(err, os.ErrNotExist) {
			return
		}
		stop, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if out, err := command(stop, "pg_ctl", "-D", data, "-w", "-t", "10", "-m", "immediate", "stop"); err != nil {
			t.Errorf("stop observer fixture PostgreSQL: %v\n%s", err, out)
		}
	})
	pg("pg_ctl", "-D", data, "-l", log, "-w", "-t", "15", "start")
	pg("pg_isready", "--quiet", "--host="+host, "--port="+strconv.Itoa(port), "--dbname=postgres", "--username=j7_fixture")
	cfg, err := pgx.ParseConfig("dbname=postgres user=j7_fixture sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Host, cfg.Port = host, uint16(port)
	return cfg
}

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	j10 "durable-agent-execution-engine/internal/j10promotion"
)

const r492ExitHelperEnv = "J10_R492_EXIT_HELPER"

// TestPromotionBaseBackupExitHelper is the child process that supplies a real
// exit status 1 for the base backup failure injections.
func TestPromotionBaseBackupExitHelper(t *testing.T) {
	if os.Getenv(r492ExitHelperEnv) == "1" {
		os.Exit(1)
	}
}

func baseBackupExitState(t *testing.T) *os.ProcessState {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestPromotionBaseBackupExitHelper$", "-test.count=1")
	cmd.Env = append(os.Environ(), r492ExitHelperEnv+"=1")
	var exit *exec.ExitError
	if err := cmd.Run(); !errors.As(err, &exit) || exit.ExitCode() != 1 {
		t.Fatalf("exit helper did not exit 1: %v", err)
	}
	return exit.ProcessState
}

func TestPromotionRetainsBaseBackupClass(t *testing.T) {
	const secret = "r492-untrusted-output-token"
	const connect = `pg_basebackup: error: connection to server at "` + secret + `" (172.18.0.1), port 41234 failed: `
	unknown := "pg_basebackup: error: something new happened near " + secret + "\r\nsecond diagnostic line\n"
	state := baseBackupExitState(t)
	for _, tc := range []struct {
		class  string
		stderr string
	}{
		{"hba-rejected", connect + `FATAL:  no pg_hba.conf entry for replication connection from host "172.18.0.1", user "j7_backup", SSL encryption`},
		{"wal-sender-limit", connect + "FATAL:  number of requested standby connections exceeds max_wal_senders (currently 2)"},
		{"replication-privilege", connect + "FATAL:  permission denied to start WAL sender\nDETAIL:  Only roles with the REPLICATION attribute may start a WAL sender process."},
		{"authentication-failed", connect + `FATAL:  password authentication failed for user "j7_backup"`},
		{"tls-verification", connect + `server certificate for "` + secret + `" does not match host name "j10-123-1-q-sync-source-db"`},
		{"wal-level", "pg_basebackup: error: could not initiate base backup: ERROR:  WAL level not sufficient for making an online backup\nHINT:  wal_level must be set to \"replica\" or \"logical\" at server start. " + secret},
		{"replication-slot", `pg_basebackup: error: could not send replication command "CREATE_REPLICATION_SLOT \"j10_slot\" PHYSICAL RESERVE_WAL": ERROR:  replication slot "j10_slot" already exists` +
			"\npg_basebackup: removing contents of data directory \"/var/lib/postgresql/" + secret + "\""},
		{"target-not-empty", `pg_basebackup: error: directory "/var/lib/postgresql/` + secret + `" exists but is not empty`},
		{"client-config", `pg_basebackup: error: service file "/j10/` + secret + `/pg_service.conf" not found`},
		{"disk-full", `pg_basebackup: error: could not write to file "/var/lib/postgresql/18/docker/base/1/` + secret + `": No space left on device`},
		{"target-access", `pg_basebackup: error: could not create directory "/var/lib/postgresql/` + secret + `": Permission denied`},
		{"checksum-failure", "pg_basebackup: error: could not get COPY data stream: ERROR:  checksum verification failure during base backup " + secret},
		{"version", "pg_basebackup: error: incompatible server version 99.0 " + secret},
		{"connection-closed-at-startup", connect + "server closed the connection unexpectedly\n\tThis probably means the server terminated abnormally\n\tbefore or while processing the request."},
		{"connection-lost", "pg_basebackup: error: could not read COPY data: SSL SYSCALL error: EOF detected\npg_basebackup: removing contents of data directory \"/var/lib/postgresql/" + secret + "\""},
		{"docker-cli", "docker: Error response from daemon: failed to set up container networking: network " + secret + " not found"},
		{"connect-failed", connect + "timeout expired"},
		{"unclassified", unknown},
		{"unclassified-empty", ""},
	} {
		t.Run(tc.class, func(t *testing.T) {
			want := "take the physical streaming base backup: pg_basebackup class " + tc.class + ": exit status 1"
			switch tc.class {
			case "unclassified":
				want = fmt.Sprintf("take the physical streaming base backup: pg_basebackup class unclassified, %d stderr bytes in 2 lines: exit status 1", len(unknown))
			case "unclassified-empty":
				want = "take the physical streaming base backup: pg_basebackup class unclassified, 0 stderr bytes in 0 lines: exit status 1"
			}
			injected := &exec.ExitError{ProcessState: state, Stderr: []byte(tc.stderr)}
			h, _ := newBootstrapTestHost(t, "", nil)
			baseRun, backups := h.run, 0
			h.run = func(ctx context.Context, program string, args ...string) ([]byte, error) {
				if program == "docker" {
					switch {
					case slices.Contains(args, "--entrypoint=pg_basebackup"):
						backups++
						return []byte(secret), injected
					case slices.Contains(args, "--entrypoint=chown"):
						return nil, nil
					case slices.Equal(args[1:3], []string{"volume", "create"}):
						return []byte(args[len(args)-1] + "\n"), nil
					}
				}
				return baseRun(ctx, program, args...)
			}
			execute := func(d *promotionCell, ctx context.Context) error {
				d.stage = "qualify-owned-topology"
				steps := d.topologySteps()
				databases := slices.IndexFunc(steps, func(s promotionStep) bool { return s.name == j10.CellDatabases })
				for n := range steps {
					steps[n].run = func(ctx context.Context) error {
						switch {
						case n < databases:
							return nil
						case n > databases:
							t.Fatal("topology execution continued after the failed base backup")
						}
						// Exercise the live standby seeding path, wrapped as startDatabases wraps it.
						ca, err := newControllerCA(time.Now().UTC())
						if err != nil {
							t.Fatal(err)
						}
						return j10.OperationError("seed and verify the streaming standby", d.seedStandby(ctx, "127.0.0.1", ca))
					}
				}
				return d.runTopologySteps(ctx, steps)
			}
			h.assertBaseBackupStop(t, execute, want, secret, injected)
			if backups != 1 {
				t.Fatalf("base backup ran %d times", backups)
			}
		})
	}
}

func (h *promotionHost) assertBaseBackupStop(t *testing.T, execute func(*promotionCell, context.Context) error, want, secret string, injected error) {
	t.Helper()
	err := j10.RunCampaign(t.Context(), h.now, int64(time.Minute), h.id, h.retained, promotionTestBackend{h, execute})
	if !errors.Is(err, injected) {
		t.Fatalf("original base backup error missing from chain: %v", err)
	}
	var stderr bytes.Buffer
	if code := commandExitCode([]string{"hosted-promotion"}, &stderr, err); code != 1 {
		t.Fatalf("base backup failure exited %d", code)
	}
	line := fmt.Sprintf("J10 cell q-sync stopped at qualify-owned-topology (databases): %s\n", want)
	if !strings.HasPrefix(stderr.String(), line) || strings.Contains(stderr.String(), secret) {
		t.Fatalf("J10_BASEBACKUP_CLASS_MISSING: unexpected stderr %q", stderr.String())
	}
	var stop stopRecord
	readPromotionFailureJSON(t, filepath.Join(h.retained, "q-sync", "stop.json"), &stop, secret)
	if stop.Stage != "qualify-owned-topology" || stop.SubStep != j10.CellDatabases || stop.Reason != want ||
		len(stop.Reason) > 2048 || !utf8.ValidString(stop.Reason) || !stop.Cleanup {
		t.Fatalf("J10_BASEBACKUP_CLASS_MISSING: incorrect stop receipt %+v", stop)
	}
	var report j10.CampaignReport
	readPromotionFailureJSON(t, filepath.Join(h.retained, "campaign.json"), &report, secret)
	cell := report.Cells[0]
	if report.Status != "STOPPED" || cell.Status != "STOPPED" || cell.SubStep != j10.CellDatabases || cell.Reason != want || !cell.Cleanup {
		t.Fatalf("J10_BASEBACKUP_CLASS_MISSING: incorrect campaign cell %+v", cell)
	}
}

// A receiver that stops reading for longer than one write slice keeps its
// replication connection and later receives every byte (R492).
func TestPromotionWALRouteKeepsStalledReceiver(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	r, err := newWALRoute(t.Context(), "127.0.0.1", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer r.close()
	client, err := net.DialTimeout("tcp4", "127.0.0.1:"+strconv.Itoa(r.port()), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	server, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	// Far more than the loopback socket buffers can hold, so the route's
	// writes block while the receiver stalls.
	const total = 64 << 20
	sent := make(chan error, 1)
	go func() {
		chunk := bytes.Repeat([]byte{'w'}, 1<<20)
		var err error
		for n := 0; n < total && err == nil; n += len(chunk) {
			_, err = server.Write(chunk)
		}
		sent <- errors.Join(err, server.Close())
	}()
	var first [1]byte
	_ = client.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err = io.ReadFull(client, first[:]); err != nil {
		t.Fatal(err)
	}
	time.Sleep(4 * routeWriteSlice)
	_ = client.SetReadDeadline(time.Now().Add(30 * time.Second))
	rest, err := io.Copy(io.Discard, client)
	if err != nil || rest+1 != total {
		t.Fatalf("J10_WAL_ROUTE_DROPPED_RECEIVER: received %d of %d bytes: %v", rest+1, total, err)
	}
	if err = <-sent; err != nil {
		t.Fatal(err)
	}
}

// Closing the gate while a write is blocked on a stalled receiver returns
// promptly and keeps the receiver connected (R492).
func TestPromotionWALGatePausesStalledReceiverWithoutClosing(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	r, err := newWALRoute(t.Context(), "127.0.0.1", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer r.close()
	if err = r.adopt("127.0.0.1"); err != nil {
		t.Fatal(err)
	}
	client, err := net.DialTimeout("tcp4", "127.0.0.1:"+strconv.Itoa(r.port()), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	server, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	sent := make(chan struct{})
	go func() {
		defer close(sent)
		chunk := bytes.Repeat([]byte{'w'}, 1<<20)
		for n := 0; n < 64; n++ {
			if _, err := server.Write(chunk); err != nil {
				return
			}
		}
	}()
	var first [1]byte
	_ = client.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err = io.ReadFull(client, first[:]); err != nil {
		t.Fatal(err)
	}
	time.Sleep(4 * routeWriteSlice)
	start := time.Now()
	if err = r.pause(); err != nil {
		t.Fatalf("J10_WAL_ROUTE_DROPPED_RECEIVER: gate could not close on a stalled receiver: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second || !r.held() {
		t.Fatalf("gate closed after %s, held=%t", elapsed, r.held())
	}
	// Bytes delivered before the gate closed drain; then reads time out
	// because the connection stays open.
	buf := make([]byte, 1<<20)
	for {
		_ = client.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
		if _, err = client.Read(buf); err == nil {
			continue
		}
		var timeout net.Error
		if errors.As(err, &timeout) && timeout.Timeout() {
			break
		}
		t.Fatalf("J10_WAL_ROUTE_DROPPED_RECEIVER: paused receiver lost its connection: %v", err)
	}
	r.close()
	_ = server.Close()
	<-sent
}

// pg_basebackup --wal-method=stream leaves its first connection's archive
// stream unread while it opens the WAL-stream connection and creates the slot.
// The route must serve the second connection meanwhile and then deliver the
// whole first stream (R492).
func TestPromotionWALRouteServesStreamConnectionWhileArchiveWaits(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	r, err := newWALRoute(t.Context(), "127.0.0.1", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer r.close()
	dial := func() (net.Conn, net.Conn) {
		client, err := net.DialTimeout("tcp4", "127.0.0.1:"+strconv.Itoa(r.port()), time.Second)
		if err != nil {
			t.Fatal(err)
		}
		server, err := listener.Accept()
		if err != nil {
			t.Fatal(err)
		}
		return client, server
	}
	archive, archiveServer := dial()
	defer archive.Close()
	const total = 64 << 20
	sent := make(chan error, 1)
	go func() {
		chunk := bytes.Repeat([]byte{'a'}, 1<<20)
		var err error
		for n := 0; n < total && err == nil; n += len(chunk) {
			_, err = archiveServer.Write(chunk)
		}
		sent <- errors.Join(err, archiveServer.Close())
	}()
	time.Sleep(2 * routeWriteSlice) // the archive fills the route's buffers
	stream, streamServer := dial()
	defer stream.Close()
	defer streamServer.Close()
	for _, exchange := range []string{"handshake", "slot"} {
		if _, err = io.WriteString(streamServer, exchange); err != nil {
			t.Fatal(err)
		}
		got := make([]byte, len(exchange))
		_ = stream.SetReadDeadline(time.Now().Add(2 * time.Second))
		if _, err = io.ReadFull(stream, got); err != nil || string(got) != exchange {
			t.Fatalf("J10_WAL_ROUTE_DROPPED_RECEIVER: stream connection stalled behind the archive: %q %v", got, err)
		}
		time.Sleep(routeWriteSlice)
	}
	_ = archive.SetReadDeadline(time.Now().Add(30 * time.Second))
	received, err := io.Copy(io.Discard, archive)
	if err != nil || received != total {
		t.Fatalf("J10_WAL_ROUTE_DROPPED_RECEIVER: archive received %d of %d bytes: %v", received, total, err)
	}
	if err = <-sent; err != nil {
		t.Fatal(err)
	}
}

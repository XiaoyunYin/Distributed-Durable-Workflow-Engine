package j10promotion

import (
	"strings"
	"testing"
)

func TestClassifyBaseBackupPriorityAndRedaction(t *testing.T) {
	const secret = "untrusted-host-or-path-token"
	for _, tc := range []struct {
		stderr string
		want   BaseBackupClass
	}{
		// The rejected-connection line also names SSL encryption.
		{`FATAL:  no pg_hba.conf entry for replication connection from host "` + secret + `", user "j7_backup", SSL encryption`, BaseBackupHBARejected},
		// The privilege failure contains "permission denied" and a REPLICATION hint.
		{"FATAL:  permission denied to start WAL sender\nDETAIL:  Only roles with the REPLICATION attribute may start a WAL sender process.", BaseBackupReplicationRole},
		{"FATAL:  must be superuser or replication role to start walsender", BaseBackupReplicationRole},
		// wal_level wins over the replication slot phrase in the same message.
		{"ERROR:  replication slots can only be used if wal_level >= replica", BaseBackupWALLevel},
		{"ERROR:  replication slots can only be used if max_replication_slots > 0", BaseBackupSlot},
		{`ERROR:  replication slot "j10_slot" is active for PID 77`, BaseBackupSlot},
		{"FATAL:  sorry, too many clients already", BaseBackupSenderLimit},
		// Disk exhaustion is reported through a file write.
		{`could not write to file "` + secret + `": No space left on device`, BaseBackupDiskFull},
		{`could not read root certificate file "/j10/replication/ca.crt": Permission denied`, BaseBackupTLS},
		{"SSL error: certificate verify failed", BaseBackupTLS},
		{"could not receive data from WAL stream: server closed the connection unexpectedly", BaseBackupConnectionLost},
		{"SSL error: unexpected eof while reading", BaseBackupConnectionLost},
		{`connection to server at "x" (172.18.0.1), port 1 failed: server closed the connection unexpectedly`, BaseBackupClosedAtStartup},
		{`connection to server at "x" (172.18.0.1), port 1 failed: Connection refused`, BaseBackupConnectFailed},
		{`connection to server at "x" (172.18.0.1), port 1 failed: FATAL:  the database system is starting up`, BaseBackupConnectFailed},
		{"docker: Error response from daemon: No such image: " + secret, BaseBackupDocker},
		{"PG_BASEBACKUP: ERROR: DIRECTORY \"X\" EXISTS BUT IS NOT EMPTY", BaseBackupTargetNotEmpty},
		// Ordinary words that contain "ssl" or "tls" are not TLS diagnostics.
		{"a hassle with bottles near " + secret, BaseBackupUnclassified},
	} {
		got := ClassifyBaseBackup([]byte(tc.stderr))
		if got.Class != tc.want || !got.Valid() {
			t.Fatalf("classified %q as %+v, want %s", tc.stderr, got, tc.want)
		}
		message := got.Message("take the physical streaming base backup")
		if strings.Contains(message, secret) || strings.Contains(message, "172.18.0.1") || strings.Contains(message, "j7_backup") {
			t.Fatalf("diagnostic leaked output: %q", message)
		}
		if tc.want != BaseBackupUnclassified && message != "take the physical streaming base backup: pg_basebackup class "+string(tc.want) {
			t.Fatalf("unexpected message %q", message)
		}
	}
}

func TestClassifyBaseBackupUnknownOutputKeepsOnlySize(t *testing.T) {
	for _, tc := range []struct {
		stderr       string
		bytes, lines int
	}{
		{"", 0, 0},
		{"\n", 1, 0},
		{"one", 3, 1},
		{"one\r\ntwo\r\n", 10, 2},
		{"one\n\nthree\n\n", 12, 3},
	} {
		got := ClassifyBaseBackup([]byte(tc.stderr))
		if got != (BaseBackupDiagnosis{Class: BaseBackupUnclassified, Bytes: tc.bytes, Lines: tc.lines}) {
			t.Fatalf("classified %q as %+v", tc.stderr, got)
		}
	}
	got := BaseBackupDiagnosis{Class: BaseBackupUnclassified, Bytes: 12, Lines: 3}.Message("op")
	if got != "op: pg_basebackup class unclassified, 12 stderr bytes in 3 lines" {
		t.Fatalf("unexpected unclassified message %q", got)
	}
	// A class outside the allowlist, or a class that carries output size,
	// renders as an empty unclassified diagnostic.
	for _, d := range []BaseBackupDiagnosis{{Class: "raw output"}, {Class: BaseBackupSlot, Bytes: 4}, {Class: BaseBackupUnclassified, Bytes: -1}} {
		if d.Valid() || d.Message("op") != "op: pg_basebackup class unclassified, 0 stderr bytes in 0 lines" {
			t.Fatalf("invalid diagnosis rendered as %q", d.Message("op"))
		}
	}
}

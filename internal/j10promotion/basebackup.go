package j10promotion

import (
	"bytes"
	"fmt"
	"strings"
)

// BaseBackupClass is an allowlisted category of a failed pg_basebackup run.
// Only the class, and for unknown output its size, leave the controller.
type BaseBackupClass string

const (
	BaseBackupHBARejected     BaseBackupClass = "hba-rejected"
	BaseBackupSenderLimit     BaseBackupClass = "wal-sender-limit"
	BaseBackupReplicationRole BaseBackupClass = "replication-privilege"
	BaseBackupAuthentication  BaseBackupClass = "authentication-failed"
	BaseBackupTLS             BaseBackupClass = "tls-verification"
	BaseBackupWALLevel        BaseBackupClass = "wal-level"
	BaseBackupSlot            BaseBackupClass = "replication-slot"
	BaseBackupTargetNotEmpty  BaseBackupClass = "target-not-empty"
	BaseBackupClientConfig    BaseBackupClass = "client-config"
	BaseBackupDiskFull        BaseBackupClass = "disk-full"
	BaseBackupTargetAccess    BaseBackupClass = "target-access"
	BaseBackupChecksum        BaseBackupClass = "checksum-failure"
	BaseBackupVersion         BaseBackupClass = "version"
	BaseBackupClosedAtStartup BaseBackupClass = "connection-closed-at-startup"
	BaseBackupConnectionLost  BaseBackupClass = "connection-lost"
	BaseBackupDocker          BaseBackupClass = "docker-cli"
	BaseBackupConnectFailed   BaseBackupClass = "connect-failed"
	BaseBackupUnclassified    BaseBackupClass = "unclassified"
)

// libpq prefixes failures while establishing a connection with this phrase.
const baseBackupStartupConnectionID = "connection to server"

// The first matching rule wins. Specific server and client diagnostics come
// before the generic transport, TLS and connection phrases that can surround
// them. Patterns are compared with lower-cased output.
var baseBackupRules = []struct {
	class    BaseBackupClass
	patterns []string
}{
	{BaseBackupHBARejected, []string{"no pg_hba.conf entry", "pg_hba.conf rejects"}},
	{BaseBackupSenderLimit, []string{"max_wal_senders", "too many clients", "remaining connection slots are reserved", "too many connections"}},
	{BaseBackupReplicationRole, []string{"must be superuser or replication role", "permission denied to start wal sender", "replication attribute"}},
	{BaseBackupAuthentication, []string{"password authentication failed", "authentication failed", "no password supplied", "scram", "channel binding"}},
	{BaseBackupTLS, []string{"certificate verify failed", "does not match host name", "server certificate", "root certificate file", "server does not support ssl"}},
	{BaseBackupWALLevel, []string{"wal level not sufficient", "wal_level"}},
	{BaseBackupSlot, []string{"replication slot", "max_replication_slots"}},
	{BaseBackupTargetNotEmpty, []string{"exists but is not empty"}},
	{BaseBackupClientConfig, []string{"service file", "definition of service", "invalid connection option", "invalid sslmode value", "missing \"=\" after", "invalid integer value"}},
	{BaseBackupDiskFull, []string{"no space left on device", "disk quota exceeded"}},
	{BaseBackupTargetAccess, []string{"could not create directory", "could not access directory", "could not create file", "could not write to file", "could not set permissions", "permission denied", "read-only file system"}},
	{BaseBackupChecksum, []string{"checksum verification failure", "checksum verification failed", "checksum mismatch", "checksum failures"}},
	{BaseBackupVersion, []string{"incompatible server version", "unsupported server version", "protocol version"}},
	{BaseBackupConnectionLost, []string{"server closed the connection unexpectedly", "ssl connection has been closed unexpectedly", "ssl syscall error",
		"unexpected eof", "connection reset by peer", "broken pipe", "could not read copy data", "could not receive data from",
		"unexpected termination of replication stream", "lost synchronization with server", "terminating connection",
		"background process terminated unexpectedly", "could not read from ready pipe", "child process exited"}},
	{BaseBackupTLS, []string{"ssl error", "ssl connection", "ssl negotiation", "ssl handshake", "sslmode", "certificate", "tls ", "tlsv"}},
	{BaseBackupDocker, []string{"error response from daemon", "unable to find image", "cannot connect to the docker daemon"}},
	{BaseBackupConnectFailed, []string{"could not connect", "connection refused", "timeout expired", "no route to host", "network is unreachable",
		"connection timed out", "could not translate host name", "name or service not known", "is the server running",
		"the database system is", baseBackupStartupConnectionID}},
}

// BaseBackupDiagnosis is the public result of classifying pg_basebackup's
// captured standard error. Bytes and Lines are set only for unknown output.
type BaseBackupDiagnosis struct {
	Class BaseBackupClass
	Bytes int
	Lines int
}

// ClassifyBaseBackup maps captured pg_basebackup (or Docker CLI) standard
// error to an allowlisted class. The output itself is never returned.
func ClassifyBaseBackup(stderr []byte) BaseBackupDiagnosis {
	text := strings.ToLower(string(stderr))
	for _, rule := range baseBackupRules {
		for _, pattern := range rule.patterns {
			if !strings.Contains(text, pattern) {
				continue
			}
			class := rule.class
			if class == BaseBackupConnectionLost && strings.Contains(text, baseBackupStartupConnectionID) {
				class = BaseBackupClosedAtStartup
			}
			return BaseBackupDiagnosis{Class: class}
		}
	}
	lines := 0
	if trimmed := bytes.TrimRight(stderr, "\r\n"); len(trimmed) > 0 {
		lines = bytes.Count(trimmed, []byte{'\n'}) + 1
	}
	return BaseBackupDiagnosis{Class: BaseBackupUnclassified, Bytes: len(stderr), Lines: lines}
}

// Valid reports whether d holds a class produced by ClassifyBaseBackup.
func (d BaseBackupDiagnosis) Valid() bool {
	if d.Class == BaseBackupUnclassified {
		return d.Bytes >= 0 && d.Lines >= 0
	}
	for _, rule := range baseBackupRules {
		if rule.class == d.Class && d.Bytes == 0 && d.Lines == 0 {
			return true
		}
	}
	return d.Class == BaseBackupClosedAtStartup && d.Bytes == 0 && d.Lines == 0
}

// Message appends the class to a fixed controller operation. Pass the result
// to OperationError, which adds the safe exit status.
func (d BaseBackupDiagnosis) Message(operation string) string {
	if !d.Valid() {
		d = BaseBackupDiagnosis{Class: BaseBackupUnclassified}
	}
	if d.Class == BaseBackupUnclassified {
		return fmt.Sprintf("%s: pg_basebackup class %s, %d stderr bytes in %d lines", operation, d.Class, d.Bytes, d.Lines)
	}
	return operation + ": pg_basebackup class " + string(d.Class)
}

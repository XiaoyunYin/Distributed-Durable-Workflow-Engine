package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"durable-agent-execution-engine/internal/k6ingress"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgproto3"
)

func legacyPostgresCertificate(t *testing.T, at time.Time) k6ingress.TLSFiles {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	leaf := &x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: at.Add(-time.Minute), NotAfter: at.Add(time.Minute),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, err := x509.CreateCertificate(rand.Reader, leaf, leaf, pub, key)
	if err != nil {
		t.Fatal(err)
	}
	private, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	cert := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	return k6ingress.TLSFiles{CA: cert, Certificate: cert, Key: pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: private})}
}

func TestFixturePostgresSCRAMChannelBinding(t *testing.T) {
	at := time.Now().UTC()
	ca, err := newControllerCA(at)
	if err != nil {
		t.Fatal(err)
	}
	modern, err := ca.certificate("owned-postgres", "")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name         string
		files        k6ingress.TLSFiles
		want, header string
	}{
		{"legacy-ed25519", legacyPostgresCertificate(t, at), "SCRAM-SHA-256", "y,,"},
		{"ecdsa-p256", modern, "SCRAM-SHA-256-PLUS", "p=tls-server-end-point,,"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l, err := net.Listen("tcp4", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer l.Close()
			cert, err := tls.X509KeyPair(tc.files.Certificate, tc.files.Key)
			if err != nil {
				t.Fatal(err)
			}
			result := make(chan error, 1)
			go func() { result <- inspectFixtureSCRAM(l, cert, tc.want, tc.header) }()
			root := filepath.Join(t.TempDir(), "ca.crt")
			if err = os.WriteFile(root, tc.files.CA, 0600); err != nil {
				t.Fatal(err)
			}
			dsn := dbLogin{role: "fixture", pass: "demo"}.dsn("127.0.0.1", l.Addr().(*net.TCPAddr).Port, "fixture", root, false)
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			c, err := pgx.Connect(ctx, dsn)
			if c != nil {
				_ = c.Close(ctx)
				t.Fatal("mock completed authentication")
			}
			if mockErr := <-result; mockErr != nil {
				t.Fatal(mockErr, err)
			}
			if err == nil || !strings.Contains(err.Error(), "fixture observed channel binding") {
				t.Fatal(err)
			}
		})
	}
}

func inspectFixtureSCRAM(l net.Listener, cert tls.Certificate, want, header string) error {
	raw, err := l.Accept()
	if err != nil {
		return err
	}
	defer raw.Close()
	_ = raw.SetDeadline(time.Now().Add(3 * time.Second))
	b := pgproto3.NewBackend(raw, raw)
	m, err := b.ReceiveStartupMessage()
	if _, ok := m.(*pgproto3.SSLRequest); err != nil || !ok {
		return fmt.Errorf("fixture expected SSL negotiation: %T %v", m, err)
	}
	if _, err = raw.Write([]byte{'S'}); err != nil {
		return err
	}
	conn := tls.Server(raw, &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12})
	b = pgproto3.NewBackend(conn, conn)
	m, err = b.ReceiveStartupMessage()
	if _, ok := m.(*pgproto3.StartupMessage); err != nil || !ok {
		return fmt.Errorf("fixture expected startup: %T %v", m, err)
	}
	if err = b.SetAuthType(pgproto3.AuthTypeSASL); err != nil {
		return err
	}
	b.Send(&pgproto3.AuthenticationSASL{AuthMechanisms: []string{"SCRAM-SHA-256-PLUS", "SCRAM-SHA-256"}})
	if err = b.Flush(); err != nil {
		return err
	}
	m, err = b.Receive()
	offer, ok := m.(*pgproto3.SASLInitialResponse)
	if err != nil || !ok || offer.AuthMechanism != want || !bytes.HasPrefix(offer.Data, []byte(header)) {
		return fmt.Errorf("fixture expected %s with %q, observed %v: %v", want, header, m, err)
	}
	b.Send(&pgproto3.ErrorResponse{Severity: "FATAL", Code: "28000", Message: "fixture observed channel binding"})
	return b.Flush()
}

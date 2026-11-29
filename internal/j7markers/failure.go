package j7markers

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strings"
)

// Failure describes a marker submit using only fields that can be made public.
// It deliberately does not carry a request, response body or transport error.
type Failure struct {
	Sequence   int
	Authority  string
	Class      string
	HTTPStatus int
	EngineCode string
	detail     string
}

func (f *Failure) Error() string {
	if f.detail != "" {
		return fmt.Sprintf("marker submit failed (%s): %s", f.Class, f.detail)
	}
	return fmt.Sprintf("marker submit failed (%s)", f.Class)
}

func requestFailureClass(err error, fallback string) string {
	var timeout net.Error
	var verify *tls.CertificateVerificationError
	var unknown x509.UnknownAuthorityError
	var invalid x509.CertificateInvalidError
	var hostname x509.HostnameError
	var record tls.RecordHeaderError
	var alert tls.AlertError
	var op *net.OpError
	switch {
	case errors.Is(err, context.Canceled):
		return "context_cancelled"
	case errors.Is(err, context.DeadlineExceeded), errors.As(err, &timeout) && timeout.Timeout():
		return "timeout"
	case errors.As(err, &verify), errors.As(err, &unknown), errors.As(err, &invalid),
		errors.As(err, &hostname), errors.As(err, &record), errors.As(err, &alert):
		return "tls"
	case errors.As(err, &op) && op.Op == "remote error" && strings.HasPrefix(op.Err.Error(), "tls:"):
		return "tls"
	default:
		return fallback
	}
}

// Only codes emitted by the engine's submission endpoint and its auth
// middleware are public. An arbitrary peer may put anything in error.code.
func SubmitErrorCodeAllowed(code string) bool {
	switch code {
	case "UNAUTHENTICATED", "FORBIDDEN", "INVALID_REQUEST", "NOT_FOUND", "DEFINITION_NOT_FOUND",
		"UNKNOWN_INITIAL_NODE", "PAYLOAD_CONFLICT", "WORKFLOW_ID_CONFLICT", "ADMISSION_LIMIT",
		"BACKPRESSURE", "GRAPH_VIOLATION", "K6_DISPATCH_UNAVAILABLE", "DATABASE_UNAVAILABLE", "INTERNAL_ERROR":
		return true
	default:
		return false
	}
}

func submitErrorCode(body []byte) string {
	var res struct {
		Error struct {
			Code string
		}
	}
	if json.Unmarshal(body, &res) == nil && SubmitErrorCodeAllowed(res.Error.Code) {
		return res.Error.Code
	}
	return ""
}

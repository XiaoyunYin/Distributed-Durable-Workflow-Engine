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
	"time"
)

const MissedSendWindow = "MISSED_SEND_WINDOW"
const sendDiagnosticLimit = int64(60 * time.Second)

// SendWindowDiagnostics records bounded nanoseconds, with the start and
// deviation relative to the fixed schedule.
type SendWindowDiagnostics struct {
	PrearmStartOffsetNS int64 `json:"prearm_start_offset_ns"`
	TokenNS             int64 `json:"token_ns"`
	IntentFsyncNS       int64 `json:"intent_fsync_ns"`
	WaitNS              int64 `json:"wait_ns"`
	DeviationNS         int64 `json:"deviation_ns"`
}

func (d SendWindowDiagnostics) Valid() bool {
	return d.PrearmStartOffsetNS >= -int64(sendPrearmMax) && d.PrearmStartOffsetNS <= sendDiagnosticLimit &&
		d.DeviationNS >= -int64(sendPrearmMax) && d.DeviationNS <= sendDiagnosticLimit &&
		min(d.TokenNS, d.IntentFsyncNS, d.WaitNS) >= 0 && max(d.TokenNS, d.IntentFsyncNS, d.WaitNS) <= sendDiagnosticLimit
}

func sendWindowDiagnostics(start, token, fsync, wait, deviation int64) *SendWindowDiagnostics {
	return &SendWindowDiagnostics{
		PrearmStartOffsetNS: min(max(start, -int64(sendPrearmMax)), sendDiagnosticLimit),
		TokenNS:             min(max(token, 0), sendDiagnosticLimit),
		IntentFsyncNS:       min(max(fsync, 0), sendDiagnosticLimit),
		WaitNS:              min(max(wait, 0), sendDiagnosticLimit),
		DeviationNS:         min(max(deviation, -int64(sendPrearmMax)), sendDiagnosticLimit),
	}
}

// Failure describes a marker submit using only fields that can be made public.
// It deliberately does not carry a request, response body or transport error.
type Failure struct {
	Sequence   int
	Authority  string
	Class      string
	HTTPStatus int
	EngineCode string
	SendWindow *SendWindowDiagnostics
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

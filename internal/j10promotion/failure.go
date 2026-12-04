package j10promotion

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"syscall"
	"unicode/utf8"
)

const failureMessageLimit = 2 << 10

type CellStep string

const (
	CellExecute          CellStep = "execute"
	CellCreatePaths      CellStep = "create-paths"
	CellRetainDirectory  CellStep = "retain-directory"
	CellCapacity         CellStep = "capacity"
	CellWorkload         CellStep = "workload"
	CellCA               CellStep = "ca"
	CellSampler          CellStep = "sampler"
	CellDatabases        CellStep = "databases"
	CellTopologyValidate CellStep = "topology-validate"
	CellMigrations       CellStep = "migrations"
	CellImage            CellStep = "image"
	CellBinding          CellStep = "binding"
	CellFinalize         CellStep = "finalize"
	CellRetainBundle     CellStep = "retain-bundle"
	CellHeldRequest      CellStep = "held-request"
	CellNamespace        CellStep = "namespace"
	CellInventory        CellStep = "inventory"
	CellRetainCleanup    CellStep = "retain-cleanup"
	CellRetainResources  CellStep = "retain-resources"
	CellRetainBroker     CellStep = "retain-broker"
	CellEvidence         CellStep = "evidence"
	CellMarkerAck        CellStep = "marker-acknowledgment"
	CellSourceTerminal   CellStep = "source-terminal"
	CellHealthyWAL       CellStep = "healthy-wal-read"
	CellMarkerReplay     CellStep = "marker-replay"
	CellRetainMarkers    CellStep = "retain-marker-diagnostics"
	CellReadWorkflow     CellStep = "read-workflow"
	CellScheduleActivity CellStep = "schedule-activity"
	CellReadScheduled    CellStep = "read-scheduled-revision"
	CellCreateAttempt    CellStep = "create-attempt"
	CellClaim            CellStep = "claim"
	CellResultSubmission CellStep = "result"
)

type operationError struct {
	message string
	cause   error
}

func (e *operationError) Error() string { return e.message }
func (e *operationError) Unwrap() error { return e.cause }

// OperationError annotates a non-nil error with a fixed controller-authored
// message. Keep command output, arguments, paths and user data out of message.
func OperationError(message string, cause error) error {
	if cause == nil {
		return nil
	}
	return &operationError{message: FailureMessage(message, cause), cause: cause}
}

// OperationDiagnostic retains a controller-authored diagnostic that already
// classifies its cause. Like OperationError, it must never include raw error text.
func OperationDiagnostic(message string, cause error) error {
	if cause == nil {
		return nil
	}
	return &operationError{message: boundFailureMessage(message), cause: cause}
}

// FailureMessage returns a known safe diagnostic, or a fixed fallback with
// safe status information. The original error text is never rendered.
func FailureMessage(fallback string, cause error) string {
	var operation *operationError
	var bootstrap *bootstrapError
	switch {
	case errors.As(cause, &operation):
		return operation.message
	case errors.As(cause, &bootstrap):
		return bootstrap.failure.Message
	default:
		return boundedFailureMessage(fallback, cause)
	}
}

func boundedFailureMessage(message string, cause error) string {
	var exit interface{ ExitCode() int }
	var errno syscall.Errno
	switch {
	case errors.Is(cause, context.Canceled):
		message += ": canceled"
	case errors.Is(cause, context.DeadlineExceeded):
		message += ": deadline exceeded"
	case errors.Is(cause, os.ErrExist):
		message += ": already exists"
	case errors.Is(cause, os.ErrNotExist):
		message += ": missing"
	case errors.Is(cause, os.ErrPermission):
		message += ": permission denied"
	case errors.As(cause, &exit):
		message += fmt.Sprintf(": exit status %d", exit.ExitCode())
	case errors.As(cause, &errno):
		message += fmt.Sprintf(": OS error %d", errno)
	}
	return boundFailureMessage(message)
}

func boundFailureMessage(message string) string {
	message = strings.ToValidUTF8(message, "\uFFFD")
	if len(message) > failureMessageLimit {
		end := failureMessageLimit
		for !utf8.RuneStart(message[end]) {
			end--
		}
		message = message[:end]
	}
	return message
}

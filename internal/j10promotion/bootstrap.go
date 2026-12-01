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

type BootstrapStage string

const (
	BootstrapCapacity     BootstrapStage = "capacity"
	BootstrapTools        BootstrapStage = "tools"
	BootstrapImages       BootstrapStage = "images"
	BootstrapCluster      BootstrapStage = "cluster"
	BootstrapFixtureImage BootstrapStage = "fixture-image"
	BootstrapWitness      BootstrapStage = "witness"
	BootstrapUnknown      BootstrapStage = "unknown"

	bootstrapMessageLimit = 2 << 10
)

type CapacitySample struct {
	CPUs         int              `json:"logical_cpu_count"`
	InstalledKiB int64            `json:"installed_memory_kib"`
	AvailableKiB int64            `json:"available_memory_kib"`
	SwapKiB      int64            `json:"swap_used_kib"`
	Filesystems  map[string]int64 `json:"free_kib_by_filesystem"`
}

type BootstrapFailure struct {
	Stage    BootstrapStage  `json:"stage"`
	Message  string          `json:"message"`
	Capacity *CapacitySample `json:"capacity,omitempty"`
}

type bootstrapError struct {
	failure BootstrapFailure
	cause   error
}

func (e *bootstrapError) Error() string { return e.failure.Message }
func (e *bootstrapError) Unwrap() error { return e.cause }

// Wrap builds the public diagnostic from a controller-authored message and
// safe status information. The original error is available through Unwrap.
// Callers must use fixed messages with no command output, arguments or paths.
func (f BootstrapFailure) Wrap(cause error) error {
	switch f.Stage {
	case BootstrapCapacity, BootstrapTools, BootstrapImages, BootstrapCluster, BootstrapFixtureImage, BootstrapWitness:
	default:
		f = BootstrapFailure{Stage: BootstrapUnknown, Message: "unclassified bootstrap failure"}
	}
	var exit interface{ ExitCode() int }
	var errno syscall.Errno
	switch {
	case errors.Is(cause, context.Canceled):
		f.Message += ": canceled"
	case errors.Is(cause, context.DeadlineExceeded):
		f.Message += ": deadline exceeded"
	case errors.Is(cause, os.ErrExist):
		f.Message += ": already exists"
	case errors.Is(cause, os.ErrNotExist):
		f.Message += ": missing"
	case errors.Is(cause, os.ErrPermission):
		f.Message += ": permission denied"
	case errors.As(cause, &exit):
		f.Message += fmt.Sprintf(": exit status %d", exit.ExitCode())
	case errors.As(cause, &errno):
		f.Message += fmt.Sprintf(": OS error %d", errno)
	}
	f.Message = strings.ToValidUTF8(f.Message, "\uFFFD")
	if len(f.Message) > bootstrapMessageLimit {
		end := bootstrapMessageLimit
		for !utf8.RuneStart(f.Message[end]) {
			end--
		}
		f.Message = f.Message[:end]
	}
	return &bootstrapError{failure: f, cause: cause}
}

func publicBootstrapError(err error) *bootstrapError {
	f := BootstrapFailure{Stage: BootstrapUnknown, Message: "unclassified bootstrap failure"}
	var typed *bootstrapError
	if errors.As(err, &typed) {
		f = typed.failure
	}
	// The backend can join its primary error with cleanup errors. Keep that
	// chain while rendering only the primary diagnostic.
	return &bootstrapError{failure: f, cause: err}
}

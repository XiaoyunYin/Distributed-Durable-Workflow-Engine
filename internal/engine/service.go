package engine

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"durable-agent-execution-engine/internal/partition"
	"durable-agent-execution-engine/internal/state"
	"durable-agent-execution-engine/internal/telemetry"
)

const schedulerIterationTimeout = 5 * time.Second
const schedulerPageSize = 100

type ServeOptions struct {
	K6                      *K6Options
	AfterLeaseAcquired      func(context.Context, state.Lease) error
	BeforeResultConsumption func(state.ConsumeResultInput, state.Attempt) error
	Tracing                 *telemetry.Tracing
	Drain                   <-chan struct{}
	LegacyShutdown          bool
	LeaseTakeover           LeaseTakeoverHooks
	ScanInterval            time.Duration
	ObserveScheduler        func(SchedulerSettings)
}

type SchedulerSettings struct {
	ScanMillis          int64    `json:"scan_ms"`
	PageSize            int      `json:"page_size"`
	IterationMillis     int64    `json:"iteration_ms"`
	LeaseMillis         int64    `json:"ownership_lease_ms"`
	DispatchMillis      int64    `json:"dispatch_lease_ms"`
	WakeSources         []string `json:"wake_sources"`
	WaitingApproval     bool     `json:"waiting_approval"`
	TimeoutRetry        bool     `json:"timeout_retry"`
	OwnershipPartitions uint64   `json:"ownership_partitions"`
	ScanRule            string   `json:"scan_rule"`
}

// LeaseTakeoverHooks connects the tagged scheduler to lease-fencing boundaries.
// A nil callback uses the normal store operation and iteration deadline.
type LeaseTakeoverHooks struct {
	Acquire       func(context.Context, *state.Store, state.Workflow, string, time.Duration) (state.Lease, bool, func() (bool, error), error)
	CreateAttempt func(context.Context, context.Context, *state.Store, state.AttemptInput) (state.Attempt, error)
	Renew         func(context.Context, context.Context, *state.Store, state.Workflow, state.LeaseRef, time.Duration) (state.Lease, error)
	AfterRelease  func(state.LeaseRef, error)
}

// Serve scans one explicit namespace. It never executes activities in the
// scheduler process and never borrows an unacquired partition lease.
func Serve(ctx context.Context, store *state.Store, namespace string, wake <-chan struct{}) error {
	return ServeWithOptions(ctx, store, namespace, wake, ServeOptions{})
}

func ServeWithOptions(ctx context.Context, store *state.Store, namespace string, wake <-chan struct{}, options ServeOptions) error {
	if namespace == "" {
		return errors.New("scheduler namespace is required")
	}
	runner := New(store, nil)
	runner.ExternalActivities = true
	runner.K6 = options.K6
	runner.AfterLeaseAcquired = options.AfterLeaseAcquired
	runner.BeforeResultConsumption = options.BeforeResultConsumption
	runner.leaseTakeover = options.LeaseTakeover
	runner.schedulerContext = ctx
	runner.Tracing = options.Tracing
	runner.LegacyShutdown = options.LegacyShutdown
	runner.OwnerID, runner.ActorID = state.NewID(), "runtime-scheduler"
	runner.LeaseTTL, runner.AttemptLease = 15*time.Second, 30*time.Second
	cursor := ""
	scanInterval := options.ScanInterval
	if scanInterval <= 0 {
		scanInterval = 500 * time.Millisecond
	}
	if options.ObserveScheduler != nil {
		wakes := []string{"ticker"}
		if wake != nil {
			wakes = append(wakes, "kafka_event_ingestor")
		}
		approval, timeoutRetry := store.RuntimeRepairModes()
		options.ObserveScheduler(SchedulerSettings{
			ScanMillis: scanInterval.Milliseconds(), PageSize: schedulerPageSize,
			IterationMillis: schedulerIterationTimeout.Milliseconds(), LeaseMillis: runner.LeaseTTL.Milliseconds(),
			DispatchMillis: runner.AttemptLease.Milliseconds(), WakeSources: wakes,
			WaitingApproval: approval, TimeoutRetry: timeoutRetry, OwnershipPartitions: partition.PartitionCount,
			ScanRule: "namespace:keyset/workflow_id:active_or_pending_wakeup_or_cancel",
		})
	}
	ticker := time.NewTicker(scanInterval)
	defer ticker.Stop()
	for {
		select {
		case <-options.Drain:
			return nil
		default:
		}
		scanCtx, scanCancel := context.WithTimeout(ctx, schedulerIterationTimeout)
		ids, err := store.RuntimeWork(scanCtx, namespace, cursor, schedulerPageSize)
		scanCancel()
		if err != nil {
			slog.Warn("scheduler repair scan failed", "error", err)
		} else {
			for _, id := range ids {
				select {
				case <-options.Drain:
					return nil
				default:
				}
				cursor = id
				iterationCtx, iterationCancel := context.WithTimeout(ctx, schedulerIterationTimeout)
				_, runErr := runner.Run(iterationCtx, id)
				iterationCancel()
				if runErr != nil && !errors.Is(runErr, state.ErrLeaseNotOwned) &&
					!errors.Is(runErr, state.ErrLeaseAcquisitionTimeout) &&
					!errors.Is(runErr, state.ErrK6ResultPending) &&
					!errors.Is(runErr, state.ErrRevisionConflict) && !errors.Is(runErr, state.ErrAttemptNotCurrent) {
					slog.Warn("scheduler pass failed", "workflow_id", id, "error", runErr)
				}
			}
			if len(ids) < schedulerPageSize {
				cursor = ""
			}
		}
		select {
		case <-options.Drain:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		case <-wake:
		}
	}
}

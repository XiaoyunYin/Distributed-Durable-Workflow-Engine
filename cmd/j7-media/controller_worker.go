package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"strings"
	"time"

	j10 "durable-agent-execution-engine/internal/j10promotion"
	"durable-agent-execution-engine/internal/j7fences"
	"durable-agent-execution-engine/internal/state"
	"durable-agent-execution-engine/internal/transport"
	"github.com/google/uuid"
)

type workerFixtureConfig struct {
	ControlOrigin, Broker, CA string
	Held                      []string
	PromotionDiagnostics      bool `json:",omitempty"`
}
type fixtureClaim struct {
	Attempt  int64             `json:"attempt_number"`
	Token    string            `json:"claim_token"`
	Deadline time.Time         `json:"heartbeat_deadline"`
	Dispatch *state.K6Dispatch `json:"k6_dispatch"`
}

type fixtureWorkerControl struct {
	http        fixtureHTTP
	retryWait   func(context.Context, time.Duration) error
	diagnostics io.Writer
}

func (c fixtureWorkerControl) post(ctx context.Context, operation, path string, raw []byte) (int, []byte, error) {
	if c.retryWait == nil {
		return c.http.post(ctx, path, "", raw)
	}
	var firstClass string
	attempts := 0
	defer func() {
		if firstClass != "" && c.diagnostics != nil {
			fmt.Fprintf(c.diagnostics, "j10-worker-retry %s %s %d\n", operation, firstClass, attempts)
		}
	}()
	// The caller has already encoded the request. In particular, claim
	// retries must reuse the same request ID even if the first claim landed.
	for delay := 200 * time.Millisecond; ; delay = min(2*delay, 5*time.Second) {
		if err := ctx.Err(); err != nil {
			return 0, nil, err
		}
		attempts++
		status, reply, err := c.http.post(ctx, path, "", raw)
		if ctx.Err() != nil {
			return 0, nil, ctx.Err()
		}
		class := fixtureWorkerRetryClass(status, err)
		if class == "" {
			return status, reply, err
		}
		if firstClass == "" {
			firstClass = class
		}
		if err := c.retryWait(ctx, delay); err != nil {
			return 0, nil, err
		}
	}
}

func fixtureWorkerRetryClass(status int, err error) string {
	switch {
	case status >= 400 && status < 500:
		return ""
	case status >= 500 && status < 600:
		return "http-5xx"
	case status == 0:
		return "no-response"
	case err != nil:
		return "unreadable-response"
	default:
		return ""
	}
}

func waitFixtureWorkerRetry(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func attemptPath(w, n string, i int) string {
	return fmt.Sprintf("/v1/workflows/%s/nodes/%s/iterations/%d", w, n, i)
}
func claimFixture(ctx context.Context, client fixtureHTTP, w, n string, i int, a int64) (fixtureClaim, int, error) {
	return (fixtureWorkerControl{http: client}).claim(ctx, w, n, i, a)
}

func (control fixtureWorkerControl) claim(ctx context.Context, w, n string, i int, a int64) (fixtureClaim, int, error) {
	var c fixtureClaim
	raw, _ := json.Marshal(map[string]any{"worker_id": "j7-worker", "request_id": state.NewID(), "expected_attempt": a, "attempt_lease_ms": 60000})
	status, response, err := control.post(ctx, "claim", attemptPath(w, n, i)+"/claim", raw)
	if err = fixtureWorkerResponse("claim", status, http.StatusOK, response, err); err != nil {
		return c, status, err
	}
	if err = json.Unmarshal(response, &c); err != nil {
		return fixtureClaim{}, status, fixtureWorkerError("claim", status, "MALFORMED_SUCCESS", "", err)
	}
	reason := ""
	switch {
	case c.Attempt != a:
		reason = "WRONG_ATTEMPT"
	case c.Token == "":
		reason = "MISSING_TOKEN"
	case c.Deadline.IsZero():
		reason = "MISSING_DEADLINE"
	}
	if reason != "" {
		return fixtureClaim{}, status, fixtureWorkerError("claim", status, reason, "", nil)
	}
	return c, status, nil
}
func resultFixture(ctx context.Context, client fixtureHTTP, w, n string, i int, c fixtureClaim, payload json.RawMessage) error {
	_, _, err := submitFixtureResult(ctx, client, w, n, i, c, payload)
	return err
}

func submitFixtureResult(ctx context.Context, client fixtureHTTP, w, n string, i int, c fixtureClaim, payload json.RawMessage) (int, []byte, error) {
	return (fixtureWorkerControl{http: client}).submitResult(ctx, w, n, i, c, payload)
}

func (control fixtureWorkerControl) submitResult(ctx context.Context, w, n string, i int, c fixtureClaim, payload json.RawMessage) (int, []byte, error) {
	raw, err := json.Marshal(map[string]any{"attempt_number": c.Attempt, "claim_token": c.Token, "attempt_state": "SUCCEEDED", "payload": payload})
	if err != nil {
		return 0, nil, fixtureWorkerError("result", 0, "INVALID_REQUEST", "", err)
	}
	status, response, err := control.post(ctx, "result", attemptPath(w, n, i)+"/result", raw)
	expected := http.StatusOK
	if n == state.K6Activity {
		expected = http.StatusAccepted
	}
	return status, response, fixtureWorkerResponse("result", status, expected, response, err)
}

func fixtureWorkerResponse(operation string, status, expected int, body []byte, err error) error {
	switch {
	case err != nil && status == 0:
		return fixtureWorkerError(operation, 0, "NO_RESPONSE", "", err)
	case err != nil:
		return fixtureWorkerError(operation, status, "UNREADABLE_RESPONSE", "", err)
	case status != expected:
		return fixtureWorkerError(operation, status, "API_REJECTED", j7fences.WorkerAPIErrorCode(body), nil)
	default:
		return nil
	}
}

func fixtureWorkerError(operation string, status int, reason, code string, cause error) error {
	message := "worker-control " + operation + " " + reason
	if status > 0 {
		message += fmt.Sprintf(" HTTP %d", status)
	}
	if code != "" {
		message += " " + code
	}
	if cause == nil {
		cause = errors.New(message)
	}
	return j10.OperationError(message, cause)
}
func runFixtureWorker(ctx context.Context, path string) error {
	var cfg workerFixtureConfig
	if _, err := readFaultJSON(path, &cfg); err != nil {
		return err
	}
	var diagnostics io.Writer
	if cfg.PromotionDiagnostics {
		diagnostics = os.Stdout
	}
	g, err := transport.ConsumerGenerationFromEnvironment()
	if err != nil {
		return err
	}
	broker, err := transport.NewKafkaSource([]string{cfg.Broker}, state.TaskTopic, g.WorkerID())
	if err != nil {
		return err
	}
	defer broker.Close()
	tlsClient, err := fixtureClientTransport([]byte(cfg.CA))
	if err != nil {
		return err
	}
	return consumeFixtureTasks(ctx, broker, func(ctx context.Context, message transport.Message) error {
		token, err := os.ReadFile("/tokens/worker")
		if err != nil {
			return errors.New("worker fixture projected token is unavailable")
		}
		control := newFixtureHTTP(cfg.ControlOrigin, strings.TrimSpace(string(token)), tlsClient)
		return acceptFixtureTask(ctx, cfg, broker, control, message, diagnostics)
	})
}

func consumeFixtureTasks(ctx context.Context, broker transport.MessageSource, accept func(context.Context, transport.Message) error) error {
	for ctx.Err() == nil {
		message, err := broker.Receive(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			return err
		}
		if err := accept(ctx, message); err != nil {
			if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
				return nil
			}
			return err
		}
	}
	return nil
}

func acceptFixtureTask(ctx context.Context, cfg workerFixtureConfig, broker transport.MessageSource,
	control fixtureHTTP, m transport.Message, diagnostics io.Writer) error {
	worker := fixtureWorkerControl{http: control, retryWait: waitFixtureWorkerRetry, diagnostics: diagnostics}
	return worker.accept(ctx, cfg.Held, broker, m)
}

func (control fixtureWorkerControl) accept(ctx context.Context, held []string, broker transport.MessageSource, m transport.Message) error {
	raw, err := json.Marshal(map[string]any{"event_id": m.EventID, "topic": m.Topic, "partition": m.Partition, "offset": m.Offset,
		"event_type": m.EventType, "schema_version": m.SchemaVersion, "payload": []byte(m.Payload)})
	if err != nil {
		return err
	}
	status, reply, err := control.post(ctx, "delivery", "/v1/worker-deliveries", raw)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	var delivery struct {
		Commit      bool                   `json:"commit_offset"`
		Next        int64                  `json:"next_offset"`
		Task        *state.RuntimeActivity `json:"task"`
		Disposition state.InboxDisposition `json:"disposition"`
	}
	if err != nil || status != http.StatusOK || json.Unmarshal(reply, &delivery) != nil ||
		safeWorkerDisposition(delivery.Disposition) == "unknown" || (delivery.Commit && delivery.Next <= m.Offset) {
		return errors.New("ordinary worker inbox disposition was not recorded")
	}
	var commitErr error
	if delivery.Commit {
		commitErr = broker.Commit(ctx, m, delivery.Next)
	}
	if control.diagnostics != nil {
		if id, err := uuid.Parse(m.EventID); err == nil {
			fmt.Fprintf(control.diagnostics, "j10-delivery %s %s %t %t\n", id,
				safeWorkerDisposition(delivery.Disposition), delivery.Task != nil, delivery.Commit && commitErr == nil)
		}
	}
	if commitErr != nil {
		return commitErr
	}
	task := delivery.Task
	if task == nil || slices.Contains(held, task.WorkflowID) {
		return nil
	}
	if task.ActivityName != "pure.echo" || task.ActivityVersion != "v1" {
		return errors.New("J7 worker received an unplanned activity")
	}
	cl, status, err := control.claim(ctx, task.WorkflowID, task.NodeID, task.Iteration, task.AttemptNumber)
	if status == http.StatusConflict {
		// The ordinary scheduler or another delivery superseded this notice.
		return nil
	}
	if err != nil {
		return err
	}
	status, reply, err = control.submitResult(ctx, task.WorkflowID, task.NodeID, task.Iteration, cl, task.Input)
	if err != nil {
		return err
	}
	var receipt state.ResultReceipt
	if err := json.Unmarshal(reply, &receipt); err != nil {
		return fixtureWorkerError("result", status, "MALFORMED_SUCCESS", "", err)
	}
	if receipt.AttemptNumber != cl.Attempt || receipt.WorkflowID != task.WorkflowID ||
		receipt.NodeID != task.NodeID || receipt.Iteration != task.Iteration {
		return fixtureWorkerError("result", status, "WRONG_RECEIPT", "", nil)
	}
	return nil
}

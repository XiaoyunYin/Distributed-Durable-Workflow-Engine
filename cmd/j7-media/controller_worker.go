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

func attemptPath(w, n string, i int) string {
	return fmt.Sprintf("/v1/workflows/%s/nodes/%s/iterations/%d", w, n, i)
}
func claimFixture(ctx context.Context, client fixtureHTTP, w, n string, i int, a int64) (fixtureClaim, int, error) {
	var c fixtureClaim
	raw, _ := json.Marshal(map[string]any{"worker_id": "j7-worker", "request_id": state.NewID(), "expected_attempt": a, "attempt_lease_ms": 60000})
	status, response, err := client.post(ctx, attemptPath(w, n, i)+"/claim", "", raw)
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
	raw, err := json.Marshal(map[string]any{"attempt_number": c.Attempt, "claim_token": c.Token, "attempt_state": "SUCCEEDED", "payload": payload})
	if err != nil {
		return 0, nil, fixtureWorkerError("result", 0, "INVALID_REQUEST", "", err)
	}
	status, response, err := client.post(ctx, attemptPath(w, n, i)+"/result", "", raw)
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
	for ctx.Err() == nil {
		message, err := broker.Receive(ctx)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			return err
		}
		token, err := os.ReadFile("/tokens/worker")
		if err != nil {
			return errors.New("worker fixture projected token is unavailable")
		}
		control := newFixtureHTTP(cfg.ControlOrigin, strings.TrimSpace(string(token)), tlsClient)
		if err := acceptFixtureTask(ctx, cfg, broker, control, message, diagnostics); err != nil {
			return err
		}
	}
	return ctx.Err()
}
func acceptFixtureTask(ctx context.Context, cfg workerFixtureConfig, broker transport.MessageSource,
	control fixtureHTTP, m transport.Message, diagnostics io.Writer) error {
	raw, err := json.Marshal(map[string]any{"event_id": m.EventID, "topic": m.Topic, "partition": m.Partition, "offset": m.Offset,
		"event_type": m.EventType, "schema_version": m.SchemaVersion, "payload": []byte(m.Payload)})
	if err != nil {
		return err
	}
	status, reply, err := control.post(ctx, "/v1/worker-deliveries", "", raw)
	var delivery struct {
		Commit      bool                   `json:"commit_offset"`
		Next        int64                  `json:"next_offset"`
		Task        *state.RuntimeActivity `json:"task"`
		Disposition state.InboxDisposition `json:"disposition"`
	}
	if err != nil || status != 200 || json.Unmarshal(reply, &delivery) != nil {
		return errors.New("ordinary worker inbox disposition was not recorded")
	}
	var commitErr error
	if delivery.Commit {
		commitErr = broker.Commit(ctx, m, delivery.Next)
	}
	if diagnostics != nil {
		if id, err := uuid.Parse(m.EventID); err == nil {
			fmt.Fprintf(diagnostics, "j10-delivery %s %s %t %t\n", id,
				safeWorkerDisposition(delivery.Disposition), delivery.Task != nil, delivery.Commit && commitErr == nil)
		}
	}
	if commitErr != nil {
		return commitErr
	}
	task := delivery.Task
	if task == nil || slices.Contains(cfg.Held, task.WorkflowID) {
		return nil
	}
	if task.ActivityName != "pure.echo" || task.ActivityVersion != "v1" {
		return errors.New("J7 worker received an unplanned activity")
	}
	cl, status, err := claimFixture(ctx, control, task.WorkflowID, task.NodeID, task.Iteration, task.AttemptNumber)
	if status == http.StatusConflict {
		return nil
	} // the ordinary scheduler or another delivery superseded this notice
	if err != nil {
		return err
	}
	return resultFixture(ctx, control, task.WorkflowID, task.NodeID, task.Iteration, cl, task.Input)
}

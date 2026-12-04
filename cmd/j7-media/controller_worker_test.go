package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"durable-agent-execution-engine/internal/state"
	"durable-agent-execution-engine/internal/transport"
)

const (
	retryDeliveryPath = "/v1/worker-deliveries"
	retryClaimPath    = "/v1/workflows/probe/nodes/pure.echo/iterations/0/claim"
	retryResultPath   = "/v1/workflows/probe/nodes/pure.echo/iterations/0/result"
	retryTaskReply    = `{"disposition":"ACCEPTED","commit_offset":true,"next_offset":42,"task":` +
		`{"workflow_id":"probe","node_id":"pure.echo","attempt_number":1,"activity_name":"pure.echo","activity_version":"v1","input":{"echo":7}}}`
	retryClaimReply  = `{"attempt_number":1,"claim_token":"private-claim","heartbeat_deadline":"2030-01-01T00:00:00Z"}`
	retryResultReply = `{"Disposition":"ACCEPTED","WorkflowID":"probe","NodeID":"pure.echo","Iteration":0,"AttemptNumber":1,"AttemptState":"SUCCEEDED","Payload":{"echo":7}}`
)

type workerRetryRequest struct {
	path, body string
}

type workerRetryResponse struct {
	path   string
	status int
	body   string
	err    error
}

func workerRetryTestClient(t *testing.T, responses []workerRetryResponse, calls *[]workerRetryRequest) fixtureHTTP {
	t.Helper()
	return fixtureHTTP{origin: "https://private-worker.fixture", token: "private-projected-token", client: &http.Client{
		Transport: fixtureSubmissionTransport(func(req *http.Request) (*http.Response, error) {
			defer req.Body.Close()
			body, err := io.ReadAll(req.Body)
			if err != nil {
				t.Fatal(err)
			}
			index := len(*calls)
			*calls = append(*calls, workerRetryRequest{req.URL.Path, string(body)})
			if index >= len(responses) || req.Method != http.MethodPost || req.URL.Path != responses[index].path {
				t.Fatalf("unexpected worker request %d %s %s", index, req.Method, req.URL.Path)
			}
			reply := responses[index]
			if reply.status == 0 {
				return nil, reply.err
			}
			var replyBody io.Reader = strings.NewReader(reply.body)
			if reply.err != nil {
				replyBody = iotest.ErrReader(reply.err)
			}
			return &http.Response{StatusCode: reply.status, Body: io.NopCloser(replyBody)}, nil
		}),
	}}
}

func workerRetryMessage(offset int64) transport.Message {
	return transport.Message{EventID: state.NewID(), Topic: state.TaskTopic, Partition: 2,
		Offset: offset, EventType: "ACTIVITY_SCHEDULED", SchemaVersion: 1, Payload: []byte(`{"echo":7}`)}
}

func TestFixtureWorkerRetriesDelivery(t *testing.T) {
	const failWithCommit = `{"disposition":"ACCEPTED","commit_offset":true,"next_offset":900}`
	for _, tc := range []struct {
		class string
		first workerRetryResponse
	}{
		{"http-5xx", workerRetryResponse{path: retryDeliveryPath, status: 503, body: failWithCommit}},
		{"no-response", workerRetryResponse{path: retryDeliveryPath, err: errors.New("private-transport-error")}},
		{"unreadable-response", workerRetryResponse{path: retryDeliveryPath, status: 200, err: errors.New("private-body-error")}},
	} {
		t.Run(tc.class, func(t *testing.T) {
			first, second := workerRetryMessage(41), workerRetryMessage(42)
			broker := transport.NewMemorySource([]transport.Message{first, second})
			var calls []workerRetryRequest
			var logs bytes.Buffer
			var waits []time.Duration
			control := fixtureWorkerControl{
				http: workerRetryTestClient(t, []workerRetryResponse{
					tc.first,
					{retryDeliveryPath, 200, `{"disposition":"ACCEPTED","commit_offset":true,"next_offset":42}`, nil},
					{retryDeliveryPath, 200, `{"disposition":"ACCEPTED","commit_offset":true,"next_offset":43}`, nil},
				}, &calls),
				diagnostics: &logs,
				retryWait: func(_ context.Context, delay time.Duration) error {
					waits = append(waits, delay)
					if len(broker.Commits()) != 0 {
						t.Fatal("worker committed an offset during a failed delivery")
					}
					return nil
				},
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			err := consumeFixtureTasks(ctx, broker, func(ctx context.Context, m transport.Message) error {
				err := control.accept(ctx, nil, broker, m)
				if m.EventID == second.EventID {
					cancel()
				}
				return err
			})
			if err != nil || len(calls) != 3 || calls[0] != calls[1] || calls[1] == calls[2] ||
				!strings.Contains(calls[0].body, first.EventID) || !strings.Contains(calls[2].body, second.EventID) ||
				!slices.Equal(waits, []time.Duration{200 * time.Millisecond}) ||
				!slices.Equal(broker.Commits(), []int64{42, 43}) {
				t.Fatalf("J10_WORKER_RETRY: delivery did not retry the same record and continue, requests=%d waits=%v commits=%v err=%v",
					len(calls), waits, broker.Commits(), err)
			}
			want := fmt.Sprintf("j10-worker-retry delivery %s 2\nj10-delivery %s ACCEPTED false true\nj10-delivery %s ACCEPTED false true\n",
				tc.class, first.EventID, second.EventID)
			if logs.String() != want {
				t.Fatalf("unexpected delivery diagnostics %q", logs.String())
			}
		})
	}
}

func TestFixtureWorkerPersistentFailureWaitsForCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	wantWaits := []time.Duration{200, 400, 800, 1600, 3200, 5000, 5000}
	for i := range wantWaits {
		wantWaits[i] *= time.Millisecond
	}
	var calls []workerRetryRequest
	var waits []time.Duration
	var logs bytes.Buffer
	replies := make([]workerRetryResponse, len(wantWaits))
	for i := range replies {
		replies[i] = workerRetryResponse{path: retryDeliveryPath, status: []int{502, 503, 504}[i%3], body: "private-server-output"}
	}
	control := fixtureWorkerControl{
		http:        workerRetryTestClient(t, replies, &calls),
		diagnostics: &logs,
		retryWait: func(ctx context.Context, delay time.Duration) error {
			waits = append(waits, delay)
			if len(waits) == len(wantWaits) {
				cancel()
				return waitFixtureWorkerRetry(ctx, delay)
			}
			return nil
		},
	}
	broker := transport.NewMemorySource([]transport.Message{workerRetryMessage(41), workerRetryMessage(42)})
	accepted := 0
	err := consumeFixtureTasks(ctx, broker, func(ctx context.Context, m transport.Message) error {
		accepted++
		return control.accept(ctx, nil, broker, m)
	})
	if err != nil || ctx.Err() != context.Canceled || accepted != 1 || len(calls) != len(wantWaits) ||
		!slices.Equal(waits, wantWaits) || len(broker.Commits()) != 0 || logs.String() != "j10-worker-retry delivery http-5xx 7\n" {
		t.Fatalf("retry ended early or advanced the offset, requests=%d waits=%v commits=%v err=%v logs=%q",
			len(calls), waits, broker.Commits(), err, logs.String())
	}
	for _, call := range calls {
		if call != calls[0] {
			t.Fatal("delivery request changed during the outage")
		}
	}
}

func TestFixtureWorkerRetriesClaimAndResult(t *testing.T) {
	var calls []workerRetryRequest
	var logs bytes.Buffer
	broker := transport.NewMemorySource(nil)
	worker := fixtureWorkerControl{
		http: workerRetryTestClient(t, []workerRetryResponse{
			{retryDeliveryPath, 200, retryTaskReply, nil},
			{retryClaimPath, 503, "private-claim-output", nil},
			{retryClaimPath, 200, retryClaimReply, nil},
			{retryResultPath, 503, "private-result-output", nil},
			{retryResultPath, 200, retryResultReply, nil},
		}, &calls),
		diagnostics: &logs,
		retryWait: func(_ context.Context, delay time.Duration) error {
			if !slices.Equal(broker.Commits(), []int64{42}) || delay != 200*time.Millisecond {
				t.Fatalf("post-commit retry changed the offset or delay, commits=%v delay=%v", broker.Commits(), delay)
			}
			return nil
		},
	}
	message := workerRetryMessage(41)
	err := worker.accept(t.Context(), nil, broker, message)
	if err != nil || len(calls) != 5 || calls[1] != calls[2] || !strings.Contains(calls[1].body, `"request_id":"`) ||
		calls[3] != calls[4] || !strings.Contains(calls[3].body, `"claim_token":"private-claim"`) ||
		!strings.Contains(calls[3].body, `"payload":{"echo":7}`) || !slices.Equal(broker.Commits(), []int64{42}) {
		t.Fatalf("claim/result retry did not complete with the same requests, requests=%d commits=%v err=%v", len(calls), broker.Commits(), err)
	}
	want := fmt.Sprintf("j10-delivery %s ACCEPTED true true\nj10-worker-retry claim http-5xx 2\nj10-worker-retry result http-5xx 2\n", message.EventID)
	if logs.String() != want {
		t.Fatalf("unexpected claim/result diagnostics %q", logs.String())
	}
}

func TestFixtureWorkerFailsClosedOnNonTransientReplies(t *testing.T) {
	delivered := workerRetryResponse{retryDeliveryPath, 200, retryTaskReply, nil}
	claimed := workerRetryResponse{retryClaimPath, 200, retryClaimReply, nil}
	for _, tc := range []struct {
		name, want string
		replies    []workerRetryResponse
		commits    int
	}{
		{"delivery-400", "ordinary worker inbox disposition was not recorded", []workerRetryResponse{{retryDeliveryPath, 400, "", nil}}, 0},
		{"delivery-403-unreadable", "ordinary worker inbox disposition was not recorded",
			[]workerRetryResponse{{retryDeliveryPath, 403, "", errors.New("unreadable denial")}}, 0},
		{"malformed-delivery", "ordinary worker inbox disposition was not recorded", []workerRetryResponse{{retryDeliveryPath, 200, "{", nil}}, 0},
		{"empty-delivery", "ordinary worker inbox disposition was not recorded", []workerRetryResponse{{retryDeliveryPath, 200, "null", nil}}, 0},
		{"wrong-next-offset", "ordinary worker inbox disposition was not recorded",
			[]workerRetryResponse{{retryDeliveryPath, 200, strings.Replace(retryTaskReply, `"next_offset":42`, `"next_offset":41`, 1), nil}}, 0},
		{"claim-conflict", "", []workerRetryResponse{delivered, {retryClaimPath, 409, "", nil}}, 1},
		{"claim-forbidden", "claim API_REJECTED HTTP 403", []workerRetryResponse{delivered, {retryClaimPath, 403, "", nil}}, 1},
		{"malformed-claim", "claim MALFORMED_SUCCESS HTTP 200", []workerRetryResponse{delivered, {retryClaimPath, 200, "{", nil}}, 1},
		{"wrong-attempt", "claim WRONG_ATTEMPT HTTP 200",
			[]workerRetryResponse{delivered, {retryClaimPath, 200, strings.Replace(retryClaimReply, `"attempt_number":1`, `"attempt_number":2`, 1), nil}}, 1},
		{"missing-token", "claim MISSING_TOKEN HTTP 200",
			[]workerRetryResponse{delivered, {retryClaimPath, 200, strings.Replace(retryClaimReply, "private-claim", "", 1), nil}}, 1},
		{"result-conflict", "result API_REJECTED HTTP 409", []workerRetryResponse{delivered, claimed, {retryResultPath, 409, "", nil}}, 1},
		{"malformed-result", "result MALFORMED_SUCCESS HTTP 200", []workerRetryResponse{delivered, claimed, {retryResultPath, 200, "{", nil}}, 1},
		{"wrong-result-attempt", "result WRONG_RECEIPT HTTP 200",
			[]workerRetryResponse{delivered, claimed, {retryResultPath, 200, strings.Replace(retryResultReply, `"AttemptNumber":1`, `"AttemptNumber":2`, 1), nil}}, 1},
		{"unplanned", "unplanned activity", []workerRetryResponse{{retryDeliveryPath, 200, strings.Replace(retryTaskReply, `"activity_name":"pure.echo"`, `"activity_name":"other"`, 1), nil}}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls []workerRetryRequest
			broker := transport.NewMemorySource(nil)
			worker := fixtureWorkerControl{
				http: workerRetryTestClient(t, tc.replies, &calls),
				retryWait: func(context.Context, time.Duration) error {
					t.Fatal("non-transient worker reply was retried")
					return nil
				},
			}
			err := worker.accept(t.Context(), nil, broker, workerRetryMessage(41))
			if len(calls) != len(tc.replies) || len(broker.Commits()) != tc.commits ||
				(tc.want == "" && err != nil) || (tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want))) {
				t.Fatalf("unexpected terminal response, requests=%d commits=%v err=%v", len(calls), broker.Commits(), err)
			}
		})
	}
}

type workerFailedCommit struct {
	transport.MessageSource
	err   error
	calls int
}

func (b *workerFailedCommit) Commit(context.Context, transport.Message, int64) error {
	b.calls++
	return b.err
}

func TestFixtureWorkerCommitFailureRemainsFatal(t *testing.T) {
	var calls []workerRetryRequest
	var logs bytes.Buffer
	broker := &workerFailedCommit{MessageSource: transport.NewMemorySource(nil), err: errors.New("broker commit failed")}
	worker := fixtureWorkerControl{
		http:        workerRetryTestClient(t, []workerRetryResponse{{retryDeliveryPath, 200, retryTaskReply, nil}}, &calls),
		diagnostics: &logs,
		retryWait:   waitFixtureWorkerRetry,
	}
	message := workerRetryMessage(41)
	err := worker.accept(t.Context(), nil, broker, message)
	want := fmt.Sprintf("j10-delivery %s ACCEPTED true false\n", message.EventID)
	if !errors.Is(err, broker.err) || broker.calls != 1 || len(calls) != 1 || logs.String() != want {
		t.Fatalf("commit failure was retried or hidden, commit calls=%d HTTP requests=%d err=%v logs=%q", broker.calls, len(calls), err, logs.String())
	}
}

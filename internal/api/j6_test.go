package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"durable-agent-execution-engine/internal/j6"
	"durable-agent-execution-engine/internal/state"
)

type j6TestRepository struct {
	*fakeRepository
	enabled bool
	reads   []state.J6DeliveryState
	claim   state.ClaimInput
	err     error
}

func (f *j6TestRepository) J6DeliveryEnabled() bool { return f.enabled }

func (f *j6TestRepository) ReadJ6Delivery(_ context.Context, namespace string, _ j6.Notice) (state.J6DeliveryState, error) {
	if namespace != "j6-run" || len(f.reads) == 0 {
		return state.J6DeliveryState{}, errors.New("unexpected J6 delivery read")
	}
	result := f.reads[0]
	f.reads = f.reads[1:]
	return result, nil
}

func (f *j6TestRepository) ClaimAttempt(_ context.Context, input state.ClaimInput) (state.ClaimResult, error) {
	f.claim = input
	return state.ClaimResult{AttemptNumber: input.ExpectedAttempt, ClaimToken: "claim-token", EffectClass: state.EffectPure}, f.err
}

func (f *j6TestRepository) J6PublicationStatus(context.Context, string, j6.Notice) (string, error) {
	return "pending", nil
}

func TestJ6WorkerControlUnsetEquivalence(t *testing.T) {
	for _, tc := range []struct {
		routes  RouteSet
		enabled bool
		want    int
	}{
		{RoutesWorkerControl, false, 404}, {RoutesCombined, true, 404},
		{RoutesPublic, true, 404}, {RoutesWorkerControl, true, 400},
	} {
		repo := &j6TestRepository{enabled: tc.enabled}
		handler := NewServer(repo).WithRoutes(tc.routes).WithJ6Delivery("j6-run").Handler()
		for _, path := range []string{"/v1/j6/claim-delivery", "/v1/j6/publication-status"} {
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, httptest.NewRequest(http.MethodPost, path, strings.NewReader("{}")))
			if w.Code != tc.want {
				t.Fatalf("J6 worker-control route scope: %s returned %d, want %d", path, w.Code, tc.want)
			}
		}
	}
}

func TestJ6ClaimDelivery(t *testing.T) {
	id := state.NewID()
	lane, err := j6.Lane(id)
	if err != nil {
		t.Fatal(err)
	}
	offset := int64(3)
	raw, err := json.Marshal(struct {
		j6.Notice
		Worker  string `json:"worker_id"`
		Request string `json:"claim_request_id"`
	}{j6.Notice{DeliveryID: "delivery", Transport: "kafka", EventID: id, EventType: "attempt.redispatch",
		Lane: lane, Slot: lane / 2, Offset: &offset}, "worker", "request"})
	if err != nil {
		t.Fatal(err)
	}
	attempt := j6.Attempt{WorkflowID: "workflow", NodeID: "pure.echo", AttemptNumber: 11}
	dispatch := state.J6DeliveryState{Attempt: attempt, Task: &state.RuntimeActivity{AttemptNumber: 11}}
	duplicate := state.J6DeliveryState{Attempt: attempt, Disposition: j6.Duplicate}
	for _, tc := range []struct {
		name      string
		reads     []state.J6DeliveryState
		err       error
		want      string
		attempted bool
	}{
		{"commit", []state.J6DeliveryState{dispatch}, nil, j6.Claimed, true},
		{"duplicate", []state.J6DeliveryState{duplicate}, nil, j6.Duplicate, false},
		{"claim_race", []state.J6DeliveryState{dispatch, duplicate}, state.ErrAttemptNotCurrent, j6.Duplicate, true},
		{"unresolved_race", []state.J6DeliveryState{dispatch, dispatch}, state.ErrAttemptNotCurrent, "", true},
		{"claim_failure", []state.J6DeliveryState{dispatch}, errors.New("witness insert failed"), "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &j6TestRepository{enabled: true, reads: tc.reads, err: tc.err}
			req := httptest.NewRequest(http.MethodPost, "/v1/j6/claim-delivery", bytes.NewReader(raw))
			w := httptest.NewRecorder()
			NewServer(repo).WithRoutes(RoutesWorkerControl).WithJ6Delivery("j6-run").Handler().ServeHTTP(w, req)
			if tc.attempted && (repo.claim.ExpectedAttempt != 11 || repo.claim.WorkerID != "worker" ||
				repo.claim.RequestID != "request" || repo.claim.AttemptLease != state.DefaultAttemptLease) {
				t.Fatalf("J6 claim was not fenced to the exact notice attempt: %+v", repo.claim)
			}
			if !tc.attempted && repo.claim != (state.ClaimInput{}) {
				t.Fatal("J6 duplicate tried to claim again")
			}
			if tc.want == "" {
				if w.Code < 400 {
					t.Fatalf("J6 unresolved claim returned %d %s", w.Code, w.Body)
				}
				return
			}
			var result struct {
				Disposition string
				Claim       *claimAttemptResponse
			}
			if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil || w.Code != 200 ||
				result.Disposition != tc.want || (result.Claim != nil) != (tc.want == j6.Claimed) {
				t.Fatalf("J6 claim delivery: %d %s (%v)", w.Code, w.Body, err)
			}
		})
	}
}

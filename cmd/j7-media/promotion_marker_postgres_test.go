package main

import (
	"bytes"
	"context"
	"errors"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"durable-agent-execution-engine/internal/api"
	"durable-agent-execution-engine/internal/engine"
	"durable-agent-execution-engine/internal/j7markers"
	"durable-agent-execution-engine/internal/partition"
	"durable-agent-execution-engine/internal/state"
	"durable-agent-execution-engine/internal/transport"
)

func TestPromotionMarkerDeliveryPostgres(t *testing.T) {
	dsn := os.Getenv("DURABLE_DATABASE_URL")
	if dsn == "" {
		t.Skip("DURABLE_DATABASE_URL is required for the migrated PostgreSQL marker delivery test")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	db, err := state.NewFromURL(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	a := promotionMarkerTestApps(t, true)
	_, control := a.runtimeConsumers("source", controllerDependency{}, controllerDependency{}, nil, dbLogin{})
	owner := state.NewID()
	definition := "r503-marker-" + owner
	var lease state.Lease
	var plan j7markers.Plan
	for range 64 {
		plan, err = j7markers.NewPlan(j7markers.Fixture{Campaign: "r503-" + state.NewID(), Drill: "q-sync",
			Namespace: a.markerNamespace, DefinitionID: definition, DefinitionSHA256: strings.Repeat("a", 64)})
		if err != nil {
			t.Fatal(err)
		}
		p, err := partition.ID(plan.Markers[0].WorkflowID)
		if err != nil {
			t.Fatal(err)
		}
		var acquired bool
		lease, acquired, err = db.AcquireLease(ctx, int16(p), owner, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if acquired {
			break
		}
	}
	if lease.OwnerID != owner {
		t.Fatal("could not reserve a free partition for the marker")
	}
	m := plan.Markers[0]
	// Select a transport partition outside the provisioned Kafka range so
	// this test cannot change a running fixture's durable worker offsets.
	kafkaPartition := 1024 + int(rand.Int32N(1<<30))
	var dispatch state.OutboxEvent
	defer func() {
		cleanup, done := context.WithTimeout(context.Background(), 5*time.Second)
		defer done()
		for _, statement := range []struct {
			sql  string
			args []any
		}{
			{"DELETE FROM engine.event_inbox WHERE event_id=NULLIF($1, '')::uuid", []any{dispatch.EventID}},
			{"DELETE FROM engine.consumer_offsets WHERE consumer_id=$1 AND topic=$2 AND kafka_partition=$3",
				[]any{promotionGroups()[state.TaskTopic], state.TaskTopic, kafkaPartition}},
			{"DELETE FROM engine.workflow_executions WHERE workflow_id=$1", []any{m.WorkflowID}},
			{"DELETE FROM engine.workflow_definitions WHERE definition_id=$1", []any{definition}},
		} {
			if _, err := db.Pool().Exec(cleanup, statement.sql, statement.args...); err != nil {
				t.Errorf("clean marker fixture: %v", err)
			}
		}
		if err := db.ReleaseLease(cleanup, leaseRef(lease)); err != nil && !errors.Is(err, state.ErrLeaseNotOwned) {
			t.Errorf("release marker partition: %v", err)
		}
	}()

	if err = db.CreateDefinition(ctx, state.DefinitionInput{DefinitionID: definition, Version: 1, DefinitionHash: definition,
		Graph:            []byte(`{"entry":"pure.echo","nodes":[{"id":"pure.echo","kind":"activity","next":"done"},{"id":"done","kind":"success"}]}`),
		ActivityVersions: []byte(`{"pure.echo":"v1"}`), EffectClasses: []byte(`{"pure.echo":"PURE_ACTIVITY"}`)}); err != nil {
		t.Fatal(err)
	}
	server := api.NewServer(db)
	submit := httptest.NewRecorder()
	request := httptest.NewRequestWithContext(ctx, "POST", "/v1/workflows", bytes.NewReader(m.Request))
	request.Header.Set("Idempotency-Key", m.RequestID)
	server.Handler().ServeHTTP(submit, request)
	if submit.Code != http.StatusCreated {
		t.Fatalf("submit marker: %d %s", submit.Code, submit.Body.String())
	}
	runner := engine.New(db, nil)
	runner.ExternalActivities = true
	runner.OwnerID = owner
	runner.AttemptLease = time.Minute
	if _, err := runner.Run(ctx, m.WorkflowID); err != nil {
		t.Fatal(err)
	}
	events, err := db.ListOutbox(ctx, m.WorkflowID, 100)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range events {
		if e.EventType == "attempt.dispatch" {
			dispatch = e
		}
	}
	if dispatch.EventID == "" {
		t.Fatal("scheduler did not write a task dispatch")
	}
	srv := httptest.NewServer(server.WithRoutes(api.RoutesWorkerControl).Handler())
	defer srv.Close()
	client := newFixtureHTTP(srv.URL, "", nil)
	broker := transport.NewMemorySource(nil)
	message := transport.Message{EventID: dispatch.EventID, Topic: state.TaskTopic, Partition: kafkaPartition,
		EventType: dispatch.EventType, SchemaVersion: 1, Payload: dispatch.Payload}

	t.Setenv("RUNTIME_NAMESPACE", a.ns)
	var wrongLogs bytes.Buffer
	if err := acceptFixtureTask(ctx, workerFixtureConfig{}, broker, client, message, &wrongLogs); err != nil {
		t.Fatal(err)
	}
	wrong, err := readMarkerDelivery(ctx, db.Pool(), plan.Fixture.Namespace, m.WorkflowID)
	if err != nil {
		t.Fatal(err)
	}
	rows := []markerDelivery{wrong}
	recordWorkerDeliveries(wrongLogs.Bytes(), rows)
	wrong = rows[0]
	if wrong.TaskReturned == nil || *wrong.TaskReturned || wrong.WorkerCommitted == nil || !*wrong.WorkerCommitted ||
		wrong.Attempt != "DISPATCHABLE" || wrong.Claim == nil || *wrong.Claim || wrong.Result == nil || *wrong.Result ||
		wrong.Inbox != "ACCEPTED" || wrong.DurableNextOffset == nil || *wrong.DurableNextOffset != 1 {
		t.Fatalf("wrong namespace did not reproduce the q4 delivery: %+v", wrong)
	}

	t.Setenv("RUNTIME_NAMESPACE", control.env["RUNTIME_NAMESPACE"])
	message.Offset = 1
	var logs bytes.Buffer
	if err := acceptFixtureTask(ctx, workerFixtureConfig{}, broker, client, message, &logs); err != nil {
		t.Fatal(err)
	}
	result, err := runner.Run(ctx, m.WorkflowID)
	if err != nil || result.Workflow.State != state.StateSucceeded {
		t.Fatalf("marker did not reach SUCCEEDED: %s, %v", result.Workflow.State, err)
	}
	right, err := readMarkerDelivery(ctx, db.Pool(), plan.Fixture.Namespace, m.WorkflowID)
	if err != nil {
		t.Fatal(err)
	}
	rows[0] = right
	recordWorkerDeliveries(logs.Bytes(), rows)
	right = rows[0]
	if right.TaskReturned == nil || !*right.TaskReturned || right.WorkerCommitted == nil || !*right.WorkerCommitted ||
		right.Claim == nil || !*right.Claim || right.Result == nil || !*right.Result || right.LatestState != "SUCCEEDED" ||
		!slices.Equal(broker.Commits(), []int64{1, 2}) {
		t.Fatalf("marker delivery did not accept the task, claim, and result: %+v", right)
	}
}

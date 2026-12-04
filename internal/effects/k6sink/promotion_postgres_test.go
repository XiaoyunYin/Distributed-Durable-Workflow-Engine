package k6sink

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"durable-agent-execution-engine/internal/api"
	"durable-agent-execution-engine/internal/engine"
	"durable-agent-execution-engine/internal/k6auth"
	"durable-agent-execution-engine/internal/k6receipt"
	"durable-agent-execution-engine/internal/partition"
	"durable-agent-execution-engine/internal/state"
)

type promotionAllocator func(context.Context, state.K6Dispatch) (int64, error)

func (a promotionAllocator) Allocate(ctx context.Context, d state.K6Dispatch) (int64, error) {
	return a(ctx, d)
}

// Like q-async, the engine replaces the source claim after timeout and the
// retained sink serves a lookup under the new fence without applying again.
func TestK6SinkPromotionEffectPostgres(t *testing.T) {
	sink := newTestDB(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	db := state.NewWithOptions(testPool(t, sink.adminURL, "", ""), state.StoreOptions{K6Approval: true})
	t.Setenv("DUR053_K6_ACTIVITY", "1")
	id := "r507-e1-" + state.NewID()
	t.Setenv("RUNTIME_NAMESPACE", id+"-markers")
	def := state.DefinitionInput{DefinitionID: id, Version: 1, DefinitionHash: id,
		Graph:            []byte(`{"entry":"dur053.cooperating","nodes":[{"id":"dur053.cooperating","kind":"activity","next":"done"},{"id":"done","kind":"success"}]}`),
		ActivityVersions: []byte(`{"dur053.cooperating":"v1"}`), EffectClasses: []byte(`{"dur053.cooperating":"COOPERATING_EFFECT"}`)}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		for _, sql := range []string{"DELETE FROM engine.workflow_executions WHERE workflow_id=$1",
			"DELETE FROM engine.workflow_definitions WHERE definition_id=$1", "DELETE FROM k6_auth.episode WHERE namespace=$1"} {
			if _, err := db.Pool().Exec(cleanup, sql, id); err != nil {
				t.Errorf("clean E1 fixture: %v", err)
			}
		}
	})
	approver := "system:serviceaccount:" + id + ":k6-approver"
	if _, err := db.Pool().Exec(ctx, `INSERT INTO k6_auth.episode (namespace,approver_subject,valid_until,uncertainty_us)
		VALUES ($1,$2,clock_timestamp() + interval '2 minutes',2000)`, id, approver); err != nil {
		t.Fatal(err)
	}
	if err := db.CreateDefinition(ctx, def); err != nil {
		t.Fatal(err)
	}
	part, err := partition.ID(id)
	if err != nil {
		t.Fatal(err)
	}
	input := json.RawMessage(`{"fixture":"q-async"}`)
	if _, err := db.CreateWorkflow(ctx, state.CreateWorkflowInput{WorkflowID: id, Namespace: id, SubmissionKey: id, SubmissionPayloadHash: id,
		DefinitionID: id, DefinitionVersion: 1, PartitionID: int16(part), InitialNodeID: state.K6Activity, InitialInput: input,
		ActorID: "r507-fixture"}); err != nil {
		t.Fatal(err)
	}
	op := engine.K6Operation{SubmissionKey: id, DefinitionID: id, DefinitionVersion: 1, NodeID: state.K6Activity,
		Resource: "resource-" + id, ExpectedRevision: "0", Arguments: input, LogicalKey: "logical-" + id}
	raw := asJSON(t, map[string]any{"namespace": id, "operations": []engine.K6Operation{op}})
	plan, err := engine.ParseK6Plan(raw, hash(raw), id)
	if err != nil {
		t.Fatal(err)
	}
	pub, key, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	runner := engine.New(db, nil)
	runner.OwnerID, runner.ExternalActivities = state.NewID(), true
	runner.K6 = &engine.K6Options{Plan: plan, ReceiptKey: pub}
	pass := func(want state.WorkflowState) {
		t.Helper()
		got, err := runner.Run(ctx, id)
		if err != nil || got.Workflow.State != want {
			t.Fatalf("E1 scheduler wanted %s, got %s: %v", want, got.Workflow.State, err)
		}
	}
	pass(state.StateWaitingApproval)
	intents, err := db.ListApprovalIntents(ctx, id)
	if err != nil || len(intents) != 1 {
		t.Fatalf("E1 requires one approval intent: %v", err)
	}
	var code string
	if err := db.Pool().QueryRow(ctx, `SELECT code FROM k6_auth.approval_decision($1,$2,$3,0,$4,$5,'APPROVED')`,
		intents[0].IntentID, id, state.K6Activity, intents[0].ProposalHash, approver).Scan(&code); err != nil || code != "OK" {
		t.Fatalf("E1 approval: %s %v", code, err)
	}
	pass(state.StateWaitingActivity)

	sinkCfg := testHTTP
	sinkCfg.ReceiptKey = key
	reader := grantFunc(func(ctx context.Context, input k6auth.ExactGrantRequest) (g k6auth.ExactGrant, err error) {
		err = db.Pool().QueryRow(ctx, `SELECT intent_id::text, workflow_id, node_id, iteration, proposal_hash, target,
			canonical_arguments, expected_resource_revision, decision, dispatch_status, grant_scope_hash, grant_expires_at, db_time
			FROM k6_auth.read_exact_grant($1,$2,$3,$4,$5,$6,$7,$8)`, input.IntentID, input.Token, input.WorkflowID, input.NodeID,
			input.Iteration, input.LogicalKey, input.ScopeHash, input.Target).Scan(&g.IntentID, &g.WorkflowID, &g.NodeID, &g.Iteration, &g.ProposalHash,
			&g.Target, &g.CanonicalArguments, &g.ExpectedResourceRevision, &g.Decision, &g.DispatchStatus, &g.ScopeHash, &g.ExpiresAt, &g.DBTime)
		return g, err
	})
	handler, err := NewHandler(sinkCfg, testReviewer(), reader, &Store{sink.service})
	if err != nil {
		t.Fatal(err)
	}
	clients := newTestServer(t, handler)
	allocator := promotionAllocator(func(ctx context.Context, d state.K6Dispatch) (int64, error) {
		reply, err := promotionSinkCall(ctx, clients.engine, clients.url, "allocate", "", d)
		var allocated struct{ Fence int64 }
		if err != nil || json.Unmarshal(reply.body, &allocated) != nil || allocated.Fence <= 0 {
			return 0, errors.New("E1 fixture fence allocation failed")
		}
		return allocated.Fence, nil
	})
	control, token := promotionEffectWorker(t, id, db, &api.K6WorkerControl{Store: db, Allocator: allocator, ReceiptKey: pub})
	path := control.URL + "/v1/workflows/" + id + "/nodes/" + state.K6Activity + "/iterations/0"
	claim := func(attempt int64) (state.K6Dispatch, string) {
		t.Helper()
		body := asJSON(t, map[string]any{"expected_attempt": attempt, "request_id": state.NewID(), "attempt_lease_ms": 60000})
		response, err := post(control.Client(), path+"/claim", token, body)
		var got struct {
			Dispatch state.K6Dispatch `json:"k6_dispatch"`
			Token    string           `json:"claim_token"`
		}
		if err != nil || response.status != http.StatusOK || json.Unmarshal(response.body, &got) != nil ||
			got.Dispatch.Attempt != attempt || got.Dispatch.LookupFirst != (attempt == 2) || got.Token == "" {
			t.Fatalf("E1 authenticated claim %d: status=%d err=%v", attempt, response.status, err)
		}
		return got.Dispatch, got.Token
	}
	sinkToken := workerToken(t, nil)
	verify := func(op string, d state.K6Dispatch) k6receipt.Proof {
		t.Helper()
		got, err := promotionSinkCall(ctx, clients.ingress, clients.url, op, sinkToken, d)
		proof := k6receipt.Proof{Operation: op, Signature: got.signature}
		if err != nil || got.protocol != "1" || json.Unmarshal(got.body, &proof.Receipt) != nil ||
			!k6receipt.Verify(pub, k6receipt.Claim{NodeID: d.NodeID, Iteration: d.Iteration, Attempt: d.Attempt, Fence: d.Fence}, proof) {
			t.Fatalf("E1 %s did not return a signed receipt: %v", op, err)
		}
		return proof
	}
	original, originalToken := claim(1)
	applied := verify("apply", original)
	if _, err := db.Pool().Exec(ctx, `UPDATE engine.activity_attempts SET heartbeat_deadline=clock_timestamp()-interval '1 second'
		WHERE workflow_id=$1 AND attempt_number=1`, id); err != nil {
		t.Fatal(err)
	}
	runner.OwnerID = state.NewID()
	pass(state.StateWaitingActivity)
	replacement, replacementToken := claim(2)
	lookedUp := verify("lookup", replacement)
	if applied.Receipt != lookedUp.Receipt || original.Fence == replacement.Fence || originalToken == replacementToken {
		t.Fatal("replacement lookup did not return the original receipt under a fresh claim and fence")
	}
	staged, err := post(control.Client(), path+"/result", token, asJSON(t, map[string]any{
		"attempt_number": 2, "claim_token": replacementToken, "attempt_state": "SUCCEEDED", "payload": lookedUp,
	}))
	if err != nil || staged.status != http.StatusAccepted {
		t.Fatalf("replacement result was not staged: status=%d err=%v", staged.status, err)
	}
	var pending bool
	if err := db.Pool().QueryRow(ctx, `SELECT state='CLAIMED' AND k6_proof IS NOT NULL FROM engine.activity_attempts
		WHERE workflow_id=$1 AND attempt_number=2`, id).Scan(&pending); err != nil || !pending {
		t.Fatalf("staged E1 result was not awaiting scheduler verification: %v", err)
	}
	pass(state.StateSucceeded)
	snap := sink.snapshot(t)
	if snap.CheckApplications(1) != nil || snap.CheckRevisionChain() != nil || len(snap.Receipts) != 1 ||
		len(snap.Calls) != 4 || snap.Calls[1].Outcome != "APPLIED" || snap.Calls[3].Outcome != "FOUND" {
		t.Fatal("E1 apply and lookup did not join to one physical effect")
	}
}

type promotionSinkReply struct {
	body                []byte
	signature, protocol string
}

func promotionSinkCall(ctx context.Context, client *http.Client, origin, op, token string, d state.K6Dispatch) (promotionSinkReply, error) {
	iteration := int32(d.Iteration)
	body, err := json.Marshal(Request{IntentID: d.IntentID, GrantToken: d.GrantToken, WorkflowID: d.WorkflowID,
		NodeID: d.NodeID, Iteration: &iteration, LogicalKey: d.LogicalKey, ScopeHash: d.ScopeHash, ResourceID: d.ResourceID,
		ExpectedRevision: d.ExpectedRevision, Arguments: d.Arguments, Attempt: d.Attempt, Fence: d.Fence,
		MessageID: state.NewID(), RequestID: state.NewID()})
	if err != nil {
		return promotionSinkReply{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, origin+"/v1/"+op, bytes.NewReader(body))
	if err != nil {
		return promotionSinkReply{}, err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	res, err := client.Do(req)
	if err != nil {
		return promotionSinkReply{}, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return promotionSinkReply{}, errors.New("sink rejected the fixture operation")
	}
	var data json.RawMessage
	err = json.NewDecoder(res.Body).Decode(&data)
	return promotionSinkReply{data, res.Header.Get(k6receipt.SignatureHeader), res.Header.Get(k6receipt.ProtocolHeader)}, err
}

func promotionEffectWorker(t *testing.T, namespace string, db *state.Store, k6 *api.K6WorkerControl) (*httptest.Server, string) {
	t.Helper()
	subject := "system:serviceaccount:" + namespace + ":worker"
	token := workerToken(t, func(claims map[string]any) { claims["sub"] = subject })
	const bearer = "token-review-fixture"
	review := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct{ Spec struct{ Token string } }
		if r.Header.Get("Authorization") != "Bearer "+bearer || json.NewDecoder(r.Body).Decode(&req) != nil || req.Spec.Token != token {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"status": map[string]any{"authenticated": true, "audiences": []string{k6auth.SinkAudience},
			"user": map[string]any{"username": subject, "extra": map[string][]string{
				"authentication.kubernetes.io/pod-name": {"worker-a"}, "authentication.kubernetes.io/pod-uid": {"pod-uid"},
			}}}})
	}))
	t.Cleanup(review.Close)
	dir := t.TempDir()
	ca, credentials := filepath.Join(dir, "ca.pem"), filepath.Join(dir, "reviewer")
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: review.Certificate().Raw}), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(credentials, []byte(bearer), 0600); err != nil {
		t.Fatal(err)
	}
	auth, err := api.NewTokenReviewer(api.IdentityConfig{APIURL: review.URL, CAFile: ca, ReviewerTokenFile: credentials,
		Issuer: k6auth.Issuer, Audience: k6auth.SinkAudience, Namespace: namespace, ServiceAccount: "worker"})
	if err != nil {
		t.Fatal(err)
	}
	control := httptest.NewTLSServer(api.NewServer(db).WithRoutes(api.RoutesWorkerControl).WithAuthentication(auth).WithK6WorkerControl(k6).Handler())
	t.Cleanup(control.Close)
	return control, token
}

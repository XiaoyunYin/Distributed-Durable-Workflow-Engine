package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"durable-agent-execution-engine/internal/j8contract"
	"durable-agent-execution-engine/internal/j8release"
	"durable-agent-execution-engine/internal/partition"
	"durable-agent-execution-engine/internal/state"
	"github.com/jackc/pgx/v5"
)

type j8TestRepository struct {
	*j12Repository
	submission state.CreateWorkflowInput
	workflow   state.Workflow
	limit      error
}

func (r *j8TestRepository) CreateWorkflow(_ context.Context, in state.CreateWorkflowInput) (state.CreateWorkflowResult, error) {
	if in.WorkflowID == r.workflow.WorkflowID {
		if in.SubmissionPayloadHash != r.submission.SubmissionPayloadHash || in.Tenant.Subject != r.submission.Tenant.Subject {
			return state.CreateWorkflowResult{}, state.ErrSubmissionConflict
		}
		return state.CreateWorkflowResult{Workflow: r.workflow}, nil
	}
	if r.workflow.WorkflowID != "" && r.limit != nil {
		return state.CreateWorkflowResult{}, r.limit
	}
	if r.workflow.WorkflowID != "" {
		other := state.Workflow{WorkflowID: in.WorkflowID, Namespace: in.Namespace, Revision: 1,
			DefinitionID: in.DefinitionID, DefinitionVersion: 1, State: state.StateRunnable}
		return state.CreateWorkflowResult{Workflow: other, Created: true}, nil
	}
	r.submission = in
	r.workflow = state.Workflow{WorkflowID: in.WorkflowID, Namespace: in.Namespace, Revision: 1,
		DefinitionID: in.DefinitionID, DefinitionVersion: 1, State: state.StateRunnable}
	return state.CreateWorkflowResult{Workflow: r.workflow, Created: true}, nil
}
func (r *j8TestRepository) GetWorkflow(_ context.Context, id string) (state.Workflow, error) {
	if id == r.workflow.WorkflowID {
		return r.workflow, nil
	}
	return state.Workflow{}, state.ErrWorkflowNotFound
}
func (r *j8TestRepository) RequestCancellation(_ context.Context, in state.CancellationRequestInput) (state.CancellationRequest, error) {
	if in.TenantNamespace != r.workflow.Namespace {
		return state.CancellationRequest{}, state.ErrWorkflowNotFound
	}
	return state.CancellationRequest{RequestID: "fixture-request", WorkflowID: in.WorkflowID, Status: "PENDING", ClientKey: in.ClientKey, ObservedRevision: in.ObservedRevision}, nil
}
func (r *j8TestRepository) RecordApprovalDecision(_ context.Context, in state.ApprovalDecisionInput) (state.ApprovalIntent, error) {
	if in.IntentID == j12ForeignID {
		return state.ApprovalIntent{}, state.ErrApprovalNotFound
	}
	if in.IntentID == j12LegacyID || in.Tenant.Subject == "requester" {
		return state.ApprovalIntent{}, state.ErrApprovalUnauthorized
	}
	return state.ApprovalIntent{IntentID: in.IntentID, WorkflowID: r.workflow.WorkflowID, ApproverID: in.ApproverID,
		Decision: in.Decision, ProposalHash: in.ProposalHash, GrantToken: j12Grant}, nil
}

func j8ContractFixture(t *testing.T, namespace string) (j8contract.Fixture, *TenantJWTVerifier) {
	t.Helper()
	verify, key := j12JWTFixture(t)
	now := time.Now()
	user := func(subject, ns string) string { return j12Token(t, key, "current", j12Claims(subject, ns, now)) }
	wrong := j12Claims("requester", namespace, now)
	wrong["aud"] = "wrong-audience"
	missing := j12Claims("requester", namespace, now)
	delete(missing, "namespace")
	return j8contract.Fixture{
		Requester: user("requester", namespace), Approver: user("approver", namespace), Foreign: user("requester", "tenant-b"),
		Expired:       j12Token(t, key, "current", j12Claims("requester", namespace, now.Add(-time.Hour))),
		BadSignature:  j12Token(t, j12Key(t), "current", j12Claims("requester", namespace, now)),
		WrongAudience: j12Token(t, key, "current", wrong), MissingNamespace: j12Token(t, key, "current", missing),
		Namespace: namespace, Prefix: "j8-contract", OwnIntent: j12IntentID, ForeignIntent: j12ForeignID, LegacyIntent: j12LegacyID, ProposalHash: "fixture",
	}, verify
}

func j8Serve(t *testing.T, f *j8contract.Fixture, repo Repository, verify *TenantJWTVerifier, mutant string) {
	t.Helper()
	reviewer, _ := identityFixture(t)
	public := NewServer(repo).WithRoutes(RoutesPublic).WithPublicAPIAuth(true, verify).Handler()
	server := httptest.NewServer(j8Mutation(public, f.Requester, mutant))
	t.Cleanup(server.Close)
	f.Public = server.URL
	for _, entry := range []struct {
		base *string
		role RouteSet
	}{
		{&f.Operator, RoutesOperator}, {&f.Worker, RoutesWorkerControl}, {&f.Demand, RoutesDemand},
	} {
		internal := httptest.NewServer(NewServer(repo).WithRoutes(entry.role).WithPublicAPIAuth(true, nil).WithAuthentication(reviewer).Handler())
		t.Cleanup(internal.Close)
		*entry.base = internal.URL
	}
}

// Mutants are test-only response adapters around real API handlers.
func j8Mutation(handler http.Handler, token, mode string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		target := r.Method == "GET" && strings.HasSuffix(r.URL.Path, "-submitted")
		if mode == "auth" && target && r.Header.Get("Authorization") == "" {
			r = r.Clone(r.Context())
			r.Header.Set("Authorization", "Bearer "+token)
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, r)
		for k, values := range rec.Header() {
			w.Header()[k] = values
		}
		code, body := rec.Code, rec.Body.Bytes()
		if mode == "status" && r.Method == "POST" && r.URL.Path == "/v1/workflows" && code == 201 {
			var payload workflowResponse
			if json.Unmarshal(body, &payload) == nil && strings.HasSuffix(payload.Workflow.WorkflowID, "-submitted") {
				code = 200
			}
		}
		if target && code == 200 && (mode == "field" || mode == "additive") {
			var data map[string]any
			if json.Unmarshal(body, &data) == nil {
				if mode == "field" {
					if workflow, ok := data["workflow"].(map[string]any); ok {
						workflow["rev"] = workflow["revision"]
						delete(workflow, "revision")
					}
				} else {
					data["server_note"] = "additive control"
				}
				body, _ = json.Marshal(data)
			}
		}
		w.WriteHeader(code)
		if r.Method != "HEAD" {
			_, _ = w.Write(body)
		}
	})
}

func TestJ8HTTPContract(t *testing.T) {
	spec, err := j8contract.Load(filepath.Join("..", "..", "api"))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ mode, fail, reason string }{
		{"baseline", "", ""}, {"status", "submit-status", "status"}, {"field", "status-revision", "workflow.revision"},
		{"auth", "absent-credential", "status"}, {"additive", "", ""}, {"restored", "", ""},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			f, verify := j8ContractFixture(t, "tenant-a")
			repo := &j8TestRepository{j12Repository: newJ12Repository()}
			j8Serve(t, &f, repo, verify, tc.mode)
			obs, err := j8contract.Run(t.Context(), f, spec)
			if tc.fail == "" {
				if err != nil || len(obs) < 40 {
					t.Fatalf("baseline completed %d cases: %v", len(obs), err)
				}
			} else {
				var failure j8contract.CaseFailure
				if !errors.As(err, &failure) || failure.Case != tc.fail || !strings.Contains(failure.Reason, tc.reason) {
					t.Fatalf("expected %s (%s), got %v", tc.fail, tc.reason, err)
				}
			}
			t.Logf("mode=%s observations=%d verdict=%v", tc.mode, len(obs), err)
		})
	}
}

func TestJ8AdmissionContract(t *testing.T) {
	spec, err := j8contract.Load(filepath.Join("..", "..", "api"))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range j8Limits() {
		t.Run(tc.name, func(t *testing.T) {
			f, verify := j8ContractFixture(t, "dur050-j8-contract")
			repo := &j8TestRepository{j12Repository: newJ12Repository(), limit: tc.limit}
			j8Serve(t, &f, repo, verify, "")
			if _, err := j8contract.Admission(t.Context(), f.Public, f.Requester, f.Namespace, tc.status, tc.code, spec); err != nil {
				t.Fatal(err)
			}
		})
	}
}

type j8Limit struct {
	name, active, pending, code string
	status                      int
	limit                       error
}

func j8Limits() []j8Limit {
	return []j8Limit{
		{"disabled", "0", "0", "", 201, nil},
		{"active", "1", "16", "ADMISSION_LIMIT", 429, state.ErrAdmissionLimit},
		{"pending", "16", "1", "BACKPRESSURE", 503, state.ErrAdmissionBackpressure},
	}
}

// The hosted CI job supplies an isolated administrative fixture database.
// Each case creates and drops its own database; mutations cannot share state.
func j8Postgres(t *testing.T) *state.Store {
	t.Helper()
	raw := os.Getenv("J8_TEST_DATABASE_URL")
	if raw == "" {
		t.Skip("J8_TEST_DATABASE_URL is required for real PostgreSQL contract cases")
	}
	admin, err := pgx.Connect(t.Context(), raw)
	if err != nil {
		t.Fatal("open J8 PostgreSQL fixture")
	}
	name := "j8_" + strings.ReplaceAll(state.NewID(), "-", "")
	identifier := pgx.Identifier{name}.Sanitize()
	if _, err := admin.Exec(t.Context(), "CREATE DATABASE "+identifier); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := admin.Exec(ctx, "DROP DATABASE "+identifier+" WITH (FORCE)"); err != nil {
			t.Error(err)
		}
		_ = admin.Close(ctx)
	})
	uri, err := url.Parse(raw)
	if err != nil || uri.Host == "" {
		t.Fatal("expected a PostgreSQL fixture URI")
	}
	uri.Path = "/" + name
	connect := uri.String()
	if _, err := j8release.Migrate(t.Context(), connect, filepath.Join("..", "..")); err != nil {
		t.Fatal(err)
	}
	repo, err := state.NewFromURL(t.Context(), connect)
	if err != nil {
		t.Fatal("open migrated J8 fixture")
	}
	t.Cleanup(repo.Close)
	err = repo.CreateDefinition(t.Context(), state.DefinitionInput{DefinitionID: j8contract.Definition, Version: 1, DefinitionHash: "j8-contract",
		Graph: []byte(`{"nodes":["root"]}`), ActivityVersions: []byte(`{"root":"v1"}`), EffectClasses: []byte(`{"root":"PURE_ACTIVITY"}`)})
	if err != nil {
		t.Fatal(err)
	}
	return repo
}

func TestJ8PostgresHTTPContract(t *testing.T) {
	spec, err := j8contract.Load(filepath.Join("..", "..", "api"))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ mode, fail string }{{"baseline", ""}, {"status", "submit-status"}, {"field", "status-revision"}, {"auth", "absent-credential"}, {"additive", ""}, {"restored", ""}} {
		t.Run(tc.mode, func(t *testing.T) {
			repo := j8Postgres(t)
			f, verify := j8ContractFixture(t, "tenant-a")
			j8Serve(t, &f, repo, verify, tc.mode)
			legacy := httptest.NewServer(NewServer(repo).Handler())
			t.Cleanup(legacy.Close)
			owner := state.NewID()
			for _, seed := range []struct {
				kind, base, token, namespace string
				intent                       *string
			}{
				{"own", f.Public, f.Requester, f.Namespace, &f.OwnIntent},
				{"foreign", f.Public, f.Foreign, "tenant-b", &f.ForeignIntent},
				{"legacy", legacy.URL, "", f.Namespace, &f.LegacyIntent},
			} {
				id := f.Prefix + "-" + seed.kind
				response, err := j8contract.Call(t.Context(), seed.base, seed.token, "POST", "/v1/workflows", j8contract.Submit(id, seed.namespace, j8contract.Definition, "root", nil))
				if err != nil || response.Status != 201 {
					t.Fatalf("seed %s workflow status=%d err=%v", seed.kind, response.Status, err)
				}
				part, err := partition.ID(id)
				if err != nil {
					t.Fatal(err)
				}
				lease, held, err := repo.AcquireLease(t.Context(), int16(part), owner, time.Minute)
				if err != nil || !held {
					t.Fatalf("acquire fixture lease: %v", err)
				}
				intent, err := repo.CreateApprovalIntent(t.Context(), state.ApprovalIntentInput{
					Lease:      state.LeaseRef{PartitionID: lease.PartitionID, OwnerID: lease.OwnerID, Epoch: lease.Epoch},
					WorkflowID: id, NodeID: "root", ExpectedRevision: 1, ActorID: "fixture", Target: "sandbox.write",
					CanonicalArguments: json.RawMessage(fmt.Sprintf(`{"resource":%q}`, id)), ExpectedResourceRevision: "0", ValidUntil: time.Now().Add(3 * time.Minute),
				})
				if err != nil {
					t.Fatal(err)
				}
				*seed.intent = intent.IntentID
				if seed.kind == "own" {
					f.ProposalHash = intent.ProposalHash
				}
			}
			obs, err := j8contract.Run(t.Context(), f, spec)
			if tc.fail == "" {
				if err != nil || len(obs) < 40 {
					t.Fatalf("real contract completed %d cases: %v", len(obs), err)
				}
			} else {
				var failure j8contract.CaseFailure
				if !errors.As(err, &failure) || failure.Case != tc.fail {
					t.Fatalf("expected %s, got %v", tc.fail, err)
				}
			}
			t.Logf("mode=%s observations=%d verdict=%v", tc.mode, len(obs), err)
		})
	}
	for _, tc := range j8Limits() {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("DUR050_ADMISSION_MAX_ACTIVE", tc.active)
			t.Setenv("DUR050_ADMISSION_MAX_PENDING_OUTBOX", tc.pending)
			repo := j8Postgres(t)
			f, v := j8ContractFixture(t, "dur050-j8-contract")
			j8Serve(t, &f, repo, v, "")
			if _, err := j8contract.Admission(t.Context(), f.Public, f.Requester, f.Namespace, tc.status, tc.code, spec); err != nil {
				t.Fatal(err)
			}
		})
	}
}

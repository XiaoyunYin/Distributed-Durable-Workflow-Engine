package j8contract_test

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"durable-agent-execution-engine/internal/api"
	"durable-agent-execution-engine/internal/j8contract"
	"durable-agent-execution-engine/internal/j8release"
	"durable-agent-execution-engine/internal/partition"
	"durable-agent-execution-engine/internal/state"
	"github.com/jackc/pgx/v5"
)

// These cases exercise the shipped API through its exported constructors only.
// They live outside internal/api so J8 adds no files to frozen inventories that
// seal that package. The fixture values match the J12 API tests.
const (
	j8Issuer     = "https://j12-fixture.invalid"
	j8Audience   = "durable-j12-api"
	j8IntentID   = "11111111-1111-4111-8111-111111111111"
	j8ForeignID  = "22222222-2222-4222-8222-222222222222"
	j8LegacyID   = "33333333-3333-4333-8333-333333333333"
	j8GrantToken = "private-dispatch-grant"
)

// j8TestRepository serves the public listener. The embedded approval interface
// is nil: a handler reaching an approval method the fake does not define fails.
type j8TestRepository struct {
	api.ApprovalRepository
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
func (r *j8TestRepository) ListHistory(context.Context, string, int64, int) ([]state.TransitionRecord, error) {
	return []state.TransitionRecord{{Revision: 1}}, nil
}
func (r *j8TestRepository) RequestCancellation(_ context.Context, in state.CancellationRequestInput) (state.CancellationRequest, error) {
	if in.TenantNamespace != r.workflow.Namespace {
		return state.CancellationRequest{}, state.ErrWorkflowNotFound
	}
	return state.CancellationRequest{RequestID: "fixture-request", WorkflowID: in.WorkflowID, Status: "PENDING", ClientKey: in.ClientKey, ObservedRevision: in.ObservedRevision}, nil
}
func (r *j8TestRepository) RecordApprovalDecision(_ context.Context, in state.ApprovalDecisionInput) (state.ApprovalIntent, error) {
	if in.IntentID == j8ForeignID {
		return state.ApprovalIntent{}, state.ErrApprovalNotFound
	}
	if in.IntentID == j8LegacyID || in.Tenant.Subject == "requester" {
		return state.ApprovalIntent{}, state.ErrApprovalUnauthorized
	}
	return state.ApprovalIntent{IntentID: in.IntentID, WorkflowID: r.workflow.WorkflowID, ApproverID: in.ApproverID,
		Decision: in.Decision, ProposalHash: in.ProposalHash, GrantToken: j8GrantToken}, nil
}

func j8Key(t *testing.T) *rsa.PrivateKey {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func j8JSON(t *testing.T, value any) []byte {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func j8JWTFixture(t *testing.T) (*api.TenantJWTVerifier, *rsa.PrivateKey) {
	t.Helper()
	key := j8Key(t)
	path := filepath.Join(t.TempDir(), "jwks.json")
	jwk := map[string]any{"kid": "current", "kty": "RSA", "alg": "RS256", "use": "sig", "e": "AQAB",
		"n": base64.RawURLEncoding.EncodeToString(key.N.Bytes())}
	if err := os.WriteFile(path, j8JSON(t, map[string]any{"keys": []any{jwk}}), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("RUNTIME_PUBLIC_JWT_ISSUER", j8Issuer)
	t.Setenv("RUNTIME_PUBLIC_JWT_AUDIENCE", j8Audience)
	t.Setenv("RUNTIME_PUBLIC_JWT_JWKS_FILE", path)
	verifier, err := api.NewTenantJWTVerifierFromEnvironment()
	if err != nil {
		t.Fatal(err)
	}
	return verifier, key
}

func j8Claims(subject, namespace string, now time.Time) map[string]any {
	return map[string]any{"iss": j8Issuer, "aud": j8Audience, "sub": subject,
		"namespace": namespace, "exp": now.Add(5 * time.Minute).Unix()}
}

func j8Token(t *testing.T, key *rsa.PrivateKey, kid string, claims map[string]any) string {
	t.Helper()
	header := j8JSON(t, map[string]string{"alg": "RS256", "kid": kid, "typ": "JWT"})
	unsigned := base64.RawURLEncoding.EncodeToString(header) + "." + base64.RawURLEncoding.EncodeToString(j8JSON(t, claims))
	digest := sha256.Sum256([]byte(unsigned))
	sig, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, digest[:])
	if err != nil {
		t.Fatal(err)
	}
	return unsigned + "." + base64.RawURLEncoding.EncodeToString(sig)
}

// j8Reviewer configures the internal listeners' real TokenReview middleware.
// Tenant JWTs carry the J12 issuer, so the middleware must reject them before
// it contacts the review endpoint; any review request fails the test.
func j8Reviewer(t *testing.T) *api.TokenReviewer {
	t.Helper()
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("unexpected TokenReview request %s %s", r.Method, r.URL.Path)
		http.Error(w, "unexpected review", http.StatusForbidden)
	}))
	t.Cleanup(server.Close)
	dir := t.TempDir()
	ca := filepath.Join(dir, "ca.crt")
	token := filepath.Join(dir, "token")
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw}), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(token, []byte("reviewer"), 0600); err != nil {
		t.Fatal(err)
	}
	reviewer, err := api.NewTokenReviewer(api.IdentityConfig{APIURL: server.URL, CAFile: ca, ReviewerTokenFile: token,
		Issuer: "https://cluster.example", Audience: "durable-worker", Namespace: "engine", ServiceAccount: "worker"})
	if err != nil {
		t.Fatal(err)
	}
	return reviewer
}

func j8ContractFixture(t *testing.T, namespace string) (j8contract.Fixture, *api.TenantJWTVerifier) {
	t.Helper()
	verify, key := j8JWTFixture(t)
	now := time.Now()
	user := func(subject, ns string) string { return j8Token(t, key, "current", j8Claims(subject, ns, now)) }
	wrong := j8Claims("requester", namespace, now)
	wrong["aud"] = "wrong-audience"
	missing := j8Claims("requester", namespace, now)
	delete(missing, "namespace")
	return j8contract.Fixture{
		Requester: user("requester", namespace), Approver: user("approver", namespace), Foreign: user("requester", "tenant-b"),
		Expired:       j8Token(t, key, "current", j8Claims("requester", namespace, now.Add(-time.Hour))),
		BadSignature:  j8Token(t, j8Key(t), "current", j8Claims("requester", namespace, now)),
		WrongAudience: j8Token(t, key, "current", wrong), MissingNamespace: j8Token(t, key, "current", missing),
		Namespace: namespace, Prefix: "j8-contract", OwnIntent: j8IntentID, ForeignIntent: j8ForeignID, LegacyIntent: j8LegacyID, ProposalHash: "fixture",
	}, verify
}

func j8Serve(t *testing.T, f *j8contract.Fixture, repo api.Repository, verify *api.TenantJWTVerifier, mutant string) {
	t.Helper()
	reviewer := j8Reviewer(t)
	public := api.NewServer(repo).WithRoutes(api.RoutesPublic).WithPublicAPIAuth(true, verify).Handler()
	server := httptest.NewServer(j8Mutation(public, f.Requester, mutant))
	t.Cleanup(server.Close)
	f.Public = server.URL
	for _, entry := range []struct {
		base *string
		role api.RouteSet
	}{
		{&f.Operator, api.RoutesOperator}, {&f.Worker, api.RoutesWorkerControl}, {&f.Demand, api.RoutesDemand},
	} {
		internal := httptest.NewServer(api.NewServer(repo).WithRoutes(entry.role).WithPublicAPIAuth(true, nil).WithAuthentication(reviewer).Handler())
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
			var payload struct {
				Workflow struct {
					WorkflowID string `json:"workflow_id"`
				} `json:"workflow"`
			}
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
			repo := &j8TestRepository{}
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
			repo := &j8TestRepository{limit: tc.limit}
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
	ledger, err := j8release.Migrate(t.Context(), connect, filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	wantLedger := []int32{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 26, 27}
	if !slices.Equal(ledger, wantLedger) {
		t.Fatalf("J8 migration ledger: got %v, want %v", ledger, wantLedger)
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
			legacy := httptest.NewServer(api.NewServer(repo).Handler())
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

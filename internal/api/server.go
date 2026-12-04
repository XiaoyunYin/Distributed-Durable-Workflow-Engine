package api

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"durable-agent-execution-engine/internal/k6receipt"
	"durable-agent-execution-engine/internal/partition"
	"durable-agent-execution-engine/internal/state"
	"durable-agent-execution-engine/internal/telemetry"
	"durable-agent-execution-engine/internal/transport"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel/attribute"
)

const (
	defaultHistoryLimit = 100
	maxRequestBytes     = 2 << 20
	submissionHashV1    = "sub-v1:"
)

type Repository interface {
	CreateWorkflow(context.Context, state.CreateWorkflowInput) (state.CreateWorkflowResult, error)
	GetWorkflow(context.Context, string) (state.Workflow, error)
	ListHistory(context.Context, string, int64, int) ([]state.TransitionRecord, error)
}

// WorkerRepository is the narrow control-plane surface used by activity
// runners. It is separate from Repository so the query API remains easy to
// fake and so future Kafka transport code can reuse the same durable methods.
type WorkerRepository interface {
	ClaimAttempt(context.Context, state.ClaimInput) (state.ClaimResult, error)
	HeartbeatAttempt(context.Context, state.HeartbeatInput) (time.Time, error)
	RecordResultReceipt(context.Context, state.ResultInput) (state.ResultReceipt, error)
}

type ApprovalRepository interface {
	CreateApprovalIntent(context.Context, state.ApprovalIntentInput) (state.ApprovalIntent, error)
	GetApprovalIntent(context.Context, string) (state.ApprovalIntent, error)
	RecordApprovalDecision(context.Context, state.ApprovalDecisionInput) (state.ApprovalIntent, error)
	ApplyApproval(context.Context, state.ApplyApprovalInput) (state.ApprovalGrant, error)
	RequestCancellation(context.Context, state.CancellationRequestInput) (state.CancellationRequest, error)
	ApplyCancellationRequest(context.Context, state.LeaseRef, string, string) (state.Workflow, error)
}

type Server struct {
	repository       Repository
	workerConsumerID string
	tracing          *telemetry.Tracing
	routes           RouteSet
	authenticator    *TokenReviewer
	demandAuth       *DemandBearerAuthenticator
	demandRepository DemandRepository
	demandNamespace  string
	k6               *K6WorkerControl
	j4               j4ProviderControl
	publicAPIAuth    bool
	tenantJWT        *TenantJWTVerifier
	j6Namespace      string
}

type K6WorkerControl struct {
	Store      *state.Store
	Allocator  state.K6Allocator
	ReceiptKey ed25519.PublicKey
}

func (s *Server) WithK6WorkerControl(control *K6WorkerControl) *Server {
	s.k6 = control
	return s
}

func NewServer(repository Repository) *Server {
	return &Server{repository: repository, workerConsumerID: (transport.ConsumerGeneration{}).WorkerID()}
}

func (s *Server) WithConsumerGeneration(generation transport.ConsumerGeneration) *Server {
	s.workerConsumerID = generation.WorkerID()
	return s
}

func (s *Server) WithDemandAuthentication(authenticator *DemandBearerAuthenticator) *Server {
	s.demandAuth = authenticator
	return s
}

func (s *Server) WithTracing(tracing *telemetry.Tracing) *Server {
	s.tracing = tracing
	return s
}

func (s *Server) WithPublicAPIAuth(enabled bool, verifier *TenantJWTVerifier) *Server {
	s.publicAPIAuth, s.tenantJWT = enabled, verifier
	return s
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	legacyCombined := s.routes == RoutesCombined && !s.publicAPIAuth
	legacyOperator := s.routes == RoutesOperator && !s.publicAPIAuth
	if s.routes == RoutesPublic || legacyCombined || legacyOperator {
		mux.HandleFunc("POST /v1/workflows", s.createWorkflow)
		mux.HandleFunc("GET /v1/workflows/{workflowID}", s.getWorkflow)
		mux.HandleFunc("GET /v1/workflows/{workflowID}/history", s.getHistory)
	}
	if legacyCombined || s.routes == RoutesWorkerControl {
		mux.HandleFunc("POST /v1/worker-deliveries", s.workerDelivery)
		mux.HandleFunc("POST /v1/workflows/{workflowID}/nodes/{nodeID}/iterations/{iteration}/claim", s.claimAttempt)
		mux.HandleFunc("POST /v1/workflows/{workflowID}/nodes/{nodeID}/iterations/{iteration}/heartbeat", s.heartbeatAttempt)
		mux.HandleFunc("POST /v1/workflows/{workflowID}/nodes/{nodeID}/iterations/{iteration}/result", s.recordResult)
	}
	if s.routes == RoutesWorkerControl && s.j4 != nil && !s.publicAPIAuth {
		s.registerJ4Routes(mux)
	}
	if s.routes == RoutesWorkerControl && s.j6Namespace != "" && !s.publicAPIAuth {
		mux.HandleFunc("POST /v1/j6/claim-delivery", s.j6ClaimDelivery)
		mux.HandleFunc("POST /v1/j6/publication-status", s.j6PublicationStatus)
	}
	if legacyCombined || s.routes == RoutesOperator {
		mux.HandleFunc("POST /v1/workflows/{workflowID}/nodes/{nodeID}/iterations/{iteration}/approval", s.createApproval)
		mux.HandleFunc("POST /v1/approvals/{intentID}/apply", s.applyApproval)
		mux.HandleFunc("POST /v1/cancellations/{requestID}/apply", s.applyCancellation)
	}
	if legacyCombined || legacyOperator || (s.publicAPIAuth && s.routes == RoutesPublic) {
		mux.HandleFunc("POST /v1/approvals/{intentID}/decision", s.recordApprovalDecision)
		mux.HandleFunc("POST /v1/workflows/{workflowID}/cancel-request", s.requestCancellation)
	}
	if s.routes == RoutesDemand {
		mux.HandleFunc("GET /v1/demand", s.durableDemand)
	}
	mux.HandleFunc("/v1/", func(w http.ResponseWriter, _ *http.Request) {
		writeError(w, http.StatusNotFound, "NOT_FOUND", "route was not found", nil)
	})
	var handler http.Handler = mux
	if s.publicAPIAuth {
		handler = s.j12CredentialHandler(mux)
	} else if s.routes == RoutesDemand {
		if s.demandAuth != nil {
			handler = s.demandAuth.middleware(handler, false)
		}
	} else if s.authenticator != nil {
		handler = s.authenticator.middleware(handler)
	}
	if s.tracing == nil {
		return handler
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := telemetry.ExtractHTTP(r)
		ctx, span := s.tracing.Start(ctx, "http "+r.Method+" "+r.URL.Path)
		span.SetAttributes(attribute.String("http.request.method", r.Method),
			attribute.String("url.path", r.URL.Path))
		defer span.End()
		next := r.WithContext(ctx)
		handler.ServeHTTP(w, next)
	})
}

type approvalRepository interface {
	ApprovalRepository
}

func (s *Server) approvalRepository(w http.ResponseWriter) (ApprovalRepository, bool) {
	repository, ok := s.repository.(ApprovalRepository)
	if !ok {
		writeError(w, http.StatusNotImplemented, "APPROVAL_CONTROL_UNAVAILABLE", "approval control is unavailable", nil)
	}
	return repository, ok
}

type leaseRequest struct {
	LeaseNonce  string `json:"lease_nonce"`
	PartitionID int16  `json:"partition_id"`
	OwnerID     string `json:"owner_id"`
	Epoch       int64  `json:"epoch"`
}

type approvalRequest struct {
	leaseRequest
	ExpectedRevision         int64           `json:"expected_revision"`
	Target                   string          `json:"target"`
	CanonicalArguments       json.RawMessage `json:"canonical_arguments"`
	ExpectedResourceRevision string          `json:"expected_resource_revision,omitempty"`
	ValidUntil               time.Time       `json:"valid_until"`
	ActorID                  string          `json:"actor_id"`
}

type approvalDecisionRequest struct {
	ApproverID     string `json:"approver_id"`
	ProposalHash   string `json:"proposal_hash"`
	Decision       string `json:"decision"`
	DecisionReason string `json:"decision_reason,omitempty"`
}

type applyApprovalRequest struct {
	leaseRequest
	WorkflowID       string `json:"workflow_id"`
	NodeID           string `json:"node_id"`
	Iteration        int    `json:"iteration"`
	ExpectedRevision int64  `json:"expected_revision"`
	IntentID         string `json:"intent_id"`
	LogicalEffectKey string `json:"logical_effect_key"`
	ActorID          string `json:"actor_id"`
}

type cancellationRequest struct {
	ClientKey        string `json:"client_key"`
	ObservedRevision int64  `json:"observed_revision"`
}

type applyCancellationRequest struct {
	leaseRequest
	ActorID string `json:"actor_id"`
}

type claimAttemptRequest struct {
	ExpectedAttempt int64  `json:"expected_attempt,omitempty"`
	WorkerID        string `json:"worker_id"`
	RequestID       string `json:"request_id"`
	AttemptLeaseMS  int64  `json:"attempt_lease_ms,omitempty"`
}

type heartbeatRequest struct {
	AttemptNumber int64  `json:"attempt_number"`
	ClaimToken    string `json:"claim_token"`
	ExtensionMS   int64  `json:"extension_ms,omitempty"`
}

type resultRequest struct {
	AttemptNumber     int64              `json:"attempt_number"`
	ClaimToken        string             `json:"claim_token"`
	AttemptState      state.AttemptState `json:"attempt_state"`
	Payload           json.RawMessage    `json:"payload"`
	EventType         string             `json:"event_type,omitempty"`
	ReconciliationRef string             `json:"reconciliation_ref,omitempty"`
}

type claimAttemptResponse struct {
	AttemptNumber     int64             `json:"attempt_number"`
	ClaimToken        string            `json:"claim_token"`
	EffectClass       state.EffectClass `json:"effect_class"`
	HeartbeatDeadline time.Time         `json:"heartbeat_deadline"`
	K6Dispatch        *state.K6Dispatch `json:"k6_dispatch,omitempty"`
}

type heartbeatResponse struct {
	HeartbeatDeadline time.Time `json:"heartbeat_deadline"`
}

func (s *Server) workerRepository(w http.ResponseWriter) (WorkerRepository, bool) {
	repository, ok := s.repository.(WorkerRepository)
	if !ok {
		writeError(w, http.StatusNotImplemented, "WORKER_CONTROL_UNAVAILABLE", "worker control is unavailable", nil)
	}
	return repository, ok
}

func parseAttemptPath(r *http.Request) (string, string, int, bool) {
	iteration, err := strconv.Atoi(r.PathValue("iteration"))
	if err != nil || iteration < 0 {
		return "", "", 0, false
	}
	return r.PathValue("workflowID"), r.PathValue("nodeID"), iteration, true
}

func (s *Server) claimAttempt(w http.ResponseWriter, r *http.Request) {
	repository, ok := s.workerRepository(w)
	if !ok {
		return
	}
	workflowID, nodeID, iteration, valid := parseAttemptPath(r)
	if !valid {
		writeError(w, http.StatusBadRequest, "INVALID_REQUEST", "iteration must be a non-negative integer", nil)
		return
	}
	var request claimAttemptRequest
	if err := decodeJSON(w, r, &request); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_REQUEST", err.Error(), nil)
		return
	}
	if identity := authenticatedIdentity(r.Context()); identity != "" {
		request.WorkerID = identity
	}
	if request.WorkerID == "" || request.RequestID == "" || request.AttemptLeaseMS < 0 || request.ExpectedAttempt < 0 {
		writeError(w, http.StatusBadRequest, "INVALID_REQUEST", "worker_id, request_id, and a non-negative attempt_lease_ms are required", nil)
		return
	}
	input := state.ClaimInput{
		WorkflowID: workflowID, NodeID: nodeID, Iteration: iteration,
		WorkerID: request.WorkerID, RequestID: request.RequestID,
		AttemptLease:    time.Duration(request.AttemptLeaseMS) * time.Millisecond,
		ExpectedAttempt: request.ExpectedAttempt,
		K6Authenticated: s.k6 != nil && r.TLS != nil && authenticatedIdentity(r.Context()) != "",
	}
	if nodeID == state.K6Activity && (!input.K6Authenticated || input.ExpectedAttempt <= 0) {
		writeRepositoryError(w, state.ErrStaleClaim)
		return
	}
	claim, err := repository.ClaimAttempt(r.Context(), input)
	if err != nil {
		writeRepositoryError(w, err)
		return
	}
	response := claimAttemptResponse{AttemptNumber: claim.AttemptNumber,
		ClaimToken: claim.ClaimToken, EffectClass: claim.EffectClass,
		HeartbeatDeadline: claim.HeartbeatDeadline}
	if nodeID == state.K6Activity {
		envelope, err := s.k6.Store.K6ClaimEnvelope(r.Context(), input, claim, s.k6.Allocator)
		if err != nil {
			writeRepositoryError(w, err)
			return
		}
		response.K6Dispatch = &envelope
		w.Header().Set("Cache-Control", "no-store")
	}
	writeJSON(w, http.StatusOK, response)
}

func (s *Server) heartbeatAttempt(w http.ResponseWriter, r *http.Request) {
	repository, ok := s.workerRepository(w)
	if !ok {
		return
	}
	workflowID, nodeID, iteration, valid := parseAttemptPath(r)
	if !valid {
		writeError(w, http.StatusBadRequest, "INVALID_REQUEST", "iteration must be a non-negative integer", nil)
		return
	}
	var request heartbeatRequest
	if err := decodeJSON(w, r, &request); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_REQUEST", err.Error(), nil)
		return
	}
	if request.AttemptNumber <= 0 || request.ClaimToken == "" || request.ExtensionMS < 0 {
		writeError(w, http.StatusBadRequest, "INVALID_REQUEST", "attempt_number, claim_token, and a non-negative extension_ms are required", nil)
		return
	}
	input := state.HeartbeatInput{
		WorkflowID: workflowID, NodeID: nodeID, Iteration: iteration,
		AttemptNumber: request.AttemptNumber, ClaimToken: request.ClaimToken,
		Extension: time.Duration(request.ExtensionMS) * time.Millisecond,
	}
	if nodeID == state.K6Activity {
		input.K6WorkerID = authenticatedIdentity(r.Context())
		if s.k6 == nil || r.TLS == nil || input.K6WorkerID == "" {
			writeRepositoryError(w, state.ErrStaleClaim)
			return
		}
	}
	deadline, err := repository.HeartbeatAttempt(r.Context(), input)
	if err != nil {
		writeRepositoryError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, heartbeatResponse{HeartbeatDeadline: deadline})
}

func (s *Server) recordResult(w http.ResponseWriter, r *http.Request) {
	repository, ok := s.workerRepository(w)
	if !ok {
		return
	}
	workflowID, nodeID, iteration, valid := parseAttemptPath(r)
	if !valid {
		writeError(w, http.StatusBadRequest, "INVALID_REQUEST", "iteration must be a non-negative integer", nil)
		return
	}
	var request resultRequest
	if err := decodeJSON(w, r, &request); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_REQUEST", err.Error(), nil)
		return
	}
	if request.AttemptNumber <= 0 || request.ClaimToken == "" {
		writeError(w, http.StatusBadRequest, "INVALID_REQUEST", "attempt_number and claim_token are required", nil)
		return
	}
	if nodeID == state.K6Activity {
		s.stageK6Result(w, r, state.ResultInput{WorkflowID: workflowID, NodeID: nodeID,
			Iteration: iteration, AttemptNumber: request.AttemptNumber, ClaimToken: request.ClaimToken,
			AttemptState: request.AttemptState, Payload: request.Payload})
		return
	}
	if request.AttemptState != state.AttemptSucceeded && request.AttemptState != state.AttemptFailedRetryable && request.AttemptState != state.AttemptFailedFinal {
		writeRepositoryError(w, state.ErrInvalidAttemptState)
		return
	}
	input := state.ResultInput{
		WorkflowID: workflowID, NodeID: nodeID, Iteration: iteration,
		AttemptNumber: request.AttemptNumber, ClaimToken: request.ClaimToken,
		AttemptState: request.AttemptState, Payload: request.Payload,
		EventType: request.EventType, ReconciliationRef: request.ReconciliationRef,
	}
	if s.routes == RoutesWorkerControl && s.j4 != nil && nodeID == state.RecordedLLMActivity {
		if err := s.j4.CheckResult(r.Context(), input); err != nil {
			writeJ4Error(w, err)
			return
		}
	}
	receipt, err := repository.RecordResultReceipt(r.Context(), input)
	if err != nil {
		writeRepositoryError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, receipt)
}

func (s *Server) stageK6Result(w http.ResponseWriter, r *http.Request, input state.ResultInput) {
	worker := authenticatedIdentity(r.Context())
	if s.k6 == nil || r.TLS == nil || worker == "" {
		writeRepositoryError(w, state.ErrStaleClaim)
		return
	}
	var proof *k6receipt.Proof
	switch input.AttemptState {
	case state.AttemptSucceeded:
		proof = new(k6receipt.Proof)
		decoder := json.NewDecoder(bytes.NewReader(input.Payload))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(proof); err != nil || decoder.Decode(new(any)) != io.EOF {
			writeRepositoryError(w, state.ErrGrantInvalid)
			return
		}
	case state.AttemptOutcomeUnknown:
		// Only the signal is persisted. There is no trusted result yet.
	default:
		writeRepositoryError(w, state.ErrInvalidAttemptState)
		return
	}
	if err := s.k6.Store.StageK6Result(r.Context(), input, worker, proof, s.k6.ReceiptKey); err != nil {
		writeRepositoryError(w, err)
		return
	}
	writeJSON(w, http.StatusAccepted, state.ResultReceipt{Disposition: "PENDING_VERIFICATION",
		WorkflowID: input.WorkflowID, NodeID: input.NodeID, Iteration: input.Iteration,
		AttemptNumber: input.AttemptNumber, AttemptState: input.AttemptState})
}

func decodeLease(request leaseRequest) state.LeaseRef {
	return state.LeaseRef{PartitionID: request.PartitionID, OwnerID: request.OwnerID, Epoch: request.Epoch, LeaseNonce: request.LeaseNonce}
}

func (s *Server) createApproval(w http.ResponseWriter, r *http.Request) {
	repository, ok := s.approvalRepository(w)
	if !ok {
		return
	}
	workflowID, nodeID, iteration, valid := parseAttemptPath(r)
	if !valid {
		writeError(w, http.StatusBadRequest, "INVALID_REQUEST", "iteration must be a non-negative integer", nil)
		return
	}
	var request approvalRequest
	if err := decodeJSON(w, r, &request); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_REQUEST", err.Error(), nil)
		return
	}
	if identity := authenticatedIdentity(r.Context()); identity != "" {
		request.ActorID = identity
	}
	if request.OwnerID == "" || request.Epoch <= 0 || !state.ValidLeaseNonce(request.LeaseNonce) || request.ActorID == "" {
		writeError(w, http.StatusBadRequest, "INVALID_REQUEST", "lease and actor identity are required", nil)
		return
	}
	intent, err := repository.CreateApprovalIntent(r.Context(), state.ApprovalIntentInput{
		Lease: decodeLease(request.leaseRequest), WorkflowID: workflowID, NodeID: nodeID,
		Iteration: iteration, ExpectedRevision: request.ExpectedRevision, Target: request.Target,
		CanonicalArguments: request.CanonicalArguments, ExpectedResourceRevision: request.ExpectedResourceRevision,
		ValidUntil: request.ValidUntil, ActorID: request.ActorID,
	})
	if err != nil {
		writeRepositoryError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, intent)
}

func (s *Server) recordApprovalDecision(w http.ResponseWriter, r *http.Request) {
	repository, ok := s.approvalRepository(w)
	if !ok {
		return
	}
	var request approvalDecisionRequest
	if err := decodeJSON(w, r, &request); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_REQUEST", err.Error(), nil)
		return
	}
	tenant := tenantIdentity(r.Context())
	intentID := r.PathValue("intentID")
	if tenant != nil {
		id, err := uuid.Parse(intentID)
		if err != nil {
			writeRepositoryError(w, state.ErrApprovalNotFound)
			return
		}
		intentID = id.String()
		request.ApproverID = tenant.Subject
	} else if identity := authenticatedIdentity(r.Context()); identity != "" {
		request.ApproverID = identity
	}
	if request.ApproverID == "" || request.ProposalHash == "" {
		writeError(w, http.StatusBadRequest, "INVALID_REQUEST", "approver_id and proposal_hash are required", nil)
		return
	}
	intent, err := repository.RecordApprovalDecision(r.Context(), state.ApprovalDecisionInput{
		IntentID: intentID, ApproverID: request.ApproverID, Tenant: tenant,
		ProposalHash: request.ProposalHash, Decision: request.Decision,
		DecisionReason: request.DecisionReason,
	})
	if err != nil {
		if tenant != nil && errors.Is(err, state.ErrApprovalUnauthorized) {
			writeError(w, http.StatusForbidden, "APPROVAL_UNAUTHORIZED", "tenant cannot decide this approval", nil)
			return
		}
		writeRepositoryError(w, err)
		return
	}
	if tenant != nil {
		// An idempotent decision can return an intent that has since been granted.
		intent.GrantToken, intent.GrantScopeHash, intent.GrantExpiresAt = "", "", nil
	}
	writeJSON(w, http.StatusOK, intent)
}

func (s *Server) applyApproval(w http.ResponseWriter, r *http.Request) {
	repository, ok := s.approvalRepository(w)
	if !ok {
		return
	}
	var request applyApprovalRequest
	if err := decodeJSON(w, r, &request); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_REQUEST", err.Error(), nil)
		return
	}
	if identity := authenticatedIdentity(r.Context()); identity != "" {
		request.ActorID = identity
	}
	if s.publicAPIAuth {
		id, err := uuid.Parse(r.PathValue("intentID"))
		if err != nil {
			writeRepositoryError(w, state.ErrApprovalNotFound)
			return
		}
		intent, err := repository.GetApprovalIntent(r.Context(), id.String())
		if err != nil {
			writeRepositoryError(w, err)
			return
		}
		if (request.IntentID != "" && request.IntentID != intent.IntentID) ||
			(request.WorkflowID != "" && request.WorkflowID != intent.WorkflowID) ||
			(request.NodeID != "" && request.NodeID != intent.NodeID) ||
			(request.Iteration != 0 && request.Iteration != intent.Iteration) {
			writeRepositoryError(w, state.ErrApprovalMismatch)
			return
		}
		request.IntentID, request.WorkflowID, request.NodeID, request.Iteration = intent.IntentID, intent.WorkflowID, intent.NodeID, intent.Iteration
	}
	if request.WorkflowID == "" || request.NodeID == "" || request.OwnerID == "" || request.Epoch <= 0 || !state.ValidLeaseNonce(request.LeaseNonce) || request.IntentID == "" || request.ActorID == "" {
		writeError(w, http.StatusBadRequest, "INVALID_REQUEST", "workflow, node, intent, lease, and actor identity are required", nil)
		return
	}
	grant, err := repository.ApplyApproval(r.Context(), state.ApplyApprovalInput{
		Lease: decodeLease(request.leaseRequest), WorkflowID: request.WorkflowID, NodeID: request.NodeID,
		Iteration: request.Iteration, IntentID: request.IntentID, LogicalEffectKey: request.LogicalEffectKey, ExpectedRevision: request.ExpectedRevision,
		ActorID: request.ActorID,
	})
	if err != nil {
		writeRepositoryError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, grant)
}

func (s *Server) requestCancellation(w http.ResponseWriter, r *http.Request) {
	repository, ok := s.approvalRepository(w)
	if !ok {
		return
	}
	var request cancellationRequest
	if err := decodeJSON(w, r, &request); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_REQUEST", err.Error(), nil)
		return
	}
	if request.ClientKey == "" || request.ObservedRevision < 0 {
		writeError(w, http.StatusBadRequest, "INVALID_REQUEST", "client_key and observed_revision are required", nil)
		return
	}
	var namespace string
	if tenant := tenantIdentity(r.Context()); tenant != nil {
		namespace = tenant.Namespace
	}
	result, err := repository.RequestCancellation(r.Context(), state.CancellationRequestInput{
		WorkflowID: r.PathValue("workflowID"), ClientKey: request.ClientKey,
		ObservedRevision: request.ObservedRevision, TenantNamespace: namespace,
	})
	if err != nil {
		writeRepositoryError(w, err)
		return
	}
	writeJSON(w, http.StatusAccepted, result)
}

func (s *Server) applyCancellation(w http.ResponseWriter, r *http.Request) {
	repository, ok := s.approvalRepository(w)
	if !ok {
		return
	}
	var request applyCancellationRequest
	if err := decodeJSON(w, r, &request); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_REQUEST", err.Error(), nil)
		return
	}
	if identity := authenticatedIdentity(r.Context()); identity != "" {
		request.ActorID = identity
	}
	if request.OwnerID == "" || request.Epoch <= 0 || !state.ValidLeaseNonce(request.LeaseNonce) || request.ActorID == "" {
		writeError(w, http.StatusBadRequest, "INVALID_REQUEST", "lease and actor identity are required", nil)
		return
	}
	workflow, err := repository.ApplyCancellationRequest(r.Context(), decodeLease(request.leaseRequest), r.PathValue("requestID"), request.ActorID)
	if err != nil {
		writeRepositoryError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, workflow)
}

type submitWorkflowRequest struct {
	WorkflowID        string          `json:"workflow_id,omitempty"`
	Namespace         string          `json:"namespace,omitempty"`
	SubmissionKey     string          `json:"submission_key"`
	Payload           json.RawMessage `json:"payload"`
	DefinitionID      string          `json:"definition_id"`
	DefinitionVersion int             `json:"definition_version"`
	InitialNodeID     string          `json:"initial_node_id"`
	InitialInput      json.RawMessage `json:"initial_input,omitempty"`
	ActorID           string          `json:"actor_id,omitempty"`
}

type workflowResponse struct {
	Workflow workflowView `json:"workflow"`
	Created  bool         `json:"created"`
}

type workflowView struct {
	WorkflowID        string              `json:"workflow_id"`
	Namespace         string              `json:"namespace"`
	SubmissionKey     string              `json:"submission_key"`
	PayloadHash       string              `json:"payload_hash"`
	DefinitionID      string              `json:"definition_id"`
	DefinitionVersion int                 `json:"definition_version"`
	PartitionID       int16               `json:"partition_id"`
	State             state.WorkflowState `json:"state"`
	Revision          int64               `json:"revision"`
	CreatedAt         time.Time           `json:"created_at"`
	UpdatedAt         time.Time           `json:"updated_at"`
}

type historyResponse struct {
	WorkflowID        string        `json:"workflow_id"`
	Entries           []historyView `json:"entries"`
	NextAfterRevision *int64        `json:"next_after_revision,omitempty"`
}

type historyView struct {
	TransitionID   string               `json:"transition_id"`
	WorkflowID     string               `json:"workflow_id"`
	Revision       int64                `json:"revision"`
	ActorKind      string               `json:"actor_kind"`
	ActorID        string               `json:"actor_id"`
	SchedulerEpoch *int64               `json:"scheduler_epoch,omitempty"`
	NodeID         *string              `json:"node_id,omitempty"`
	Iteration      *int                 `json:"iteration,omitempty"`
	AttemptNumber  *int64               `json:"attempt_number,omitempty"`
	OldState       *state.WorkflowState `json:"old_state,omitempty"`
	NewState       state.WorkflowState  `json:"new_state"`
	Reason         string               `json:"reason"`
	CreatedAt      time.Time            `json:"created_at"`
}

type errorResponse struct {
	Error errorView `json:"error"`
}

type errorView struct {
	Code            string `json:"code"`
	Message         string `json:"message"`
	CurrentRevision *int64 `json:"current_revision,omitempty"`
}

func (s *Server) createWorkflow(w http.ResponseWriter, r *http.Request) {
	var request submitWorkflowRequest
	if err := decodeJSON(w, r, &request); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_REQUEST", err.Error(), nil)
		return
	}
	tenant := tenantIdentity(r.Context())
	if tenant != nil {
		if request.Namespace != "" && request.Namespace != tenant.Namespace {
			writeError(w, http.StatusForbidden, "NAMESPACE_FORBIDDEN", "namespace does not match tenant token", nil)
			return
		}
		request.Namespace = tenant.Namespace
		request.ActorID = tenant.Subject
	} else if request.Namespace == "" {
		request.Namespace = "default"
	}
	if request.WorkflowID == "" {
		request.WorkflowID = state.NewID()
	}
	if tenant == nil {
		if identity := authenticatedIdentity(r.Context()); identity != "" {
			request.ActorID = identity
		}
	}
	if request.ActorID == "" {
		request.ActorID = "client"
	}
	if request.SubmissionKey == "" || request.DefinitionID == "" || request.DefinitionVersion <= 0 || request.InitialNodeID == "" {
		writeError(w, http.StatusBadRequest, "INVALID_REQUEST", "submission_key, definition_id, positive definition_version, and initial_node_id are required", nil)
		return
	}
	initialInput := request.InitialInput
	if len(initialInput) == 0 {
		initialInput = json.RawMessage(`{}`)
	}
	payloadHash, err := canonicalSubmissionHash(request, initialInput)
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_REQUEST", err.Error(), nil)
		return
	}
	partitionID, err := partition.ID(request.WorkflowID)
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_REQUEST", "workflow_id is invalid", nil)
		return
	}
	result, err := s.repository.CreateWorkflow(r.Context(), state.CreateWorkflowInput{
		WorkflowID:            request.WorkflowID,
		Namespace:             request.Namespace,
		SubmissionKey:         request.SubmissionKey,
		SubmissionPayloadHash: payloadHash,
		DefinitionID:          request.DefinitionID,
		DefinitionVersion:     request.DefinitionVersion,
		PartitionID:           int16(partitionID),
		InitialNodeID:         request.InitialNodeID,
		InitialInput:          initialInput,
		ActorID:               request.ActorID,
		Tenant:                tenant,
	})
	if err != nil {
		writeRepositoryError(w, err)
		return
	}
	status := http.StatusOK
	if result.Created {
		status = http.StatusCreated
	}
	writeJSON(w, status, workflowResponse{Workflow: makeWorkflowView(result.Workflow), Created: result.Created})
}

func (s *Server) getWorkflow(w http.ResponseWriter, r *http.Request) {
	workflowID := r.PathValue("workflowID")
	workflow, err := s.getVisibleWorkflow(r.Context(), workflowID)
	if err != nil {
		writeRepositoryError(w, err)
		return
	}
	if raw := r.URL.Query().Get("expected_revision"); raw != "" {
		expected, parseErr := strconv.ParseInt(raw, 10, 64)
		if parseErr != nil || expected < 0 {
			writeError(w, http.StatusBadRequest, "INVALID_REQUEST", "expected_revision must be a non-negative integer", nil)
			return
		}
		if expected != workflow.Revision {
			current := workflow.Revision
			writeError(w, http.StatusConflict, "STALE_REVISION", "workflow revision is stale", &current)
			return
		}
	}
	writeJSON(w, http.StatusOK, workflowResponse{Workflow: makeWorkflowView(workflow), Created: false})
}

func (s *Server) getHistory(w http.ResponseWriter, r *http.Request) {
	workflowID := r.PathValue("workflowID")
	afterRevisionValue, err := parseNonNegativeQuery(r, "after_revision", 0)
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_REQUEST", err.Error(), nil)
		return
	}
	afterRevision := int64(afterRevisionValue)
	limit, err := parseNonNegativeQuery(r, "limit", defaultHistoryLimit)
	if err != nil || limit == 0 || limit > 1000 {
		writeError(w, http.StatusBadRequest, "INVALID_REQUEST", "limit must be between 1 and 1000", nil)
		return
	}
	workflow, err := s.getVisibleWorkflow(r.Context(), workflowID)
	if err != nil {
		writeRepositoryError(w, err)
		return
	}
	if afterRevision > workflow.Revision {
		current := workflow.Revision
		writeError(w, http.StatusConflict, "STALE_REVISION", "history cursor is ahead of the workflow revision", &current)
		return
	}
	entries, err := s.repository.ListHistory(r.Context(), workflowID, afterRevision, limit)
	if err != nil {
		writeRepositoryError(w, err)
		return
	}
	response := historyResponse{WorkflowID: workflowID, Entries: make([]historyView, 0, len(entries))}
	for _, entry := range entries {
		response.Entries = append(response.Entries, makeHistoryView(entry))
	}
	if len(entries) == limit {
		next := entries[len(entries)-1].Revision
		response.NextAfterRevision = &next
	}
	writeJSON(w, http.StatusOK, response)
}

func decodeJSON(w http.ResponseWriter, r *http.Request, target any) error {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxRequestBytes))
	if err != nil {
		return fmt.Errorf("invalid request body: %w", err)
	}
	if len(bytes.TrimSpace(body)) == 0 {
		return errors.New("request body is required")
	}
	if err := validateJSONDocument(body); err != nil {
		return fmt.Errorf("invalid JSON: %w", err)
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		if errors.Is(err, io.EOF) {
			return errors.New("request body is required")
		}
		return fmt.Errorf("invalid JSON: %w", err)
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		if err == nil {
			return errors.New("request body must contain one JSON value")
		}
		return fmt.Errorf("invalid trailing JSON: %w", err)
	}
	return nil
}

func validateJSONDocument(raw []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := validateJSONValue(decoder); err != nil {
		return fmt.Errorf("JSON must be valid without duplicate object keys: %w", err)
	}
	if _, err := decoder.Token(); err != io.EOF {
		if err == nil {
			return errors.New("JSON must contain one value")
		}
		return fmt.Errorf("JSON must contain one value: %w", err)
	}
	return nil
}

func canonicalSubmissionHash(request submitWorkflowRequest, initialInput json.RawMessage) (string, error) {
	canonicalInitialInput, err := canonicalJSON(initialInput, "initial_input")
	if err != nil {
		return "", err
	}
	canonicalPayload, err := canonicalJSON(request.Payload, "payload")
	if err != nil {
		return "", err
	}
	fingerprint := struct {
		DefinitionID      string          `json:"definition_id"`
		DefinitionVersion int             `json:"definition_version"`
		InitialNodeID     string          `json:"initial_node_id"`
		InitialInput      json.RawMessage `json:"initial_input"`
		Payload           json.RawMessage `json:"payload"`
	}{
		DefinitionID: request.DefinitionID, DefinitionVersion: request.DefinitionVersion,
		InitialNodeID: request.InitialNodeID, InitialInput: canonicalInitialInput,
		Payload: canonicalPayload,
	}
	canonical, err := json.Marshal(fingerprint)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(canonical)
	return submissionHashV1 + hex.EncodeToString(sum[:]), nil
}

// canonicalPayloadHash is retained for focused tests and callers that need to
// describe JSON canonicalization independently of submission identity.
func canonicalPayloadHash(raw json.RawMessage) (string, error) {
	canonical, err := canonicalJSON(raw, "payload")
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(canonical)
	return hex.EncodeToString(sum[:]), nil
}

func canonicalJSON(raw json.RawMessage, field string) ([]byte, error) {
	if len(raw) == 0 {
		if field == "payload" {
			return nil, errors.New("payload is required")
		}
		return nil, fmt.Errorf("%s must be valid JSON", field)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := validateJSONValue(decoder); err != nil {
		return nil, fmt.Errorf("%s must be valid JSON without duplicate object keys: %w", field, err)
	}
	if _, err := decoder.Token(); err != io.EOF {
		if err == nil {
			return nil, fmt.Errorf("%s must contain one JSON value", field)
		}
		return nil, fmt.Errorf("%s must contain one JSON value: %w", field, err)
	}
	decoder = json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, err
	}
	canonical, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	return canonical, nil
}

func validateJSONValue(decoder *json.Decoder) error {
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	delimiter, isDelimiter := token.(json.Delim)
	if !isDelimiter {
		return nil
	}
	switch delimiter {
	case '{':
		seen := map[string]struct{}{}
		for decoder.More() {
			keyToken, err := decoder.Token()
			if err != nil {
				return err
			}
			key, ok := keyToken.(string)
			if !ok {
				return errors.New("object key is not a string")
			}
			if _, exists := seen[key]; exists {
				return fmt.Errorf("duplicate object key %q", key)
			}
			seen[key] = struct{}{}
			if err := validateJSONValue(decoder); err != nil {
				return err
			}
		}
		end, err := decoder.Token()
		if err != nil {
			return err
		}
		if end != json.Delim('}') {
			return errors.New("object did not terminate")
		}
	case '[':
		for decoder.More() {
			if err := validateJSONValue(decoder); err != nil {
				return err
			}
		}
		end, err := decoder.Token()
		if err != nil {
			return err
		}
		if end != json.Delim(']') {
			return errors.New("array did not terminate")
		}
	default:
		return fmt.Errorf("unexpected JSON delimiter %q", delimiter)
	}
	return nil
}

func parseNonNegativeQuery(r *http.Request, name string, fallback int) (int, error) {
	raw := r.URL.Query().Get(name)
	if raw == "" {
		return fallback, nil
	}
	value, err := strconv.Atoi(raw)
	if err != nil || value < 0 {
		return 0, fmt.Errorf("%s must be a non-negative integer", name)
	}
	return value, nil
}

func makeWorkflowView(workflow state.Workflow) workflowView {
	return workflowView{
		WorkflowID: workflow.WorkflowID, Namespace: workflow.Namespace,
		SubmissionKey: workflow.SubmissionKey, PayloadHash: workflow.PayloadHash,
		DefinitionID: workflow.DefinitionID, DefinitionVersion: workflow.DefinitionVersion,
		PartitionID: workflow.PartitionID, State: workflow.State, Revision: workflow.Revision,
		CreatedAt: workflow.CreatedAt, UpdatedAt: workflow.UpdatedAt,
	}
}

func makeHistoryView(record state.TransitionRecord) historyView {
	return historyView{
		TransitionID: record.TransitionID, WorkflowID: record.WorkflowID,
		Revision: record.Revision, ActorKind: record.ActorKind, ActorID: record.ActorID,
		SchedulerEpoch: record.SchedulerEpoch, NodeID: record.NodeID, Iteration: record.Iteration,
		AttemptNumber: record.AttemptNumber, OldState: record.OldState, NewState: record.NewState,
		Reason: record.Reason, CreatedAt: record.CreatedAt,
	}
}

func writeRepositoryError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, state.ErrK6Unavailable):
		writeError(w, http.StatusServiceUnavailable, "K6_DISPATCH_UNAVAILABLE", "K6 dispatch is unavailable", nil)
	case errors.Is(err, state.ErrAdmissionLimit):
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusTooManyRequests, "ADMISSION_LIMIT", "campaign admission limit is full", nil)
	case errors.Is(err, state.ErrAdmissionBackpressure):
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusServiceUnavailable, "BACKPRESSURE", "campaign pending-event limit is full", nil)
	case errors.Is(err, state.ErrSubmissionConflict):
		writeError(w, http.StatusConflict, "PAYLOAD_CONFLICT", "submission key already has a different payload", nil)
	case errors.Is(err, state.ErrDefinitionNotFound):
		writeError(w, http.StatusNotFound, "DEFINITION_NOT_FOUND", "workflow definition was not found", nil)
	case errors.Is(err, state.ErrUnknownNode):
		writeError(w, http.StatusUnprocessableEntity, "UNKNOWN_INITIAL_NODE", "initial node is not declared by the workflow definition", nil)
	case errors.Is(err, state.ErrWorkflowIDConflict):
		writeError(w, http.StatusConflict, "WORKFLOW_ID_CONFLICT", "workflow_id is already used by another submission", nil)
	case errors.Is(err, state.ErrWorkflowNotFound):
		writeError(w, http.StatusNotFound, "NOT_FOUND", "workflow was not found", nil)
	case errors.Is(err, state.ErrNodeNotFound):
		writeError(w, http.StatusNotFound, "NODE_NOT_FOUND", "workflow node was not found", nil)
	case errors.Is(err, state.ErrInvalidAttemptState):
		writeError(w, http.StatusUnprocessableEntity, "INVALID_ATTEMPT_STATE", "attempt state must be a terminal worker outcome", nil)
	case errors.Is(err, state.ErrInvalidEventType):
		writeError(w, http.StatusUnprocessableEntity, "INVALID_EVENT_TYPE", "event_type is not a supported transport event", nil)
	case errors.Is(err, state.ErrRevisionConflict):
		writeError(w, http.StatusConflict, "STALE_REVISION", "the requested workflow state is stale", nil)
	case errors.Is(err, state.ErrStaleClaim):
		writeError(w, http.StatusConflict, "STALE_CLAIM", "the claim is stale", nil)
	case errors.Is(err, state.ErrAttemptNotCurrent):
		writeError(w, http.StatusConflict, "STALE_ATTEMPT", "the attempt is no longer current", nil)
	case errors.Is(err, state.ErrClaimRequestConflict):
		writeError(w, http.StatusConflict, "CLAIM_REQUEST_CONFLICT", "request_id belongs to another attempt", nil)
	case errors.Is(err, state.ErrResultConflict):
		writeError(w, http.StatusConflict, "RESULT_CONFLICT", "result conflicts with the durable receipt", nil)
	case errors.Is(err, state.ErrEvidenceConflict):
		writeError(w, http.StatusConflict, "EVIDENCE_CONFLICT", "evidence conflicts with the durable record", nil)
	case errors.Is(err, state.ErrLeaseNotOwned):
		writeError(w, http.StatusConflict, "STALE_LEASE", "scheduler lease is stale or not owned", nil)
	case errors.Is(err, state.ErrGraphViolation):
		writeError(w, http.StatusUnprocessableEntity, "GRAPH_VIOLATION", "workflow graph transition is invalid", nil)
	case errors.Is(err, state.ErrInvalidTransition):
		writeError(w, http.StatusConflict, "INVALID_TRANSITION", "workflow transition is invalid", nil)
	case errors.Is(err, state.ErrCheckpointConflict):
		writeError(w, http.StatusConflict, "CHECKPOINT_CONFLICT", "checkpoint conflicts with durable progress", nil)
	case errors.Is(err, state.ErrCheckpointStale):
		writeError(w, http.StatusConflict, "STALE_CHECKPOINT", "checkpoint sequence is stale or skips progress", nil)
	case errors.Is(err, state.ErrRetryBudgetExhausted):
		writeError(w, http.StatusConflict, "RETRY_BUDGET_EXHAUSTED", "retry budget is exhausted", nil)
	case errors.Is(err, state.ErrApprovalNotFound):
		writeError(w, http.StatusNotFound, "APPROVAL_NOT_FOUND", "approval intent was not found", nil)
	case errors.Is(err, state.ErrApprovalExpired):
		writeError(w, http.StatusUnprocessableEntity, "APPROVAL_EXPIRED", "approval intent has expired", nil)
	case errors.Is(err, state.ErrApprovalUnauthorized):
		writeError(w, http.StatusForbidden, "APPROVAL_UNAUTHORIZED", "approver identity is required", nil)
	case errors.Is(err, state.ErrApprovalMismatch), errors.Is(err, state.ErrApprovalConflict):
		writeError(w, http.StatusConflict, "APPROVAL_CONFLICT", "approval does not match the exact proposal", nil)
	case errors.Is(err, state.ErrGrantInvalid):
		writeError(w, http.StatusForbidden, "INVALID_GRANT", "dispatch grant is missing, expired, or mismatched", nil)
	case errors.Is(err, state.ErrEffectResource):
		writeError(w, http.StatusForbidden, "EFFECT_RESOURCE_NOT_APPROVED", "effect resource is not covered by the approval", nil)
	case errors.Is(err, state.ErrEffectArguments):
		writeError(w, http.StatusForbidden, "EFFECT_ARGUMENTS_NOT_APPROVED", "effect arguments are not covered by the approval", nil)
	case errors.Is(err, state.ErrEffectConflict):
		writeError(w, http.StatusConflict, "EFFECT_CONFLICT", "effect key conflicts with a prior argument", nil)
	case errors.Is(err, state.ErrEffectFence):
		writeError(w, http.StatusConflict, "STALE_EFFECT_FENCE", "effect fence token is stale", nil)
	case errors.Is(err, state.ErrEffectVersion):
		writeError(w, http.StatusConflict, "EFFECT_RESOURCE_CONFLICT", "effect resource revision does not match approval", nil)
	case errors.Is(err, state.ErrAmbiguousEffect):
		writeError(w, http.StatusConflict, "AMBIGUOUS_EFFECT", "effect outcome requires reconciliation", nil)
	case errors.Is(err, state.ErrCancellationConflict):
		writeError(w, http.StatusConflict, "CANCELLATION_CONFLICT", "cancellation request is no longer pending", nil)
	case isDatabaseUnavailable(err):
		writeError(w, http.StatusServiceUnavailable, "DATABASE_UNAVAILABLE", "database is unavailable", nil)
	default:
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "internal server error", nil)
	}
}

func isDatabaseUnavailable(err error) bool {
	var connectErr *pgconn.ConnectError
	if errors.As(err, &connectErr) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	if pgconn.SafeToRetry(err) {
		return true
	}
	var pgError *pgconn.PgError
	if errors.As(err, &pgError) {
		code := pgError.SQLState()
		if strings.HasPrefix(code, "08") || strings.HasPrefix(code, "57P0") || code == "53300" {
			return true
		}
	}
	var networkError net.Error
	if errors.As(err, &networkError) {
		return true
	}
	if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) {
		return true
	}
	message := strings.ToLower(err.Error())
	return strings.Contains(message, "connection is closed") ||
		strings.Contains(message, "connection closed unexpectedly") ||
		strings.Contains(message, "broken pipe") ||
		strings.Contains(message, "connection reset by peer")
}

func writeError(w http.ResponseWriter, status int, code, message string, currentRevision *int64) {
	writeJSON(w, status, errorResponse{Error: errorView{Code: code, Message: message, CurrentRevision: currentRevision}})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

var _ Repository = (*state.Store)(nil)

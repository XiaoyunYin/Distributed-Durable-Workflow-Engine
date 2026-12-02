package api

import (
	"context"
	"errors"
	"net/http"

	"durable-agent-execution-engine/internal/j6"
	"durable-agent-execution-engine/internal/state"
)

type j6DeliveryRepository interface {
	ClaimAttempt(context.Context, state.ClaimInput) (state.ClaimResult, error)
	J6DeliveryEnabled() bool
	ReadJ6Delivery(context.Context, string, j6.Notice) (state.J6DeliveryState, error)
	J6PublicationStatus(context.Context, string, j6.Notice) (string, error)
}

func (s *Server) WithJ6Delivery(namespace string) *Server {
	if repo, ok := s.repository.(j6DeliveryRepository); ok && repo.J6DeliveryEnabled() {
		s.j6Namespace = namespace
	}
	return s
}

func (s *Server) j6ClaimDelivery(w http.ResponseWriter, r *http.Request) {
	repo := s.repository.(j6DeliveryRepository)
	var request struct {
		j6.Notice
		WorkerID  string `json:"worker_id"`
		RequestID string `json:"claim_request_id"`
	}
	if err := decodeJSON(w, r, &request); err != nil || request.Validate() != nil ||
		request.WorkerID == "" || request.RequestID == "" {
		writeError(w, 400, "INVALID_REQUEST", "invalid J6 delivery request", nil)
		return
	}
	if worker := authenticatedIdentity(r.Context()); worker != "" {
		request.WorkerID = worker
	}
	result, err := repo.ReadJ6Delivery(r.Context(), s.j6Namespace, request.Notice)
	if err != nil {
		writeRepositoryError(w, err)
		return
	}
	response := struct {
		state.J6DeliveryState
		WorkerID string                `json:"worker_id"`
		Claim    *claimAttemptResponse `json:"claim,omitempty"`
	}{J6DeliveryState: result, WorkerID: request.WorkerID}
	if result.Disposition == "" {
		if result.Task == nil {
			writeRepositoryError(w, state.ErrAttemptNotCurrent)
			return
		}
		claim, claimErr := repo.ClaimAttempt(r.Context(), state.ClaimInput{
			WorkflowID: result.WorkflowID, NodeID: result.NodeID, Iteration: result.Iteration,
			ExpectedAttempt: result.AttemptNumber, WorkerID: request.WorkerID,
			RequestID: request.RequestID, AttemptLease: state.DefaultAttemptLease,
		})
		if errors.Is(claimErr, state.ErrAttemptNotCurrent) || errors.Is(claimErr, state.ErrStaleClaim) {
			// A competing claim or scheduler transition may have won since the
			// first read. A fresh durable disposition is required to proceed.
			current, readErr := repo.ReadJ6Delivery(r.Context(), s.j6Namespace, request.Notice)
			if readErr == nil && current.Disposition != "" && current.Attempt == result.Attempt {
				response.J6DeliveryState = current
			} else {
				writeRepositoryError(w, claimErr)
				return
			}
		} else if claimErr != nil {
			writeRepositoryError(w, claimErr)
			return
		} else {
			response.Disposition = j6.Claimed
			response.Claim = &claimAttemptResponse{AttemptNumber: claim.AttemptNumber,
				ClaimToken: claim.ClaimToken, EffectClass: claim.EffectClass, HeartbeatDeadline: claim.HeartbeatDeadline}
		}
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, 200, response)
}

func (s *Server) j6PublicationStatus(w http.ResponseWriter, r *http.Request) {
	repo := s.repository.(j6DeliveryRepository)
	var notice j6.Notice
	if err := decodeJSON(w, r, &notice); err != nil || notice.Transport != "pg" || notice.Validate() != nil {
		writeError(w, 400, "INVALID_REQUEST", "invalid J6 publication identity", nil)
		return
	}
	status, err := repo.J6PublicationStatus(r.Context(), s.j6Namespace, notice)
	if err != nil {
		writeRepositoryError(w, err)
		return
	}
	writeJSON(w, 200, map[string]string{"status": status})
}

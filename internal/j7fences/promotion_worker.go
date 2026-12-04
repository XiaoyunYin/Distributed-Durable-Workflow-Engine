package j7fences

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"durable-agent-execution-engine/internal/restoreledger"
	"durable-agent-execution-engine/internal/state"
)

type PromotionClaim struct {
	Ref   restoreledger.ClaimRef
	Token string `json:"-"`
}

// WorkerAPIErrorCode admits only codes emitted by worker-control. A body can
// contain arbitrary text in any field, including the purported code.
func WorkerAPIErrorCode(body []byte) string {
	switch code := apiErrorCode(body); code {
	case "STALE_ATTEMPT", "STALE_CLAIM", "CLAIM_REQUEST_CONFLICT", "RESULT_CONFLICT",
		"NOT_FOUND", "NODE_NOT_FOUND", "INVALID_REQUEST", "INVALID_ATTEMPT_STATE",
		"UNAUTHENTICATED", "INVALID_GRANT", "EFFECT_CONFLICT", "DATABASE_UNAVAILABLE", "INTERNAL_ERROR":
		return code
	default:
		return ""
	}
}

type PromotionWorkerError struct {
	message string
	cause   error
}

func (e *PromotionWorkerError) Error() string { return e.message }
func (e *PromotionWorkerError) Unwrap() error { return e.cause }

func promotionWorkerFailure(op operation, action string, status int, body []byte, reason string, cause error) error {
	code := WorkerAPIErrorCode(body)
	outcome := restoreledger.Outcome{Disposition: restoreledger.Ambiguous, HTTPStatus: status, Code: "UNPROVED_HTTP_RECEIPT"}
	switch {
	case reason != "":
		// The response was readable but failed success validation.
	case cause != nil && status == 0:
		reason = "NO_RESPONSE"
	case cause != nil:
		reason = "UNREADABLE_RESPONSE"
	case status != http.StatusOK:
		reason = "API_REJECTED"
		if status >= 400 && status < 500 && body != nil {
			outcome.Disposition = restoreledger.Rejected
			if code != "" {
				outcome.Code = code
			}
		}
	}
	message := "worker-control " + action + " " + reason
	if status != 0 {
		message += fmt.Sprintf(" HTTP %d", status)
	}
	if reason == "API_REJECTED" && code != "" {
		message += " " + code
	}
	return &PromotionWorkerError{message: message, cause: errors.Join(cause, op.outcome(outcome, body))}
}

func promotionHTTP(ctx context.Context, control WorkerControl, scope Scope) (*http.Client, string, error) {
	if control.Bearer == nil || control.Client == nil || !strings.HasPrefix(control.Identity, "system:serviceaccount:") ||
		!strings.Contains(control.Identity, ":pod:") || !strings.Contains(control.Identity, ":uid:") {
		return nil, "", errors.New("promotion probe requires a pod-bound worker")
	}
	if _, err := control.httpPath(scope); err != nil {
		return nil, "", err
	}
	token, err := control.Bearer(ctx)
	if err != nil {
		return nil, "", &workerControlError{"promotion worker credential unavailable", err}
	}
	if token == "" || strings.ContainsAny(token, " \t\r\n") {
		return nil, "", errors.New("promotion worker credential unavailable")
	}
	client := *control.Client
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &client, token, nil
}

func (p *Probe) ClaimPromotionWorker(ctx context.Context, scope Scope, control WorkerControl, authority, request string, attempt int64) (PromotionClaim, error) {
	var out PromotionClaim
	if attempt <= 0 {
		return out, errors.New("promotion claim requires an ordinary attempt number")
	}
	client, token, err := promotionHTTP(ctx, control, scope)
	if err != nil {
		return out, err
	}
	path, err := control.httpPath(scope)
	if err != nil {
		return out, err
	}
	raw := payload(struct {
		Worker   string `json:"worker_id"`
		ID       string `json:"request_id"`
		Expected int64  `json:"expected_attempt"`
		MS       int64  `json:"attempt_lease_ms"`
	}{control.Identity, request, attempt, 60000})
	op, err := p.promotionOperation(authority, restoreledger.Operation{RequestID: request, Kind: restoreledger.Claim,
		Phase: "j10-claim", WorkflowID: scope.Workflow, Namespace: scope.Namespace}, raw)
	if err != nil {
		return out, err
	}
	status, body, err := postWorker(ctx, client, path, token, "claim", request, raw)
	if err != nil || status != http.StatusOK {
		return out, promotionWorkerFailure(op, "claim", status, body, "", err)
	}
	var r claimReply
	if err := json.Unmarshal(body, &r); err != nil {
		return out, promotionWorkerFailure(op, "claim", status, body, "MALFORMED_SUCCESS", err)
	}
	reason := ""
	switch {
	case r.AttemptNumber != attempt:
		reason = "WRONG_ATTEMPT"
	case r.ClaimToken == "":
		reason = "MISSING_TOKEN"
	case r.Deadline.IsZero():
		reason = "MISSING_DEADLINE"
	case r.EffectClass != state.EffectPure:
		reason = "MALFORMED_SUCCESS"
	}
	if reason != "" {
		return out, promotionWorkerFailure(op, "claim", status, body, reason, nil)
	}
	out = PromotionClaim{restoreledger.ClaimRef{NodeID: scope.Node, Iteration: scope.Iteration, Attempt: attempt,
		TokenSHA256: restoreledger.SHA256([]byte(r.ClaimToken))}, r.ClaimToken}
	return out, op.outcome(restoreledger.Outcome{Disposition: restoreledger.Acknowledged,
		DurableID: scope.Workflow, HTTPStatus: status, Claim: &out.Ref}, body)
}

// RetainPromotionTokens writes exact tokens to a controller-only directory.
// The publication inventory holds the fingerprints and never includes this file.
func RetainPromotionTokens(dir string, old, fresh PromotionClaim) error {
	for _, c := range []PromotionClaim{old, fresh} {
		if c.Token == "" || restoreledger.SHA256([]byte(c.Token)) != c.Ref.TokenSHA256 {
			return errors.New("private claim does not match its fingerprint")
		}
	}
	save, err := DirectoryEvidence(dir)
	if err != nil {
		return err
	}
	return save("j10-private-claims.json", payload(map[string]string{"lost_token": old.Token, "fresh_token": fresh.Token}))
}

// ChallengePromotionWorker preserves the actual result response and scoped
// snapshot. Authentication failures do not count as a stale-token denial.
func (p *Probe) ChallengePromotionWorker(ctx context.Context, scope Scope, db Database, control WorkerControl, claim PromotionClaim,
	result json.RawMessage, request string) (PromotionMutation, error) {
	out := PromotionMutation{Request: request}
	if claim.Token == "" || restoreledger.SHA256([]byte(claim.Token)) != claim.Ref.TokenSHA256 ||
		scope.Node != claim.Ref.NodeID || scope.Iteration != claim.Ref.Iteration || !json.Valid(result) {
		return out, errors.New("promotion result does not bind its exact private claim")
	}
	client, token, err := promotionHTTP(ctx, control, scope)
	if err != nil {
		return out, err
	}
	path, err := control.httpPath(scope)
	if err != nil {
		return out, err
	}
	out.Before, err = p.ObservePromotion(ctx, scope, db)
	if err != nil {
		return out, err
	}
	raw := payload(struct {
		Attempt int64              `json:"attempt_number"`
		Token   string             `json:"claim_token"`
		State   state.AttemptState `json:"attempt_state"`
		Payload json.RawMessage    `json:"payload"`
	}{claim.Ref.Attempt, claim.Token, state.AttemptSucceeded, result})
	op, err := p.promotionOperation(p.journal.Header().Target, restoreledger.Operation{
		RequestID: request, Kind: restoreledger.Result, Phase: "j10-worker", WorkflowID: scope.Workflow,
		Namespace: scope.Namespace, Claim: &claim.Ref}, raw)
	if err != nil {
		return out, err
	}
	status, body, err := postWorker(ctx, client, path, token, "result", request, raw)
	code := WorkerAPIErrorCode(body)
	switch {
	case err == nil && status == http.StatusConflict && (code == "STALE_CLAIM" || code == "STALE_ATTEMPT" || code == "RESULT_CONFLICT"):
		err = op.outcome(restoreledger.Outcome{Disposition: restoreledger.Rejected, HTTPStatus: status, Code: code}, body)
	case err != nil || status != http.StatusOK:
		return out, promotionWorkerFailure(op, "result", status, body, "", err)
	default:
		var r state.ResultReceipt
		if err := json.Unmarshal(body, &r); err != nil {
			return out, promotionWorkerFailure(op, "result", status, body, "MALFORMED_SUCCESS", err)
		}
		if r.Disposition != state.ResultAccepted || r.WorkflowID != scope.Workflow || r.NodeID != scope.Node ||
			r.Iteration != scope.Iteration || r.AttemptState != state.AttemptSucceeded || !resultEqual(r.Payload, result) {
			return out, promotionWorkerFailure(op, "result", status, body, "MALFORMED_SUCCESS", nil)
		}
		if r.AttemptNumber != claim.Ref.Attempt {
			return out, promotionWorkerFailure(op, "result", status, body, "WRONG_ATTEMPT", nil)
		}
		err = op.outcome(restoreledger.Outcome{Disposition: restoreledger.Acknowledged, HTTPStatus: status, DurableID: scope.Workflow}, body)
	}
	if err != nil {
		return out, err
	}
	out.After, err = p.ObservePromotion(ctx, scope, db)
	return out, err
}

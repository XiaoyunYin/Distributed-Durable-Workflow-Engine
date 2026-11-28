package j7fences

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"durable-agent-execution-engine/internal/restoreledger"
	"durable-agent-execution-engine/internal/state"
)

type PromotionClaim struct {
	Ref   restoreledger.ClaimRef
	Token string `json:"-"`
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
	if err != nil || token == "" || strings.ContainsAny(token, " \t\r\n") {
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
	var r claimReply
	if err != nil || status != http.StatusOK || json.Unmarshal(body, &r) != nil || r.ClaimToken == "" || r.AttemptNumber != attempt ||
		r.EffectClass != state.EffectPure || r.Deadline.IsZero() {
		return out, errors.Join(errors.New("promotion probe did not obtain its pure claim"), err, recordHTTPFailure(op, status, body))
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
	code := apiErrorCode(body)
	var r state.ResultReceipt
	switch {
	case err == nil && status == http.StatusConflict && (code == "STALE_CLAIM" || code == "STALE_ATTEMPT" || code == "RESULT_CONFLICT"):
		err = op.outcome(restoreledger.Outcome{Disposition: restoreledger.Rejected, HTTPStatus: status, Code: code}, body)
	case err == nil && status == http.StatusOK && json.Unmarshal(body, &r) == nil && r.Disposition == state.ResultAccepted &&
		r.WorkflowID == scope.Workflow && r.NodeID == scope.Node && r.Iteration == scope.Iteration && r.AttemptNumber == claim.Ref.Attempt &&
		r.AttemptState == state.AttemptSucceeded && resultEqual(r.Payload, result):
		err = op.outcome(restoreledger.Outcome{Disposition: restoreledger.Acknowledged, HTTPStatus: status, DurableID: scope.Workflow}, body)
	default:
		err = errors.Join(errors.New("promotion result did not yield a typed response"), err, recordHTTPFailure(op, status, body))
	}
	if err != nil {
		return out, err
	}
	out.After, err = p.ObservePromotion(ctx, scope, db)
	return out, err
}

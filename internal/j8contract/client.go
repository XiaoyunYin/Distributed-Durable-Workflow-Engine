// Package j8contract is the frozen HTTP-only J8 client. Fixture creation lives
// outside this package, so it can be run against the J13 server unchanged.
package j8contract

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"
)

const Definition = "j8-contract"

type Fixture struct {
	Public, Operator, Worker, Demand                       string
	Requester, Approver, Foreign                           string
	Expired, BadSignature, WrongAudience, MissingNamespace string
	Namespace, Prefix                                      string
	OwnIntent, ForeignIntent, LegacyIntent, ProposalHash   string
}

type Observation struct {
	Case   string `json:"case"`
	Status int    `json:"status"`
	Code   string `json:"code,omitempty"`
}

type Response struct {
	Status int
	Header http.Header
	Body   []byte
	JSON   map[string]any
}

func Call(ctx context.Context, base, bearer, method, path string, body any) (Response, error) {
	var result Response
	var payload []byte
	if body != nil {
		var err error
		payload, err = json.Marshal(body)
		if err != nil {
			return result, err
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(base, "/")+path, bytes.NewReader(payload))
	if err != nil {
		return result, err
	}
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	client := http.Client{Timeout: 8 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	res, err := client.Do(req)
	if err != nil {
		return result, err
	}
	defer res.Body.Close()
	result.Status, result.Header = res.StatusCode, res.Header
	result.Body, err = io.ReadAll(io.LimitReader(res.Body, (2<<20)+1))
	if err != nil || len(result.Body) > 2<<20 {
		return result, errors.New("could not read bounded HTTP response")
	}
	if method == "HEAD" {
		if len(result.Body) != 0 {
			return result, errors.New("HEAD returned a body")
		}
	} else if err := json.Unmarshal(result.Body, &result.JSON); err != nil || result.JSON == nil {
		return result, errors.New("HTTP response is not a JSON object")
	}
	return result, nil
}

func Submit(id, namespace, definition, node string, input any) map[string]any {
	return map[string]any{"workflow_id": id, "namespace": namespace, "submission_key": id,
		"definition_id": definition, "definition_version": 1, "initial_node_id": node, "initial_input": input,
		"actor_id": "forged-body-actor", "payload": map[string]any{}}
}

type CaseFailure struct{ Case, Reason string }

func (e CaseFailure) Error() string { return e.Case + ": " + e.Reason }

type client struct {
	observed []Observation
	err      error
	specs    *Specs
}

func (c *client) check(name string, ok bool, reason string) {
	if !ok && c.err == nil {
		c.err = CaseFailure{name, reason}
	}
}

func (c *client) probe(ctx context.Context, name, listener, base, token, method, path, pattern string, body any, status int, code string) Response {
	if c.err != nil {
		return Response{}
	}
	r, err := Call(ctx, base, token, method, path, body)
	if err != nil {
		c.err = fmt.Errorf("HTTP transport or decoding in %s: %w", name, err)
		return r
	}
	got, _ := object(r.JSON, "error")["code"].(string)
	c.observed = append(c.observed, Observation{name, r.Status, got})
	c.check(name, r.Status == status, fmt.Sprintf("status %d, expected %d", r.Status, status))
	c.check(name, method == "HEAD" || code == "" || got == code, "unexpected JSON error code")
	if c.err == nil && c.specs != nil && pattern != "" {
		err := c.specs.Validate(listener, method, pattern, r)
		if err != nil {
			c.err = CaseFailure{name, err.Error()}
		}
	}
	return r
}

func object(m map[string]any, key string) map[string]any {
	result, _ := m[key].(map[string]any)
	return result
}

func Run(ctx context.Context, f Fixture, specs *Specs) ([]Observation, error) {
	if f.Public == "" || f.Requester == "" || f.Approver == "" || f.Foreign == "" ||
		f.Namespace == "" || f.Prefix == "" || f.OwnIntent == "" || f.ForeignIntent == "" || f.LegacyIntent == "" ||
		f.ProposalHash == "" || f.Expired == "" || f.BadSignature == "" || f.WrongAudience == "" || f.MissingNamespace == "" ||
		f.Operator == "" || f.Worker == "" || f.Demand == "" {
		return nil, errors.New("incomplete HTTP contract fixture")
	}
	c := client{specs: specs}
	root, statusPattern, historyPattern := "/v1/workflows", "/v1/workflows/{workflowID}", "/v1/workflows/{workflowID}/history"
	id := f.Prefix + "-submitted"
	target := root + "/" + id
	submit := Submit(id, f.Namespace, Definition, "root", map[string]int{"a": 1, "b": 2})
	tenant := func(caseID, token, method, path, pattern string, body any, status int, code string) Response {
		return c.probe(ctx, caseID, "api", f.Public, token, method, path, pattern, body, status, code)
	}
	first := tenant("submit-status", f.Requester, "POST", root, root, submit, 201, "")
	c.check("submit-identity", first.JSON["created"] == true && object(first.JSON, "workflow")["workflow_id"] == id, "invalid new workflow")
	submit["initial_input"] = json.RawMessage("{\"b\": 2, \"a\": 1}")
	replay := tenant("canonical-replay", f.Requester, "POST", root, root, submit, 200, "")
	c.check("canonical-replay", replay.JSON["created"] == false && object(replay.JSON, "workflow")["workflow_id"] == id, "did not return original workflow")
	tenant("requester-replay", f.Approver, "POST", root, root, submit, 409, "PAYLOAD_CONFLICT")
	submit["initial_input"] = map[string]int{"b": 3}
	tenant("changed-input", f.Requester, "POST", root, root, submit, 409, "PAYLOAD_CONFLICT")
	submit["namespace"] = "other"
	tenant("wrong-body-namespace", f.Requester, "POST", root, root, submit, 403, "NAMESPACE_FORBIDDEN")
	status := tenant("status-revision", f.Requester, "GET", target, statusPattern, nil, 200, "")
	wf := object(status.JSON, "workflow")
	rev, revisionOK := wf["revision"].(float64)
	c.check("status-revision", revisionOK && rev > 0 && rev == float64(int64(rev)), "missing or invalid workflow.revision")
	c.check("status-identity", wf["workflow_id"] == id && wf["namespace"] == f.Namespace, "incorrect workflow identity")
	tenant("status-head", f.Requester, "HEAD", target, statusPattern, nil, 200, "")
	tenant("status-stale", f.Requester, "GET", target+"?expected_revision=0", statusPattern, nil, 409, "STALE_REVISION")
	tenant("history-stale", f.Requester, "GET", target+"/history?after_revision=999999", historyPattern, nil, 409, "STALE_REVISION")
	history := tenant("history", f.Requester, "GET", target+"/history?after_revision=0&limit=1", historyPattern, nil, 200, "")
	rows, _ := history.JSON["entries"].([]any)
	c.check("history", history.JSON["workflow_id"] == id && len(rows) == 1, "wrong workflow or page size")
	tenant("history-head", f.Requester, "HEAD", target+"/history", historyPattern, nil, 200, "")
	absent := tenant("missing-workflow", f.Requester, "GET", root+"/"+f.Prefix+"-missing", statusPattern, nil, 404, "NOT_FOUND")
	foreign := tenant("foreign-workflow", f.Foreign, "GET", target, statusPattern, nil, 404, "NOT_FOUND")
	c.check("foreign-workflow", bytes.Equal(absent.Body, foreign.Body), "foreign and missing IDs differ")
	tenant("foreign-history", f.Foreign, "GET", target+"/history", historyPattern, nil, 404, "NOT_FOUND")
	for _, auth := range []struct{ name, value string }{
		{"absent-credential", ""}, {"expired", f.Expired}, {"bad-signature", f.BadSignature}, {"wrong-audience", f.WrongAudience}, {"missing-namespace", f.MissingNamespace},
	} {
		tenant(auth.name, auth.value, "GET", target, statusPattern, nil, 401, "UNAUTHENTICATED")
	}

	cancelPattern := statusPattern + "/cancel-request"
	cancelBody := map[string]any{"client_key": "request", "observed_revision": rev}
	cancel := tenant("cancel", f.Requester, "POST", target+"/cancel-request", cancelPattern, cancelBody, 202, "")
	cancelReplay := tenant("cancel-replay", f.Requester, "POST", target+"/cancel-request", cancelPattern, cancelBody, 202, "")
	reqID, _ := cancel.JSON["RequestID"].(string)
	c.check("cancel-replay", reqID != "" && reqID == cancelReplay.JSON["RequestID"] && cancel.JSON["WorkflowID"] == id, "cancellation identity changed")
	tenant("foreign-cancel", f.Foreign, "POST", target+"/cancel-request", cancelPattern, cancelBody, 404, "NOT_FOUND")
	cancelBody["workflow_id"] = "forged"
	tenant("forged-cancel", f.Requester, "POST", target+"/cancel-request", cancelPattern, cancelBody, 400, "INVALID_REQUEST")

	decision := func(name, token, intent string, status int, code string) Response {
		return tenant(name, token, "POST", "/v1/approvals/"+intent+"/decision", "/v1/approvals/{intentID}/decision",
			map[string]string{"proposal_hash": f.ProposalHash, "decision": "APPROVED", "approver_id": "forged"}, status, code)
	}
	decision("self-approval", f.Requester, f.OwnIntent, 403, "APPROVAL_UNAUTHORIZED")
	decision("legacy-approval", f.Approver, f.LegacyIntent, 403, "APPROVAL_UNAUTHORIZED")
	decision("foreign-intent", f.Approver, f.ForeignIntent, 404, "APPROVAL_NOT_FOUND")
	for _, name := range []string{"distinct-approval", "approval-replay"} {
		r := decision(name, f.Approver, f.OwnIntent, 200, "")
		c.check(name, r.JSON["IntentID"] == f.OwnIntent && r.JSON["ApproverID"] == "approver" && r.JSON["Decision"] == "APPROVED", "decision identity changed")
		for _, key := range []string{"GrantToken", "GrantScopeHash", "GrantExpiresAt"} {
			c.check(name, slices.Contains([]any{nil, ""}, r.JSON[key]), "grant was disclosed")
		}
	}

	for _, target := range privateInventory(id, f.OwnIntent) {
		tenant("public-"+target.method+target.path, f.Requester, target.method, target.path, "", nil, 404, "NOT_FOUND")
		c.probe(ctx, "private-"+target.method+target.path, target.role, map[string]string{
			"operator": f.Operator, "worker-control": f.Worker, "demand": f.Demand,
		}[target.role], f.Requester, target.method, target.path, target.pattern, nil, 401, "UNAUTHENTICATED")
	}
	return c.observed, c.err
}

type route struct{ role, method, path, pattern string }

func privateInventory(id, intent string) []route {
	node := "/v1/workflows/" + id + "/nodes/root/iterations/0/"
	const pattern = "/v1/workflows/{workflowID}/nodes/{nodeID}/iterations/{iteration}/"
	return []route{
		{"operator", "POST", node + "approval", pattern + "approval"},
		{"operator", "POST", "/v1/approvals/" + intent + "/apply", "/v1/approvals/{intentID}/apply"},
		{"operator", "POST", "/v1/cancellations/" + intent + "/apply", "/v1/cancellations/{requestID}/apply"},
		{"worker-control", "POST", "/v1/worker-deliveries", "/v1/worker-deliveries"},
		{"worker-control", "POST", node + "claim", pattern + "claim"},
		{"worker-control", "POST", node + "heartbeat", pattern + "heartbeat"},
		{"worker-control", "POST", node + "result", pattern + "result"},
		{"demand", "GET", "/v1/demand", "/v1/demand"},
		{"demand", "HEAD", "/v1/demand", "/v1/demand"},
	}
}

// Admission checks the shipped limits in separate, empty namespaces whose
// scheduler and relay remain stopped. It also covers the ordinary disabled case.
func Admission(ctx context.Context, base, token, namespace string, status int, code string, specs *Specs) ([]Observation, error) {
	c := client{specs: specs}
	const root = "/v1/workflows"
	first := Submit("j8-admission-first", namespace, Definition, "root", nil)
	c.probe(ctx, "admission-first", "api", base, token, "POST", root, root, first, 201, "")
	r := c.probe(ctx, "admission-new", "api", base, token, "POST", root, root, Submit("j8-admission-second", namespace, Definition, "root", nil), status, code)
	if status == 429 || status == 503 {
		c.check("admission-new", r.Header.Get("Retry-After") == "1", "missing Retry-After: 1")
	}
	c.probe(ctx, "admission-replay", "api", base, token, "POST", root, root, first, 200, "")
	return c.observed, c.err
}

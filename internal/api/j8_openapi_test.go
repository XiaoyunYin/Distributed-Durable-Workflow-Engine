package api

import (
	"net/http"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"durable-agent-execution-engine/internal/j8contract"
)

type recordedRoutes []string

func (r *recordedRoutes) HandleFunc(pattern string, _ func(http.ResponseWriter, *http.Request)) {
	*r = append(*r, pattern)
}

func TestJ8OpenAPIMatchesShippedListeners(t *testing.T) {
	spec, err := j8contract.Load(filepath.Join("..", "..", "api"))
	if err != nil {
		t.Fatal(err)
	}
	expected := map[j8contract.Operation]bool{}
	for _, role := range []struct {
		listener, credential string
		routes               RouteSet
	}{
		{"api", "TenantJWT", RoutesPublic}, {"operator", "OperatorTokenReview", RoutesOperator},
		{"worker-control", "WorkerTokenReview", RoutesWorkerControl}, {"demand", "DemandBearer", RoutesDemand},
		{"", "", RoutesNone},
	} {
		var registered recordedRoutes
		NewServer(nil).WithRoutes(role.routes).WithPublicAPIAuth(true, nil).registerRoutes(&registered)
		for _, pattern := range registered {
			if pattern == "/v1/" {
				continue
			}
			method, path, valid := strings.Cut(pattern, " ")
			if role.listener == "" || !valid {
				t.Fatalf("uncontractable route %q", pattern)
			}
			key := j8contract.Operation{Listener: role.listener, Method: method, Path: path, Credential: role.credential}
			expected[key] = true
			if method == "GET" {
				key.Method = "HEAD"
				expected[key] = true
			}
		}
	}
	actual := map[j8contract.Operation]bool{}
	for _, op := range spec.Inventory() {
		actual[op] = true
	}
	if !reflect.DeepEqual(expected, actual) {
		for op := range expected {
			if !actual[op] {
				t.Errorf("missing OpenAPI operation %+v", op)
			}
		}
		for op := range actual {
			if !expected[op] {
				t.Errorf("unshipped OpenAPI operation %+v", op)
			}
		}
	}
}

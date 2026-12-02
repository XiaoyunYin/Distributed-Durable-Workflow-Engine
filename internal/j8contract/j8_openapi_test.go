package j8contract_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"durable-agent-execution-engine/internal/api"
	"durable-agent-execution-engine/internal/j8contract"
)

// Read the candidate patterns from the production registrations. Handler probes
// below establish which of those patterns each authenticated listener serves.
// The test lives outside internal/api so J8 adds no files to frozen inventories
// that seal that package; it still parses the shipped server source.
func j8RoutePatterns(t *testing.T) map[string]bool {
	t.Helper()
	source, err := parser.ParseFile(token.NewFileSet(), filepath.Join("..", "api", "server.go"), nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	patterns := map[string]bool{}
	ast.Inspect(source, func(node ast.Node) bool {
		call, ok := node.(*ast.CallExpr)
		if !ok {
			return true
		}
		selector, ok := call.Fun.(*ast.SelectorExpr)
		if !ok || (selector.Sel.Name != "HandleFunc" && selector.Sel.Name != "Handle") {
			return true
		}
		literal, ok := call.Args[0].(*ast.BasicLit)
		if !ok {
			t.Fatal("production route registration needs a literal pattern for the OpenAPI inventory")
		}
		pattern, err := strconv.Unquote(literal.Value)
		if err != nil {
			t.Fatal(err)
		}
		if pattern != "/v1/" {
			patterns[pattern] = true
		}
		return true
	})
	return patterns
}

func TestJ8OpenAPIMatchesShippedListeners(t *testing.T) {
	spec, err := j8contract.Load(filepath.Join("..", "..", "api"))
	if err != nil {
		t.Fatal(err)
	}
	patterns := j8RoutePatterns(t)
	if len(patterns) == 0 {
		t.Fatal("no production route registrations found")
	}
	parameters := regexp.MustCompile(`\{[^{}]+\}`)
	expected := map[j8contract.Operation]bool{}
	for _, role := range []struct {
		listener, credential string
		routes               api.RouteSet
	}{
		{"api", "TenantJWT", api.RoutesPublic}, {"operator", "OperatorTokenReview", api.RoutesOperator},
		{"worker-control", "WorkerTokenReview", api.RoutesWorkerControl}, {"demand", "DemandBearer", api.RoutesDemand},
		{"", "", api.RoutesNone},
	} {
		handler := api.NewServer(nil).WithRoutes(role.routes).WithPublicAPIAuth(true, nil).Handler()
		for pattern := range patterns {
			method, path, valid := strings.Cut(pattern, " ")
			if !valid || !strings.HasPrefix(path, "/v1/") {
				t.Fatalf("uncontractable route %q", pattern)
			}
			methods := []string{method}
			if method == "GET" {
				methods = append(methods, "HEAD")
			}
			for _, method := range methods {
				response := httptest.NewRecorder()
				handler.ServeHTTP(response, httptest.NewRequest(method, parameters.ReplaceAllString(path, "fixture"), nil))
				switch response.Code {
				case http.StatusNotFound:
					continue
				case http.StatusUnauthorized:
					if role.listener == "" {
						t.Errorf("disabled listener serves %s %s", method, path)
					}
					key := j8contract.Operation{Listener: role.listener, Method: method, Path: path, Credential: role.credential}
					expected[key] = true
				default:
					t.Errorf("%s %s on %q returned %d without credentials", method, path, role.listener, response.Code)
				}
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

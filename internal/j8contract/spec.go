package j8contract

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

type schema struct {
	Ref        string             `json:"$ref"`
	Type       string             `json:"type"`
	Required   []string           `json:"required"`
	Properties map[string]*schema `json:"properties"`
	Items      *schema            `json:"items"`
	AnyOf      []*schema          `json:"anyOf"`
	Const      any                `json:"const"`
}

type representation struct {
	Schema *schema `json:"schema"`
}
type responseSpec struct {
	Content map[string]representation `json:"content"`
	Headers map[string]struct {
		Required bool    `json:"required"`
		Schema   *schema `json:"schema"`
	} `json:"headers"`
	ErrorCodes []string `json:"x-error-codes"`
}
type operation struct {
	Listener  string                  `json:"x-listener"`
	Security  []map[string][]string   `json:"security"`
	Responses map[string]responseSpec `json:"responses"`
}
type document struct {
	Version     string                          `json:"openapi"`
	Paths       map[string]map[string]operation `json:"paths"`
	Operational map[string]string               `json:"x-operational-endpoints"`
	Components  struct {
		Schemas  map[string]*schema                       `json:"schemas"`
		Security map[string]struct{ Type, Scheme string } `json:"securitySchemes"`
	} `json:"components"`
}

type Operation struct{ Listener, Method, Path, Credential string }
type specOperation struct {
	operation
	doc *document
}
type Specs struct{ operations map[Operation]specOperation }

func Load(directory string) (*Specs, error) {
	specs := &Specs{operations: map[Operation]specOperation{}}
	for _, file := range []string{"openapi.yaml", "openapi-internal.yaml"} {
		b, err := os.ReadFile(filepath.Join(directory, file))
		if err != nil {
			return nil, err
		}
		doc := new(document)
		if err := json.Unmarshal(b, doc); err != nil {
			return nil, err
		}
		if doc.Version != "3.1.0" || len(doc.Paths) == 0 ||
			doc.Operational["/healthz"] == "" || doc.Operational["/readyz"] == "" || doc.Operational["/metrics"] == "" {
			return nil, fmt.Errorf("invalid OpenAPI document %s", file)
		}
		for path, methods := range doc.Paths {
			for method, op := range methods {
				if len(op.Security) != 1 || len(op.Security[0]) != 1 || len(op.Responses) == 0 ||
					!slices.Contains([]string{"get", "head", "post", "put", "patch", "delete", "options", "trace"}, method) ||
					!strings.HasPrefix(path, "/v1/") || ((file == "openapi.yaml") != (op.Listener == "api")) {
					return nil, fmt.Errorf("invalid protected operation %s %s", method, path)
				}
				for security := range op.Security[0] {
					auth := doc.Components.Security[security]
					key := Operation{op.Listener, strings.ToUpper(method), path, security}
					if auth.Type != "http" || auth.Scheme != "bearer" || specs.operations[key].doc != nil {
						return nil, fmt.Errorf("duplicate or unsupported bearer operation %+v", key)
					}
					specs.operations[key] = specOperation{op, doc}
				}
			}
		}
	}
	return specs, nil
}

func (s *Specs) Inventory() []Operation {
	result := make([]Operation, 0, len(s.operations))
	for op := range s.operations {
		result = append(result, op)
	}
	return result
}

func (s *Specs) Validate(role, method, pattern string, result Response) error {
	var op specOperation
	for key, value := range s.operations {
		if key.Listener == role && key.Method == method && key.Path == pattern {
			if op.doc != nil {
				return errors.New("ambiguous specification operation")
			}
			op = value
		}
	}
	want, ok := op.Responses[strconv.Itoa(result.Status)]
	if !ok {
		return fmt.Errorf("undocumented response %d for %s %s", result.Status, method, pattern)
	}
	for name, header := range want.Headers {
		value := result.Header.Get(name)
		if header.Required && value == "" {
			return fmt.Errorf("missing header %s", name)
		}
		if err := op.doc.validate(header.Schema, value, name, 0); err != nil {
			return err
		}
	}
	if method == "HEAD" {
		if len(want.Content) != 0 || len(result.Body) != 0 {
			return errors.New("HEAD content is forbidden")
		}
		return nil
	}
	body := want.Content["application/json"].Schema
	if body == nil || !strings.HasPrefix(result.Header.Get("Content-Type"), "application/json") {
		return errors.New("expected a documented JSON response")
	}
	if err := op.doc.validate(body, result.JSON, "", 0); err != nil {
		return err
	}
	if len(want.ErrorCodes) > 0 {
		got, _ := object(result.JSON, "error")["code"].(string)
		if !slices.Contains(want.ErrorCodes, got) {
			return fmt.Errorf("undocumented error code %q", got)
		}
	}
	return nil
}

func (d *document) validate(s *schema, value any, path string, depth int) error {
	if s == nil || depth > 32 {
		return fmt.Errorf("unresolved schema for %s", path)
	}
	if s.Ref != "" {
		name, ok := strings.CutPrefix(s.Ref, "#/components/schemas/")
		if !ok {
			return fmt.Errorf("unsupported schema reference %s", s.Ref)
		}
		return d.validate(d.Components.Schemas[name], value, path, depth+1)
	}
	mismatch := fmt.Errorf("missing or invalid %s", path)
	if len(s.AnyOf) != 0 {
		for _, candidate := range s.AnyOf {
			if d.validate(candidate, value, path, depth+1) == nil {
				return nil
			}
		}
		return mismatch
	}
	switch s.Type {
	case "object":
		fields, ok := value.(map[string]any)
		if !ok || fields == nil {
			return mismatch
		}
		for _, k := range s.Required {
			if _, found := fields[k]; !found {
				return fmt.Errorf("missing or invalid %s", strings.TrimPrefix(path+"."+k, "."))
			}
		}
		for k, v := range fields {
			if member := s.Properties[k]; member != nil {
				if err := d.validate(member, v, strings.TrimPrefix(path+"."+k, "."), depth+1); err != nil {
					return err
				}
			}
		}
	case "array":
		rows, ok := value.([]any)
		if !ok {
			return mismatch
		}
		for _, row := range rows {
			if err := d.validate(s.Items, row, path+"[]", depth+1); err != nil {
				return err
			}
		}
	case "string":
		str, ok := value.(string)
		if !ok || (s.Const != nil && str != s.Const) {
			return mismatch
		}
	case "boolean":
		if _, ok := value.(bool); !ok {
			return mismatch
		}
	case "integer":
		num, ok := value.(float64)
		if !ok || num != float64(int64(num)) {
			return mismatch
		}
	case "number":
		if _, ok := value.(float64); !ok {
			return mismatch
		}
	case "null":
		if value != nil {
			return mismatch
		}
	case "":
		// An empty JSON Schema accepts every value.
	default:
		return fmt.Errorf("unsupported schema type %q", s.Type)
	}
	return nil
}

package j10promotion

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"

	"durable-agent-execution-engine/internal/invariants"
	"durable-agent-execution-engine/internal/restoreledger"
)

const tokenPrefix = "j7sha256:"

func publicToken(s string) bool {
	digest, ok := strings.CutPrefix(s, tokenPrefix)
	return s == "" || (ok && restoreledger.IsSHA256(digest))
}

func projectToken(s string) string {
	if publicToken(s) {
		return s
	}
	return tokenPrefix + restoreledger.SHA256([]byte(s))
}

// PublishTrace makes a detached, credential-fingerprinted copy of the J7
// checker export. Preserve the same fingerprints in projections and raw rows.
func PublishTrace(trace invariants.Trace) (invariants.Trace, error) {
	var t invariants.Trace
	if err := invariants.SnapshotIntegrity(trace); err != nil {
		return t, err
	}
	raw, err := json.Marshal(trace)
	if err != nil {
		return t, err
	}
	if err = json.Unmarshal(raw, &t); err != nil {
		return t, err
	}
	for i := range t.Attempts {
		t.Attempts[i].ClaimToken = projectToken(t.Attempts[i].ClaimToken)
	}
	for i := range t.Approvals {
		t.Approvals[i].GrantToken = projectToken(t.Approvals[i].GrantToken)
	}
	for name, table := range t.Snapshot {
		for i, row := range table.Rows {
			value, err := decodeValue(row)
			if err != nil {
				return t, err
			}
			if !inspectValue(value, true) {
				return t, errors.New("unpublishable credential material in raw checker table")
			}
			table.Rows[i], err = json.Marshal(value)
			if err != nil {
				return t, err
			}
		}
		encoded, err := json.Marshal(table.Rows)
		if err != nil {
			return t, err
		}
		table.SHA256 = restoreledger.SHA256(encoded)
		t.Snapshot[name] = table
	}
	return t, invariants.SnapshotIntegrity(t)
}
func decodeValue(raw []byte) (any, error) {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	var value any
	err := d.Decode(&value)
	return value, err
}

func inspectValue(v any, project bool) bool {
	switch value := v.(type) {
	case map[string]any:
		for key, item := range value {
			field := strings.ToLower(strings.ReplaceAll(key, "_", ""))
			switch field {
			case "authorization", "password", "privatekey", "dsn", "secret":
				if item != nil && item != "" {
					return false
				}
			}
			if strings.HasSuffix(field, "token") && item != nil {
				s, ok := item.(string)
				if !ok {
					return false
				}
				if project {
					value[key] = projectToken(s)
				} else if !publicToken(s) {
					return false
				}
			} else if !inspectValue(item, project) {
				return false
			}
		}
	case []any:
		for _, item := range value {
			if !inspectValue(item, project) {
				return false
			}
		}
	case string:
		if strings.Contains(value, "PRIVATE KEY-----") || strings.Contains(value, "password=") || strings.Contains(value, "Bearer ") ||
			((strings.HasPrefix(value, "postgres://") || strings.HasPrefix(value, "postgresql://")) && strings.Contains(value, "@")) {
			return false
		}
	}
	return true
}

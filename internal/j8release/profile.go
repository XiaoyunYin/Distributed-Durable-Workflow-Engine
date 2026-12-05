// Package j8release contains the offline validators for the J8 release.
package j8release

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
)

const Relay = "RUNTIME_RELAY_FULL_BATCH_LOOP"
const requester = "migrations/j12/000026_j12_workflow_requesters.up.sql"
const contiguousBaseMigrations = 23

type switchRow struct {
	Task       string
	Default    string `json:"unset_default"`
	Values     map[string]string
	Profiles   []string `json:"permitted_enabled_profiles"`
	Unset      []string `json:"required_unset_profiles"`
	Migrations []string `json:"migrations_added"`
}

type migrationSet struct {
	Base, Source, Versions string
	Additional             []string
}

type registry struct {
	Version     int `json:"schema_version"`
	Switches    map[string]switchRow
	Inventories map[string]json.RawMessage `json:"migration_inventories"`
}

func Profile(root string, requireRelay bool) ([]string, error) {
	r, err := ReadJSON[registry](filepath.Join(root, "deploy", "runtime-switches.json"))
	if err != nil {
		return nil, err
	}
	registered := func(name, task, profile string) bool {
		row := r.Switches[name]
		return row.Task == task && row.Default == "0" && row.Values["1"] != "" &&
			slices.Contains(row.Profiles, profile) && !slices.Contains(row.Unset, profile)
	}
	if r.Version != 1 || !registered("RUNTIME_PUBLIC_API_AUTH", "J12", "J12") ||
		slices.Contains(r.Switches["RUNTIME_PUBLIC_API_AUTH"].Unset, "J8") ||
		!registered("RUNTIME_TIMEOUT_RETRY_POLICY", "J19", "J8") {
		return nil, errors.New("J8 auth or timeout policy registry mismatch")
	}
	if requireRelay {
		if !registered(Relay, "J9a", "J8") {
			return nil, errors.New("J9A_ADMISSION: repaired relay registry row is absent or denies J8")
		}
		count := 0
		for _, row := range r.Switches {
			if row.Task == "J9a" {
				count++
			}
		}
		source, err := os.ReadFile(filepath.Join(root, "cmd", "runtime", "relay_mode.go"))
		hook, hookErr := os.ReadFile(filepath.Join(root, "cmd", "runtime", "lifecycle.go"))
		if count != 1 || err != nil || hookErr != nil ||
			!bytes.Contains(source, []byte(`"`+Relay+`"`)) ||
			!bytes.Contains(source, []byte("os.LookupEnv(relayFullBatchLoopEnv)")) ||
			!bytes.Contains(hook, []byte("runtimeRelayConfigFromEnvironment()")) {
			return nil, errors.New("J9A_ADMISSION: repaired relay runtime reader is absent or ambiguous")
		}
	}
	var j12, base migrationSet
	if json.Unmarshal(r.Inventories["J12"], &j12) != nil ||
		json.Unmarshal(r.Inventories["runtime_base"], &base) != nil ||
		j12.Base != "runtime_base" ||
		!slices.Equal(j12.Additional, []string{requester}) ||
		!slices.Equal(r.Switches["RUNTIME_PUBLIC_API_AUTH"].Migrations, j12.Additional) ||
		base.Source != "migrations/*.up.sql" || base.Versions != "000001-000023 and 000027" {
		return nil, errors.New("J8 migration inventory mismatch")
	}
	for name, raw := range r.Inventories {
		var other struct{ Additional []string }
		if err := json.Unmarshal(raw, &other); err != nil {
			return nil, err
		}
		if name != "J12" && slices.Contains(other.Additional, requester) {
			return nil, errors.New("J12 migration escaped its profile")
		}
	}
	paths, err := filepath.Glob(filepath.Join(root, filepath.FromSlash(base.Source)))
	if err != nil {
		return nil, err
	}
	// Pin the reviewed base so a registry or filesystem addition requires a J8 update.
	baseVersions := []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 27}
	if len(paths) > len(baseVersions) {
		return nil, errors.New("J8 has unregistered base migrations")
	}
	for i, version := range baseVersions {
		if i >= len(paths) || !strings.HasPrefix(filepath.Base(paths[i]), fmt.Sprintf("%06d_", version)) {
			return nil, errors.New("base migration sequence mismatch")
		}
	}
	path := filepath.Join(root, filepath.FromSlash(requester))
	if _, err := os.Stat(path); err != nil {
		return nil, err
	}
	// J12's 26 and the lease-nonce migration 27 are independent. Use ascending
	// order so each committed migration extends the sorted ledger prefix.
	return slices.Insert(paths, contiguousBaseMigrations, path), nil
}

func Migrate(ctx context.Context, connect, root string) ([]int32, error) {
	paths, err := Profile(root, false)
	if err != nil {
		return nil, err
	}
	expected := make([]int32, 0, len(paths))
	for _, path := range paths {
		name := filepath.Base(path)
		prefix, _, _ := strings.Cut(name, "_")
		version, err := strconv.ParseInt(prefix, 10, 32)
		if err != nil {
			return nil, fmt.Errorf("migration %s has an invalid version: %w", name, err)
		}
		expected = append(expected, int32(version))
	}
	db, err := pgx.Connect(ctx, connect)
	if err != nil {
		return nil, errors.New("connect migration database")
	}
	defer db.Close(ctx)
	if _, err := db.Exec(ctx, "SELECT pg_advisory_lock(812026)"); err != nil {
		return nil, err
	}
	var ledger []int32
	var present bool
	if err := db.QueryRow(ctx, "SELECT to_regclass('engine.schema_migrations') IS NOT NULL").Scan(&present); err != nil {
		return nil, err
	}
	if present {
		ledger, err = Ledger(ctx, db)
		if err != nil {
			return nil, err
		}
	}
	if len(ledger) > len(expected) || !slices.Equal(ledger, expected[:len(ledger)]) {
		return nil, fmt.Errorf("unexpected engine migration ledger %v", ledger)
	}
	start := len(ledger)
	for i, path := range paths[start:] {
		content, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		if _, err = db.PgConn().Exec(ctx, string(content)).ReadAll(); err != nil {
			return nil, fmt.Errorf("migration %s: %w", filepath.Base(path), err)
		}
		ledger, err = Ledger(ctx, db)
		if err != nil || !slices.Equal(ledger, expected[:start+i+1]) {
			return nil, fmt.Errorf("migration %s ledger mismatch", filepath.Base(path))
		}
	}
	if !slices.Equal(ledger, expected) {
		return nil, errors.New("incomplete J8 migration ledger")
	}
	return ledger, nil
}

func Ledger(ctx context.Context, db *pgx.Conn) ([]int32, error) {
	var ledger []int32
	err := db.QueryRow(ctx, "SELECT array_agg(version::integer ORDER BY version) FROM engine.schema_migrations").Scan(&ledger)
	return ledger, err
}

func ReadJSON[T any](path string) (T, error) {
	var out T
	data, err := os.ReadFile(path)
	if err != nil {
		return out, err
	}
	err = json.Unmarshal(data, &out)
	if err != nil {
		return out, fmt.Errorf("%s: %w", filepath.Base(path), err)
	}
	return out, nil
}

// Package j10promotion implements J10's offline protocol and observation tools.
package j10promotion

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"durable-agent-execution-engine/internal/restoreledger"
)

type Arm string
type Cut string

const (
	Sync          Arm = "sync"
	Async         Arm = "async"
	Plain         Cut = "plain"
	Stall         Cut = "stall"
	LostDifferent Cut = "lost-different"
	LostSame      Cut = "lost-same"
	StandbyName       = "j10_standby"
	Slot              = "j10_slot"
	RelaySwitch       = "RUNTIME_RELAY_FULL_BATCH_LOOP"
	JobCapMinutes     = 350
)

const (
	ModeQualification = "qualification"
	ModeMeasurement   = "measurement"
	ModeLostTakeover  = "lost-takeover"
)

type Cell struct {
	ID  string `json:"id"`
	Arm Arm    `json:"arm"`
	Cut Cut    `json:"cut"`
}

func Cells(qualification bool) []Cell {
	if qualification {
		return CampaignCells(ModeQualification)
	}
	return CampaignCells(ModeMeasurement)
}

func CampaignCells(mode string) []Cell {
	lost := []Cell{{"lost-different", Async, LostDifferent}, {"lost-same", Async, LostSame}}
	switch mode {
	case ModeQualification:
		return []Cell{{"q-sync", Sync, Plain}, {"q-async", Async, Stall}}
	case ModeMeasurement:
		return append([]Cell{{"s1", Sync, Plain}, {"a1", Async, Plain}, {"s2", Sync, Plain}, {"a2", Async, Plain}, {"s3", Sync, Plain}, {"a3", Async, Plain},
			{"stall-s", Sync, Stall}, {"stall-a", Async, Stall}}, lost...)
	case ModeLostTakeover:
		return lost
	default:
		return nil
	}
}

func (c Cell) Valid() bool {
	return slices.Contains(Cells(false), c) || slices.Contains(Cells(true), c)
}
func (c Cell) lost() bool    { return c.Cut == LostDifferent || c.Cut == LostSame }
func (c Cell) stalled() bool { return c.Cut != Plain }

type CommitPolicy struct {
	StandbyNames string `json:"synchronous_standby_names"`
	Commit       string `json:"synchronous_commit"`
}

func (c Cell) PrimaryPolicy() CommitPolicy {
	if c.Arm == Sync {
		return CommitPolicy{"FIRST 1 (" + StandbyName + ")", "on"}
	}
	return PromotedPolicy()
}
func PromotedPolicy() CommitPolicy { return CommitPolicy{"", "on"} }

type Policy struct {
	Schema   string       `json:"schema"`
	Cell     Cell         `json:"cell"`
	Primary  CommitPolicy `json:"primary"`
	Promoted CommitPolicy `json:"promoted"`
	Relay    string       `json:"repaired_relay"`
}

func CellPolicy(c Cell) Policy {
	return Policy{"j10.policy.v1", c, c.PrimaryPolicy(), PromotedPolicy(), "1"}
}

type Minutes struct {
	Bootstrap int `json:"bootstrap"`
	Cell      int `json:"cell"`
	Between   int `json:"between"`
	Final     int `json:"final"`
}

func Forecast(cells []Cell, bootstrapped bool, elapsed, completed int, observed Minutes) (int, error) {
	total := len(cells)
	if total == 0 || min(observed.Bootstrap, observed.Cell, observed.Between, observed.Final, elapsed, completed) < 0 ||
		max(observed.Bootstrap, observed.Cell, observed.Between, observed.Final, elapsed) > JobCapMinutes ||
		completed > total || (!bootstrapped && completed != 0) {
		return 0, errors.New("invalid J10 forecast input")
	}
	left := total - completed
	n := left*max(20, observed.Cell) + max(0, left-1)*max(5, observed.Between) + max(35, observed.Final)
	if !bootstrapped {
		n += max(35, observed.Bootstrap)
	}
	if elapsed+n > JobCapMinutes {
		return n, errors.New("J10_FORECAST: remaining cells and cleanup exceed the 350-minute cap")
	}
	return n, nil
}

func CheckAdmission(root string) error {
	registry, err := os.ReadFile(filepath.Join(root, "deploy", "runtime-switches.json"))
	fail := func(reason string) error { return fmt.Errorf("J9A_ADMISSION: %s", reason) }
	if err != nil {
		return fail("registry unavailable")
	}
	var r struct {
		Schema   int `json:"schema_version"`
		Switches map[string]struct {
			Task     string            `json:"task"`
			Default  string            `json:"unset_default"`
			Values   map[string]string `json:"values"`
			Profiles []string          `json:"permitted_enabled_profiles"`
			Unset    []string          `json:"required_unset_profiles"`
		} `json:"switches"`
	}
	if json.Unmarshal(registry, &r) != nil || r.Schema != 1 {
		return fail("invalid runtime registry")
	}
	sw := r.Switches[RelaySwitch]
	if sw.Task != "J9a" || sw.Default != "0" || sw.Values["1"] == "" || !slices.Contains(sw.Profiles, "J10") || slices.Contains(sw.Unset, "J10") {
		return fail("reviewed repaired relay is unregistered for J10")
	}
	reader, err := os.ReadFile(filepath.Join(root, "cmd", "runtime", "relay_mode.go"))
	if err != nil || !strings.Contains(string(reader), RelaySwitch) {
		return fail("reviewed relay reader unavailable")
	}
	return nil
}

const lockedImagePrefix = "postgres:18.6-bookworm@sha256:"

var endpointName = regexp.MustCompile(`^j10-[a-z0-9][a-z0-9-]{0,55}$`)
var safeMount = regexp.MustCompile(`^/[A-Za-z0-9_./-]+$`)
var dockerID = regexp.MustCompile(`^[a-f0-9]{64}$`)

type Node struct {
	Name     string `json:"name"`
	Volume   string `json:"volume"`
	Endpoint string `json:"endpoint"`
	ID       string `json:"container_id"`
}
type Topology struct {
	Schema    string `json:"schema"`
	Image     string `json:"postgres_image"`
	Network   string `json:"network"`
	Primary   Node   `json:"primary"`
	Standby   Node   `json:"standby"`
	KindNodes int    `json:"kind_nodes"`
}

func ReadPostgresImage(root string) (string, error) {
	var lock struct {
		Postgres string `json:"postgres"`
	}
	data, err := os.ReadFile(filepath.Join(root, "deploy", "k8s", "tools.lock.json"))
	if err != nil {
		return "", err
	}
	if json.Unmarshal(data, &lock) != nil || !validImage(lock.Postgres) {
		return "", errors.New("J10 requires the pinned PostgreSQL 18.6 image")
	}
	return lock.Postgres, nil
}
func validImage(image string) bool {
	d, ok := strings.CutPrefix(image, lockedImagePrefix)
	return ok && restoreledger.IsSHA256(d)
}
func (t Topology) Validate() error {
	p, s := t.Primary, t.Standby
	if t.Schema != "j10.topology.v1" || t.KindNodes != 1 || !validImage(t.Image) || (t.Network != "kind" && !endpointName.MatchString(t.Network)) ||
		p.Name == s.Name || p.Volume == s.Volume || p.Endpoint == s.Endpoint || p.ID == s.ID {
		return errors.New("J10 requires one pinned standby and distinct owned primary and standby resources")
	}
	catalog := map[string]bool{t.Network: true}
	for _, n := range []Node{p, s} {
		if !dockerID.MatchString(n.ID) {
			return errors.New("J10 topology requires full docker IDs")
		}
		for _, name := range []string{n.Name, n.Volume, n.Endpoint} {
			if !endpointName.MatchString(name) || catalog[name] {
				return errors.New("J10 topology aliases overlap or are not owned")
			}
			catalog[name] = true
		}
	}
	return nil
}

func (c Cell) NeedsEffect() bool { return c.lost() || c.ID == "q-async" }

package j9aharness

import (
	"errors"
	"fmt"
	"time"
)

const (
	Cutoff       = 600 * time.Second
	Quiet        = 30 * time.Second
	ReleaseBound = 100 * time.Millisecond
	JobBytes     = 500 << 20
	TotalBytes   = 4000 << 20
	FloorGain    = 3
	ABound       = 21002
)

var Orders = [3][2]string{{"off", "on"}, {"on", "off"}, {"off", "on"}}

const ObserverQualification = "observer-qualification"

type Reservation struct {
	Kind    string `json:"kind"`
	Stage   string `json:"stage"`
	Minutes int    `json:"minutes"`
}

var pairArm = []Reservation{
	{"arm", "seeded", 10}, {"arm", "load", 37}, {"arm", "drain", 10},
	{"arm", "checked-export", 5}, {"arm", "reset-and-verification", 13},
}

func Plan(kind string) ([]Reservation, int, error) {
	setup := Reservation{"job", "setup", 30}
	final := Reservation{"job", "closeout", 15}
	switch kind {
	case "qualification":
		return []Reservation{setup, {"job", "episode-controls-and-diagnostics", 80}, final}, 150, nil
	case ObserverQualification:
		arm := []Reservation{{"arm", "load", 37}, {"arm", "drain", 10},
			{"arm", "checked-export", 2}, {"arm", "reset-and-verification", 2}}
		stages := append([]Reservation{{"job", "setup", 8}}, arm...)
		return append(append(stages, arm...), final), 150, nil
	case "pair", "tuning-pair":
		stages := []Reservation{setup}
		stages = append(stages, pairArm...)
		stages = append(stages, pairArm...)
		return append(stages, final), 210, nil
	case "bridge":
		return append(append([]Reservation{setup}, pairArm[1:]...), final), 120, nil
	default:
		return nil, 0, errors.New("unknown J9a job kind")
	}
}

// Forecast charges elapsed whole seconds and replaces each remaining
// reservation with the larger registered or witnessed comparable allowance.
func Forecast(kind string, elapsed, completed int, observed map[string]int) (int, error) {
	plan, capMinutes, err := Plan(kind)
	if err != nil {
		return 0, err
	}
	if elapsed < 0 || completed < 0 || completed > len(plan) {
		return 0, errors.New("invalid J9a forecast position")
	}
	for key, seconds := range observed {
		known := false
		for _, stage := range plan {
			known = known || key == stage.Stage
		}
		if !known || seconds < 0 || seconds > capMinutes*60 {
			return 0, fmt.Errorf("invalid J9a observation for %q", key)
		}
	}
	remaining := 0
	for _, phase := range plan[completed:] {
		remaining += max(phase.Minutes*60, observed[phase.Stage])
	}
	if elapsed+remaining > capMinutes*60 {
		return remaining, fmt.Errorf("%s exceeds its %d-minute cap with %ds elapsed and %ds reserved",
			kind, capMinutes, elapsed, remaining)
	}
	return remaining, nil
}

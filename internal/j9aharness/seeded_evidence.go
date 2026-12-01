package j9aharness

import (
	"errors"
	"fmt"
	"slices"
	"time"
)

type Anchor struct {
	Activation time.Time `json:"activation"`
	Lower      time.Time `json:"release_lower"`
	Upper      time.Time `json:"release_upper"`
	Cut        time.Time `json:"final_snapshot_at"`
}

type Publication struct {
	ID       string     `json:"event_id"`
	State    string     `json:"state"`
	At       *time.Time `json:"published_at"`
	Attempts int        `json:"relay_attempts"`
	Acked    int        `json:"acked_attempts"`
}

type BrokerRecord struct {
	ID         string `json:"event_id"`
	Type       string `json:"event_type"`
	Topic      string `json:"topic"`
	PayloadSHA string `json:"payload_sha256"`
	Partition  int    `json:"partition"`
	Offset     int64  `json:"offset"`
}

type Start struct {
	ID   string `json:"event_id"`
	Pass int    `json:"pass"`
}

type Wakeups struct {
	Startup int `json:"startup"`
	Poll    int `json:"poll"`
	Notify  int `json:"notify"`
}

type Seeded struct {
	Mode    string         `json:"mode"`
	Clock   Anchor         `json:"clock"`
	Initial []ManifestRow  `json:"initial_claimable"`
	Final   []Publication  `json:"final_outbox"`
	Broker  []BrokerRecord `json:"broker"`
	Starts  []Start        `json:"publication_starts"`
	Wakeups Wakeups        `json:"wakeups"`
}

type Rate struct {
	Completed       bool    `json:"completed"`
	Published       int     `json:"distinct_published"`
	Residual        int     `json:"residual"`
	ActiveNS        int64   `json:"active_duration_ns"`
	FirstToLastNS   int64   `json:"first_to_last_ns"`
	FirstToLastRate float64 `json:"rows_per_first_to_last_second,omitempty"`
	RowsPerSecond   float64 `json:"rows_per_active_second"`
	BrokerCopies    int     `json:"broker_copies"`
	DuplicateCopies int     `json:"duplicate_broker_copies"`
}

func ReplaySeeded(registered []ManifestRow, evidence Seeded) (Rate, error) {
	c := evidence.Clock
	if c.Activation.IsZero() || c.Lower.Before(c.Activation) || c.Upper.Before(c.Lower) ||
		c.Upper.Sub(c.Activation) > ReleaseBound || c.Cut.Before(c.Upper) {
		return Rate{}, errors.New("invalid DB-clock activation or release bracket")
	}
	if len(registered) != FixtureRows || !slices.Equal(registered, evidence.Initial) ||
		len(evidence.Final) != FixtureRows {
		return Rate{}, errors.New("seeded manifest or final population differs")
	}
	if (evidence.Mode != "off" && evidence.Mode != "on") ||
		evidence.Wakeups.Startup != 1 || evidence.Wakeups.Notify != 0 || evidence.Wakeups.Poll < 0 {
		return Rate{}, errors.New("invalid relay mode or wakeup evidence")
	}
	if evidence.Mode == "off" && len(evidence.Starts) > 10*(1+evidence.Wakeups.Poll) {
		return Rate{}, errors.New("legacy relay processed multiple batches on a single wakeup")
	}
	byID := make(map[string]ManifestRow, len(registered))
	for i, row := range registered {
		if row.ID == "" || row.Type == "" || row.Topic == "" || row.CreatedAt.IsZero() ||
			len(row.PayloadSHA) != 64 || byID[row.ID].ID != "" ||
			(i > 0 && !ordered(registered[i-1], row)) {
			return Rate{}, errors.New("invalid or unordered sealed manifest")
		}
		byID[row.ID] = row
	}
	brokerSeen, offsets := map[string]int{}, map[string]bool{}
	for _, row := range evidence.Broker {
		known := byID[row.ID]
		identity := fmt.Sprintf("%s/%d/%d", row.Topic, row.Partition, row.Offset)
		if known.ID == "" || row.Type != known.Type || row.Topic != known.Topic ||
			row.PayloadSHA != known.PayloadSHA || row.Partition < 0 || row.Offset < 0 || offsets[identity] {
			return Rate{}, fmt.Errorf("invalid broker witness for %q", row.ID)
		}
		offsets[identity] = true
		brokerSeen[row.ID]++
	}
	seen, started := map[string]bool{}, map[string]bool{}
	previousPass := 0
	for i, start := range evidence.Starts {
		pass := i/10 + 1
		if start.Pass != pass || start.Pass < previousPass || byID[start.ID].ID == "" || started[start.ID] {
			return Rate{}, errors.New("invalid seeded publication start order")
		}
		first, last := (pass-1)*10, min(pass*10, FixtureRows)
		if !slices.ContainsFunc(registered[first:last], func(row ManifestRow) bool { return row.ID == start.ID }) {
			return Rate{}, errors.New("seeded claim membership differs from manifest order")
		}
		started[start.ID], previousPass = true, start.Pass
	}
	cutoff := c.Activation.Add(Cutoff)
	var first, last time.Time
	result := Rate{BrokerCopies: len(evidence.Broker), DuplicateCopies: len(evidence.Broker) - len(brokerSeen)}
	for _, row := range evidence.Final {
		if byID[row.ID].ID == "" || seen[row.ID] || row.Attempts < 0 || row.Acked < 0 ||
			row.Acked > row.Attempts || (brokerSeen[row.ID] > 0 && !started[row.ID]) {
			return Rate{}, fmt.Errorf("invalid durable final row %q", row.ID)
		}
		seen[row.ID] = true
		switch row.State {
		case "PUBLISHED":
			if row.At == nil || row.At.Before(c.Activation) || row.At.After(c.Cut) ||
				row.Acked != 1 || brokerSeen[row.ID] == 0 || !started[row.ID] {
				return Rate{}, fmt.Errorf("publication has no matching committed and broker evidence for %q", row.ID)
			}
			if !row.At.After(cutoff) {
				result.Published++
				if first.IsZero() || row.At.Before(first) {
					first = *row.At
				}
				if row.At.After(last) {
					last = *row.At
				}
			}
		case "PENDING":
			if row.At != nil || row.Acked != 0 {
				return Rate{}, fmt.Errorf("residual row %q has inconsistent publication state", row.ID)
			}
		default:
			return Rate{}, fmt.Errorf("unexpected seeded state %q", row.State)
		}
	}
	result.Residual = FixtureRows - result.Published
	result.Completed = result.Residual == 0
	active := Cutoff
	if result.Completed {
		active = last.Sub(c.Activation)
		if evidence.Mode == "on" && evidence.Wakeups.Poll != 0 {
			return Rate{}, errors.New("repaired complete backlog used a later wakeup")
		}
	} else if c.Cut.Before(cutoff) {
		return Rate{}, errors.New("seeded backlog was cut before the deadline")
	}
	if active <= 0 {
		return Rate{}, errors.New("seeded rate has no positive active drain duration")
	}
	result.ActiveNS = int64(active)
	if !first.IsZero() {
		result.FirstToLastNS = int64(last.Sub(first))
		if result.FirstToLastNS > 0 {
			result.FirstToLastRate = float64(result.Published) / time.Duration(result.FirstToLastNS).Seconds()
		}
	}
	result.RowsPerSecond = float64(result.Published) / active.Seconds()
	return result, nil
}

func ordered(a, b ManifestRow) bool {
	return a.CreatedAt.Before(b.CreatedAt) || (a.CreatedAt.Equal(b.CreatedAt) && a.ID < b.ID)
}

func ReplayPair(job int, registrations []ManifestRow, pair [2]Seeded) ([2]Rate, bool, error) {
	var rates [2]Rate
	if job < 1 || job > len(Orders) || [2]string{pair[0].Mode, pair[1].Mode} != Orders[job-1] {
		return rates, false, errors.New("J9a arm order differs from registration")
	}
	for i, arm := range pair {
		rate, err := ReplaySeeded(registrations, arm)
		if err != nil {
			return rates, false, err
		}
		rates[i] = rate
	}
	common := min(len(pair[0].Starts), len(pair[1].Starts))
	if !slices.Equal(pair[0].Starts[:common], pair[1].Starts[:common]) {
		return rates, false, errors.New("publication-start order differs within the pair")
	}
	off, on := rates[0], rates[1]
	if pair[0].Mode == "on" {
		on, off = rates[0], rates[1]
	}
	// A completed pair publishes the same count. Compare durations exactly
	// so rounding a displayed ratio cannot change the verdict.
	return rates, off.Completed && on.Completed && off.ActiveNS >= FloorGain*on.ActiveNS, nil
}

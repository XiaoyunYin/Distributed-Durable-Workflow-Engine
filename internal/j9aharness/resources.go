package j9aharness

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

type ResourceSample struct {
	DBAt   time.Time       `json:"db_at"`
	ByType json.RawMessage `json:"queue_by_type"`
	Active int             `json:"active_claims"`
	Waits  json.RawMessage `json:"db_waits"`
	IO     json.RawMessage `json:"db_io"`
	CPU    string          `json:"relay_cpu_stat"`
}

func sampleResources(ctx context.Context, db *pgx.Conn) (ResourceSample, error) {
	var record ResourceSample
	cpu, err := os.ReadFile("/sys/fs/cgroup/cpu.stat")
	if err != nil {
		return record, errors.New("missing runtime CPU and throttling counters")
	}
	record.CPU = string(cpu)
	err = db.QueryRow(ctx, `SELECT clock_timestamp(),
		(SELECT COALESCE(jsonb_object_agg(event_type,jsonb_build_object('unpublished',n,'oldest_seconds',age)),'{}')
			FROM (SELECT event_type,count(*) n,
				EXTRACT(EPOCH FROM clock_timestamp()-min(created_at)) age FROM engine.outbox
				WHERE publish_state <> 'PUBLISHED' GROUP BY event_type) queue),
		(SELECT count(*) FROM engine.outbox WHERE publish_state='CLAIMED'),
		(SELECT COALESCE(jsonb_object_agg(wait_event_type,n),'{}') FROM (
			SELECT wait_event_type,count(*) n FROM pg_stat_activity WHERE datname=current_database()
				AND wait_event_type IS NOT NULL GROUP BY wait_event_type) waits),
		(SELECT jsonb_build_object('blocks_read',blks_read,'blocks_hit',blks_hit,
			'read_ms',blk_read_time,'write_ms',blk_write_time,'commits',xact_commit,
			'rollbacks',xact_rollback,'temp_bytes',temp_bytes,'track_io_timing',current_setting('track_io_timing'))
			FROM pg_stat_database WHERE datname=current_database())
		`).Scan(&record.DBAt, &record.ByType, &record.Active, &record.Waits, &record.IO)
	return record, err
}

func verifyResources(samples []ResourceSample, c Anchor, rate Rate) error {
	if len(samples) < 2 {
		return errors.New("seeded resource evidence lacks a bracket")
	}
	prior := c.Activation
	for i, s := range samples {
		if !json.Valid(s.ByType) || !json.Valid(s.Waits) || !json.Valid(s.IO) ||
			s.Active < 0 || !strings.Contains(s.CPU, "usage_usec ") ||
			!strings.Contains(s.CPU, "throttled_usec ") || !strings.Contains(s.CPU, "nr_throttled ") ||
			(i > 0 && (!s.DBAt.After(prior) || s.DBAt.Sub(prior) > 5*time.Second)) {
			return errors.New("seeded resource coverage is invalid")
		}
		if i == 0 && s.DBAt.After(c.Activation) {
			return errors.New("first resource sample did not bracket activation")
		}
		prior = s.DBAt
	}
	if prior.Before(c.Activation.Add(time.Duration(rate.ActiveNS))) || prior.After(c.Cut) {
		return errors.New("resource evidence ends outside the rated window bracket")
	}
	return nil
}

package main

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"
)

const interval = time.Second
const statementTimeout = "2000"

var metrics = [...]string{
	"outstanding", "unpublished", "oldest_claimable_seconds", "admissions", "terminals",
	"db_wait_lock", "db_wait_lwlock", "db_wait_io", "db_wait_ipc", "db_wait_client",
	"db_wait_timeout", "db_wait_other",
}

type sample struct {
	at     time.Time
	values [len(metrics)]float64
}

type sampler struct {
	latest   atomic.Pointer[sample]
	sequence uint64
	attempts *json.Encoder
}

type attempt struct {
	Sequence     uint64     `json:"sequence"`
	StartUnixNS  int64      `json:"start_unix_ns"`
	EndUnixNS    int64      `json:"end_unix_ns"`
	DurationNS   int64      `json:"duration_ns"`
	Outcome      string     `json:"outcome"`
	FailureClass string     `json:"failure_class"`
	SampledAt    *time.Time `json:"sampled_at"`
}

func failureClass(err error, ctx context.Context) string {
	var pg *pgconn.PgError
	if errors.As(err, &pg) && pg.Code == "57014" &&
		strings.Contains(pg.Message, "statement timeout") {
		return "statement_timeout"
	}
	if errors.Is(err, context.DeadlineExceeded) ||
		(errors.Is(ctx.Err(), context.DeadlineExceeded) && pgconn.Timeout(err)) {
		return "context_deadline"
	}
	var network *net.OpError
	var connect *pgconn.ConnectError
	if errors.As(err, &network) || errors.As(err, &connect) || errors.Is(err, driver.ErrBadConn) ||
		errors.Is(err, sql.ErrConnDone) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		(pg != nil && strings.HasPrefix(pg.Code, "08")) {
		return "connection"
	}
	if pg != nil {
		return "other_db"
	}
	if errors.Is(err, sql.ErrNoRows) || strings.HasPrefix(err.Error(), "sql: Scan error on column index ") {
		return "decode"
	}
	return "unknown"
}

func (s *sampler) collect(ctx context.Context, read func(context.Context) (*sample, error)) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	start := time.Now()
	value, err := read(ctx)
	end := time.Now()
	s.sequence++
	row := attempt{
		Sequence: s.sequence, StartUnixNS: start.UnixNano(), EndUnixNS: end.UnixNano(),
		DurationNS: end.Sub(start).Nanoseconds(), Outcome: "success", FailureClass: "none",
	}
	if value != nil && !value.at.IsZero() {
		stamp := value.at.UTC()
		row.SampledAt = &stamp
	} else if err == nil {
		err = sql.ErrNoRows
	}
	if err != nil {
		s.latest.Store(nil)
		row.Outcome, row.FailureClass = "failure", failureClass(err, ctx)
	} else {
		s.latest.Store(value)
	}
	if err := s.attempts.Encode(row); err != nil {
		log.Fatal("cannot retain exporter attempt")
	}
}

func (s *sampler) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	value := s.latest.Load()
	if value == nil || time.Since(value.at) > 5*interval {
		fmt.Fprintln(w, "j2_query_ok 0")
		return
	}
	fmt.Fprintln(w, "j2_query_ok 1")
	fmt.Fprintf(w, "j2_sample_timestamp_seconds %.6f\n", float64(value.at.UnixMicro())/1e6)
	for i, name := range metrics {
		fmt.Fprintf(w, "j2_%s %g\n", name, value.values[i])
	}
}

func readSample(ctx context.Context, db *sql.DB) (*sample, error) {
	const query = `SELECT sampled_at, outstanding, unpublished, oldest_claimable_seconds,
admissions, terminals, wait_lock, wait_lwlock, wait_io, wait_ipc, wait_client, wait_timeout, wait_other
FROM j2_monitor.sample()`
	value := new(sample)
	fields := []any{&value.at}
	for i := range value.values {
		fields = append(fields, &value.values[i])
	}
	return value, db.QueryRowContext(ctx, query).Scan(fields...)
}

func database(dsn string) (*sql.DB, error) {
	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	config.RuntimeParams["application_name"] = "j2-db-exporter"
	config.RuntimeParams["statement_timeout"] = statementTimeout
	config.RuntimeParams["default_transaction_read_only"] = "on"
	db := stdlib.OpenDB(*config)
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	return db, nil
}

func main() {
	db, err := database(os.Getenv("J2_MONITOR_DSN"))
	if err != nil {
		log.Fatal("invalid monitor DSN")
	}
	defer db.Close()
	s := &sampler{attempts: json.NewEncoder(os.Stdout)}
	go func() {
		tick := time.NewTicker(interval)
		defer tick.Stop()
		for range tick.C {
			// The ticker coalesces ticks while a query runs. Scrapes only read the cache.
			s.collect(context.Background(), func(ctx context.Context) (*sample, error) { return readSample(ctx, db) })
		}
	}()
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", s)
	server := http.Server{
		Addr: ":9187", Handler: mux, ReadHeaderTimeout: 2 * time.Second,
		WriteTimeout: 2 * time.Second, IdleTimeout: 5 * time.Second,
	}
	log.Fatal(server.ListenAndServe())
}

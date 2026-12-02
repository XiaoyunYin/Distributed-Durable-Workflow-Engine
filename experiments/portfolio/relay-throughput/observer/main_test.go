package main

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestJ2ScrapeBytesAndAttemptContinuity(t *testing.T) {
	var output bytes.Buffer
	s := &sampler{attempts: json.NewEncoder(&output)}
	scrape := func(want string) {
		t.Helper()
		response := httptest.NewRecorder()
		s.ServeHTTP(response, nil)
		if got := response.Body.String(); got != want {
			t.Fatalf("J2 scrape bytes differ: got %q, want %q", got, want)
		}
		if response.Header().Get("Content-Type") != "text/plain; version=0.0.4; charset=utf-8" {
			t.Fatal("J2 content type differs")
		}
	}
	const bad = "j2_query_ok 0\n"
	scrape(bad)
	at := time.Now().Truncate(time.Second).Add(123456 * time.Microsecond)
	value := &sample{at: at, values: [12]float64{1, 2, 0.125, 4, 5, 6, 7, 8, 9, 10, 11, 12}}
	s.collect(context.Background(), func(context.Context) (*sample, error) { return value, nil })
	// Golden bytes from the pinned J2 ServeHTTP for this sample.
	good := fmt.Sprintf("j2_query_ok 1\nj2_sample_timestamp_seconds %d.123456\n", at.Unix()) +
		"j2_outstanding 1\nj2_unpublished 2\nj2_oldest_claimable_seconds 0.125\n" +
		"j2_admissions 4\nj2_terminals 5\nj2_db_wait_lock 6\nj2_db_wait_lwlock 7\n" +
		"j2_db_wait_io 8\nj2_db_wait_ipc 9\nj2_db_wait_client 10\nj2_db_wait_timeout 11\nj2_db_wait_other 12\n"
	scrape(good)
	scrape(good)
	s.collect(context.Background(), func(context.Context) (*sample, error) {
		return nil, &pgconn.PgError{Code: "57014", Message: "canceling statement due to statement timeout"}
	})
	scrape(bad)
	stale := &sample{at: at.Add(-6 * interval)}
	s.collect(context.Background(), func(context.Context) (*sample, error) { return stale, nil })
	scrape(bad)
	s.collect(context.Background(), func(context.Context) (*sample, error) {
		return &sample{at: at}, errors.New("sql: Scan error on column index 1, name outstanding")
	})
	scrape(bad)
	decoder := json.NewDecoder(&output)
	for i, class := range []string{"none", "statement_timeout", "none", "decode"} {
		var row attempt
		if err := decoder.Decode(&row); err != nil {
			t.Fatal(err)
		}
		if row.Sequence != uint64(i+1) || row.StartUnixNS <= 0 || row.EndUnixNS < row.StartUnixNS ||
			row.DurationNS < 0 || row.FailureClass != class || (row.Outcome == "success") != (class == "none") {
			t.Fatalf("attempt %d differs: %+v", i+1, row)
		}
		want := at
		if i == 1 {
			if row.SampledAt != nil {
				t.Fatal("J9A_MUT_DB_STAMP: substituted a missing database timestamp")
			}
			continue
		}
		if i == 2 {
			want = stale.at
		}
		if row.SampledAt == nil || !row.SampledAt.Equal(want) || row.SampledAt.Location() != time.UTC {
			t.Fatalf("recorded DB timestamp differs: %+v", row)
		}
	}
	if decoder.More() {
		t.Fatal("a cached scrape emitted another database attempt")
	}
}

func TestAttemptFailureClasses(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want string
	}{
		{context.DeadlineExceeded, "context_deadline"},
		{driver.ErrBadConn, "connection"},
		{&pgconn.PgError{Code: "08006"}, "connection"},
		{&pgconn.PgError{Code: "57014", Message: "canceling statement due to user request"}, "other_db"},
		{sql.ErrNoRows, "decode"},
		{errors.New("unspecified"), "unknown"},
	} {
		if got := failureClass(tc.err, context.Background()); got != tc.want {
			t.Errorf("classifying %q yielded %q, want %q", tc.err, got, tc.want)
		}
	}
	db, err := database("postgresql://test@127.0.0.1/test?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if db.Stats().MaxOpenConnections != 1 {
		t.Fatal("observer does not have a one-slot pool")
	}
	var output strings.Builder
	s := &sampler{attempts: json.NewEncoder(&output)}
	s.collect(context.Background(), func(ctx context.Context) (*sample, error) {
		if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > 3*time.Second {
			t.Fatal("observer does not bound the client context to three seconds")
		}
		return nil, context.DeadlineExceeded
	})
}

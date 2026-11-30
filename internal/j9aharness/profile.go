package j9aharness

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"time"

	"durable-agent-execution-engine/internal/telemetry"
	"github.com/jackc/pgx/v5"
)

type ProfileWindow struct {
	Before     int       `json:"unpublished_before"`
	After      int       `json:"unpublished_after"`
	CPUStart   time.Time `json:"cpu_start"`
	CPUEnd     time.Time `json:"cpu_end"`
	DurationNS int64     `json:"duration_ns"`
	RequestedS int       `json:"requested_seconds"`
}

type Profiles struct {
	Window ProfileWindow `json:"window"`
	CPU    []byte        `json:"cpu"`
	Before []byte        `json:"goroutine_before"`
	After  []byte        `json:"goroutine_after"`
}

func captureProfiles(ctx context.Context, dsn string) (Profiles, error) {
	var result Profiles
	db, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return result, errors.New("connect to diagnostic database")
	}
	defer db.Close(ctx)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return result, err
	}
	server := &http.Server{Handler: telemetry.PprofHandler(), ReadHeaderTimeout: 2 * time.Second}
	go func() { _ = server.Serve(listener) }()
	defer server.Close()
	request := func(route string) ([]byte, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+listener.Addr().String()+route, nil)
		if err != nil {
			return nil, err
		}
		client := &http.Client{Timeout: 10 * time.Second}
		response, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		defer response.Body.Close()
		body, err := io.ReadAll(io.LimitReader(response.Body, 4<<20))
		if response.StatusCode != http.StatusOK || len(body) == 0 || len(body) >= 4<<20 {
			return nil, errors.New("private pprof capture is absent or oversized")
		}
		return body, err
	}
	occupancy := func(count *int) error {
		if err := db.QueryRow(ctx, "SELECT count(*) FROM engine.outbox WHERE publish_state <> 'PUBLISHED'").Scan(count); err != nil {
			return err
		}
		if *count <= 0 {
			return errors.New("diagnostic pprof window lacks a nonempty outbox")
		}
		return nil
	}
	if err := occupancy(&result.Window.Before); err != nil {
		return result, err
	}
	if result.Before, err = request("/debug/pprof/goroutine"); err != nil {
		return result, err
	}
	start := time.Now()
	result.Window.CPUStart = start.UTC()
	result.Window.RequestedS = 5
	result.CPU, err = request("/debug/pprof/profile?seconds=5")
	result.Window.CPUEnd = time.Now().UTC()
	result.Window.DurationNS = int64(time.Since(start))
	if err != nil {
		return result, err
	}
	if result.After, err = request("/debug/pprof/goroutine"); err != nil {
		return result, err
	}
	return result, occupancy(&result.Window.After)
}

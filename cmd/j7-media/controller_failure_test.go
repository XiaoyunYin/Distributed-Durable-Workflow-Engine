package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"durable-agent-execution-engine/internal/j7markers"
	"durable-agent-execution-engine/internal/partition"
	"durable-agent-execution-engine/internal/restoreledger"
)

const markerAuthority = "j7-46284960451-1-q1-source-db"

type markerSubmissionJournal struct {
	fixtureSubmissionJournal
	binding restoreledger.Header
}

func (j *markerSubmissionJournal) Header() restoreledger.Header { return j.binding }

func newMarkerSubmissionFixture(t *testing.T) (j7markers.Plan, *markerSubmissionJournal) {
	t.Helper()
	w, err := buildFixtureWorkload("qualification-fixture", "q1", "j7-q1", orphanClock{})
	if err != nil {
		t.Fatal(err)
	}
	p := w.markers
	binding, err := p.Digest()
	if err != nil {
		t.Fatal(err)
	}
	header := restoreledger.Header{Campaign: p.Fixture.Campaign, Drill: p.Fixture.Drill,
		Source: markerAuthority, MarkersSHA256: binding}
	return p, &markerSubmissionJournal{fixtureSubmissionJournal: fixtureSubmissionJournal{stamp: 100}, binding: header}
}

func markerFixtureSender(c fixtureHTTP) j7markers.Sender {
	return j7markers.Sender{Client: c.client, SourceURL: c.origin,
		BearerToken: func(context.Context) (string, error) { return c.token, nil },
		PlaceCut: func(context.Context, int64) (restoreledger.Witness, error) {
			return restoreledger.Witness{}, errors.New("M12 was not expected")
		}}
}

func TestSourceMarkerSubmitUsesDefaultTransport(t *testing.T) {
	p, j := newMarkerSubmissionFixture(t)
	m := p.Markers[0]
	part, _ := partition.ID(m.WorkflowID)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		if err != nil || !bytes.Equal(raw, m.Request) || r.URL.Path != "/v1/workflows" ||
			r.Header.Get("Authorization") != "Bearer "+stageSecret || r.Header.Get("X-Request-ID") != m.RequestID {
			t.Error("source fixture sent an unbound marker request")
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = fmt.Fprintf(w, `{"created":true,"workflow":{"workflow_id":%q,"namespace":%q,"submission_key":%q,"definition_id":%q,"definition_version":1,"partition_id":%d,"revision":1,"state":"RUNNABLE","payload_hash":%q}}`,
			m.WorkflowID, p.Fixture.Namespace, m.SubmissionKey, p.Fixture.DefinitionID, part, "sub-v1:"+testDigest)
	}))
	defer server.Close()
	s := markerFixtureSender(newFixtureHTTP(server.URL, stageSecret, nil))
	stop := errors.New("stop after M01")
	s.AfterMarker = func(_ context.Context, sequence int, _ int64) error {
		if sequence != 1 {
			t.Fatalf("unexpected marker: %d", sequence)
		}
		return stop
	}
	_, err := s.Run(t.Context(), j, p, j.stamp)
	if !errors.Is(err, stop) || j.operation.Sequence != 1 || j.outcome.Disposition != restoreledger.Acknowledged {
		t.Fatalf("first marker was not acknowledged: %v, %+v", err, j.outcome)
	}
}

func TestMarkerFailuresAreBoundAndRedacted(t *testing.T) {
	for _, tc := range []struct {
		name, class, code, wireCode string
		status                      int
		disposition                 string
	}{
		{"4xx", "http_status", "DEFINITION_NOT_FOUND", "DEFINITION_NOT_FOUND", 404, restoreledger.Rejected},
		{"5xx", "http_status", "DATABASE_UNAVAILABLE", "DATABASE_UNAVAILABLE", 503, restoreledger.Ambiguous},
		{"unlisted_code", "http_status", "", "PRIVATE_FIXTURE_VALUE", 400, restoreledger.Rejected},
		{"refused", "dial", "", "", 0, restoreledger.Ambiguous},
		{"tls", "tls", "", "", 0, restoreledger.Ambiguous},
		{"timeout", "timeout", "", "", 0, restoreledger.Ambiguous},
		{"invalid_json", "decode", "", "", 201, restoreledger.Ambiguous},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, j := newMarkerSubmissionFixture(t)
			origin := markerFailureOrigin(t, tc.name, tc.status, tc.wireCode)
			c := newFixtureHTTP(origin, stageSecret, nil)
			if tc.name == "timeout" {
				c.client.Timeout = 80 * time.Millisecond
			}
			s := markerFixtureSender(c)
			dir := t.TempDir()
			err := driveObservedDrill(t.Context(), dir, "q1", func(ctx context.Context, step drillStep) error {
				if step != stepMarkers {
					return nil
				}
				_, err := s.Run(ctx, j, p, j.stamp)
				return err
			})
			if err == nil || j.operation.Sequence != 1 || j.outcome.Disposition != tc.disposition || j.outcome.HTTPStatus != tc.status {
				t.Fatalf("submit did not retain its original ledger outcome: %+v %v", j.outcome, err)
			}
			if err := retainStageFailure(dir, "drill", []string{"bash"}, time.Second, stageExit(1)); err != nil {
				t.Fatal(err)
			}
			verifyPublishedMarkerFailure(t, dir, controllerFailure{Schema: "j7.controller-failure.v1", Phase: "markers",
				Action: "submit", Sequence: 1, Authority: markerAuthority, Class: tc.class, HTTPStatus: tc.status, EngineCode: tc.code})
		})
	}
}

func markerFailureOrigin(t *testing.T, name string, status int, wireCode string) string {
	t.Helper()
	if name == "refused" {
		l, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		origin := "http://" + l.Addr().String()
		if err := l.Close(); err != nil {
			t.Fatal(err)
		}
		return origin
	}
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if name == "timeout" {
			_, _ = io.Copy(io.Discard, r.Body)
			select {
			case <-r.Context().Done():
			case <-time.After(2 * time.Second):
			}
			return
		}
		w.WriteHeader(status)
		if name == "invalid_json" {
			_, _ = io.WriteString(w, "invalid "+stageSecret)
			return
		}
		_, _ = fmt.Fprintf(w, `{"error":{"code":%q,"message":%q}}`, wireCode,
			"-----BEGIN CERTIFICATE----- https://user:"+stageSecret+"@fixture.invalid")
	})
	start := httptest.NewServer
	if name == "tls" {
		start = httptest.NewTLSServer
	}
	server := start(handler)
	t.Cleanup(server.Close)
	return server.URL
}

func verifyPublishedMarkerFailure(t *testing.T, dir string, want controllerFailure) {
	t.Helper()
	var log bytes.Buffer
	if err := printStageFailure(dir, &log); err != nil {
		t.Fatal(err)
	}
	_, digest, err := captureIndex(dir, evidenceIndex{Revision: strings.Repeat("a", 40), Run: 46284960451,
		Attempt: 1, Campaign: "qualification-fixture", Drill: "q1"})
	if err != nil {
		t.Fatal(err)
	}
	b, err := openBundle(dir, digest)
	if err != nil {
		t.Fatal(err)
	}
	dest := filepath.Join(t.TempDir(), "retained")
	projected, err := publishBundle(b, dest)
	if err != nil {
		t.Fatal(err)
	}
	b, err = openBundle(dest, projected)
	if err != nil {
		t.Fatal(err)
	}
	var got controllerFailure
	var stage stageFailure
	if err := errors.Join(b.decode(controllerFailureFile, &got), b.decode(stageFailureFile, &stage)); err != nil {
		t.Fatal(err)
	}
	raw, err := b.read(controllerFailureFile)
	wantRaw, encodeErr := json.Marshal(want)
	if err != nil || encodeErr != nil || !bytes.Equal(raw, append(wantRaw, '\n')) ||
		stage.Stage != string(stepMarkers) || stage.ControllerFailureSHA != b.original(controllerFailureFile) ||
		!strings.Contains(log.String(), "J7 controller failure "+string(raw)) || len(b.index.Withheld) != 0 {
		t.Fatalf("controller receipt or link differs: %+v, %+v, %v", got, stage, err)
	}
	for _, prohibited := range []string{stageSecret, "PRIVATE_FIXTURE_VALUE", "BEGIN CERTIFICATE", "https://user:"} {
		if strings.Contains(string(raw), prohibited) || strings.Contains(log.String(), prohibited) {
			t.Fatalf("controller receipt leaked %q", prohibited)
		}
	}
	var verdict drillVerdict
	if err := evaluateDrill(b, "", nil, &verdict); err == nil || err.Error() != "controller stopped in source-markers" {
		t.Fatalf("verdict did not honor the failure: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dest, controllerFailureFile), append(raw, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := openBundle(dest, projected); err == nil {
		t.Fatal("index accepted mutated failure")
	}
	want.Sequence++
	resealed, err := json.Marshal(want)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := linkedControllerFailure(stage, func() ([]byte, error) { return append(resealed, '\n'), nil }); err == nil {
		t.Fatal("stage accepted a resealed controller receipt with different bytes")
	}
	duplicate := strings.Replace(string(raw), `"authority":`, `"authority":"`+stageSecret+`","authority":`, 1)
	if err := checkedControllerFailure([]byte(duplicate)); err == nil {
		t.Fatal("controller receipt accepted a duplicate field")
	}
}

type delayedMarkerJournal struct {
	*markerSubmissionJournal
}

func (j delayedMarkerJournal) RecordSend(o restoreledger.Operation) (int64, error) {
	j.stamp += int64(200 * time.Millisecond)
	return j.markerSubmissionJournal.RecordSend(o)
}

func TestMissedMarkerWindowRetainsBoundedTiming(t *testing.T) {
	p, j := newMarkerSubmissionFixture(t)
	client := &http.Client{Transport: fixtureSubmissionTransport(func(req *http.Request) (*http.Response, error) {
		t.Fatalf("late marker reached HTTP transport: %s", req.Method)
		return nil, nil
	})}
	s := markerFixtureSender(fixtureHTTP{client: client, origin: "http://fixture.example", token: stageSecret})
	dir := t.TempDir()
	err := driveObservedDrill(t.Context(), dir, "q1", func(ctx context.Context, step drillStep) error {
		if step != stepMarkers {
			return nil
		}
		_, err := s.Run(ctx, delayedMarkerJournal{j}, p, j.stamp)
		return err
	})
	var failed *j7markers.Failure
	if !errors.As(err, &failed) || failed.SendWindow == nil || !failed.SendWindow.Valid() ||
		failed.SendWindow.IntentFsyncNS < int64(200*time.Millisecond) || failed.SendWindow.DeviationNS <= int64(100*time.Millisecond) ||
		j.outcome.Disposition != restoreledger.NotSent || j.outcome.Code != j7markers.MissedSendWindow || j.outcome.SentNS != 0 {
		t.Fatalf("missing durable not-sent timing diagnostics: %v %+v", err, j.outcome)
	}
	want := controllerFailure{Schema: "j7.controller-failure.v1", Phase: "markers", Action: "submit",
		Sequence: 1, Authority: markerAuthority, Class: "timeout", Reason: j7markers.MissedSendWindow, SendWindow: failed.SendWindow}
	verifyPublishedMarkerFailure(t, dir, want)

	tooLarge := *want.SendWindow
	tooLarge.WaitNS = int64(time.Minute) + 1
	want.SendWindow = &tooLarge
	if validateControllerFailure(want) == nil {
		t.Fatal("published out-of-range missed-window diagnostics")
	}
	want.SendWindow = failed.SendWindow
	want.Reason = ""
	if validateControllerFailure(want) == nil {
		t.Fatal("published send timings without a missed-window reason")
	}
}

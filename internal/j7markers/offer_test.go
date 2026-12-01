package j7markers

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"durable-agent-execution-engine/internal/restoreledger"
)

type offerTransport func(*http.Request) (*http.Response, error)

func (fn offerTransport) RoundTrip(r *http.Request) (*http.Response, error) { return fn(r) }

func TestPrepareOfferKeepsSealedRouteAndDoesNotRetry(t *testing.T) {
	p, j := markerFixture(t)
	j.report.Header.Target = "promoted"
	m := p.Markers[7]
	calls := 0
	s := Sender{SourceURL: "http://promoted.invalid", Client: &http.Client{Transport: offerTransport(func(r *http.Request) (*http.Response, error) {
		calls++
		raw, err := io.ReadAll(r.Body)
		if err != nil || !bytes.Equal(raw, m.Request) || r.Host != "" && r.Host != "promoted.invalid" ||
			r.URL.Host != "promoted.invalid" || r.URL.Path != "/v1/workflows" || r.Method != http.MethodPost || r.GetBody != nil ||
			r.Header.Get("Authorization") != "Bearer fixture" || r.Header.Get("X-Request-ID") != m.RequestID || len(j.report.Exchanges) != 1 {
			t.Errorf("unsealed HTTP offer: %v %s", r, raw)
		}
		return &http.Response{StatusCode: 201, Body: io.NopCloser(strings.NewReader(createdBody(p.Fixture, m)))}, nil
	})}, BearerToken: func(context.Context) (string, error) { return "fixture", nil }}
	if _, err := s.PrepareOffer(t.Context(), j, p, 8, "unregistered", 100); err == nil {
		t.Fatal("unregistered authority was allowed")
	}
	o, err := s.PrepareOffer(t.Context(), j, p, 8, "promoted", 100)
	if err != nil {
		t.Fatal(err)
	}
	if len(j.report.Exchanges) != 1 || j.report.Exchanges[0].Operation.Authority != "promoted" || j.report.Exchanges[0].Outcome != nil {
		t.Fatal(j.report.Exchanges)
	}
	j.ns = 100
	out, err := o.Execute(t.Context())
	if err != nil || out.Disposition != restoreledger.Acknowledged || out.DurableID != m.WorkflowID || out.CompletedNS != 100 || calls != 1 {
		t.Fatal(out, err, calls)
	}
	if _, err := o.Execute(t.Context()); err == nil || calls != 1 {
		t.Fatal("retried the marker")
	}
	if _, err = j.RecordOutcome(out); err != nil {
		t.Fatal(err)
	}
}

func TestOfferAllowsCutObservationWhileHTTPRemainsOutstanding(t *testing.T) {
	p, j := markerFixture(t)
	entered, release := make(chan struct{}), make(chan struct{})
	s := Sender{SourceURL: "http://primary.invalid", Client: &http.Client{Transport: offerTransport(func(*http.Request) (*http.Response, error) {
		close(entered)
		<-release
		return nil, errors.New("primary disappeared")
	})}}
	o, err := s.PrepareOffer(t.Context(), j, p, 7, "primary", 100)
	if err != nil {
		t.Fatal(err)
	}
	j.ns = 100
	type result struct {
		out restoreledger.Outcome
		err error
	}
	got := make(chan result, 1)
	go func() { out, err := o.Execute(t.Context()); got <- result{out, err} }()
	<-entered
	// The executing HTTP exchange has sampled the clock and cannot touch the
	// journal. The sole writer can retain the outage before the call returns.
	err = j.RecordWitness(restoreledger.Witness{Kind: restoreledger.StateProbe, Phase: "j10-outage"})
	close(release)
	r := <-got
	if err != nil || r.err != nil || r.out.Disposition != restoreledger.Ambiguous || r.out.SentNS != 100 || r.out.CompletedNS != 0 {
		t.Fatalf("witness=%v marker=%+v", err, r)
	}
	if _, err = j.RecordOutcome(r.out); err != nil {
		t.Fatal(err)
	}
}

func TestOfferPreservesHTTPFailureOutcomesForJournal(t *testing.T) {
	for _, tc := range []struct {
		name, body, code string
		status           int
		disposition      string
	}{
		{"rejection", `{"error":{"code":"FORBIDDEN"}}`, "HTTP_REJECTED", http.StatusForbidden, restoreledger.Rejected},
		{"invalid creation", `{}`, "CREATION_IDENTITY_MISMATCH", http.StatusCreated, restoreledger.Ambiguous},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, j := markerFixture(t)
			s := Sender{SourceURL: "http://primary.invalid", Client: &http.Client{Transport: offerTransport(func(*http.Request) (*http.Response, error) {
				j.ns = 123
				return &http.Response{StatusCode: tc.status, Body: io.NopCloser(strings.NewReader(tc.body))}, nil
			})}}
			o, err := s.PrepareOffer(t.Context(), j, p, 7, "primary", 100)
			if err != nil {
				t.Fatal(err)
			}
			j.ns = 100
			out, err := o.Execute(t.Context())
			if err != nil || out.Disposition != tc.disposition || out.Code != tc.code ||
				out.HTTPStatus != tc.status || out.SentNS != 100 || out.CompletedNS != 123 ||
				out.ResponseSHA256 != restoreledger.SHA256([]byte(tc.body)) {
				t.Fatalf("outcome=%+v error=%v", out, err)
			}
			if _, err := j.RecordOutcome(out); err != nil {
				t.Fatal(err)
			}
		})
	}
}

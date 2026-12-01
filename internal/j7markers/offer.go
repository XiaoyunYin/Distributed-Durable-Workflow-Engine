package j7markers

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"durable-agent-execution-engine/internal/restoreledger"
)

// Offer is a single sealed request whose send intent is already fsynced.
// The controller can run Execute concurrently with observations on its
// journal. It must record the returned outcome on the sole journal writer.
type Offer struct {
	client   http.Client
	request  *http.Request
	fixture  Fixture
	marker   Marker
	schedule int64
	synced   int64
	now      restoreledger.Clock
	sent     atomic.Bool
}

// PrepareOffer uses the same body, URL, response and identity checks as Run.
// A promotion controller chooses one source or target offer at a time.
func (s Sender) PrepareOffer(ctx context.Context, j Journal, p Plan, sequence int, authority string, at int64) (*Offer, error) {
	if err := checkBinding(p, j.Header(), at); err != nil {
		return nil, err
	}
	h := j.Header()
	if sequence < 1 || sequence > len(p.Markers) || s.Client == nil || (authority != h.Source && authority != h.Target) {
		return nil, errors.New("marker offer lacks a sealed authority or sequence")
	}
	endpoint, err := submissionURL(s.SourceURL)
	if err != nil {
		return nil, err
	}
	m := p.Markers[sequence-1]
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(m.Request))
	if err != nil {
		return nil, err
	}
	req.GetBody = nil
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Request-ID", m.RequestID)
	if s.BearerToken != nil {
		token, err := s.BearerToken(ctx)
		if err != nil || token == "" || strings.ContainsAny(token, " \t\r\n") {
			return nil, errors.New("marker fixture authorization failed")
		}
		req.Header.Set("Authorization", "Bearer "+token)
	}
	synced, err := j.RecordSend(markerOperation(m, p.Fixture, authority, at))
	if err != nil {
		return nil, err
	}
	o := &Offer{client: *s.Client, request: req, fixture: p.Fixture, marker: m, schedule: at, synced: synced, now: j.NowNS}
	o.client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return o, nil
}

// Execute offers the request once. An interrupted HTTP exchange remains
// ambiguous even when another controller observation proves durable state.
func (o *Offer) Execute(ctx context.Context) (restoreledger.Outcome, error) {
	out := restoreledger.Outcome{RequestID: o.marker.RequestID}
	if !o.sent.CompareAndSwap(false, true) {
		return out, errors.New("marker exchange was already attempted")
	}
	now, err := o.now()
	if err != nil {
		return out, err
	}
	if ctx.Err() != nil || now < o.synced || !withinWindow(now, o.schedule) {
		out.Disposition, out.Code = restoreledger.NotSent, MissedSendWindow
		return out, nil
	}
	out.SentNS = now
	bounded, cancel := context.WithTimeout(ctx, responseLimit)
	defer cancel()
	// The promotion controller journals rejected and ambiguous outcomes as
	// observations, including an interrupted offer spanning the kill. Only
	// clock errors interrupt this API. Keep J7's diagnostic scratch value
	// separate from the outcome so it cannot change that contract.
	var failure Failure
	err = receive(&o.client, o.request.WithContext(bounded), o.now, o.fixture, o.marker, &out, &failure)
	if err == nil && out.Disposition == restoreledger.Acknowledged && time.Duration(out.CompletedNS-now) > responseLimit {
		out.Disposition, out.Code = restoreledger.Ambiguous, "RESPONSE_BOUND_EXCEEDED"
		out.DurableID, out.PayloadHash = "", ""
	}
	return out, err
}

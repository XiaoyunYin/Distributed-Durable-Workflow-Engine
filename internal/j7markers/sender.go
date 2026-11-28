package j7markers

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strings"
	"time"

	"durable-agent-execution-engine/internal/partition"
	"durable-agent-execution-engine/internal/restoreledger"
)

const maxResponseBytes = 1 << 20

// Journal is implemented by restoreledger.Writer.
type Journal interface {
	Header() restoreledger.Header
	NowNS() (int64, error)
	RecordSend(restoreledger.Operation) (int64, error)
	RecordOutcome(restoreledger.Outcome) (int64, error)
	RecordWitness(restoreledger.Witness) error
}

// PlaceCut runs after M12's fsynced ack. The next slice will supply the
// independent archive witness after creating the restore point and switching WAL.
type PlaceCut func(ctx context.Context, syncedAckNS int64) (restoreledger.Witness, error)

type Sender struct {
	Client      *http.Client
	SourceURL   string
	BearerToken func(context.Context) (string, error)
	PlaceCut    PlaceCut
	// AfterMarker runs after the acknowledgment is durable. For M12, the
	// archive witness is already durable too. The original schedule stays fixed.
	AfterMarker func(context.Context, int, int64) error
}

// Run keeps every offer on the original open-loop schedule and returns M15's
// fsynced ack time for the outage deadline. The journal stays open.
func (s Sender) Run(ctx context.Context, ledger Journal, plan Plan, originNS int64) (int64, error) {
	return s.run(ctx, ledger, plan, originNS, waitUntil)
}

func (s Sender) run(ctx context.Context, ledger Journal, plan Plan, originNS int64,
	wait func(context.Context, Journal, int64) error) (int64, error) {
	if err := checkBinding(plan, ledger.Header(), originNS); err != nil {
		return 0, err
	}
	endpoint, err := submissionURL(s.SourceURL)
	if err != nil {
		return 0, err
	}
	if s.Client == nil || s.PlaceCut == nil {
		return 0, errors.New("marker sender requires the fixture HTTP client and archive-cut callback")
	}
	client := *s.Client
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	var lastAck int64
	for _, marker := range plan.Markers {
		scheduled := originNS + marker.OffsetNS
		// The previous marker's durable ack, cut and hook all precede
		// this wait, so pre-arming cannot overlap any of them.
		if err := wait(ctx, ledger, scheduled-int64(sendPrearmMax)); err != nil {
			return 0, err
		}
		syncedAck, err := s.send(ctx, &client, ledger, endpoint, plan.Fixture, marker, scheduled, wait)
		if err != nil {
			return 0, fmt.Errorf("marker M%02d: %w", marker.Sequence, err)
		}
		lastAck = syncedAck
		if marker.Sequence == archivedMarkers {
			next := scheduled + int64(markerCadence)
			if err := s.archiveCut(ctx, ledger, marker, syncedAck, next); err != nil {
				return 0, fmt.Errorf("archive cut after M12: %w", err)
			}
		}
		if s.AfterMarker != nil {
			if err := s.AfterMarker(ctx, marker.Sequence, syncedAck); err != nil {
				return 0, fmt.Errorf("source stage after M%02d: %w", marker.Sequence, err)
			}
		}
	}
	return lastAck, nil
}

func checkBinding(p Plan, header restoreledger.Header, originNS int64) error {
	digest, err := p.Digest()
	if err != nil {
		return err
	}
	if header.Campaign != p.Fixture.Campaign || header.Drill != p.Fixture.Drill ||
		header.MarkersSHA256 != digest || originNS <= 0 ||
		originNS > math.MaxInt64-int64((markerCount+1)*markerCadence) {
		return errors.New("marker plan or schedule does not match the ledger binding")
	}
	return nil
}

func submissionURL(source string) (string, error) {
	u, err := url.Parse(source)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") ||
		u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" ||
		(u.Path != "" && u.Path != "/") {
		return "", errors.New("marker source must be a bare HTTP or HTTPS origin")
	}
	u.Path = "/v1/workflows"
	return u.String(), nil
}

func waitUntil(ctx context.Context, ledger Journal, scheduled int64) error {
	for {
		now, err := ledger.NowNS()
		if err != nil {
			return err
		}
		if now >= scheduled {
			return ctx.Err()
		}
		timer := time.NewTimer(time.Duration(scheduled - now))
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func markerOperation(marker Marker, f Fixture, authority string, scheduled int64) restoreledger.Operation {
	return restoreledger.Operation{
		RequestID: marker.RequestID, Kind: restoreledger.Submit, Phase: "markers", Authority: authority,
		Sequence: marker.Sequence, WorkflowID: marker.WorkflowID, Namespace: f.Namespace,
		SubmissionKey: marker.SubmissionKey, RequestSHA256: marker.RequestSHA256, ScheduledNS: scheduled,
	}
}

func (s Sender) send(ctx context.Context, client *http.Client, ledger Journal, endpoint string,
	f Fixture, marker Marker, scheduled int64, wait func(context.Context, Journal, int64) error) (int64, error) {
	failure := &Failure{Sequence: marker.Sequence, Authority: ledger.Header().Source, Class: "ledger"}
	prearmStarted, err := ledger.NowNS()
	if err != nil {
		return 0, failure
	}
	var token string
	var tokenTime int64
	if s.BearerToken != nil {
		token, err = s.BearerToken(ctx)
		if err != nil || token == "" || strings.ContainsAny(token, " \t\r\n") {
			failure.Class = requestFailureClass(err, "validation")
			return 0, failure
		}
		tokenDone, err := ledger.NowNS()
		if err != nil {
			return 0, failure
		}
		tokenTime = tokenDone - prearmStarted
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(marker.Request))
	if err != nil {
		failure.Class = "validation"
		return 0, failure
	}
	req.GetBody = nil
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Request-ID", marker.RequestID)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	op := markerOperation(marker, f, ledger.Header().Source, scheduled)
	intentStarted, err := ledger.NowNS()
	if err != nil {
		return 0, failure
	}
	if _, err := ledger.RecordSend(op); err != nil {
		return 0, failure
	}
	intentDone, err := ledger.NowNS()
	if err != nil {
		return 0, failure
	}
	if err := wait(ctx, ledger, scheduled); err != nil && ctx.Err() == nil {
		return 0, failure
	}
	out := restoreledger.Outcome{RequestID: op.RequestID}
	var missedWindow *SendWindowDiagnostics
	reqCtx, cancel := context.WithTimeout(ctx, responseLimit)
	defer cancel()
	sent, err := ledger.NowNS()
	if err != nil {
		failure.Class = "ledger"
		return 0, failure
	}
	switch {
	case !withinWindow(sent, scheduled), ctx.Err() != nil:
		out.Disposition, out.Code = restoreledger.NotSent, MissedSendWindow
		failure.Class = requestFailureClass(ctx.Err(), "timeout")
		missedWindow = sendWindowDiagnostics(prearmStarted-scheduled, tokenTime, intentDone-intentStarted,
			sent-intentDone, sent-scheduled)
	default:
		out.SentNS = sent
		if err := receive(client, req.WithContext(reqCtx), ledger.NowNS, f, marker, &out, failure); err != nil {
			failure.Class = "ledger"
			return 0, failure
		}
	}
	synced, err := ledger.RecordOutcome(out)
	if err != nil {
		failure.Class = "ledger"
		return 0, failure
	}
	if out.Disposition != restoreledger.Acknowledged {
		failure.detail, failure.SendWindow = out.Code, missedWindow
		return 0, failure
	}
	if out.CompletedNS-out.SentNS > int64(responseLimit) {
		failure.Class, failure.detail = "timeout", "marker creation acknowledgment exceeded its response deadline"
		return 0, failure
	}
	if synced < out.CompletedNS || synced-out.CompletedNS > int64(ackSyncLimit) {
		failure.Class, failure.detail = "timeout", "marker acknowledgment exceeded its fsync window"
		return 0, failure
	}
	if err := ctx.Err(); err != nil {
		failure.Class = requestFailureClass(err, "context_cancelled")
		return 0, failure
	}
	return synced, nil
}

func receive(client *http.Client, req *http.Request, now restoreledger.Clock,
	f Fixture, marker Marker, out *restoreledger.Outcome, failure *Failure) error {
	resp, err := client.Do(req)
	if err != nil {
		out.Disposition, out.Code = restoreledger.Ambiguous, "HTTP_INCOMPLETE"
		failure.Class = requestFailureClass(err, "dial")
		return nil
	}
	defer resp.Body.Close()
	out.HTTPStatus = resp.StatusCode
	failure.HTTPStatus = resp.StatusCode
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil || len(body) > maxResponseBytes {
		out.Disposition, out.Code = restoreledger.Ambiguous, "HTTP_INCOMPLETE"
		if resp.StatusCode != http.StatusCreated {
			failure.Class = "http_status"
		} else {
			failure.Class = requestFailureClass(err, "decode")
		}
		return nil
	}
	completed, err := now()
	if err != nil {
		return err
	}
	out.CompletedNS, out.ResponseSHA256 = completed, restoreledger.SHA256(body)
	switch {
	case resp.StatusCode >= 400 && resp.StatusCode < 500:
		out.Disposition, out.Code = restoreledger.Rejected, "HTTP_REJECTED"
	case resp.StatusCode == http.StatusCreated:
		hash, class := creation(body, f, marker)
		if class == "" {
			out.Disposition, out.DurableID, out.PayloadHash = restoreledger.Acknowledged, marker.WorkflowID, hash
			break
		}
		out.Disposition, out.Code = restoreledger.Ambiguous, "CREATION_IDENTITY_MISMATCH"
		failure.Class = class
	default:
		out.Disposition, out.Code = restoreledger.Ambiguous, "HTTP_UNEXPECTED_STATUS"
	}
	if resp.StatusCode != http.StatusCreated {
		failure.Class = "http_status"
		failure.EngineCode = submitErrorCode(body)
	}
	return nil
}

func creation(body []byte, f Fixture, marker Marker) (hash, failureClass string) {
	var res struct {
		Created  bool `json:"created"`
		Workflow struct {
			ID                string `json:"workflow_id"`
			Namespace         string `json:"namespace"`
			SubmissionKey     string `json:"submission_key"`
			DefinitionID      string `json:"definition_id"`
			DefinitionVersion int    `json:"definition_version"`
			Partition         *int16 `json:"partition_id"`
			Revision          int    `json:"revision"`
			State             string `json:"state"`
			PayloadHash       string `json:"payload_hash"`
		} `json:"workflow"`
	}
	if json.Unmarshal(body, &res) != nil {
		return "", "decode"
	}
	w := res.Workflow
	part, _ := partition.ID(marker.WorkflowID)
	if !res.Created || w.ID != marker.WorkflowID || w.Namespace != f.Namespace ||
		w.SubmissionKey != marker.SubmissionKey || w.DefinitionID != f.DefinitionID ||
		w.DefinitionVersion != definitionVersion || w.Partition == nil || int16(part) != *w.Partition ||
		w.Revision != 1 || w.State != "RUNNABLE" || !validPayloadHash(w.PayloadHash) {
		return "", "validation"
	}
	return w.PayloadHash, ""
}

func validPayloadHash(value string) bool {
	suffix, found := strings.CutPrefix(value, "sub-v1:")
	return found && restoreledger.IsSHA256(suffix)
}

func withinWindow(at, scheduled int64) bool {
	return at >= scheduled-int64(sendDeviation) && at <= scheduled+int64(sendDeviation)
}

func (s Sender) archiveCut(ctx context.Context, ledger Journal, marker Marker, ackAt, next int64) error {
	now, err := ledger.NowNS()
	if err != nil {
		return err
	}
	deadline := min(ackAt+int64(archiveCutLimit), next-1)
	if now >= deadline {
		return errors.New("archive cut window elapsed")
	}
	cutCtx, cancel := context.WithTimeout(ctx, time.Duration(deadline-now))
	defer cancel()
	w, err := s.PlaceCut(cutCtx, ackAt)
	if err != nil {
		return err
	}
	if w.RequestID != marker.RequestID || w.Authority != ledger.Header().Source ||
		!cutWithin(w, ackAt, next) || cutCtx.Err() != nil {
		return errors.New("archive cut witness is unbound or late")
	}
	if err := ledger.RecordWitness(w); err != nil {
		return err
	}
	now, err = ledger.NowNS()
	if err != nil {
		return err
	}
	if now > deadline {
		return errors.New("archive cut proof was recorded too late")
	}
	return nil
}

func cutWithin(w restoreledger.Witness, ackAt, next int64) bool {
	return w.Kind == restoreledger.ArchiveCut && w.Phase == "markers" && w.StartedNS >= ackAt &&
		w.CompletedNS >= w.StartedNS && w.CompletedNS <= ackAt+int64(archiveCutLimit) && w.CompletedNS < next
}

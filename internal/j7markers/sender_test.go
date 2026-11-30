package j7markers

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"durable-agent-execution-engine/internal/partition"
	"durable-agent-execution-engine/internal/restoreledger"
)

type fixtureJournal struct {
	report       restoreledger.Report
	ns           int64
	sendDelay    int64
	outcomeDelay int64
}

func (j *fixtureJournal) Header() restoreledger.Header { return j.report.Header }
func (j *fixtureJournal) NowNS() (int64, error)        { return j.ns, nil }

func (j *fixtureJournal) RecordSend(op restoreledger.Operation) (int64, error) {
	recorded := j.ns
	j.ns += j.sendDelay
	j.report.Exchanges = append(j.report.Exchanges, restoreledger.Exchange{Operation: op, SendRecordedNS: recorded, SendSynced: j.ns})
	return j.ns, nil
}

func (j *fixtureJournal) RecordOutcome(out restoreledger.Outcome) (int64, error) {
	j.ns += j.outcomeDelay
	x := &j.report.Exchanges[len(j.report.Exchanges)-1]
	x.Outcome, x.OutcomeSync = &out, j.ns
	return j.ns, nil
}

func (j *fixtureJournal) RecordWitness(w restoreledger.Witness) error {
	j.ns++
	j.report.Witnesses = append(j.report.Witnesses, restoreledger.RecordedWitness{Witness: w, RecordedNS: j.ns})
	return nil
}

func markerFixture(t *testing.T) (Plan, *fixtureJournal) {
	t.Helper()
	f := Fixture{Campaign: "campaign", Drill: "R1", Namespace: "fixture", DefinitionID: "echo",
		DefinitionSHA256: restoreledger.SHA256([]byte("definition"))}
	plan, err := NewPlan(f)
	if err != nil {
		t.Fatal(err)
	}
	digest, err := plan.Digest()
	if err != nil {
		t.Fatal(err)
	}
	return plan, &fixtureJournal{ns: 10, sendDelay: 10, outcomeDelay: 10,
		report: restoreledger.Report{Header: restoreledger.Header{
			Campaign: f.Campaign, Drill: f.Drill, Source: "primary", MarkersSHA256: digest,
		}}}
}

func withVirtualWait(_ context.Context, ledger Journal, at int64) error {
	j := ledger.(*fixtureJournal)
	j.ns = max(j.ns, at)
	return nil
}

func createdBody(f Fixture, m Marker) string {
	p, _ := partition.ID(m.WorkflowID)
	return fmt.Sprintf(`{"created":true,"workflow":{"workflow_id":%q,"namespace":%q,"submission_key":%q,
"definition_id":%q,"definition_version":1,"partition_id":%d,"revision":1,"state":"RUNNABLE","payload_hash":%q}}`,
		m.WorkflowID, f.Namespace, m.SubmissionKey, f.DefinitionID, p, "sub-v1:"+strings.Repeat("a", 64))
}

func cutFixture(request string, ack int64) restoreledger.Witness {
	return restoreledger.Witness{
		Kind: restoreledger.ArchiveCut, Phase: "markers", Authority: "primary", RequestID: request,
		StartedNS: ack, CompletedNS: ack + 50, EvidenceSHA: restoreledger.SHA256([]byte("archive inventory")),
		Timeline: 1, LSN: "0/1000028", Segment: "000000010000000000000001", EndLSN: "0/2000000",
	}
}

func TestRunMarkersAndReplay(t *testing.T) {
	plan, ledger := markerFixture(t)
	const origin = 1_000_000_000
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/workflows" ||
			r.Header.Get("Authorization") != "Bearer fixture" {
			t.Errorf("unexpected marker route or authorization: %s %s", r.Method, r.URL.Path)
		}
		raw, err := io.ReadAll(r.Body)
		var packet struct {
			InitialInput struct {
				Marker int `json:"marker"`
			} `json:"initial_input"`
		}
		if err != nil || json.Unmarshal(raw, &packet) != nil ||
			packet.InitialInput.Marker < 1 || packet.InitialInput.Marker > markerCount {
			t.Error("unable to decode marker body")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		marker := plan.Markers[packet.InitialInput.Marker-1]
		if !bytes.Equal(raw, marker.Request) || r.Header.Get("X-Request-ID") != marker.RequestID {
			t.Error("wire request diverged from the sealed marker")
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, createdBody(plan.Fixture, marker))
	}))
	defer server.Close()
	var actions []int
	sender := Sender{
		AfterMarker: func(ctx context.Context, sequence int, ack int64) error {
			if ctx.Err() != nil || len(ledger.report.Exchanges) != sequence ||
				ledger.report.Exchanges[sequence-1].OutcomeSync != ack {
				t.Fatal("marker hook ran before the fsynced acknowledgment")
			}
			if sequence == archivedMarkers && len(ledger.report.Witnesses) != 1 {
				t.Fatal("M12 hook preceded the durable cut")
			}
			actions = append(actions, sequence)
			return nil
		},
		Client: server.Client(), SourceURL: server.URL,
		BearerToken: func(context.Context) (string, error) { return "fixture", nil },
		PlaceCut: func(ctx context.Context, ack int64) (restoreledger.Witness, error) {
			if _, ok := ctx.Deadline(); !ok || len(ledger.report.Exchanges) != archivedMarkers ||
				!ledger.report.Exchanges[archivedMarkers-1].Acked() {
				t.Fatal("cut was requested before a durable M12 ack or without a deadline")
			}
			witness := cutFixture(plan.Markers[archivedMarkers-1].RequestID, ack)
			ledger.ns = witness.CompletedNS
			return witness, nil
		},
	}
	lastAck, err := sender.run(t.Context(), ledger, plan, origin, withVirtualWait)
	if err != nil {
		t.Fatal(err)
	}
	if len(actions) != markerCount || actions[11] != 12 || actions[14] != 15 {
		t.Fatal("marker companion stages changed the schedule")
	}
	if lastAck != ledger.report.Exchanges[markerCount-1].OutcomeSync {
		t.Fatalf("reported outage origin %d differs from the last durable ack", lastAck)
	}
	ledger.report.Sealed = true
	if err := Verify(plan, origin, ledger.report); err != nil {
		t.Fatal(err)
	}
	if len(ledger.report.Exchanges) != 15 {
		t.Fatalf("marker denominator %d", len(ledger.report.Exchanges))
	}
	for _, tc := range []struct {
		name string
		edit func(*restoreledger.Exchange)
	}{
		{"recorded after send", func(x *restoreledger.Exchange) { x.SendRecordedNS = x.Outcome.SentNS + 1 }},
		{"recorded before prearm bound", func(x *restoreledger.Exchange) {
			x.SendRecordedNS = x.Operation.ScheduledNS - int64(sendPrearmMax) - 1
		}},
		{"send more than 100ms late", func(x *restoreledger.Exchange) {
			x.Outcome.SentNS = x.Operation.ScheduledNS + int64(sendDeviation) + 1
			x.Outcome.CompletedNS = x.Outcome.SentNS
			x.OutcomeSync = x.Outcome.CompletedNS
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mutant := ledger.report
			mutant.Exchanges = slices.Clone(mutant.Exchanges)
			change := &mutant.Exchanges[6]
			outcome := *change.Outcome
			change.Outcome = &outcome
			tc.edit(change)
			if err := Verify(plan, origin, mutant); err == nil || !strings.Contains(err.Error(), "marker M07") {
				t.Fatalf("verifier did not reject timing mutation: %v", err)
			}
		})
	}
	cutRecorded := ledger.report.Witnesses[0].RecordedNS
	ledger.report.Witnesses[0].RecordedNS = ledger.report.Exchanges[archivedMarkers].Outcome.SentNS
	if err := Verify(plan, origin, ledger.report); err == nil {
		t.Fatal("accepted a cut recorded at the first post-cut send")
	}
	ledger.report.Witnesses[0].RecordedNS = cutRecorded
	ledger.report.Exchanges[6].OutcomeSync = 0
	if err := Verify(plan, origin, ledger.report); err == nil {
		t.Fatal("accepted a pre-cut acknowledgment without fsync proof")
	}
}

type roundTrip func(*http.Request) (*http.Response, error)

func (r roundTrip) RoundTrip(req *http.Request) (*http.Response, error) { return r(req) }

func TestMarkerFailuresStopWithoutCatchingUp(t *testing.T) {
	for _, tc := range []struct {
		name     string
		calls    int
		last     string
		wantText string
	}{
		{"missed send", 0, restoreledger.NotSent, "MISSED_SEND_WINDOW"},
		{"read deadline", 1, restoreledger.Acknowledged, "exceeded its response deadline"},
		{"malformed create", 1, restoreledger.Ambiguous, "CREATION_IDENTITY_MISMATCH"},
		{"replayed create", 1, restoreledger.Ambiguous, "HTTP_UNEXPECTED_STATUS"},
		{"redirect", 1, restoreledger.Ambiguous, "HTTP_UNEXPECTED_STATUS"},
		{"fsync deadline", 1, restoreledger.Acknowledged, "exceeded its fsync window"},
		{"late cut", 12, restoreledger.Acknowledged, "archive cut witness is unbound or late"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan, ledger := markerFixture(t)
			calls := 0
			if tc.name == "missed send" {
				ledger.sendDelay = int64(sendPrearmMax+sendDeviation) + 1
			}
			if tc.name == "fsync deadline" {
				ledger.outcomeDelay = int64(ackSyncLimit) + 1
			}
			client := &http.Client{Transport: roundTrip(func(req *http.Request) (*http.Response, error) {
				m := plan.Markers[calls]
				calls++
				rawBody := createdBody(plan.Fixture, m)
				status := http.StatusCreated
				switch tc.name {
				case "read deadline":
					ledger.ns += int64(responseLimit) + 1
				case "malformed create":
					rawBody = strings.Replace(rawBody, m.WorkflowID, "wrong-workflow", 1)
				case "replayed create":
					status = http.StatusOK
				case "redirect":
					status = http.StatusTemporaryRedirect
				}
				return &http.Response{
					StatusCode: status, Header: http.Header{"Location": []string{"/replacement"}},
					Body: io.NopCloser(strings.NewReader(rawBody)), Request: req,
				}, nil
			})}
			sender := Sender{Client: client, SourceURL: "http://fixture.example",
				PlaceCut: func(_ context.Context, ack int64) (restoreledger.Witness, error) {
					if tc.name != "late cut" {
						t.Fatal("cut requested after a failed marker")
					}
					w := cutFixture(plan.Markers[archivedMarkers-1].RequestID, ack)
					w.CompletedNS = ack + int64(archiveCutLimit) + 1
					return w, nil
				}}
			lastAck, err := sender.run(t.Context(), ledger, plan, 1_000_000_000, withVirtualWait)
			if lastAck != 0 || err == nil || !strings.Contains(err.Error(), tc.wantText) {
				t.Fatalf("run = %v, want %s", err, tc.wantText)
			}
			if calls != tc.calls {
				t.Fatalf("HTTP calls %d, want %d", calls, tc.calls)
			}
			if tc.name == "missed send" {
				var failure *Failure
				want := SendWindowDiagnostics{PrearmStartOffsetNS: -int64(sendPrearmMax),
					IntentFsyncNS: ledger.sendDelay, DeviationNS: int64(sendDeviation) + 1}
				if !errors.As(err, &failure) || failure.SendWindow == nil || *failure.SendWindow != want || !failure.SendWindow.Valid() {
					t.Fatalf("unexpected missed-window diagnostics: %+v", failure)
				}
			}
			x := ledger.report.Exchanges[len(ledger.report.Exchanges)-1]
			if x.Disposition() != tc.last || len(ledger.report.Witnesses) != 0 {
				t.Fatalf("last exchange = %+v, witnesses = %v", x, ledger.report.Witnesses)
			}
		})
	}
}

func TestMarkerPlanIsStableAndRejectsPayloadDrift(t *testing.T) {
	p, _ := markerFixture(t)
	first, err := p.Digest()
	if err != nil {
		t.Fatal(err)
	}
	another, err := NewPlan(p.Fixture)
	if err != nil {
		t.Fatal(err)
	}
	second, err := another.Digest()
	if err != nil || first != second || another.Markers[14].OffsetNS != int64(70*time.Second) {
		t.Fatalf("unstable planned IDs or schedule: %s, %s, %v", first, second, err)
	}
	another.Markers[7].Request = json.RawMessage(`{"workflow_id":"another"}`)
	if _, err := another.Digest(); err == nil {
		t.Fatal("mutation escaped the plan binding")
	}
}

func TestMarkerPrearmAbsorbsFsyncAndFollowsM14Action(t *testing.T) {
	plan, ledger := markerFixture(t)
	const origin = int64(time.Second)
	const tokenDelay = int64(20 * time.Millisecond)
	ledger.sendDelay = int64(150 * time.Millisecond)
	calls, completedActions := 0, 0
	var freezeEnd int64
	client := &http.Client{Transport: roundTrip(func(req *http.Request) (*http.Response, error) {
		marker := plan.Markers[calls]
		at := origin + marker.OffsetNS
		if len(ledger.report.Exchanges) != calls+1 {
			t.Fatalf("M%02d sent without one durable intent: %+v", marker.Sequence, ledger.report.Exchanges)
		}
		x := ledger.report.Exchanges[calls]
		if x.Operation.RequestID != req.Header.Get("X-Request-ID") || x.Operation.ScheduledNS != at ||
			x.SendRecordedNS < at-int64(sendPrearmMax) || x.SendSynced-x.SendRecordedNS != ledger.sendDelay ||
			x.SendSynced > ledger.ns || ledger.ns != at || x.Outcome != nil || calls != completedActions {
			t.Fatalf("M%02d did not send at its fixed slot after intent sync: %+v at %d", marker.Sequence, x, ledger.ns)
		}
		if calls > 0 && x.SendRecordedNS < ledger.report.Exchanges[calls-1].OutcomeSync {
			t.Fatalf("M%02d overlapped the previous marker", marker.Sequence)
		}
		if marker.Sequence == markerCount && x.SendRecordedNS != freezeEnd+tokenDelay {
			t.Fatalf("M15 pre-armed before M14 completed: intent %d, freeze %d", x.SendRecordedNS, freezeEnd)
		}
		calls++
		return &http.Response{StatusCode: http.StatusCreated,
			Body: io.NopCloser(strings.NewReader(createdBody(plan.Fixture, marker))), Request: req}, nil
	})}
	sender := Sender{Client: client, SourceURL: "http://fixture.example",
		BearerToken: func(context.Context) (string, error) {
			at := origin + plan.Markers[calls].OffsetNS
			if len(ledger.report.Exchanges) != calls || completedActions != calls ||
				ledger.ns != max(at-int64(sendPrearmMax), freezeEnd) {
				t.Fatalf("M%02d token fetch began outside its pre-arm slot: %d", calls+1, ledger.ns)
			}
			ledger.ns += tokenDelay
			return "fixture", nil
		},
		PlaceCut: func(_ context.Context, ack int64) (restoreledger.Witness, error) {
			w := cutFixture(plan.Markers[archivedMarkers-1].RequestID, ack)
			ledger.ns = w.CompletedNS
			return w, nil
		},
		AfterMarker: func(_ context.Context, sequence int, ack int64) error {
			last := ledger.report.Exchanges[sequence-1]
			if sequence != calls || len(ledger.report.Exchanges) != calls || !last.Acked() ||
				last.Outcome.SentNS < last.SendSynced || last.OutcomeSync != ack {
				t.Fatalf("M%02d hook ran before the send and durable outcome: %+v", sequence, last)
			}
			if sequence == markerCount-1 {
				freezeEnd = origin + plan.Markers[markerCount-1].OffsetNS - int64(250*time.Millisecond)
				ledger.ns = freezeEnd
			}
			completedActions++
			return nil
		}}
	lastAck, err := sender.run(t.Context(), ledger, plan, origin, withVirtualWait)
	if err != nil || calls != markerCount || completedActions != markerCount ||
		lastAck != ledger.report.Exchanges[markerCount-1].OutcomeSync {
		t.Fatalf("prearmed run did not complete: sends=%d actions=%d: %v", calls, completedActions, err)
	}
	ledger.report.Sealed = true
	if err := Verify(plan, origin, ledger.report); err != nil {
		t.Fatal(err)
	}
}

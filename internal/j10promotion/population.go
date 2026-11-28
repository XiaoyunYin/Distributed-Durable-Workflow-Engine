package j10promotion

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"durable-agent-execution-engine/internal/invariants"
	"durable-agent-execution-engine/internal/j7markers"
	"durable-agent-execution-engine/internal/restoreledger"
)

func (e evidence) reconcileMarkers(x exchanges, v *Verdict) error {
	defer sortVerdict(v)
	p, h, c := e.phases, e.journal.Header, e.policy.Cell
	z := e.visible
	if z.Schema != "j10.visibility.v1" || z.SystemID != p.SystemID || z.Timeline != p.Timeline || z.AtNS != p.PrewriteNS {
		return errors.New("promoted pre-write export was collected against another database or clock")
	}
	known := map[string]restoreledger.Exchange{}
	rows := map[string]Row{}
	for _, r := range z.Rows {
		if r.ID == "" || rows[r.ID].ID != "" {
			return errors.New("duplicated pre-write visibility identity")
		}
		rows[r.ID] = r
	}
	var origin, lastAck int64
	for i, m := range e.plan.Markers[:8] {
		s := x[m.RequestID]
		authority := h.Source
		if i == 7 {
			authority = h.Target
		}
		if !markerBinding(s, m, e.plan.Fixture, authority) {
			return fmt.Errorf("missing or unbound planned marker M%02d", i+1)
		}
		if i == 0 {
			origin = s.Operation.ScheduledNS
		}
		if s.Operation.ScheduledNS < p.Clock.AtNS || (i < 6 && s.Operation.ScheduledNS != origin+m.OffsetNS) ||
			(i < 7 && s.SendSynced >= p.KillNS) || (i == 7 && s.SendSynced < p.SwitchNS) {
			return errors.New("marker sends diverged from the scheduled low-load or gated endpoint")
		}
		if i == 6 {
			if (c.Cut == Plain && s.Operation.ScheduledNS != origin+m.OffsetNS) ||
				(c.stalled() && (s.Operation.ScheduledNS < max(lastAck, e.wal.GateClosedNS) ||
					s.Operation.ScheduledNS-lastAck > int64(time.Minute) || s.Operation.ScheduledNS < e.wal.Before.CompletedNS ||
					s.Operation.ScheduledNS > e.wal.Cut.StartedNS || p.KillNS-s.Operation.ScheduledNS > int64(2*time.Second))) {
				return errors.New("M07 does not bind the kill and stall schedule")
			}
		}
		if s.Outcome != nil && s.Disposition() != restoreledger.NotSent {
			if !withinDuration(s.Outcome.SentNS, s.Operation.ScheduledNS, ClockBound) {
				return errors.New("marker was offered outside its sealed cadence")
			}
		}
		ack := s.Acked() && (i == 7 || s.OutcomeSync < p.KillNS)
		if ack && !validMarkerAcknowledgment(s) {
			return errors.New("client acknowledgment missed its response or durability bound")
		}
		if i == 7 {
			if !ack || s.OutcomeSync > p.WriteNS || z.First.ID != m.WorkflowID ||
				!matchingRow(z.First, m, e.plan.Fixture, s.Outcome.PayloadHash) || rows[m.WorkflowID].ID != "" {
				return errors.New("first promoted write lacks a matching acknowledgment and readback")
			}
			continue
		}
		if i == 5 && e.wal.Healthy.StartedNS < s.OutcomeSync {
			return errors.New("healthy WAL reference predates the acknowledged baseline")
		}
		known[m.WorkflowID] = s
		if i < 6 && !ack {
			return fmt.Errorf("baseline M%02d not durably acknowledged before kill", i+1)
		}
		if ack {
			lastAck = max(lastAck, s.OutcomeSync)
			v.Acknowledged = append(v.Acknowledged, m.WorkflowID)
		}
		if i == 6 {
			if c.Cut == Plain && (!ack || p.KillNS-s.OutcomeSync > int64(2*time.Second)) {
				return errors.New("plain kill did not follow M07 durable acknowledgment")
			}
			if c.stalled() && c.Arm == Async && !ack {
				return errors.New("async stall did not retain its M07 acknowledgment")
			}
			if c.stalled() && c.Arm == Sync {
				if ack || e.wal.SyncWait != m.RequestID || !p.CutRequestOutstanding || p.KillNS-p.CutRequestObservedNS > int64(ClockBound) ||
					p.CutRequestObservedNS < e.wal.SyncWaitNS || p.CutRequestObservedNS > p.KillNS ||
					(s.Outcome != nil && (s.Outcome.SentNS > e.wal.SyncWaitNS || p.KillNS-s.Outcome.SentNS >= int64(time.Second))) ||
					s.Disposition() == restoreledger.NotSent || s.Disposition() == restoreledger.Rejected ||
					(s.Outcome != nil && s.Outcome.CompletedNS > 0 && s.Outcome.CompletedNS < p.KillNS) {
					return errors.New("sync stall did not witness M07 blocked at the primary kill")
				}
				v.InFlight = append(v.InFlight, m.RequestID)
			} else if p.CutRequestOutstanding || p.CutRequestObservedNS != 0 {
				return errors.New("unexpected in-flight cut marker")
			}
		}
		r, exists := rows[m.WorkflowID]
		if exists && !matchingRow(r, m, e.plan.Fixture, ackHash(s, ack)) {
			return errors.New("promoted pre-write rows changed an offered workflow identity")
		}
		switch {
		case ack:
			if !exists {
				if c.stalled() && i < 6 {
					return errors.New("replayed acknowledged baseline is absent before writer admission")
				}
				v.Missing = append(v.Missing, m.WorkflowID)
			}
		case s.Disposition() == restoreledger.Rejected:
			v.Rejected = append(v.Rejected, m.RequestID)
			if exists {
				return errors.New("rejected submission appeared on the promoted endpoint")
			}
		case s.Disposition() == restoreledger.NotSent:
			v.NotSent = append(v.NotSent, m.RequestID)
			if exists {
				return errors.New("not-sent submission appeared on the promoted endpoint")
			}
		default:
			v.Ambiguous = append(v.Ambiguous, m.RequestID)
			if exists {
				v.AmbiguousPresent = append(v.AmbiguousPresent, m.WorkflowID)
			}
		}
	}
	for id := range rows {
		if _, ok := known[id]; !ok {
			return errors.New("promoted pre-write export contains an unoffered workflow")
		}
	}
	if len(v.Missing) != 0 && (c.Arm == Sync || lsnValue(e.wal.Cut.PrimaryFlush) <= lsnValue(e.wal.Cut.Flush)) {
		return errors.New("acknowledged loss is forbidden for sync or lacks an async WAL gap")
	}
	rows[z.First.ID] = z.First
	return e.checkMarkerTrace(rows, v)
}
func markerBinding(s restoreledger.Exchange, m j7markers.Marker, f j7markers.Fixture, authority string) bool {
	o := s.Operation
	return o.Kind == restoreledger.Submit && o.Phase == "markers" && o.Authority == authority && o.Sequence == m.Sequence &&
		o.RequestID == m.RequestID && o.WorkflowID == m.WorkflowID && o.Namespace == f.Namespace && o.SubmissionKey == m.SubmissionKey &&
		o.RequestSHA256 == m.RequestSHA256 && s.SendSynced > 0 && o.ScheduledNS > 0
}
func validMarkerAcknowledgment(s restoreledger.Exchange) bool {
	return withinDuration(s.Outcome.SentNS, s.Operation.ScheduledNS, ClockBound) &&
		s.Outcome.CompletedNS-s.Outcome.SentNS <= int64(time.Second) && s.OutcomeSync-s.Outcome.CompletedNS <= int64(250*time.Millisecond) &&
		payloadHash(s.Outcome.PayloadHash)
}

func ackHash(x restoreledger.Exchange, ack bool) string {
	if ack {
		return x.Outcome.PayloadHash
	}
	return ""
}
func payloadHash(hash string) bool {
	v, ok := strings.CutPrefix(hash, "sub-v1:")
	return ok && restoreledger.IsSHA256(v)
}
func matchingRow(r Row, m j7markers.Marker, f j7markers.Fixture, hash string) bool {
	return r.ID == m.WorkflowID && r.Namespace == f.Namespace && r.Key == m.SubmissionKey && r.Version == 1 &&
		r.Definition == f.DefinitionID && payloadHash(r.Hash) && (hash == "" || r.Hash == hash)
}

type terminalRow struct {
	Row
	State    string `json:"state"`
	Revision int64  `json:"revision"`
}

func checkRawWorkflows(t invariants.Trace, namespace string) (map[string]terminalRow, error) {
	if err := invariants.SnapshotIntegrity(t); err != nil {
		return nil, err
	}
	raw := make(map[string]terminalRow)
	for _, data := range t.Snapshot["engine.workflow_executions"].Rows {
		var r terminalRow
		if json.Unmarshal(data, &r) != nil || r.ID == "" {
			return nil, errors.New("invalid raw workflow row")
		}
		if r.Namespace != namespace {
			continue
		}
		if raw[r.ID].ID != "" {
			return nil, errors.New("duplicated raw workflow row")
		}
		raw[r.ID] = r
	}
	if len(raw) != len(t.Workflows) || len(raw) != len(t.Submissions) {
		return nil, errors.New("workflow and submission projections differ from raw inventory")
	}
	seen := map[string]bool{}
	for _, w := range t.Workflows {
		r := raw[w.WorkflowID]
		if seen[w.WorkflowID] || r.ID == "" || r.State != w.State || r.Revision != w.Revision {
			return nil, errors.New("workflow projection differs from raw row")
		}
		seen[w.WorkflowID] = true
	}
	seen = map[string]bool{}
	for _, s := range t.Submissions {
		r := raw[s.WorkflowID]
		if seen[s.WorkflowID] || r.ID == "" || s.Hash != r.Hash || s.Key != r.Key || s.Namespace != r.Namespace {
			return nil, errors.New("submission projection differs from raw row")
		}
		seen[s.WorkflowID] = true
	}
	return raw, errors.Join(checkRawHistory(t, raw), checkRawResults(t, raw))
}

type historyRow struct {
	WorkflowID string `json:"workflow_id"`
	Revision   int64  `json:"revision"`
	ActorKind  string `json:"actor_kind"`
	Epoch      *int64 `json:"scheduler_epoch"`
	OldState   string `json:"old_state"`
	NewState   string `json:"new_state"`
	Reason     string `json:"reason"`
}

func checkRawHistory(t invariants.Trace, workflows map[string]terminalRow) error {
	type key struct {
		id       string
		revision int64
	}
	expected := map[key]historyRow{}
	for _, item := range t.Snapshot["engine.transition_history"].Rows {
		var row historyRow
		if err := json.Unmarshal(item, &row); err != nil || row.WorkflowID == "" {
			return errors.New("invalid raw history row")
		}
		if workflows[row.WorkflowID].ID == "" {
			continue
		}
		k := key{row.WorkflowID, row.Revision}
		if _, ok := expected[k]; ok {
			return errors.New("duplicated raw history row")
		}
		expected[k] = row
	}
	for _, p := range t.History {
		k := key{p.WorkflowID, p.Revision}
		r, ok := expected[k]
		epochsMatch := (p.SchedulerEpoch == nil && r.Epoch == nil) || (p.SchedulerEpoch != nil && r.Epoch != nil && *p.SchedulerEpoch == *r.Epoch)
		if !ok || !epochsMatch || p.ActorKind != r.ActorKind || p.OldState != r.OldState || p.NewState != r.NewState || p.Reason != r.Reason {
			return errors.New("history projection differs from raw row")
		}
		delete(expected, k)
	}
	if len(expected) != 0 {
		return errors.New("history projection omits raw rows")
	}
	return nil
}

type resultRow struct {
	ID        string          `json:"workflow_id"`
	Node      string          `json:"node_id"`
	Iteration int             `json:"iteration"`
	Result    json.RawMessage `json:"accepted_result"`
}

func checkRawResults(t invariants.Trace, workflows map[string]terminalRow) error {
	found := map[invariants.AcceptedResult]bool{}
	for _, item := range t.Snapshot["engine.node_instances"].Rows {
		var row resultRow
		if err := json.Unmarshal(item, &row); err != nil || row.ID == "" {
			return errors.New("invalid raw node row")
		}
		if workflows[row.ID].ID == "" || len(row.Result) == 0 || bytes.Equal(row.Result, []byte("null")) {
			continue
		}
		r := invariants.AcceptedResult{WorkflowID: row.ID, NodeID: row.Node, Iteration: row.Iteration, Accepted: true}
		if found[r] {
			return errors.New("duplicated raw accepted result")
		}
		found[r] = true
	}
	for _, r := range t.Results {
		if !found[r] {
			return errors.New("accepted result projection differs from raw node")
		}
		delete(found, r)
	}
	if len(found) != 0 {
		return errors.New("accepted result projection omits raw nodes")
	}
	return nil
}

func (e evidence) checkMarkerTrace(wanted map[string]Row, v *Verdict) error {
	t := e.engine.Markers
	if e.engine.Schema != "j10.engine.v1" {
		return errors.New("unsupported J10 engine observation")
	}
	raw, err := checkRawWorkflows(t, e.plan.Fixture.Namespace)
	if err != nil {
		return err
	}
	for id, r := range wanted {
		if raw[id].ID == "" {
			return fmt.Errorf("SURVIVOR_MISSING: %s", id)
		}
		if raw[id].Row != r || raw[id].State != "SUCCEEDED" {
			return errors.New("terminal marker identity or state differs from the pre-write witness")
		}
	}
	if len(raw) != len(wanted) {
		return errors.New("terminal marker export contains an unregistered workflow")
	}
	echoes := map[string]json.RawMessage{}
	for _, item := range t.Snapshot["engine.node_instances"].Rows {
		var row resultRow
		if json.Unmarshal(item, &row) != nil || row.ID == "" {
			return errors.New("invalid terminal node row")
		}
		if raw[row.ID].ID == "" {
			continue
		}
		if row.Node == "pure.echo" && row.Iteration == 0 {
			if _, dup := echoes[row.ID]; dup {
				return errors.New("duplicate accepted marker activity")
			}
			echoes[row.ID] = row.Result
		}
	}
	for _, m := range e.plan.Markers[:8] {
		if _, exists := wanted[m.WorkflowID]; exists && !sameJSON(echoes[m.WorkflowID], m.ExpectedOutput) {
			return fmt.Errorf("terminal marker %s did not return its echo value", m.WorkflowID)
		}
	}
	v.MarkerCheck = invariants.Check(t)
	return nil
}
func sameJSON(a, b []byte) bool {
	var x, y any
	if json.Unmarshal(a, &x) != nil || json.Unmarshal(b, &y) != nil {
		return false
	}
	xr, _ := json.Marshal(x)
	yr, _ := json.Marshal(y)
	return bytes.Equal(xr, yr)
}

func (e evidence) checkProbeTrace() (invariants.Verdict, error) {
	t := e.engine.Probe
	scope := e.fences.Source.Scope
	raw, err := checkRawWorkflows(t, scope.Namespace)
	if err != nil {
		return invariants.Verdict{}, err
	}
	w := raw[scope.Workflow]
	if w.ID == "" || w.Namespace != scope.Namespace || w.Revision < e.fences.Fresh.After.Revision ||
		scope.Namespace == e.plan.Fixture.Namespace {
		return invariants.Verdict{}, errors.New("probe checker export does not bind the observed lease workflow")
	}
	expected := 1
	if e.effects.Trial != nil {
		effect := e.effects.Trial.Original.Receipt.WorkflowID
		if raw[effect].ID == "" || effect == scope.Workflow {
			return invariants.Verdict{}, errors.New("effect trial has no distinct engine workflow")
		}
		expected++
	}
	if len(raw) != expected {
		return invariants.Verdict{}, errors.New("probe checker received an unexpected scope")
	}
	return invariants.Check(t), nil
}

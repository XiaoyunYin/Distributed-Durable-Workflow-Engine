package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"

	"durable-agent-execution-engine/internal/j7markers"
	"durable-agent-execution-engine/internal/restoreledger"
)

const controllerFailureFile = "controller-failure.json"

var markerFailureAuthority = regexp.MustCompile(`^j7-[0-9]{1,20}-1-(q1|r[123])-source-db$`)

type controllerFailure struct {
	Schema        string                           `json:"schema"`
	Phase         string                           `json:"phase"`
	Action        string                           `json:"action"`
	Sequence      int                              `json:"sequence"`
	Authority     string                           `json:"authority"`
	Class         string                           `json:"error_class"`
	HTTPStatus    int                              `json:"http_status,omitempty"`
	EngineCode    string                           `json:"engine_error_code,omitempty"`
	Check         string                           `json:"check,omitempty"`
	SinkShape     *sinkFailureShape                `json:"sink_shape,omitempty"`
	Reason        string                           `json:"reason,omitempty"`
	SendWindow    *j7markers.SendWindowDiagnostics `json:"send_window,omitempty"`
	RestoreTarget *restoreTargetDiagnostic         `json:"restore_target,omitempty"`
	*WriterFreezeDiagnostics
}

func retainControllerFailure(dir string, step drillStep, cause error) error {
	f := controllerFailure{Schema: "j7.controller-failure.v1", Phase: string(step), Action: "run", Authority: "controller"}
	var marker *j7markers.Failure
	var sink *sinkCheckFailure
	var freeze *sourceWriterFreezeTimeout
	var restore *restoreTargetFailure
	switch {
	case step == stepRestore && errors.As(cause, &restore):
		f.Action, f.Class, f.Reason = "await-replay", "restore", restore.reason
		f.RestoreTarget = &restore.target
	case step == stepMarkers && errors.As(cause, &freeze):
		f.Action, f.Sequence = sourceWriterFreezeAction, sourceWriterFreezeMarker
		f.Class, f.Reason = "timeout", sourceWriterFreezeReason
		f.WriterFreezeDiagnostics = &freeze.diagnostics
	case errors.As(cause, &sink):
		f.Class, f.Check, f.SinkShape = "validation", sink.Check, &sink.Shape
	case errors.As(cause, &marker):
		f.Phase, f.Action = "markers", "submit"
		f.Sequence, f.Authority, f.Class = marker.Sequence, marker.Authority, marker.Class
		f.HTTPStatus, f.EngineCode = marker.HTTPStatus, marker.EngineCode
		if marker.SendWindow != nil {
			f.Reason, f.SendWindow = j7markers.MissedSendWindow, marker.SendWindow
		}
	case errors.Is(cause, context.DeadlineExceeded):
		f.Class = "timeout"
	case errors.Is(cause, context.Canceled):
		f.Class = "context_cancelled"
	case step == stepLedger || step == stepSeal:
		f.Class = "ledger"
	default:
		f.Class = "validation"
	}
	if err := checkedEvidenceDir(dir); err != nil {
		return err
	}
	if err := validateControllerFailure(f); err != nil {
		return err
	}
	raw, err := json.Marshal(f)
	if err != nil {
		return err
	}
	return publishStageReceipt(dir, filepath.Join(dir, controllerFailureFile), append(raw, '\n'))
}

func validateControllerFailure(f controllerFailure) error {
	if f.Schema != "j7.controller-failure.v1" ||
		!slices.Contains([]string{"dial", "tls", "http_status", "decode", "timeout", "context_cancelled", "ledger", "validation", "restore"}, f.Class) {
		return errors.New("invalid J7 controller failure receipt")
	}
	switch {
	case f.Phase == "markers" && f.Action == "submit":
		if f.Sequence < 1 || f.Sequence > 15 || !markerFailureAuthority.MatchString(f.Authority) {
			return errors.New("invalid J7 marker failure identity")
		}
	case f.Action == sourceWriterFreezeAction:
		if f.Phase != string(stepMarkers) || f.Sequence != sourceWriterFreezeMarker || f.Authority != "controller" ||
			f.Class != "timeout" || f.Reason != sourceWriterFreezeReason || f.HTTPStatus != 0 {
			return errors.New("invalid J7 source writer freeze receipt")
		}
	case f.Action == "await-replay":
		if f.Phase != string(stepRestore) || f.Sequence != 0 || f.Authority != "controller" ||
			f.Class != "restore" || f.HTTPStatus != 0 || f.RestoreTarget == nil || !f.RestoreTarget.valid() ||
			!slices.Contains([]string{restoreTargetExited, restoreTargetReplayFailed, restoreTargetNotReady}, f.Reason) {
			return errors.New("invalid J7 restore target receipt")
		}
	case slices.Contains(drillSequence, drillStep(f.Phase)) && f.Action == "run":
		if f.Authority != "controller" || f.Sequence != 0 || f.HTTPStatus != 0 {
			return errors.New("invalid J7 controller step identity")
		}
	default:
		return errors.New("invalid J7 controller failure phase or action")
	}
	switch f.Reason {
	case sourceWriterFreezeReason:
		if f.Action != sourceWriterFreezeAction || f.WriterFreezeDiagnostics == nil || !f.WriterFreezeDiagnostics.valid() {
			return errors.New("invalid J7 source writer freeze diagnostics")
		}
	case j7markers.MissedSendWindow:
		if f.Phase != "markers" || f.Action != "submit" || (f.Class != "timeout" && f.Class != "context_cancelled") ||
			f.HTTPStatus != 0 || f.SendWindow == nil || !f.SendWindow.Valid() {
			return errors.New("invalid J7 missed send window diagnostics")
		}
	default:
		if f.Action != "await-replay" && f.Reason != "" {
			return errors.New("invalid J7 controller failure reason")
		}
	}
	if f.Reason != sourceWriterFreezeReason && f.WriterFreezeDiagnostics != nil ||
		f.Reason != j7markers.MissedSendWindow && f.SendWindow != nil {
		return errors.New("invalid J7 controller failure diagnostics")
	}
	if f.Action != "await-replay" && (f.Class == "restore" || f.RestoreTarget != nil) {
		return errors.New("restore target diagnostics require a J7 replay failure")
	}
	hasStatus := f.HTTPStatus >= 100 && f.HTTPStatus <= 599
	if (f.HTTPStatus != 0 && !hasStatus) || (f.Class == "http_status" && !hasStatus) ||
		(f.EngineCode != "" && (!hasStatus || f.HTTPStatus == http.StatusCreated || !j7markers.SubmitErrorCodeAllowed(f.EngineCode))) {
		return errors.New("invalid J7 controller failure response")
	}
	if f.Check != "" || f.SinkShape != nil {
		if f.Class != "validation" || f.Action != "run" ||
			(f.Phase != string(stepMarkers) && f.Phase != string(stepOrphan)) ||
			!validSinkFailureShape(f.Check, f.SinkShape) {
			return errors.New("invalid J7 controller sink check")
		}
	}
	return nil
}

func checkedControllerFailure(raw []byte) error {
	var f controllerFailure
	if evidenceJSON(raw, &f) != nil || validateControllerFailure(f) != nil {
		return errors.New("unpublishable J7 controller failure receipt")
	}
	// Compare the exact writer encoding so a duplicate field cannot smuggle
	// a credential into otherwise valid bytes retained or printed verbatim.
	canonical, err := json.Marshal(f)
	if err != nil || !bytes.Equal(raw, append(canonical, '\n')) {
		return errors.New("noncanonical J7 controller failure receipt")
	}
	return nil
}

// Keep a linked receipt byte-identical in the private bundle, public bundle
// and job log. Older stage receipts have no controller link.
func linkedControllerFailure(r stageFailure, read func() ([]byte, error)) ([]byte, error) {
	raw, err := read()
	if r.ControllerFailureSHA == "" && errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil || checkedControllerFailure(raw) != nil || restoreledger.SHA256(raw) != r.ControllerFailureSHA {
		return nil, errors.New("invalid J7 stage-to-controller failure binding")
	}
	return raw, nil
}

package transport

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"durable-agent-execution-engine/internal/j6"
	"durable-agent-execution-engine/internal/state"
)

const j6DeliveryTimeout = time.Second

// J6TaskBroker delivers a task to its static slot. The relay still owns outbox
// finalization. The slot observes that commit separately before execution.
type J6TaskBroker struct {
	slots  [4]string
	token  string
	client *http.Client
}

var _ Broker = (*J6TaskBroker)(nil)

func NewJ6TaskBroker(slots [4]string, token string) (*J6TaskBroker, error) {
	if token == "" || strings.ContainsAny(token, " \t\r\n") {
		return nil, errors.New("J6 delivery bearer token is required")
	}
	for slot, endpoint := range slots {
		u, err := url.Parse(endpoint)
		if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") ||
			u.User != nil || u.Fragment != "" || u.RawQuery != "" || (u.Path != "" && u.Path != "/") {
			return nil, fmt.Errorf("invalid J6 slot %d endpoint", slot)
		}
		slots[slot] = strings.TrimSuffix(endpoint, "/")
	}
	return &J6TaskBroker{slots: slots, token: token, client: &http.Client{
		Transport: &http.Transport{},
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}}, nil
}

func (b *J6TaskBroker) Publish(parent context.Context, event state.OutboxEvent) error {
	ctx, cancel := context.WithTimeout(parent, j6DeliveryTimeout)
	defer cancel()
	if event.Topic != state.TaskTopic || !j6.TaskEvent(event.EventType) {
		return errors.New("J6 direct broker accepts only task notices")
	}
	lane, err := j6.Lane(event.EventID)
	if err != nil {
		return err
	}
	notice := j6.Notice{DeliveryID: j6.DirectDeliveryID(event.EventID, event.ClaimOwner, event.RelayAttempts), Transport: "pg", EventID: event.EventID,
		EventType: event.EventType, Lane: lane, Slot: lane / 2, RelayOwner: event.ClaimOwner,
		RelayAttempt: event.RelayAttempts}
	if err := notice.Validate(); err != nil {
		return err
	}
	var attempt j6.Attempt
	if err := json.Unmarshal(event.Payload, &attempt); err != nil {
		return fmt.Errorf("decode J6 task attempt: %w", err)
	}
	if attempt.WorkflowID == "" || attempt.WorkflowID != event.WorkflowID || attempt.NodeID == "" ||
		attempt.Iteration < 0 || attempt.AttemptNumber <= 0 {
		return errors.New("invalid J6 outbox attempt identity")
	}
	body, err := json.Marshal(notice)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, b.slots[notice.Slot]+"/j6/deliver", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+b.token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := b.client.Do(req)
	if err != nil {
		return fmt.Errorf("J6 slot %d delivery: %w", notice.Slot, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("J6 slot %d rejected delivery (HTTP %d)", notice.Slot, resp.StatusCode)
	}
	var permit j6.Permit
	const maxPermitBytes = 8192
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxPermitBytes+1))
	if err != nil {
		return err
	}
	if len(raw) > maxPermitBytes || json.Unmarshal(raw, &permit) != nil {
		return errors.New("invalid J6 slot permit response")
	}
	if permit.PermitID == "" || permit.Binding.Notice != notice || permit.Binding.Attempt != attempt ||
		permit.Binding.WorkerID == "" {
		return errors.New("J6 slot permit does not match the delivery")
	}
	switch permit.Binding.Disposition {
	case j6.Claimed:
		if permit.Binding.RequestID == "" || !validJ6TokenHash(permit.Binding.TokenSHA256) {
			return errors.New("J6 slot permit is missing claim evidence")
		}
	case j6.Duplicate, j6.Stale:
		if permit.Binding.RequestID != "" || permit.Binding.TokenSHA256 != "" {
			return errors.New("J6 duplicate permit includes new-claim evidence")
		}
	default:
		return errors.New("J6 slot permit has an unknown disposition")
	}
	return ctx.Err()
}

func validJ6TokenHash(value string) bool {
	return len(value) == 64 && strings.Trim(value, "0123456789abcdef") == ""
}

func (b *J6TaskBroker) Close() error {
	b.client.CloseIdleConnections()
	return nil
}

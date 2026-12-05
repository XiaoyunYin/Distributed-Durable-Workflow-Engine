package j6

import (
	"fmt"

	"github.com/google/uuid"
)

const (
	Claimed   = "CLAIMED"
	Duplicate = "DUPLICATE_ALREADY_CLAIMED"
	Stale     = "STALE_SUPERSEDED"
)

func TaskEvent(eventType string) bool {
	return eventType == "attempt.dispatch" || eventType == "attempt.redispatch"
}

type Attempt struct {
	WorkflowID    string `json:"workflow_id"`
	NodeID        string `json:"node_id"`
	Iteration     int    `json:"iteration"`
	AttemptNumber int64  `json:"attempt_number"`
}

type Notice struct {
	DeliveryID   string `json:"delivery_id"`
	Transport    string `json:"transport"`
	EventID      string `json:"event_id"`
	EventType    string `json:"event_type"`
	Lane         int    `json:"lane"`
	Slot         int    `json:"slot"`
	Offset       *int64 `json:"offset,omitempty"`
	RelayOwner   string `json:"relay_owner,omitempty"`
	RelayAttempt int    `json:"relay_attempt,omitempty"`
}

// DirectDeliveryID derives the invocation identity from the durable relay
// claim. The relay and independent reader can reconstruct it from that try.
func DirectDeliveryID(eventID, owner string, attempt int) string {
	return uuid.NewSHA1(uuid.NameSpaceOID, []byte(fmt.Sprintf("j6/pg/%s/%s/%d", eventID, owner, attempt))).String()
}

func (n Notice) Validate() error {
	if n.DeliveryID == "" || !TaskEvent(n.EventType) || n.Slot != n.Lane/2 {
		return fmt.Errorf("invalid J6 task delivery identity")
	}
	if err := CheckKafkaPartition(n.EventID, n.Lane); err != nil {
		return err
	}
	switch n.Transport {
	case "kafka":
		if n.Offset != nil && *n.Offset >= 0 && n.RelayOwner == "" && n.RelayAttempt == 0 {
			return nil
		}
	case "pg":
		if n.Offset == nil && n.RelayOwner != "" && n.RelayAttempt > 0 {
			return nil
		}
	}
	return fmt.Errorf("invalid J6 task delivery position")
}

type PermitBinding struct {
	Notice
	Attempt
	Disposition string `json:"disposition"`
	WorkerID    string `json:"worker_id"`
	RequestID   string `json:"claim_request_id,omitempty"`
	TokenSHA256 string `json:"claim_token_sha256,omitempty"`
}

type Permit struct {
	PermitID string        `json:"permit_id"`
	Binding  PermitBinding `json:"binding"`
}

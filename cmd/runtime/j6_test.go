package main

import (
	"testing"

	"durable-agent-execution-engine/internal/state"
	"durable-agent-execution-engine/internal/transport"
)

func TestJ6RelayUnsetEquivalence(t *testing.T) {
	t.Setenv("RUNTIME_J6_RELAY_SCOPE", "")
	t.Setenv("RUNTIME_J6_TASK_TRANSPORT", "")
	t.Setenv("RUNTIME_J6_CLAIM_BEFORE_ACK", "")
	t.Setenv("RUNTIME_J6_CONFIG", "unused-legacy-path")
	config, err := loadJ6RelayConfig(true, true)
	if err != nil {
		t.Fatal(err)
	}
	var relay transport.RelayConfig
	config.configureRelay(&relay)
	broker, err := config.broker([]string{"127.0.0.1:9092"})
	if err != nil {
		t.Fatal(err)
	}
	defer broker.Close()
	if _, ok := broker.(*transport.KafkaBroker); !ok || relay.TopicScope != "" || relay.TraceScopedPass != nil {
		t.Fatalf("unset J6 changed the Kafka relay: %T %+v", broker, relay)
	}
}

func TestJ6RelaySelection(t *testing.T) {
	for _, tc := range []struct {
		name, arm, scope, witness, topic string
		role, repaired, direct, reject   bool
	}{
		{"direct", "pg", "task", "1", state.TaskTopic, true, true, true, false},
		{"kafka", "kafka", "task", "1", state.TaskTopic, true, true, false, false},
		{"events_on_pg_arm", "pg", "event", "1", state.EventTopic, true, true, false, false},
		{"no_witness", "pg", "task", "", "", true, true, false, true},
		{"legacy_loop", "pg", "task", "1", "", true, false, false, true},
		{"wrong_role", "pg", "task", "1", "", false, true, false, true},
		{"invalid_scope", "pg", "other", "1", "", true, true, false, true},
		{"invalid_arm", "other", "task", "1", "", true, true, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("RUNTIME_J6_RELAY_SCOPE", tc.scope)
			t.Setenv("RUNTIME_J6_TASK_TRANSPORT", tc.arm)
			t.Setenv("RUNTIME_J6_CLAIM_BEFORE_ACK", tc.witness)
			config, err := loadJ6RelayConfig(tc.role, tc.repaired)
			if tc.reject {
				if err == nil {
					t.Fatal("J6 admitted invalid relay mode")
				}
				return
			}
			var relay transport.RelayConfig
			config.configureRelay(&relay)
			if err != nil || relay.TopicScope != tc.topic || relay.TraceScopedPass == nil || config.direct() != tc.direct {
				t.Fatalf("J6 did not select the registered relay role: %+v %v", config, err)
			}
		})
	}
}

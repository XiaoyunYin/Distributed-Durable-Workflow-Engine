package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"

	"durable-agent-execution-engine/internal/state"
	"durable-agent-execution-engine/internal/transport"
)

type j6RelayConfig struct {
	arm, topic string
}

func emitJ6Settings(component string, settings any) {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	logger.Info("j6 effective settings", "component", component, "settings", settings)
}

func loadJ6RelayConfig(relay, repaired bool) (j6RelayConfig, error) {
	scope := os.Getenv("RUNTIME_J6_RELAY_SCOPE")
	arm := os.Getenv("RUNTIME_J6_TASK_TRANSPORT")
	if scope == "" && arm == "" {
		return j6RelayConfig{}, nil
	}
	if !relay || !repaired || os.Getenv("RUNTIME_J6_CLAIM_BEFORE_ACK") != "1" {
		return j6RelayConfig{}, errors.New("J6 relay mode requires the repaired relay and claim witness")
	}
	if arm != "kafka" && arm != "pg" {
		return j6RelayConfig{}, errors.New("J6 task transport must be kafka or pg in a scoped relay")
	}
	switch scope {
	case "task":
		return j6RelayConfig{arm: arm, topic: state.TaskTopic}, nil
	case "event":
		return j6RelayConfig{arm: arm, topic: state.EventTopic}, nil
	default:
		return j6RelayConfig{}, errors.New("J6 relay scope must be task or event")
	}
}

func (c j6RelayConfig) direct() bool { return c.arm == "pg" && c.topic == state.TaskTopic }

func (c j6RelayConfig) broker(brokers []string) (transport.Broker, error) {
	if !c.direct() {
		return newKafkaBroker(brokers, transport.DefaultTopic)
	}
	raw, err := os.ReadFile(os.Getenv("RUNTIME_J6_CONFIG"))
	if err != nil {
		return nil, fmt.Errorf("load J6 direct relay configuration: %w", err)
	}
	var config struct {
		Slots     []string `json:"slots"`
		TokenFile string   `json:"delivery_token_file"`
	}
	if err := json.Unmarshal(raw, &config); err != nil || len(config.Slots) != 4 {
		return nil, errors.New("J6 direct relay configuration requires four slot endpoints")
	}
	token, err := os.ReadFile(config.TokenFile)
	if err != nil {
		return nil, fmt.Errorf("load J6 direct relay token: %w", err)
	}
	return transport.NewJ6TaskBroker([4]string(config.Slots), strings.TrimSpace(string(token)))
}

func (c j6RelayConfig) configureRelay(config *transport.RelayConfig) {
	if c.topic == "" {
		return
	}
	config.TopicScope = c.topic
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	config.TraceScopedPass = func(row transport.ScopedRelayTrace) {
		logger.Info("j6 relay", "trace", row)
	}
}

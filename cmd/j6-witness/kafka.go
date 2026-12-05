package main

import (
	"github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/sasl/plain"
)

// The broker account used here has topic Read/Describe and group Describe,
// with no permission to produce, alter topics, or commit consumer offsets.
func readOnlyKafkaTransport(c config) (*kafka.Transport, error) {
	tls, err := tlsConfig(c.KafkaCAFile)
	if err != nil {
		return nil, err
	}
	user, err := secret(c.KafkaUserFile)
	if err != nil {
		return nil, err
	}
	pass, err := secret(c.KafkaPasswordFile)
	if err != nil {
		return nil, err
	}
	return &kafka.Transport{TLS: tls, SASL: plain.Mechanism{Username: user, Password: pass}, ClientID: "j6-witness"}, nil
}

package j9aharness

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"time"

	"github.com/segmentio/kafka-go"
)

type PartitionCut struct {
	Topic     string `json:"topic"`
	Partition int    `json:"partition"`
	First     int64  `json:"first"`
	End       int64  `json:"end"`
}

// BrokerCut reads leader offsets and, at closeout, all available messages
// directly from each partition. It creates no consumer group or offset commits.
func BrokerCut(ctx context.Context, endpoint string, topics []string, read bool) ([]PartitionCut, []BrokerRecord, error) {
	dialer := &kafka.Dialer{Timeout: 5 * time.Second}
	client := &kafka.Client{Addr: kafka.TCP(endpoint), Timeout: 10 * time.Second}
	meta, err := client.Metadata(ctx, &kafka.MetadataRequest{Topics: topics})
	if err != nil {
		return nil, nil, err
	}
	if len(meta.Topics) != len(topics) {
		return nil, nil, errors.New("Kafka metadata differs from seeded topics")
	}
	var cuts []PartitionCut
	var records []BrokerRecord
	for _, topic := range meta.Topics {
		if topic.Error != nil || !slices.Contains(topics, topic.Name) || len(topic.Partitions) == 0 {
			return nil, nil, fmt.Errorf("unexpected Kafka metadata for %q", topic.Name)
		}
		for _, partition := range topic.Partitions {
			if partition.Error != nil {
				return nil, nil, partition.Error
			}
			cut, copies, err := readPartition(ctx, dialer, endpoint, topic.Name, partition.ID, read)
			if err != nil {
				return nil, nil, err
			}
			cuts, records = append(cuts, cut), append(records, copies...)
		}
	}
	return cuts, records, nil
}

func readPartition(ctx context.Context, dialer *kafka.Dialer, endpoint, topic string, partition int, read bool) (PartitionCut, []BrokerRecord, error) {
	conn, err := dialer.DialLeader(ctx, "tcp", endpoint, topic, partition)
	if err != nil {
		return PartitionCut{}, nil, err
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(15 * time.Second)); err != nil {
		return PartitionCut{}, nil, err
	}
	first, end, err := conn.ReadOffsets()
	if err != nil {
		return PartitionCut{}, nil, err
	}
	cut := PartitionCut{topic, partition, first, end}
	if first != 0 || (!read && end != 0) || end > FixtureRows*4 {
		return cut, nil, errors.New("seeded Kafka partition is not fresh or its witness is oversized")
	}
	if !read || end == 0 {
		return cut, nil, nil
	}
	if _, err := conn.Seek(first, io.SeekStart); err != nil {
		return cut, nil, err
	}
	var records []BrokerRecord
	for offset := first; offset < end; {
		batch := conn.ReadBatch(1, 4<<20)
		for offset < end {
			msg, err := batch.ReadMessage()
			if err == io.EOF {
				break
			}
			if err != nil {
				_ = batch.Close()
				return cut, nil, err
			}
			record, err := brokerMessage(msg, topic, partition, offset)
			if err != nil {
				_ = batch.Close()
				return cut, nil, err
			}
			records = append(records, record)
			offset++
		}
		if err := batch.Close(); err != nil {
			return cut, nil, err
		}
	}
	return cut, records, nil
}

func brokerMessage(msg kafka.Message, topic string, partition int, offset int64) (BrokerRecord, error) {
	h := map[string]string{}
	for _, entry := range msg.Headers {
		h[entry.Key] = string(entry.Value)
	}
	if h["event-id"] == "" || h["event-id"] != string(msg.Key) || msg.Offset != offset || h["event-type"] == "" {
		return BrokerRecord{}, errors.New("broker witness lacks expected identity, type, key or offset")
	}
	digest, err := payloadDigest(msg.Value)
	return BrokerRecord{h["event-id"], h["event-type"], topic, digest, partition, offset}, err
}

package main

import (
	"context"
	"encoding/base64"
	"errors"
	"maps"
	"time"

	"durable-agent-execution-engine/internal/state"
	"durable-agent-execution-engine/internal/transport"
	"github.com/segmentio/kafka-go"
	"github.com/twmb/franz-go/pkg/kmsg"
)

type brokerRewind struct {
	Topic     string `json:"topic"`
	Group     string `json:"group"`
	Partition int    `json:"partition"`
	Previous  int64  `json:"previous_offset"`
	Restored  int64  `json:"restored_offset"`
}
type retainedBroker struct {
	Source   kafkaSnapshot  `json:"source"`
	Reopened kafkaSnapshot  `json:"reopened"`
	Final    kafkaSnapshot  `json:"final"`
	Rewinds  []brokerRewind `json:"rewinds"`
	Stop     *kafkaSnapshot `json:"stop,omitempty"`
}

func (d *promotionCell) openBroker() (*j7BrokerClient, error) {
	return openJ7Broker((kafkaPlacement{Port: d.db.broker.HostPort}).hostEndpoint())
}
func (d *promotionCell) witnessSourceBroker(ctx context.Context) error {
	b, err := d.openBroker()
	if err != nil {
		return err
	}
	defer b.ids.Close()
	d.broker.Source, err = b.snapshot(ctx, d.h.now, false)
	return err
}
func brokerPartitions(s kafkaSnapshot) map[string]map[int]kafkaPartition {
	found := map[string]map[int]kafkaPartition{}
	for _, p := range s.Partitions {
		if found[p.Topic] == nil {
			found[p.Topic] = map[int]kafkaPartition{}
		}
		found[p.Topic][p.Partition] = p
	}
	return found
}
func sameBroker(before, after kafkaSnapshot) bool {
	if before.Cluster == "" || before.Cluster != after.Cluster || before.Endpoint != after.Endpoint ||
		len(before.Partitions) != 16 || len(after.Partitions) != 16 {
		return false
	}
	a, b := brokerPartitions(before), brokerPartitions(after)
	if len(a) != len(b) {
		return false
	}
	for name, p := range a {
		if len(p) != len(b[name]) {
			return false
		}
		for n, x := range p {
			y := b[name][n]
			if x.TopicID != y.TopicID || x.First != y.First || y.End < x.End {
				return false
			}
		}
	}
	return true
}
func promotionGroups() map[string]string {
	g := transport.ConsumerGeneration{}
	return map[string]string{state.EventTopic: g.SchedulerID(), state.TaskTopic: g.WorkerID()}
}

func (d *promotionCell) checkBrokerAndRewind(ctx context.Context) error {
	b, err := d.openBroker()
	if err != nil {
		return err
	}
	defer b.ids.Close()
	d.broker.Reopened, err = b.snapshot(ctx, d.h.now, false)
	if err != nil || !sameBroker(d.broker.Source, d.broker.Reopened) {
		return errors.New("retained Kafka identity or log positions changed")
	}
	parts := brokerPartitions(d.broker.Reopened)
	groups := promotionGroups()
	for _, topic := range j7Topics {
		group := groups[topic]
		offsets, err := groupOffsets(ctx, b, group, topic)
		if err != nil {
			return err
		}
		var rewinds []brokerRewind
		for i := range 8 {
			var recovered int64
			err = d.standby.QueryRow(ctx, `SELECT COALESCE((SELECT next_offset FROM engine.consumer_offsets
    WHERE consumer_id=$1 AND topic=$2 AND kafka_partition=$3),0)`, group, topic, i).Scan(&recovered)
			if err != nil || recovered < 0 || recovered > parts[topic][i].End {
				return errors.New("recovered consumer offset is outside the retained log")
			}
			if offsets[i] > recovered {
				rewinds = append(rewinds, brokerRewind{topic, group, i, offsets[i], recovered})
			}
		}
		if len(rewinds) == 0 {
			continue
		}
		if err = pollFixture(ctx, 35*time.Second, func(ctx context.Context) (bool, error) {
			return commitRewind(ctx, b, topic, parts[topic][0].TopicID, group, rewinds)
		}); err != nil {
			return err
		}
		confirmed, err := groupOffsets(ctx, b, group, topic)
		if err != nil {
			return err
		}
		for _, r := range rewinds {
			if confirmed[r.Partition] != r.Restored {
				return errors.New("retained consumer group rewind did not take effect")
			}
		}
		d.broker.Rewinds = append(d.broker.Rewinds, rewinds...)
	}
	return nil
}
func groupOffsets(ctx context.Context, b *j7BrokerClient, group, topic string) (map[int]int64, error) {
	offsets, err := b.api.OffsetFetch(ctx, &kafka.OffsetFetchRequest{GroupID: group, Topics: map[string][]int{topic: {0, 1, 2, 3, 4, 5, 6, 7}}})
	if err != nil || offsets.Error != nil {
		return nil, errors.New("retained Kafka group offsets unavailable")
	}
	out := map[int]int64{}
	for _, p := range offsets.Topics[topic] {
		if p.Error != nil || p.Partition < 0 || p.Partition >= 8 {
			return nil, errors.New("retained Kafka partition offset unavailable")
		}
		if _, ok := out[p.Partition]; ok {
			return nil, errors.New("retained Kafka partition was duplicated")
		}
		out[p.Partition] = p.CommittedOffset
	}
	if len(out) != 8 {
		return nil, errors.New("retained Kafka returned an incomplete partition inventory")
	}
	return out, nil
}
func commitRewind(ctx context.Context, b *j7BrokerClient, topic, topicID, group string, rows []brokerRewind) (bool, error) {
	req := kmsg.NewPtrOffsetCommitRequest()
	req.Group = group
	id, err := base64.RawURLEncoding.Strict().DecodeString(topicID)
	if err != nil || len(id) != 16 {
		return false, errors.New("retained topic ID is malformed")
	}
	offsets := kmsg.OffsetCommitRequestTopic{Topic: topic, TopicID: [16]byte(id)}
	for _, r := range rows {
		p := kmsg.NewOffsetCommitRequestTopicPartition()
		p.Partition, p.Offset = int32(r.Partition), r.Restored
		offsets.Partitions = append(offsets.Partitions, p)
	}
	req.Topics = []kmsg.OffsetCommitRequestTopic{offsets}
	raw, err := req.RequestWith(ctx, b.ids)
	if err != nil || len(raw.Topics) != 1 || len(raw.Topics[0].Partitions) != len(rows) {
		return false, nil
	}
	seen := map[int32]bool{}
	for _, row := range rows {
		seen[int32(row.Partition)] = true
	}
	for _, p := range raw.Topics[0].Partitions {
		if p.ErrorCode != 0 || !seen[p.Partition] {
			return false, nil
		}
		delete(seen, p.Partition)
	}
	return len(seen) == 0, nil
}

func (d *promotionCell) brokerDrained(ctx context.Context) (bool, error) {
	b, err := d.openBroker()
	if err != nil {
		return false, err
	}
	defer b.ids.Close()
	s, err := b.snapshot(ctx, d.h.now, false)
	if err != nil || !sameBroker(d.broker.Reopened, s) {
		return false, errors.New("retained Kafka identity changed during reconciliation")
	}
	groups := promotionGroups()
	for _, p := range s.Partitions {
		var next int64
		err := d.targetStore.Pool().QueryRow(ctx, `SELECT COALESCE((SELECT next_offset FROM engine.consumer_offsets
   WHERE consumer_id=$1 AND topic=$2 AND kafka_partition=$3),0)`, groups[p.Topic], p.Topic, p.Partition).Scan(&next)
		if err != nil || next != p.End {
			return false, err
		}
	}
	want := map[string]bool{}
	for _, g := range groups {
		want[g] = true
	}
	got := map[string]bool{}
	for _, g := range s.Groups {
		got[g] = true
	}
	if !maps.Equal(want, got) {
		return false, errors.New("retained Kafka group identities changed")
	}
	d.broker.Final = s
	return true, nil
}

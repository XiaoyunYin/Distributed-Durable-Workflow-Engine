package j6witness

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"durable-agent-execution-engine/internal/j6"
	"github.com/segmentio/kafka-go"
)

const Topic = "durable-agent.tasks.v1"
const maxRecordBytes = 1 << 20

type Record struct {
	j6.Attempt
	EventID   string `json:"event_id"`
	EventType string `json:"event_type"`
	Lane      int    `json:"lane"`
	Offset    int64  `json:"offset"`
}

type Position struct {
	Lane      int   `json:"lane"`
	Earliest  int64 `json:"earliest"`
	Next      int64 `json:"next"`
	End       int64 `json:"end"`
	HasCommit bool  `json:"has_commit"`
}

type OffsetCut struct {
	Lower time.Time  `json:"db_lower"`
	Upper time.Time  `json:"db_upper"`
	Lanes []Position `json:"lanes"`
}

type Kafka struct {
	Client *kafka.Client
	Group  string
	// Set only after the bootstrap cut proved a fresh topic and namespace.
	Fresh bool
}

func (k Kafka) committed(ctx context.Context, lanes []int) (map[int]int64, error) {
	response, err := k.Client.OffsetFetch(ctx, &kafka.OffsetFetchRequest{GroupID: k.Group, Topics: map[string][]int{Topic: lanes}})
	if err != nil {
		return nil, err
	}
	if response.Error != nil {
		return nil, response.Error
	}
	offsets := make(map[int]int64)
	for _, p := range response.Topics[Topic] {
		if p.Error != nil {
			return nil, p.Error
		}
		if _, exists := offsets[p.Partition]; exists || p.CommittedOffset < -1 {
			return nil, errors.New("invalid Kafka commit vector")
		}
		offsets[p.Partition] = p.CommittedOffset
	}
	if len(offsets) != len(lanes) {
		return nil, errors.New("incomplete Kafka commit vector")
	}
	for _, lane := range lanes {
		if _, ok := offsets[lane]; !ok {
			return nil, errors.New("missing Kafka commit position")
		}
	}
	return offsets, nil
}

func (k Kafka) Positions(ctx context.Context) ([]Position, error) {
	lanes := []int{0, 1, 2, 3, 4, 5, 6, 7}
	metadata, err := k.Client.Metadata(ctx, &kafka.MetadataRequest{Topics: []string{Topic}})
	if err != nil {
		return nil, err
	}
	if len(metadata.Topics) != 1 || metadata.Topics[0].Name != Topic ||
		metadata.Topics[0].Error != nil || len(metadata.Topics[0].Partitions) != len(lanes) {
		return nil, errors.New("Kafka topic does not have the registered lanes")
	}
	offsets, err := k.committed(ctx, lanes)
	if err != nil {
		return nil, err
	}
	requests := make([]kafka.OffsetRequest, 0, 2*len(lanes))
	for _, lane := range lanes {
		requests = append(requests, kafka.FirstOffsetOf(lane), kafka.LastOffsetOf(lane))
	}
	bounds, err := k.Client.ListOffsets(ctx, &kafka.ListOffsetsRequest{Topics: map[string][]kafka.OffsetRequest{Topic: requests}})
	if err != nil {
		return nil, err
	}
	positions := make([]Position, len(lanes))
	seen := make(map[int]bool)
	for _, p := range bounds.Topics[Topic] {
		offset, ok := offsets[p.Partition]
		if p.Error != nil || !ok || seen[p.Partition] || p.FirstOffset < 0 || p.LastOffset < p.FirstOffset {
			return nil, errors.New("invalid Kafka log positions")
		}
		seen[p.Partition] = true
		position, err := positionAt(p.Partition, p.FirstOffset, offset, p.LastOffset, k.Fresh)
		if err != nil {
			return nil, err
		}
		positions[p.Partition] = position
	}
	if len(seen) != len(lanes) {
		return nil, errors.New("incomplete Kafka log vector")
	}
	return positions, nil
}

func positionAt(lane int, earliest, committed, end int64, fresh bool) (Position, error) {
	position := Position{Lane: lane, Earliest: earliest, Next: committed, End: end, HasCommit: committed >= 0}
	if committed == -1 && fresh && earliest == 0 {
		position.Next = 0
	}
	if position.Next < earliest || position.Next > end {
		return position, fmt.Errorf("Kafka lane %d has no retained resume position", lane)
	}
	return position, nil
}

func (k Kafka) Delivery(ctx context.Context, notice j6.Notice) (Record, error) {
	commits, err := k.committed(ctx, []int{notice.Lane})
	if err != nil {
		return Record{}, err
	}
	offset := commits[notice.Lane]
	if offset == -1 && k.Fresh {
		offset = 0
	}
	if offset != *notice.Offset {
		return Record{}, errors.New("notice is not at the durable next offset")
	}
	var found Record
	err = k.readRange(ctx, notice.Lane, offset, offset+1, func(record Record) { found = record })
	return found, err
}

func (k Kafka) readRange(ctx context.Context, lane int, start, end int64, include func(Record)) error {
	for start < end {
		response, err := k.Client.Fetch(ctx, &kafka.FetchRequest{Topic: Topic, Partition: lane, Offset: start, MinBytes: 1, MaxBytes: maxRecordBytes, MaxWait: 100 * time.Millisecond})
		if err != nil {
			return err
		}
		next, err := unpackRecords(response, lane, start, end, include)
		if err != nil {
			return err
		}
		start = next
	}
	return nil
}

func unpackRecords(response *kafka.FetchResponse, lane int, start, end int64, include func(Record)) (int64, error) {
	if response.Records == nil {
		return start, errors.New("missing Kafka record set")
	}
	if closer, ok := response.Records.(io.Closer); ok {
		defer closer.Close()
	}
	if response.Error != nil || response.Topic != Topic || response.Partition != lane ||
		response.LogStartOffset > start || response.HighWatermark < end {
		return start, errors.New("unproved Kafka record range")
	}
	next := start
	for next < end {
		raw, err := response.Records.ReadRecord()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return next, err
		}
		if raw.Offset < next {
			if raw.Key != nil {
				_ = raw.Key.Close()
			}
			if raw.Value != nil {
				_ = raw.Value.Close()
			}
			continue
		}
		record, err := decodeRecord(*raw, lane, next)
		if err != nil {
			return next, err
		}
		include(record)
		next++
	}
	if next == start {
		return start, fmt.Errorf("missing Kafka lane %d offset %d", lane, start)
	}
	return next, nil
}

func decodeRecord(raw kafka.Record, lane int, offset int64) (Record, error) {
	r := Record{Lane: lane, Offset: raw.Offset}
	if raw.Key == nil || raw.Value == nil {
		return r, errors.New("Kafka task record missing key or value")
	}
	defer raw.Key.Close()
	defer raw.Value.Close()
	var version string
	seen := make(map[string]bool)
	for _, h := range raw.Headers {
		switch h.Key {
		case "event-id", "event-type", "schema-version":
			if seen[h.Key] {
				return r, errors.New("duplicate Kafka task header")
			}
			seen[h.Key] = true
			switch h.Key {
			case "event-id":
				r.EventID = string(h.Value)
			case "event-type":
				r.EventType = string(h.Value)
			case "schema-version":
				version = string(h.Value)
			}
		}
	}
	key, keyErr := io.ReadAll(io.LimitReader(raw.Key, 64))
	value, valueErr := io.ReadAll(io.LimitReader(raw.Value, maxRecordBytes+1))
	if keyErr != nil || valueErr != nil || raw.Offset != offset || string(key) != r.EventID || version != "1" ||
		!j6.TaskEvent(r.EventType) || j6.CheckKafkaPartition(r.EventID, lane) != nil ||
		len(value) > maxRecordBytes || json.Unmarshal(value, &r.Attempt) != nil ||
		r.WorkflowID == "" || r.NodeID != "pure.echo" || r.AttemptNumber < 1 || r.Iteration < 0 {
		return r, fmt.Errorf("invalid Kafka task at lane %d offset %d", lane, offset)
	}
	return r, nil
}

type RestartCut struct {
	Label    string    `json:"label"`
	Before   OffsetCut `json:"before"`
	Snapshot Snapshot  `json:"snapshot"`
	After    OffsetCut `json:"after"`
	Records  []Record  `json:"records"`
}

func CaptureCut(ctx context.Context, label string, db *Postgres, broker Kafka, restartOutage bool) (RestartCut, error) {
	return captureCut(ctx, label, db.Clock, db.Snapshot, broker.Positions, broker.readRange, restartOutage)
}

func captureCut(ctx context.Context, label string, clock func(context.Context) (time.Time, error),
	snapshot func(context.Context) (Snapshot, error), positions func(context.Context) ([]Position, error),
	read func(context.Context, int, int64, int64, func(Record)) error, outage bool) (RestartCut, error) {
	result := RestartCut{Label: label, Records: []Record{}}
	sample := func() (cut OffsetCut, err error) {
		cut.Lower, err = clock(ctx)
		if err != nil {
			return cut, err
		}
		cut.Lanes, err = positions(ctx)
		if err != nil {
			return cut, err
		}
		cut.Upper, err = clock(ctx)
		return cut, err
	}
	var err error
	result.Before, err = sample()
	if err != nil {
		return result, err
	}
	result.Snapshot, err = snapshot(ctx)
	if err != nil {
		return result, err
	}
	result.After, err = sample()
	if err != nil {
		return result, err
	}
	if result.Before.Upper.After(result.Snapshot.Lower) ||
		result.Snapshot.Upper.After(result.After.Lower) ||
		len(result.Before.Lanes) != len(result.After.Lanes) {
		return result, errors.New("offset vectors do not bracket the PostgreSQL snapshot")
	}
	for lane, before := range result.Before.Lanes {
		after := result.After.Lanes[lane]
		if before.Lane != lane || after.Lane != lane || before.Next > after.Next ||
			before.End > after.End || after.Earliest > before.Next ||
			(outage && before.Next != after.Next) {
			return result, fmt.Errorf("unreconciled cut in lane %d", lane)
		}
		// Include the complete retained prefix so offline replay can independently
		// join durable acknowledgments, including those preceding this cut.
		if err := read(ctx, lane, after.Earliest, after.End, func(r Record) { result.Records = append(result.Records, r) }); err != nil {
			return result, err
		}
	}
	return result, nil
}

// dur053-k6-hook-kafka reads broker evidence and probes an isolated F2 topic.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/segmentio/kafka-go"
)

const probePrefix = "dur053-k6-f2-probe-"

type probeResult struct {
	Topic     string `json:"topic"`
	Nonce     string `json:"nonce"`
	Metadata  bool   `json:"metadata"`
	Produced  bool   `json:"produced"`
	ReadBack  bool   `json:"read_back"`
	Partition int    `json:"partition"`
	Offset    *int64 `json:"offset"`
}

func bridgeDial(address string) func(context.Context, string, string) (net.Conn, error) {
	return func(ctx context.Context, network, _ string) (net.Conn, error) {
		var dialer net.Dialer
		return dialer.DialContext(ctx, network, address)
	}
}

// The dedicated, single-partition topic has only this serial probe writer.
func probe(ctx context.Context, address, topic, nonce string) (probeResult, error) {
	result := probeResult{Topic: topic, Nonce: nonce}
	dialer := kafka.Dialer{DialFunc: bridgeDial(address)}
	metadata, err := dialer.LookupPartitions(ctx, "tcp", address, topic)
	if err != nil {
		return result, err
	}
	if len(metadata) != 1 || metadata[0].Topic != topic || metadata[0].ID != 0 {
		return result, errors.New("unexpected probe topic metadata")
	}
	result.Metadata = true
	conn, err := dialer.DialLeader(ctx, "tcp", address, topic, 0)
	if err != nil {
		return result, err
	}
	defer conn.Close()
	deadline, _ := ctx.Deadline()
	if err := conn.SetDeadline(deadline); err != nil {
		return result, err
	}
	_, next, err := conn.ReadOffsets()
	if err != nil {
		return result, err
	}
	if err := conn.SetRequiredAcks(-1); err != nil {
		return result, err
	}
	if _, err := conn.WriteMessages(kafka.Message{Key: []byte(nonce), Value: []byte(nonce)}); err != nil {
		return result, err
	}
	result.Produced = true
	if _, err := conn.Seek(next, kafka.SeekAbsolute); err != nil {
		return result, err
	}
	for {
		message, err := conn.ReadMessage(1 << 20)
		if err != nil {
			return result, err
		}
		if string(message.Key) == nonce && string(message.Value) == nonce && message.Offset >= next {
			result.ReadBack = true
			result.Offset = &message.Offset
			return result, nil
		}
	}
}

// Readiness classes. Only retriable outcomes are worth waiting out.
const (
	classOK        = "ok"
	classRetriable = "retriable"
	classFatal     = "fatal"
)

type leaderRow struct {
	Partition int    `json:"partition"`
	Ready     bool   `json:"ready"`
	First     int64  `json:"first"`
	Next      int64  `json:"next"`
	ErrorCode int    `json:"error_code"`
	Error     string `json:"error"`
	Class     string `json:"class"`
}

type leaderReport struct {
	Topic      string      `json:"topic"`
	Ready      bool        `json:"ready"`
	Class      string      `json:"class"`
	ErrorCode  int         `json:"error_code"`
	Error      string      `json:"error"`
	Partitions []leaderRow `json:"partitions"`
}

// classify maps a leader-path error to a readiness class. Kafka errors 5
// (LeaderNotAvailable) and 6 (NotLeaderForPartition) and a refused or reset
// connection are the transient outcomes of a broker that is still taking
// over its partitions. Everything else is unexpected. The code is the Kafka
// error code, or -1 when the error is not a Kafka error.
func classify(err error) (int, string) {
	if err == nil {
		return 0, classOK
	}
	var kafkaError kafka.Error
	if errors.As(err, &kafkaError) {
		if kafkaError == kafka.LeaderNotAvailable || kafkaError == kafka.NotLeaderForPartition {
			return int(kafkaError), classRetriable
		}
		return int(kafkaError), classFatal
	}
	if errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.ECONNRESET) {
		return -1, classRetriable
	}
	return -1, classFatal
}

func failedRow(partition int, err error) leaderRow {
	code, class := classify(err)
	return leaderRow{Partition: partition, ErrorCode: code, Error: err.Error(), Class: class}
}

// summarize derives the topic outcome from its partitions: fatal if any
// partition failed unexpectedly, retriable if any failed transiently, and
// ready only when every partition answered.
func summarize(topic string, rows []leaderRow) leaderReport {
	report := leaderReport{Topic: topic, Class: classOK, Partitions: rows}
	if report.Partitions == nil {
		report.Partitions = []leaderRow{}
	}
	if len(rows) == 0 {
		report.Class, report.ErrorCode, report.Error = classFatal, -1, "topic metadata lists no partitions"
		return report
	}
	for _, row := range rows {
		if row.Class == classOK {
			continue
		}
		if report.Class == classOK || (row.Class == classFatal && report.Class == classRetriable) {
			report.Class, report.ErrorCode, report.Error = row.Class, row.ErrorCode, row.Error
		}
	}
	report.Ready = report.Class == classOK
	return report
}

// leaders checks the leader-side path the verdict read uses, per partition:
// the metadata lookup, a leader dial and one ListOffsets request. It seeks
// and reads no messages. Its offsets are audit data and never reach a verdict.
func leaders(ctx context.Context, address, topic string) leaderReport {
	dialer := kafka.Dialer{DialFunc: bridgeDial(address)}
	conn, err := dialer.DialContext(ctx, "tcp", address)
	if err != nil {
		return failedReport(topic, err)
	}
	deadline, _ := ctx.Deadline()
	if err := conn.SetDeadline(deadline); err != nil {
		_ = conn.Close()
		return failedReport(topic, err)
	}
	metadata, err := conn.ReadPartitions(topic)
	_ = conn.Close()
	if err != nil {
		return failedReport(topic, err)
	}
	rows := make([]leaderRow, 0, len(metadata))
	for _, partition := range metadata {
		rows = append(rows, leaderRead(ctx, &dialer, address, topic, partition.ID))
	}
	return summarize(topic, rows)
}

func failedReport(topic string, err error) leaderReport {
	code, class := classify(err)
	return leaderReport{
		Topic: topic, Class: class, ErrorCode: code, Error: err.Error(), Partitions: []leaderRow{},
	}
}

func leaderRead(ctx context.Context, dialer *kafka.Dialer, address, topic string, id int) leaderRow {
	conn, err := dialer.DialLeader(ctx, "tcp", address, topic, id)
	if err != nil {
		return failedRow(id, err)
	}
	defer conn.Close()
	deadline, _ := ctx.Deadline()
	if err := conn.SetDeadline(deadline); err != nil {
		return failedRow(id, err)
	}
	first, next, err := conn.ReadOffsets()
	if err != nil {
		return failedRow(id, err)
	}
	return leaderRow{Partition: id, Ready: true, First: first, Next: next, Class: classOK}
}

// leadersArguments rejects combining the readiness mode with any option
// that selects a group sample, a partition or a produce probe.
func leadersArguments(nonce, group string, partition int) bool {
	return nonce == "" && group == "" && partition == -1
}

type record struct {
	Offset      int64  `json:"offset"`
	Key         string `json:"key"`
	Event       string `json:"event"`
	Workflow    string `json:"workflow"`
	Traceparent string `json:"traceparent"`
}

type logRange struct {
	Partition int      `json:"partition"`
	First     int64    `json:"first"`
	Next      int64    `json:"next"`
	Records   []record `json:"records"`
}

func readRange(ctx context.Context, dialer *kafka.Dialer, address, topic string, partition int) (logRange, error) {
	result := logRange{Partition: partition, Records: []record{}}
	conn, err := dialer.DialLeader(ctx, "tcp", address, topic, partition)
	if err != nil {
		return result, err
	}
	defer conn.Close()
	deadline, _ := ctx.Deadline()
	if err := conn.SetDeadline(deadline); err != nil {
		return result, err
	}
	result.First, result.Next, err = conn.ReadOffsets()
	if err != nil {
		return result, err
	}
	if result.Next-result.First > 1024 {
		return result, errors.New("broker evidence range exceeds engineering smoke bound")
	}
	if _, err := conn.Seek(result.First, kafka.SeekAbsolute); err != nil {
		return result, err
	}
	for offset := result.First; offset < result.Next; offset++ {
		message, err := conn.ReadMessage(1 << 20)
		if err != nil {
			return result, err
		}
		if message.Offset != offset {
			return result, fmt.Errorf("read broker offset %d, expected %d", message.Offset, offset)
		}
		row := record{Offset: offset, Key: string(message.Key)}
		for _, header := range message.Headers {
			switch header.Key {
			case "event-id":
				row.Event = string(header.Value)
			case "workflow-id":
				row.Workflow = string(header.Value)
			case "traceparent":
				row.Traceparent = string(header.Value)
			}
		}
		result.Records = append(result.Records, row)
	}
	return result, nil
}

func sample(ctx context.Context, address, topic, group string, selected int) (any, error) {
	// kind uses one locked broker. Its advertised Docker DNS name is
	// available inside kind, while the runner observes its bridge address.
	dial := bridgeDial(address)
	if group != "" {
		transport := &kafka.Transport{Dial: dial}
		defer transport.CloseIdleConnections()
		client := kafka.Client{Transport: transport}
		reply, err := client.OffsetFetch(ctx, &kafka.OffsetFetchRequest{
			Addr: kafka.TCP(address), GroupID: group, Topics: map[string][]int{topic: {selected}},
		})
		if err != nil {
			return nil, err
		}
		if reply.Error != nil {
			return nil, reply.Error
		}
		rows := reply.Topics[topic]
		if len(rows) != 1 || rows[0].Partition != selected {
			return nil, errors.New("broker offset sample omitted requested partition")
		}
		return map[string]any{"group": group, "topic": topic, "partition": selected,
			"next": rows[0].CommittedOffset}, rows[0].Error
	}

	dialer := kafka.Dialer{DialFunc: dial}
	partitions := []int{selected}
	if selected == -1 {
		conn, err := dialer.DialContext(ctx, "tcp", address)
		if err != nil {
			return nil, err
		}
		deadline, _ := ctx.Deadline()
		if err := conn.SetDeadline(deadline); err != nil {
			_ = conn.Close()
			return nil, err
		}
		metadata, err := conn.ReadPartitions(topic)
		_ = conn.Close()
		if err != nil {
			return nil, err
		}
		partitions = partitions[:0]
		for _, partition := range metadata {
			partitions = append(partitions, partition.ID)
		}
	}
	ranges := make([]logRange, 0, len(partitions))
	for _, partition := range partitions {
		value, err := readRange(ctx, &dialer, address, topic, partition)
		if err != nil {
			return nil, err
		}
		ranges = append(ranges, value)
	}
	return ranges, nil
}

func main() {
	address := flag.String("broker", "", "kind broker bridge address with port")
	topic := flag.String("topic", "", "topic to inspect")
	group := flag.String("group", "", "sample the group's committed offset")
	partition := flag.Int("partition", -1, "partition, or -1 for all log ranges")
	leadersMode := flag.Bool("leaders", false, "check each partition's leader path with metadata and one offsets request, no messages")
	nonce := flag.String("probe", "", "produce and read back a nonce on an isolated F2 probe topic")
	timeout := flag.Duration("timeout", 5*time.Second, "deadline for the entire sample")
	flag.Parse()
	host, port, err := net.SplitHostPort(*address)
	_, portErr := strconv.ParseUint(port, 10, 16)
	if err != nil || net.ParseIP(host) == nil || portErr != nil || *topic == "" ||
		*partition < -1 || (*group != "" && *partition < 0) || *timeout <= 0 || *timeout > 5*time.Second {
		fmt.Fprintln(os.Stderr, "K6E1_KAFKA_ARGUMENTS")
		os.Exit(2)
	}
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	if *leadersMode {
		if !leadersArguments(*nonce, *group, *partition) {
			fmt.Fprintln(os.Stderr, "K6F2_KAFKA_LEADERS_ARGUMENTS")
			os.Exit(2)
		}
		report := leaders(ctx, *address, *topic)
		_ = json.NewEncoder(os.Stdout).Encode(report)
		return
	}
	if *nonce != "" {
		if !strings.HasPrefix(*topic, probePrefix) || *group != "" || *partition != -1 {
			fmt.Fprintln(os.Stderr, "K6F2_KAFKA_PROBE_TOPIC_REQUIRED")
			os.Exit(2)
		}
		value, err := probe(ctx, *address, *topic, *nonce)
		_ = json.NewEncoder(os.Stdout).Encode(value)
		if err != nil {
			fmt.Fprintf(os.Stderr, "K6F2_KAFKA_PROBE: %v\n", err)
			os.Exit(1)
		}
		return
	}
	value, err := sample(ctx, *address, *topic, *group, *partition)
	if err != nil {
		fmt.Fprintf(os.Stderr, "K6E1_KAFKA_READ: %v\n", err)
		os.Exit(1)
	}
	_ = json.NewEncoder(os.Stdout).Encode(value)
}

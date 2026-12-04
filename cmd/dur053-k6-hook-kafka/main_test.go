package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"syscall"
	"testing"

	"github.com/segmentio/kafka-go"
)

func TestClassifyRetriableAndUnexpectedOutcomes(t *testing.T) {
	refused := &net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)}
	reset := fmt.Errorf("read: %w", syscall.ECONNRESET)
	cases := []struct {
		name  string
		err   error
		code  int
		class string
	}{
		{"no error", nil, 0, classOK},
		{"leader not available", kafka.LeaderNotAvailable, 5, classRetriable},
		{"not leader for partition", kafka.NotLeaderForPartition, 6, classRetriable},
		{"wrapped error 6", fmt.Errorf("list offsets: %w", kafka.NotLeaderForPartition), 6, classRetriable},
		{"connection refused", refused, -1, classRetriable},
		{"connection reset", reset, -1, classRetriable},
		{"unknown topic", kafka.UnknownTopicOrPartition, 3, classFatal},
		{"another kafka error", kafka.RequestTimedOut, 7, classFatal},
		{"unrelated error", errors.New("boom"), -1, classFatal},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			code, class := classify(c.err)
			if code != c.code || class != c.class {
				t.Fatalf("classify = (%d, %s), want (%d, %s)", code, class, c.code, c.class)
			}
		})
	}
}

func okRow(id int) leaderRow {
	return leaderRow{Partition: id, Ready: true, First: 1, Next: 9, Class: classOK}
}

func TestSummarizeReadyOnlyWhenEveryPartitionAnswered(t *testing.T) {
	retriable := failedRow(1, kafka.NotLeaderForPartition)
	fatal := failedRow(2, kafka.UnknownTopicOrPartition)
	cases := []struct {
		name  string
		rows  []leaderRow
		ready bool
		class string
		code  int
	}{
		{"all answered", []leaderRow{okRow(0), okRow(1)}, true, classOK, 0},
		{"one not leader", []leaderRow{okRow(0), retriable}, false, classRetriable, 6},
		{"fatal beats retriable", []leaderRow{retriable, okRow(0), fatal}, false, classFatal, 3},
		{"retriable after fatal", []leaderRow{fatal, retriable}, false, classFatal, 3},
		{"no partitions", nil, false, classFatal, -1},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			report := summarize("durable-agent.events.v1", c.rows)
			if report.Ready != c.ready || report.Class != c.class || report.ErrorCode != c.code {
				t.Fatalf("report ready=%v class=%s code=%d, want %v %s %d",
					report.Ready, report.Class, report.ErrorCode, c.ready, c.class, c.code)
			}
		})
	}
}

func TestReadinessReportJSONShape(t *testing.T) {
	report := summarize("durable-agent.tasks.v1", []leaderRow{okRow(3)})
	encoded, err := json.Marshal(report)
	if err != nil {
		t.Fatal(err)
	}
	want := `{"topic":"durable-agent.tasks.v1","ready":true,"class":"ok","error_code":0,"error":"",` +
		`"partitions":[{"partition":3,"ready":true,"first":1,"next":9,"error_code":0,"error":"","class":"ok"}]}`
	if string(encoded) != want {
		t.Fatalf("report %s, want %s", encoded, want)
	}
	failed := failedRow(0, kafka.NotLeaderForPartition)
	if failed.Ready || failed.ErrorCode != 6 || failed.Class != classRetriable || failed.Error == "" {
		t.Fatalf("failed row %+v", failed)
	}
}

func TestLeadersModeRejectsOffsetAndProbeOptions(t *testing.T) {
	if !leadersArguments("", "", -1) {
		t.Fatal("readiness arguments rejected")
	}
	for _, c := range []struct {
		nonce, group string
		partition    int
	}{{"n", "", -1}, {"", "g", -1}, {"", "", 0}} {
		if leadersArguments(c.nonce, c.group, c.partition) {
			t.Fatalf("combination %+v accepted", c)
		}
	}
}

package main

import (
	"context"
	"io"
	"net"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	j10 "durable-agent-execution-engine/internal/j10promotion"
	"durable-agent-execution-engine/internal/state"
)

func TestPromotionDispatchModesRequireTheReviewedQualification(t *testing.T) {
	path := filepath.Join(t.TempDir(), "qualification.json")
	for _, tc := range []struct {
		mode     string
		requires bool
	}{
		{"qualification", false}, {"measurement", true}, {"lost-takeover", true},
	} {
		t.Run(tc.mode, func(t *testing.T) {
			id := j10.RunIdentity{Mode: tc.mode, Campaign: "j10-mode-test", Run: "1",
				Revision: strings.Repeat("a", 40), Candidate: strings.Repeat("b", 64), Main: strings.Repeat("c", 40)}
			if !id.Valid() {
				t.Fatal("dispatch mode was rejected by the host identity check")
			}
			err := checkPromotionQualification(id, path, "2")
			if (err != nil) != tc.requires || (err != nil && !strings.HasPrefix(err.Error(), "J10_QUALIFICATION:")) {
				t.Fatalf("missing seal with mode %s: %v", tc.mode, err)
			}
		})
	}
}

func TestPromotionWALGateStopsForwardingWithoutClosingReceiver(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	r, err := newWALRoute(t.Context(), "127.0.0.1", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer r.close()
	if err = r.adopt("127.0.0.1"); err != nil {
		t.Fatal(err)
	}
	client, err := net.DialTimeout("tcp4", "127.0.0.1:"+strconv.Itoa(r.port()), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	server, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	if _, err = io.WriteString(server, "healthy"); err != nil {
		t.Fatal(err)
	}
	_ = client.SetReadDeadline(time.Now().Add(time.Second))
	var buf [7]byte
	if _, err = io.ReadFull(client, buf[:]); err != nil || string(buf[:]) != "healthy" {
		t.Fatal(string(buf[:]), err)
	}
	if err = r.pause(); err != nil {
		t.Fatal(err)
	}
	if _, err = io.WriteString(server, "gated"); err != nil {
		t.Fatal(err)
	}
	_ = client.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
	n, err := client.Read(buf[:])
	timeout, ok := err.(net.Error)
	if n != 0 || !ok || !timeout.Timeout() || !r.held() {
		t.Fatalf("gate observed bytes=%d error=%v", n, err)
	}
	// Receiver feedback continues on the same connection.
	_ = server.SetReadDeadline(time.Now().Add(time.Second))
	if _, err = io.WriteString(client, "ack"); err != nil {
		t.Fatal(err)
	}
	if _, err = io.ReadFull(server, buf[:3]); err != nil || string(buf[:3]) != "ack" {
		t.Fatal(err, buf)
	}
}
func TestPromotionPostgresUsesIsolatedReplicationCredentialMount(t *testing.T) {
	h := fixtureHost{private: "/owned/j10-private", cluster: "j10-123-1", campaign: "fixture", runID: "123", promotion: true,
		plan: controllerPlan{Lock: controllerLock{Postgres: "postgres:pinned"}, Work: controllerWorkload{Roles: j7RoleLimits}}}
	cell := j10.Cells(true)[0]
	for i, d := range h.dependencies(cell.ID)[:2] {
		args := h.promotionPGArgs(cell.ID, d, "/owned/j10-private/q-sync-private/"+d.Role, i == 1)
		str := strings.Join(args, " ")
		for _, v := range []string{"--restart=no", "--network=kind", "127.0.0.1:", "wal_level=replica", "max_wal_senders=2", "ssl=on", "--memory=1073741824"} {
			if !strings.Contains(str, v) {
				t.Fatalf("missing %s in %s", v, str)
			}
		}
		if strings.Contains(str, "POSTGRES_PASSWORD=") || strings.Contains(str, "archive_command=") {
			t.Fatal(str)
		}
		if (i == 1) != strings.Contains(str, "PGSERVICEFILE=") {
			t.Fatal(str)
		}
	}
}

func TestPromotionSameBrokerRequiresExactTopicAndMonotonicOffsets(t *testing.T) {
	a := kafkaSnapshot{Cluster: "owned", Endpoint: "loopback"}
	b := a
	for _, topic := range []string{state.TaskTopic, state.EventTopic} {
		for p := range 8 {
			part := kafkaPartition{Topic: topic, TopicID: topic + "-id", Partition: p, End: 2}
			a.Partitions = append(a.Partitions, part)
			part.End++
			b.Partitions = append(b.Partitions, part)
		}
	}
	if !sameBroker(a, b) {
		t.Fatal("same logs with appended records did not match")
	}
	for _, change := range []func(*kafkaSnapshot){
		func(s *kafkaSnapshot) { s.Cluster = "other" },
		func(s *kafkaSnapshot) { s.Partitions[0].TopicID = "recreated" },
		func(s *kafkaSnapshot) { s.Partitions[0].First = 1 },
		func(s *kafkaSnapshot) { s.Partitions[0].End = 1 },
	} {
		c := b
		c.Partitions = append([]kafkaPartition(nil), b.Partitions...)
		change(&c)
		if sameBroker(a, c) {
			t.Fatal("changed broker was accepted")
		}
	}
}

func TestPromotionDiskAccountingRejectsUnboundPath(t *testing.T) {
	dir := "/owned/j10"
	h := &promotionHost{fixtureHost: fixtureHost{run: func(_ context.Context, program string, args ...string) ([]byte, error) {
		if program != "sudo" || args[len(args)-1] != dir {
			t.Fatal(program, args)
		}
		return []byte("12\t/another\n"), nil
	}}}
	d := promotionCell{h: h}
	if _, err := d.measureBytes(t.Context(), dir); err == nil {
		t.Fatal("unbound filesystem usage was accepted")
	}
}

func TestPromotionRetiresOnlyOldWritersAndPrimary(t *testing.T) {
	cell := j10.Cells(false)[6]
	h := &promotionHost{}
	h.promotion = true
	d := promotionCell{h: h, cell: cell, resourceProbe: liveDrill{h: h.fixtureHost, id: cell.ID}}
	old := []sampledResource{
		{role: "api", podName: "source-api"},
		{role: "api", podName: "cut-api"},
		{role: "worker-1", podName: "source-worker-1"},
	}
	for _, pod := range old {
		if d.resourceProbe.podRetirementArmed(pod) {
			t.Fatalf("premature retirement: %s", pod.podName)
		}
	}
	h.run = func(_ context.Context, _ string, args ...string) ([]byte, error) {
		switch {
		case slices.Contains(args, "delete"):
			for _, pod := range old {
				if !slices.Contains(args, pod.podName) || !d.resourceProbe.podRetirementArmed(pod) {
					t.Fatalf("retirement was not armed for %s", pod.podName)
				}
			}
		case slices.Contains(args, "get"):
		default:
			t.Fatalf("unexpected pod command: %v", args)
		}
		return nil, nil
	}
	if err := d.retireOldApps(t.Context()); err != nil {
		t.Fatal(err)
	}
	target := sampledResource{role: "api", podName: "target-api"}
	if d.resourceProbe.podRetirementArmed(target) {
		t.Fatal("retirement was armed for the target")
	}
	primaryID := "primary-id"
	d.resourceProbe.promotionPrimaryID.Store(&primaryID)
	d.resourceProbe.sourceKillRequestedNS.Store(100)
	if !d.resourceProbe.expectedDockerExit("primary-id", sourceRole, 137) ||
		d.resourceProbe.expectedDockerExit("other-id", sourceRole, 137) ||
		d.resourceProbe.expectedDockerExit("retained-broker-id", sourceKafkaRole, 143) {
		t.Fatal("J10 retirement policy must allow the primary kill and keep Kafka alive")
	}
}

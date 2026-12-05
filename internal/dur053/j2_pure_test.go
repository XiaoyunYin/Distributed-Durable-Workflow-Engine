package dur053

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestJ2DispatchUnsetArmLegacyPlanBytes(t *testing.T) {
	// Both digests were captured with fccd32c's J2 plan and writer before
	// the pure arm was added. This population exercises all three activities.
	const input = `{
		"dispatch_journal":"j2.dispatch-journal.v1", "campaign":"legacy-parity", "cell":"hold",
		"namespace":"legacy-parity", "run_id":"legacy-parity", "seed":17, "rate":"2", "count":10,
		"cap":16, "request_timeout":"10s", "origin_ns":1796154000000000000,
		"warmup_end_ns":1796154002000000000, "stop_ns":1796154005000000000
	}`
	var schedule j2DispatchSchedule
	if err := json.Unmarshal([]byte(input), &schedule); err != nil {
		t.Fatal(err)
	}
	cfg := Config{URL: "http://127.0.0.1:8080", CPUUnits: 10000}
	_, plan, _, err := schedule.plan(cfg)
	if err != nil {
		t.Fatal(err)
	}
	serialized, err := json.Marshal(plan)
	if err != nil {
		t.Fatal(err)
	}
	if got := sumHex(serialized); got != "8aa3e429f9edc19bc4b44b66e481e95ca7ae10c09d49959c1f925f9881fac1da" {
		t.Fatalf("legacy serialized plan changed: SHA-256 %s", got)
	}
	var journal bytes.Buffer
	binding := J2DispatchResult{ScheduleSHA256: "fixed-schedule-digest"}
	if err := streamJ2Plan(&journal, plan, binding, time.Unix(0, schedule.Origin)); err != nil {
		t.Fatal(err)
	}
	if got := sumHex(journal.Bytes()); got != "a07d046ce791f530b4f1deb09f05b5bb8405c6cb17ba1d3a1062be87f7e4dc3b" {
		t.Fatalf("legacy journal plan changed: SHA-256 %s", got)
	}
}

func TestJ2DispatchPurePairedWorkload(t *testing.T) {
	cfg := Config{URL: "http://127.0.0.1:8080", CPUUnits: 10000}
	k := j6PureSchedule()
	p := k
	p.ExecutionID = "j6-fixture-pg"
	p.Origin += int64(time.Minute)
	p.WarmupEnd += int64(time.Minute)
	p.Stop += int64(time.Minute)
	_, kafkaPlan, kafkaSlots, err := k.plan(cfg)
	if err != nil {
		t.Fatal(err)
	}
	_, postgresPlan, postgresSlots, err := p.plan(cfg)
	if err != nil {
		t.Fatal(err)
	}
	kafkaBytes, err := json.Marshal(kafkaPlan)
	if err != nil {
		t.Fatal(err)
	}
	postgresBytes, err := json.Marshal(postgresPlan)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(kafkaBytes, postgresBytes) || kafkaPlan.RunID != k.WorkloadID || kafkaPlan.Arm != "pure" {
		t.Fatal("paired executions did not build an identical pure workload plan")
	}
	if len(kafkaSlots) != k.Count || len(postgresSlots) != p.Count {
		t.Fatal("paired plans have an unexpected number of slots")
	}
	for i, row := range kafkaPlan.Rows {
		key := fmt.Sprintf("dur053-%s-%d-%06d", k.WorkloadID, k.Seed, i)
		payload := fmt.Sprintf(`{"run_id":%q,"sequence":%d}`, k.WorkloadID, i)
		body := fmt.Sprintf(`{"actor_id":"dur053-loadgen","definition_id":%q,"definition_version":1,"initial_input":%s,"initial_node_id":"pure.echo","namespace":%q,"payload":%s,"submission_key":%q,"workflow_id":%q}`,
			"dur053-"+k.WorkloadID+"-pure.echo", payload, k.Namespace, payload, key, key)
		if row.Sequence != i || row.Activity != "pure.echo" || row.Key != key || row.WorkflowID != key ||
			string(row.Request) != body || string(row.Expected) != payload {
			t.Fatalf("slot %d does not have the registered echo request and output", i)
		}
		// At 2 arrivals/s, every slot starts on a half-second boundary.
		wantOffset := time.Duration(i) * 500 * time.Millisecond
		wantCutoff := min(wantOffset+500*time.Millisecond, time.Duration(k.Stop-k.Origin))
		if kafkaSlots[i] != (j2Slot{offset: wantOffset, cutoff: wantCutoff}) ||
			kafkaSlots[i] != postgresSlots[i] || row.ScheduledNS != int64(wantOffset) {
			t.Fatalf("slot %d escaped the shared absolute schedule: %+v, %+v", i, kafkaSlots[i], postgresSlots[i])
		}
	}
	for _, schedule := range []j2DispatchSchedule{k, p} {
		t.Run(schedule.ExecutionID, func(t *testing.T) {
			raw, err := json.Marshal(schedule)
			if err != nil {
				t.Fatal(err)
			}
			var journal bytes.Buffer
			binding := J2DispatchResult{ScheduleSHA256: sumHex(raw), ExecutionID: schedule.ExecutionID}
			if err := streamJ2Plan(&journal, kafkaPlan, binding, time.Unix(0, schedule.Origin)); err != nil {
				t.Fatal(err)
			}
			var header struct {
				ExecutionID    string          `json:"execution_id"`
				ScheduleSHA256 string          `json:"schedule_sha256"`
				Origin         int64           `json:"origin_ns"`
				Plan           json.RawMessage `json:"plan"`
			}
			if err := json.Unmarshal(journal.Bytes(), &header); err != nil {
				t.Fatal(err)
			}
			if header.ExecutionID != schedule.ExecutionID || header.ScheduleSHA256 != binding.ScheduleSHA256 ||
				header.Origin != schedule.Origin || bytes.Contains(header.Plan, []byte(schedule.ExecutionID)) {
				t.Fatal("the journal failed to bind execution metadata outside the workload plan")
			}
		})
	}
}

func TestJ2DispatchPureRejectsInvalidBinding(t *testing.T) {
	cfg := Config{URL: "http://127.0.0.1:8080", CPUUnits: 10000}
	for name, change := range map[string]func(*j2DispatchSchedule){
		"unknown arm":       func(s *j2DispatchSchedule) { s.Arm = "typo" },
		"missing opt-in":    func(s *j2DispatchSchedule) { s.Arm = "" },
		"legacy run ID":     func(s *j2DispatchSchedule) { s.RunID = "legacy-run" },
		"noncanonical ID":   func(s *j2DispatchSchedule) { s.WorkloadID = strings.ToUpper(s.WorkloadID) },
		"missing workload":  func(s *j2DispatchSchedule) { s.WorkloadID = "" },
		"missing execution": func(s *j2DispatchSchedule) { s.ExecutionID = "" },
		"aliased IDs":       func(s *j2DispatchSchedule) { s.ExecutionID = s.WorkloadID },
		"oversized seed":    func(s *j2DispatchSchedule) { s.Seed = 1 << 31 },
		"wrong cap":         func(s *j2DispatchSchedule) { s.Cap = 1 },
		"wrong population":  func(s *j2DispatchSchedule) { s.Count-- },
	} {
		t.Run(name, func(t *testing.T) {
			s := j6PureSchedule()
			change(&s)
			if _, _, _, err := s.plan(cfg); err == nil {
				t.Fatal("invalid pure schedule was accepted")
			}
		})
	}
}

func j6PureSchedule() j2DispatchSchedule {
	const origin = int64(1796154000000000000)
	digest := sha256.Sum256([]byte("j6-fixture/outage/1"))
	return j2DispatchSchedule{
		Journal: j2DispatchSchema, Campaign: "j6-fixture", Cell: "outage", Namespace: "paired-fixture",
		Arm: "pure", WorkloadID: hex.EncodeToString(digest[:16]), ExecutionID: "j6-fixture-kafka",
		Seed: int64(binary.BigEndian.Uint32(digest[:4]) >> 1), Rate: "2", Count: 11, Cap: 16, Timeout: "10s",
		Origin: origin, WarmupEnd: origin + int64(2*time.Second), Stop: origin + int64(5250*time.Millisecond),
	}
}

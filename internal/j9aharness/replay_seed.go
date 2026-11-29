package j9aharness

import (
	"bufio"
	"errors"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"durable-agent-execution-engine/internal/telemetry"
)

var stageNames = [...]string{"claim", "capture_publication_start", "broker_publish", "finalize",
	"wakeup_startup", "wakeup_wait_poll", "wakeup_wait_notify"}
var bounds = [...]string{"0.0001", "0.0005", "0.001", "0.005", "0.01", "0.025", "0.05", "0.1",
	"0.25", "0.5", "1", "2", "5", "10", "30", "60", "120", "300", "600", "+Inf"}

var histogramSeries = regexp.MustCompile(
	`^durable_j9a_relay_stage_seconds_(bucket|count|sum)\{role="relay",stage="([a-z_]+)"(?:,le="([^"]+)")?\} ([^ ]+)$`)

func VerifyScrape(scrape string, raw []StageSample) error {
	var byStage [len(stageNames)][]time.Duration
	for _, row := range raw {
		if int(row.Stage) >= len(stageNames) || row.NS < 0 || row.NS > Cutoff {
			return errors.New("invalid raw relay stage sample")
		}
		byStage[row.Stage] = append(byStage[row.Stage], row.NS)
	}
	var expected = map[string]float64{}
	for i, values := range byStage {
		prefix := stageNames[i] + "/"
		expected[prefix+"count"] = float64(len(values))
		var total time.Duration
		for _, value := range values {
			total += value
		}
		expected[prefix+"sum"] = total.Seconds()
		for _, label := range bounds {
			bound, _ := strconv.ParseFloat(label, 64)
			var count int
			for _, value := range values {
				if value.Seconds() <= bound {
					count++
				}
			}
			expected[prefix+"bucket"+label] = float64(count)
		}
	}
	scanner := bufio.NewScanner(strings.NewReader(scrape))
	typed := false
	for scanner.Scan() {
		line := scanner.Text()
		if line == "# TYPE durable_j9a_relay_stage_seconds histogram" {
			if typed {
				return errors.New("duplicate relay histogram type")
			}
			typed = true
			continue
		}
		if !strings.HasPrefix(line, "durable_j9a_relay_stage_seconds") {
			continue
		}
		chunks := histogramSeries.FindStringSubmatch(line)
		if chunks == nil {
			return fmt.Errorf("invalid relay histogram series: %q", line)
		}
		key := chunks[2] + "/" + chunks[1] + chunks[3]
		want, ok := expected[key]
		got, err := strconv.ParseFloat(chunks[4], 64)
		tolerance := 0.0
		if chunks[1] == "sum" {
			tolerance = 0.000000001
		}
		if !ok || err != nil || math.IsNaN(got) || math.Abs(got-want) > tolerance {
			return fmt.Errorf("histogram differs from raw witness for %s", key)
		}
		delete(expected, key)
	}
	if !typed || len(expected) != 0 {
		return errors.New("incomplete relay histogram coverage")
	}
	return scanner.Err()
}

func SeedReplay(registered []ManifestRow, run SeedRun) (Rate, error) {
	if len(run.PassErrors) != 0 {
		return Rate{}, errors.New("seeded arm observed relay pass errors")
	}
	if err := VerifyScrape(run.Before, nil); err != nil {
		return Rate{}, err
	}
	if err := VerifyScrape(run.After, run.Stage); err != nil {
		return Rate{}, err
	}
	var wake Wakeups
	var jobStages [4]int
	for _, sample := range run.Stage {
		switch sample.Stage {
		case telemetry.StageRelayStartup:
			wake.Startup++
		case telemetry.StageRelayWaitPoll:
			wake.Poll++
		case telemetry.StageRelayWaitNotify:
			wake.Notify++
		case telemetry.StageRelayClaim, telemetry.StageRelayCaptureStart, telemetry.StageRelayBrokerPublish, telemetry.StageRelayFinalize:
			jobStages[sample.Stage]++
		}
	}
	if wake != run.Evidence.Wakeups || jobStages[0] == 0 || jobStages[1] != len(run.Evidence.Starts) ||
		jobStages[2] != jobStages[1] || jobStages[3] != jobStages[2] {
		return Rate{}, errors.New("seeded relay stage or wakeup counts disagree")
	}
	if err := verifyPartitionCuts(run.StartBroker, run.EndBroker, run.Evidence.Broker); err != nil {
		return Rate{}, err
	}
	rate, err := ReplaySeeded(registered, run.Evidence)
	if err != nil {
		return Rate{}, err
	}
	return rate, verifyResources(run.Resources, run.Evidence.Clock, rate)
}

func verifyPartitionCuts(start, end []PartitionCut, broker []BrokerRecord) error {
	type partition struct {
		topic string
		id    int
	}
	empty := map[partition]bool{}
	for _, cut := range start {
		key := partition{cut.Topic, cut.Partition}
		if cut.First != 0 || cut.End != 0 || cut.Partition < 0 || empty[key] {
			return errors.New("seeded broker start partition cut is not empty")
		}
		empty[key] = true
	}
	limits := map[partition]int64{}
	for _, cut := range end {
		key := partition{cut.Topic, cut.Partition}
		if !empty[key] || cut.First != 0 || cut.End < 0 {
			return errors.New("seeded broker end cut does not match start partition inventory")
		}
		delete(empty, key)
		limits[key] = cut.End
	}
	var actual = map[partition][]int64{}
	for _, row := range broker {
		key := partition{row.Topic, row.Partition}
		actual[key] = append(actual[key], row.Offset)
	}
	if len(empty) != 0 || len(limits) == 0 {
		return errors.New("incomplete seeded broker partition cuts")
	}
	for key, offsets := range actual {
		slices.Sort(offsets)
		if int64(len(offsets)) != limits[key] {
			return errors.New("broker witness does not cover the end offset")
		}
		for i, offset := range offsets {
			if offset != int64(i) {
				return errors.New("broker witness contains an offset gap")
			}
		}
		delete(limits, key)
	}
	for _, limit := range limits {
		if limit != 0 {
			return errors.New("nonempty partition lacks broker evidence")
		}
	}
	return nil
}

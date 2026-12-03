package main

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"durable-agent-execution-engine/internal/restoreledger"
)

const sampleCadence = 2 * time.Second

type controllerSampler struct {
	window   resourceWindow
	now      restoreledger.Clock
	collect  func(context.Context) (resourceSample, error)
	lock     sync.Mutex
	firstErr error
	halt     context.CancelFunc
	done     chan struct{}
}

func (s *controllerSampler) take(ctx context.Context, phase string) error {
	s.lock.Lock()
	defer s.lock.Unlock()
	return s.takeLocked(ctx, phase)
}

func (s *controllerSampler) takeLocked(ctx context.Context, phase string) error {
	if s.firstErr != nil {
		return s.firstErr
	}
	begin, err := s.now()
	if err != nil {
		return err
	}
	scope, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	sample, err := s.collect(scope)
	if err != nil {
		return err
	}
	sample.AtNS, sample.Phase = begin, phase
	w := &s.window
	if err := checkResourceSample(*w, sample); err != nil {
		return err
	}
	w.Samples = append(w.Samples, sample)
	return nil
}

func (s *controllerSampler) start(ctx context.Context, stopDrill context.CancelCauseFunc) error {
	if err := s.take(ctx, "start"); err != nil {
		return err
	}
	run, cancel := context.WithCancel(ctx)
	s.halt, s.done = cancel, make(chan struct{})
	go func() {
		defer close(s.done)
		t := time.NewTicker(sampleCadence)
		defer t.Stop()
		for {
			select {
			case <-run.Done():
				return
			case <-t.C:
				s.lock.Lock()
				err := s.takeLocked(run, "")
				if err != nil && run.Err() == nil {
					s.firstErr = err
					if _, typed := errors.AsType[*cgroupSampleError](err); !typed {
						err = fmt.Errorf("J7_CAPACITY: %w", s.firstErr)
					}
					stopDrill(err)
				}
				s.lock.Unlock()
				if err != nil {
					return
				}
			}
		}
	}()
	return nil
}

func (s *controllerSampler) stop() {
	if s.halt != nil {
		s.halt()
		<-s.done
		s.halt = nil
	}
}

func (s *controllerSampler) finish(ctx context.Context, start, end int64) (resourceWindow, error) {
	s.stop()
	if err := s.take(ctx, "export"); err != nil {
		return s.window, err
	}
	return s.window, checkResources(s.window, start, end)
}

func addCgroupStats(dir string, total *resourceSample, readFile func(string) ([]byte, error)) *cgroupSampleError {
	read := func(name string) (string, *cgroupSampleError) {
		raw, err := readFile(filepath.Join(dir, name))
		if err != nil {
			return "", &cgroupSampleError{operation: cgroupRead, outcome: cgroupUnobservable, counter: name, cause: err}
		}
		return strings.TrimSpace(string(raw)), nil
	}
	parseError := func(counter string, cause error) *cgroupSampleError {
		return &cgroupSampleError{operation: cgroupParse, outcome: cgroupInvalidCounter, counter: counter, class: "invalid-data", cause: cause}
	}
	// Do not commit any counters until every read and parse succeeds.
	var r resourceSample
	cpu, err := read("cpu.stat")
	if err != nil {
		return err
	}
	counters, parseErr := parseFlatCounters(cpu)
	if parseErr != nil {
		return parseError("cpu.stat", parseErr)
	}
	for _, key := range []string{"usage_usec", "throttled_usec"} {
		if _, ok := counters[key]; !ok {
			return parseError("cpu.stat", errors.New("missing required CPU counter"))
		}
	}
	r.CPUUsageNS = counters["usage_usec"] * 1000
	r.CPUThrottledNS = counters["throttled_usec"] * 1000
	mem, err := read("memory.current")
	if err != nil {
		return err
	}
	working, parseErr := strconv.ParseInt(mem, 10, 64)
	if parseErr != nil {
		return parseError("memory.current", parseErr)
	}
	if working < 0 {
		return parseError("memory.current", errors.New("negative memory counter"))
	}
	stats, err := read("memory.stat")
	if err != nil {
		return err
	}
	memory, parseErr := parseFlatCounters(stats)
	if parseErr != nil {
		return parseError("memory.stat", parseErr)
	}
	inactive, ok := memory["inactive_file"]
	if !ok {
		return parseError("memory.stat", errors.New("missing inactive file counter"))
	}
	r.WorkingSetBytes = max(0, working-inactive)
	events, err := read("memory.events")
	if err != nil {
		return err
	}
	counters, parseErr = parseFlatCounters(events)
	if parseErr != nil {
		return parseError("memory.events", parseErr)
	}
	kills, present := counters["oom_kill"]
	if !present {
		return parseError("memory.events", errors.New("missing OOM kill counter"))
	}
	r.OOM = int(kills)
	disk, err := read("io.stat")
	if err != nil {
		return err
	}
	for _, line := range strings.Split(disk, "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		for _, f := range fields[1:] {
			key, value, _ := strings.Cut(f, "=")
			if key != "rbytes" && key != "wbytes" {
				continue
			}
			n, err := strconv.ParseInt(value, 10, 64)
			if err != nil {
				return parseError("io.stat", err)
			}
			if n < 0 {
				return parseError("io.stat", errors.New("negative I/O counter"))
			}
			if key == "rbytes" {
				r.IOReadBytes += n
			} else {
				r.IOWrittenBytes += n
			}
		}
	}
	total.CPUUsageNS += r.CPUUsageNS
	total.CPUThrottledNS += r.CPUThrottledNS
	total.WorkingSetBytes += r.WorkingSetBytes
	total.IOReadBytes += r.IOReadBytes
	total.IOWrittenBytes += r.IOWrittenBytes
	total.OOM += r.OOM
	return nil
}

func parseFlatCounters(s string) (map[string]int64, error) {
	values := map[string]int64{}
	for _, line := range strings.Split(s, "\n") {
		pair := strings.Fields(line)
		if len(pair) != 2 {
			return nil, errors.New("invalid cgroup counter line")
		}
		n, err := strconv.ParseInt(pair[1], 10, 64)
		if err != nil {
			return nil, err
		}
		if n < 0 {
			return nil, errors.New("negative cgroup counter")
		}
		if _, present := values[pair[0]]; present {
			return nil, errors.New("duplicate cgroup counter")
		}
		values[pair[0]] = n
	}
	return values, nil
}

func findControllerCgroups(ctx context.Context, root string, ids map[string]sampledResource) (map[string]string, *cgroupSampleError) {
	if len(ids) == 0 {
		return nil, nil
	}
	paths := make(map[string]string, len(ids))
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			if path != root && errors.Is(err, fs.ErrNotExist) {
				// A scope can vanish between reading its parent and
				// entering it. Its ID will be reconciled below the walk.
				return nil
			}
			return err
		}
		if !d.IsDir() {
			return nil
		}
		for id, resource := range ids {
			if d.Name() == id || d.Name() == "docker-"+id+".scope" || d.Name() == "cri-containerd-"+id+".scope" {
				if paths[id] != "" {
					return &cgroupSampleError{operation: cgroupWalk, resource: resource, outcome: cgroupDuplicateScope,
						class: "duplicate-match", cause: errors.New("container appeared in multiple cgroups")}
				}
				paths[id] = path
			}
		}
		return nil
	})
	if err == nil {
		return paths, nil
	}
	if sampleErr, ok := errors.AsType[*cgroupSampleError](err); ok {
		return nil, sampleErr
	}
	return nil, &cgroupSampleError{operation: cgroupWalk, outcome: cgroupUnobservable, cause: err}
}

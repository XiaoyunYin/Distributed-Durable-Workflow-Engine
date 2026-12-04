package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"strconv"
	"time"

	"durable-agent-execution-engine/internal/restoreledger"
	"durable-agent-execution-engine/internal/state"
)

type schedulerIdentity struct {
	Owner   string
	Process string
}
type schedulerRequest struct {
	DSN       string
	Partition int16
	TTL       time.Duration
}
type schedulerResponse struct {
	Lease    state.Lease
	Acquired bool
	Error    bool
}

// The scheduler fixture allocates its owner once, at process startup. Its
// source and reopened calls use the exact same Store.AcquireLease operation.
func runPromotionScheduler(ctx context.Context, args []string, input io.Reader, out io.Writer) error {
	if len(args) != 1 {
		return errors.New("scheduler fixture receives commands on its private pipe")
	}
	id := schedulerIdentity{Owner: state.NewID(), Process: strconv.Itoa(os.Getpid()) + "-" + state.NewID()}
	enc, dec := json.NewEncoder(out), json.NewDecoder(input)
	if err := enc.Encode(id); err != nil {
		return err
	}
	for {
		var req schedulerRequest
		err := dec.Decode(&req)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return errors.New("scheduler fixture control request invalid")
		}
		result := schedulerResponse{Error: true}
		if req.Partition >= 0 && req.Partition < 16 && req.TTL > 0 && req.TTL <= time.Minute && req.DSN != "" {
			bound, cancel := context.WithTimeout(ctx, 4*time.Second)
			db, err := state.NewK6RuntimeFromURL(bound, req.DSN)
			if err == nil {
				result.Lease, result.Acquired, err = db.AcquireLease(bound, req.Partition, id.Owner, req.TTL)
				result.Error = err != nil
				db.Close()
			}
			cancel()
		}
		if err = enc.Encode(result); err != nil {
			return err
		}
	}
}

type schedulerAgent struct {
	id    schedulerIdentity
	proc  *exec.Cmd
	input io.WriteCloser
	enc   *json.Encoder
	dec   *json.Decoder
}

func startSchedulerAgent(ctx context.Context) (*schedulerAgent, error) {
	binary, err := os.Executable()
	if err != nil {
		return nil, err
	}
	return openSchedulerAgent(exec.CommandContext(ctx, binary, "j10-scheduler-agent"))
}

func openSchedulerAgent(proc *exec.Cmd) (*schedulerAgent, error) {
	var err error
	p := &schedulerAgent{proc: proc}
	p.input, err = p.proc.StdinPipe()
	if err != nil {
		return nil, err
	}
	r, err := p.proc.StdoutPipe()
	if err != nil {
		_ = p.input.Close()
		return nil, err
	}
	p.enc, p.dec = json.NewEncoder(p.input), json.NewDecoder(r)
	if err = p.proc.Start(); err != nil {
		_ = p.input.Close()
		return nil, err
	}
	if err = p.dec.Decode(&p.id); err != nil || p.id.Owner == "" || p.id.Process == "" {
		p.close()
		return nil, errors.New("scheduler process identity unavailable")
	}
	return p, nil
}
func (p *schedulerAgent) close() {
	if p == nil {
		return
	}
	_ = p.input.Close()
	_ = p.proc.Wait()
}
func (p *schedulerAgent) acquire(dsn string, partition int16, owner string, ttl time.Duration) (state.Lease, bool, error) {
	var response schedulerResponse
	if owner != p.id.Owner {
		return response.Lease, false, errors.New("scheduler owner identity was substituted")
	}
	if err := p.enc.Encode(schedulerRequest{dsn, partition, ttl}); err != nil {
		return response.Lease, false, err
	}
	if err := p.dec.Decode(&response); err != nil || response.Error {
		return response.Lease, false, errors.New("scheduler did not observe its lease acquisition")
	}
	if response.Lease.PartitionID != partition ||
		(response.Acquired && (response.Lease.OwnerID != owner || !restoreledger.IsLeaseNonce(response.Lease.LeaseNonce))) ||
		(!response.Acquired && response.Lease.LeaseNonce != "") {
		return state.Lease{}, false, errors.New("scheduler returned an invalid lease reference")
	}
	return response.Lease, response.Acquired, nil
}

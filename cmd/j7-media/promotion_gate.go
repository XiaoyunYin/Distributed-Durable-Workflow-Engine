package main

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"time"
)

// walRoute forwards only the fixture's PostgreSQL replication connection.
// Pausing server-to-client bytes leaves the receiver and sender connected.
type walRoute struct {
	listener net.Listener
	cancel   context.CancelFunc
	mu       sync.Mutex
	peers    map[net.Conn]bool
	writing  map[net.Conn]bool
	idle     *sync.Cond
	blocked  chan struct{}
	wanted   string
	failed   bool
	tasks    sync.WaitGroup
}

// routeWriteSlice bounds how long pause waits for a write that was already
// handed to a stalled receiver. It is not a receiver deadline.
const routeWriteSlice = 150 * time.Millisecond

func newWALRoute(ctx context.Context, gateway, upstream string) (*walRoute, error) {
	l, err := net.Listen("tcp4", net.JoinHostPort(gateway, "0"))
	if err != nil {
		return nil, err
	}
	run, cancel := context.WithCancel(ctx)
	g := &walRoute{listener: l, cancel: cancel, peers: map[net.Conn]bool{}, writing: map[net.Conn]bool{}}
	g.idle = sync.NewCond(&g.mu)
	g.tasks.Add(1)
	go func() {
		defer g.tasks.Done()
		for {
			peer, err := l.Accept()
			if err != nil {
				return
			}
			host, _, _ := net.SplitHostPort(peer.RemoteAddr().String())
			g.mu.Lock()
			refused := g.blocked != nil || g.wanted != "" && g.wanted != host
			if g.blocked != nil {
				g.failed = true
			}
			if !refused {
				g.peers[peer] = true
			}
			g.mu.Unlock()
			if refused {
				_ = peer.Close()
				continue
			}
			g.tasks.Add(1)
			go g.serve(run, peer, upstream)
		}
	}()
	return g, nil
}
func (g *walRoute) port() int { return g.listener.Addr().(*net.TCPAddr).Port }
func (g *walRoute) adopt(host string) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if net.ParseIP(host).To4() == nil {
		return errors.New("WAL route requires the standby IPv4 address")
	}
	for peer := range g.peers {
		addr, _, _ := net.SplitHostPort(peer.RemoteAddr().String())
		if addr != host {
			_ = peer.Close()
		}
	}
	g.wanted = host
	return nil
}
func (g *walRoute) serve(ctx context.Context, peer net.Conn, upstream string) {
	defer g.tasks.Done()
	defer func() { _ = peer.Close(); g.mu.Lock(); delete(g.peers, peer); g.mu.Unlock() }()
	server, err := (&net.Dialer{Timeout: 2 * time.Second}).DialContext(ctx, "tcp", upstream)
	if err != nil {
		return
	}
	defer server.Close()
	copyDone := make(chan struct{})
	go func() { _, _ = io.Copy(server, peer); _ = server.Close(); close(copyDone) }()
	defer func() { _ = peer.Close(); <-copyDone }()
	buf := make([]byte, 32<<10)
	for {
		n, err := server.Read(buf)
		if n > 0 && !g.deliver(ctx, peer, buf[:n]) {
			return
		}
		if err != nil {
			return
		}
	}
}

// deliver forwards one server chunk without a receiver deadline, so a receiver
// that stops reading keeps its connection. Before R492 every write had a
// 150 ms deadline and an expired write closed the connection, so a stalled
// base backup or standby lost its replication stream. A write registers under
// the lock before it starts, and pause waits for registered writes, so no
// write starts or continues after pause returns. When the gate is closed the
// connection is held until the gate opens or the route stops.
func (g *walRoute) deliver(ctx context.Context, peer net.Conn, data []byte) bool {
	g.mu.Lock()
	gate := g.blocked
	if gate == nil {
		g.writing[peer] = true
	}
	g.mu.Unlock()
	if gate == nil {
		_, err := peer.Write(data)
		g.mu.Lock()
		delete(g.writing, peer)
		g.idle.Broadcast()
		gate = g.blocked
		g.mu.Unlock()
		if err == nil {
			return true
		}
		if gate == nil || !errors.Is(err, os.ErrDeadlineExceeded) {
			return false
		}
	}
	select {
	case <-gate:
	case <-ctx.Done():
	}
	return false
}
func (g *walRoute) pause() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.wanted == "" || len(g.peers) != 1 || g.blocked != nil {
		return errors.New("WAL delivery gate requires exactly one pinned receiver")
	}
	g.blocked = make(chan struct{})
	// Interrupt a write that a stalled receiver has not accepted within one
	// slice. Its connection stays open while the gate is held.
	stop := time.Now().Add(routeWriteSlice)
	for peer := range g.writing {
		_ = peer.SetWriteDeadline(stop)
	}
	for len(g.writing) > 0 {
		g.idle.Wait()
	}
	return nil
}
func (g *walRoute) held() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.blocked != nil && !g.failed
}
func (g *walRoute) close() {
	if g == nil {
		return
	}
	g.cancel()
	_ = g.listener.Close()
	g.mu.Lock()
	for c := range g.peers {
		_ = c.Close()
	}
	g.mu.Unlock()
	g.tasks.Wait()
}

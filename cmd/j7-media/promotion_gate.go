package main

import (
	"context"
	"errors"
	"io"
	"net"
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
	blocked  chan struct{}
	wanted   string
	failed   bool
	tasks    sync.WaitGroup
}

func newWALRoute(ctx context.Context, gateway, upstream string) (*walRoute, error) {
	l, err := net.Listen("tcp4", net.JoinHostPort(gateway, "0"))
	if err != nil {
		return nil, err
	}
	run, cancel := context.WithCancel(ctx)
	g := &walRoute{listener: l, cancel: cancel, peers: map[net.Conn]bool{}}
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
		if n > 0 {
			g.mu.Lock()
			if gate := g.blocked; gate != nil {
				g.mu.Unlock()
				select {
				case <-gate:
				case <-ctx.Done():
				}
				return
			}
			_ = peer.SetWriteDeadline(time.Now().Add(150 * time.Millisecond))
			written, writeErr := peer.Write(buf[:n])
			g.mu.Unlock()
			if writeErr != nil || written != n {
				return
			}
		}
		if err != nil {
			return
		}
	}
}
func (g *walRoute) pause() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.wanted == "" || len(g.peers) != 1 || g.blocked != nil {
		return errors.New("WAL delivery gate requires exactly one pinned receiver")
	}
	g.blocked = make(chan struct{})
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

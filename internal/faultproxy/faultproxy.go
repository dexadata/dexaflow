// Package faultproxy is a TCP proxy for tests that breaks the path to a
// dependency the way a real outage does, so a test can run the code that has
// to survive it against the real Postgres or Redis of the integration suite.
//
// The faults mirror the ones the cluster validation injected (test/soak/cluster):
//
//   - Pause holds every byte in both directions, as a stopped process does
//     (SIGSTOP, `docker pause`, the cluster's pgpause). Connections stay open
//     and the held bytes are delivered on Resume.
//   - Down closes every open connection and refuses new ones, as a server
//     that was stopped or is restarting does (the cluster's pgdown, a Redis
//     restart).
//
// Resume returns to normal forwarding. The proxy only ever sits on the
// loopback interface and is meant for tests; production code never imports it.
package faultproxy

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
)

// mode is what the proxy does with traffic.
type mode int

const (
	modeUp mode = iota
	modePaused
	modeDown
)

// Proxy forwards TCP from a loopback address to a target until a fault is
// injected. Its methods are safe for concurrent use.
type Proxy struct {
	ln     net.Listener
	target string

	mu     sync.Mutex
	cond   *sync.Cond
	mode   mode
	closed bool
	conns  map[net.Conn]struct{}
}

// Start listens on a free loopback port and forwards every connection to
// target (host:port).
func Start(target string) (*Proxy, error) {
	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("listening: %w", err)
	}
	p := &Proxy{ln: ln, target: target, conns: map[net.Conn]struct{}{}}
	p.cond = sync.NewCond(&p.mu)
	go p.accept()
	return p, nil
}

// Addr is the host:port clients connect to in place of the target.
func (p *Proxy) Addr() string { return p.ln.Addr().String() }

// Pause holds every byte in flight and every byte sent from now on, in both
// directions, until Resume. Open connections stay open.
func (p *Proxy) Pause() { p.set(modePaused) }

// Down closes every open connection and closes each new one as soon as it is
// accepted, until Resume.
func (p *Proxy) Down() {
	p.set(modeDown)
	p.mu.Lock()
	defer p.mu.Unlock()
	for c := range p.conns {
		closeConn(c)
		delete(p.conns, c)
	}
}

// Resume forwards again, delivering what a Pause held.
func (p *Proxy) Resume() { p.set(modeUp) }

// Close stops the proxy and closes every connection.
func (p *Proxy) Close() error {
	p.mu.Lock()
	p.closed = true
	for c := range p.conns {
		closeConn(c)
		delete(p.conns, c)
	}
	p.cond.Broadcast()
	p.mu.Unlock()
	if err := p.ln.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		return fmt.Errorf("closing the listener: %w", err)
	}
	return nil
}

func (p *Proxy) set(m mode) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.mode = m
	p.cond.Broadcast()
}

func (p *Proxy) accept() {
	for {
		c, err := p.ln.Accept()
		if err != nil {
			return
		}
		go p.serve(c)
	}
}

// serve connects one client to the target, unless the proxy is down.
func (p *Proxy) serve(c net.Conn) {
	if !p.track(c) {
		closeConn(c)
		return
	}
	s, err := (&net.Dialer{}).DialContext(context.Background(), "tcp", p.target)
	if err != nil || !p.track(s) {
		p.drop(c)
		if s != nil {
			closeConn(s)
		}
		return
	}
	go p.pipe(c, s)
	go p.pipe(s, c)
}

// track records an open connection, or reports false when the proxy is down
// or closed and the connection must not be served.
func (p *Proxy) track(c net.Conn) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || p.mode == modeDown {
		return false
	}
	p.conns[c] = struct{}{}
	return true
}

func (p *Proxy) drop(c net.Conn) {
	p.mu.Lock()
	delete(p.conns, c)
	p.mu.Unlock()
	closeConn(c)
}

// pipe copies src to dst, holding each chunk while the proxy is paused. When
// either side ends, both are closed, so the peer sees the end too.
func (p *Proxy) pipe(dst, src net.Conn) {
	defer p.drop(dst)
	defer p.drop(src)
	buf := make([]byte, 32<<10)
	for {
		n, err := src.Read(buf)
		if n > 0 {
			if !p.waitForward() {
				return
			}
			if _, werr := dst.Write(buf[:n]); werr != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

// waitForward blocks while the proxy is paused and reports whether the chunk
// may be forwarded.
func (p *Proxy) waitForward() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	for p.mode == modePaused && !p.closed {
		p.cond.Wait()
	}
	return p.mode == modeUp && !p.closed
}

// closeConn closes a connection the proxy gave up on. Its error is dropped:
// the peer may have closed it first, and the fault is the point.
func closeConn(c net.Conn) {
	_ = c.Close() //nolint:errcheck // see above
}

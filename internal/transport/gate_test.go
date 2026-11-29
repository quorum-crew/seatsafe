package transport

import (
	"net"
	"sync"
)

// gateListener cuts a node off the network without giving up its port:
// while it is closed, its open connections are dropped and new ones are
// accepted and dropped at once, so peers see the node as unreachable. The
// real listener stays open the whole test, so no other process can take the
// port in between (#48), unlike stopping the server and listening again.
type gateListener struct {
	net.Listener

	mu     sync.Mutex
	closed bool
	conns  map[net.Conn]struct{}
}

func newGateListener(l net.Listener) *gateListener {
	return &gateListener{Listener: l, conns: map[net.Conn]struct{}{}}
}

// Accept returns the next connection while the gate is open; while it is
// closed it drops every incoming connection and keeps waiting.
func (g *gateListener) Accept() (net.Conn, error) {
	for {
		c, err := g.Listener.Accept()
		if err != nil {
			return nil, err
		}
		g.mu.Lock()
		if g.closed {
			g.mu.Unlock()
			c.Close()
			continue
		}
		tc := &trackedConn{Conn: c, g: g}
		g.conns[tc] = struct{}{}
		g.mu.Unlock()
		return tc, nil
	}
}

// Cut drops every open connection and refuses new ones until Restore.
func (g *gateListener) Cut() {
	g.mu.Lock()
	g.closed = true
	conns := g.conns
	g.conns = map[net.Conn]struct{}{}
	g.mu.Unlock()
	for c := range conns {
		c.(*trackedConn).Conn.Close()
	}
}

// Restore accepts connections again.
func (g *gateListener) Restore() {
	g.mu.Lock()
	g.closed = false
	g.mu.Unlock()
}

type trackedConn struct {
	net.Conn
	g    *gateListener
	once sync.Once
}

func (c *trackedConn) Close() error {
	c.once.Do(func() {
		c.g.mu.Lock()
		delete(c.g.conns, c)
		c.g.mu.Unlock()
	})
	return c.Conn.Close()
}

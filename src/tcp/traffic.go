package tcp

import (
	"net"
	"sync"
	"sync/atomic"
)

// TrafficCounters measures TCP application bytes on all accepted relay sockets,
// including relay handshakes and encrypted room traffic. No payload is retained.
type TrafficCounters struct{ incoming, outgoing, active, peak atomic.Int64 }
type TrafficSnapshot struct {
	Incoming int64 `json:"tcp_read_bytes"`
	Outgoing int64 `json:"tcp_write_bytes"`
	Active   int64 `json:"connections"`
	Peak     int64 `json:"peak_connections"`
}

func (c *TrafficCounters) Snapshot() TrafficSnapshot {
	return TrafficSnapshot{c.incoming.Load(), c.outgoing.Load(), c.active.Load(), c.peak.Load()}
}

type countedConn struct {
	net.Conn
	c    *TrafficCounters
	once sync.Once
}

func (c *countedConn) Read(b []byte) (int, error) {
	n, e := c.Conn.Read(b)
	c.c.incoming.Add(int64(n))
	return n, e
}
func (c *countedConn) Write(b []byte) (int, error) {
	n, e := c.Conn.Write(b)
	c.c.outgoing.Add(int64(n))
	return n, e
}
func (c *countedConn) Close() error {
	e := c.Conn.Close()
	c.once.Do(func() { c.c.active.Add(-1) })
	return e
}
func (c *TrafficCounters) wrap(conn net.Conn) net.Conn {
	active := c.active.Add(1)
	for old := c.peak.Load(); active > old; old = c.peak.Load() {
		if c.peak.CompareAndSwap(old, active) {
			break
		}
	}
	return &countedConn{Conn: conn, c: c}
}
func WithTrafficCounters(c *TrafficCounters) serverOptsFunc {
	return func(s *server) error { s.traffic = c; return nil }
}

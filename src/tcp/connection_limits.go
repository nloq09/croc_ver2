package tcp

import "net"

const DefaultMaxConnections = 512

// Track actual sockets through waiting-room and paired lifetimes. Keeping raw
// net.Conn values preserves the native pipe's TCP fast paths and half-close.
func (s *server) trackConnection(c net.Conn) bool {
	s.connectionsMu.Lock()
	defer s.connectionsMu.Unlock()
	if len(s.connections) >= s.maxConnections {
		return false
	}
	if s.connections == nil {
		s.connections = make(map[net.Conn]struct{})
	}
	s.connections[c] = struct{}{}
	return true
}

func (s *server) closeTrackedConnection(c net.Conn) {
	if c == nil {
		return
	}
	_ = c.Close()
	s.connectionsMu.Lock()
	delete(s.connections, c)
	s.connectionsMu.Unlock()
}

func (s *server) connectionCount() int {
	s.connectionsMu.Lock()
	defer s.connectionsMu.Unlock()
	return len(s.connections)
}

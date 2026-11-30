package tcp

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"strconv"
	"sync"
	"time"

	"github.com/schollz/croc/v11/src/comm"
)

// GroupPurpose separates the independent PAKE streams on a member connection.
type GroupPurpose byte

const (
	// Value 1 was used by the retired automatic transfer protocol.
	GroupMesh GroupPurpose = 2
	GroupPeer GroupPurpose = 3
)

// Group multiplexes opaque streams over one authenticated relay connection.
type Group struct {
	wire       *comm.Comm
	ctx        context.Context
	cancel     context.CancelFunc
	id         uint32
	senderOnly bool
	out        chan groupWrite
	mu         sync.Mutex
	streams    map[groupAddress]*groupStream
	changed    chan struct{}
}

type groupAddress struct {
	member uint32
	key    groupStreamKey
}

type groupStream struct {
	pipe, app  net.Conn
	ctx        context.Context
	cancel     context.CancelFunc
	in         chan []byte
	credit     chan struct{}
	drained    chan struct{}
	pending    bool // protected by Group.mu
	inputEnded bool
	expiry     *time.Timer
}

type groupWrite struct {
	frame []byte
	done  chan struct{}
}

type groupConn struct {
	net.Conn
	drained <-chan struct{}
}

func (c groupConn) Close() error {
	err := c.Conn.Close()
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	select {
	case <-c.drained:
	case <-timer.C:
	}
	return err
}

func CreateGroup(ctx context.Context, relay, password, id string, limit int) (*Group, error) {
	if limit < 1 || limit > 20 {
		return nil, ErrGroupProtocol
	}
	return connectGroup(ctx, relay, password, id, strconv.Itoa(limit))
}

func JoinGroup(ctx context.Context, relay, password, id string) (*Group, error) {
	return connectGroup(ctx, relay, password, id, "join")
}

// CreateDistributionGroup opens a room that forwards streams only to or from its owner.
func CreateDistributionGroup(ctx context.Context, relay, password, id string, limit int) (*Group, error) {
	return connectGroup(ctx, relay, password, id, "send-"+strconv.Itoa(limit))
}

func JoinDistributionGroup(ctx context.Context, relay, password, id string) (*Group, error) {
	return connectGroup(ctx, relay, password, id, "receive")
}

func connectGroup(ctx context.Context, relay, password, id, operation string) (*Group, error) {
	room := groupPrefix + id + "/" + operation
	_, limit, senderOnly, valid := parseGroupRoom(room)
	if !valid {
		return nil, ErrGroupProtocol
	}
	auth, stop := context.WithTimeout(ctx, 10*time.Second)
	defer stop()
	wire, _, _, _, err := ConnectToTCPServerControlContext(auth, relay, password, room, 5*time.Second)
	if err != nil {
		return nil, err
	}
	deadline, _ := auth.Deadline()
	unwatch := context.AfterFunc(auth, wire.Close)
	welcome, err := wire.ReceiveWithDeadlineLimit(deadline, 5)
	unwatch()
	if err == nil && len(welcome) == 1 && welcome[0] == 1 {
		wire.Close()
		return nil, ErrGroupUnsupported
	}
	if err != nil || len(welcome) != 5 || welcome[0] != 'G' {
		wire.Close()
		return nil, ErrGroupProtocol
	}
	member := binary.BigEndian.Uint32(welcome[1:])
	if member < GroupOwner || (member == GroupOwner) != (limit != 0) {
		wire.Close()
		return nil, ErrGroupProtocol
	}
	ctx, cancel := context.WithCancel(ctx)
	g := &Group{wire: wire, ctx: ctx, cancel: cancel, id: member, senderOnly: senderOnly, out: make(chan groupWrite, 16), streams: make(map[groupAddress]*groupStream), changed: make(chan struct{})}
	context.AfterFunc(ctx, wire.Close)
	go g.read()
	go g.write()
	return g, nil
}

func (g *Group) ID() uint32       { return g.id }
func (g *Group) Close()           { g.cancel(); g.wire.Close() }
func (g *Group) SenderOnly() bool { return g.senderOnly }

// Allow marks a member as authenticated. Peer routing remains disabled in distribution rooms.
func (g *Group) Allow(ctx context.Context, member uint32) error {
	if g.id != GroupOwner || member <= GroupOwner {
		return ErrGroupProtocol
	}
	return g.send(ctx, makeGroupFrame(groupAllow, member, groupStreamKey{}, nil))
}

func (g *Group) Dial(ctx context.Context, member uint32, purpose GroupPurpose, token [32]byte) (*comm.Comm, error) {
	if member == 0 || member == g.id || purpose == 0 {
		return nil, ErrGroupProtocol
	}
	addr := groupAddress{member, groupStreamKey{byte(purpose), token}}
	g.mu.Lock()
	s := g.newStream(addr, false)
	g.mu.Unlock()
	if s == nil {
		return nil, ErrGroupProtocol
	}
	if err := g.send(ctx, makeGroupFrame(groupOpen, member, addr.key, nil)); err != nil {
		s.cancel()
		return nil, err
	}
	return comm.New(groupConn{s.app, s.drained}), nil
}

// Accept waits for an incoming stream. A zero member accepts any stream with
// the requested purpose, otherwise both the member and token must match.
func (g *Group) Accept(ctx context.Context, purpose GroupPurpose, member uint32, token [32]byte) (*comm.Comm, uint32, [32]byte, error) {
	for {
		g.mu.Lock()
		if err := ctx.Err(); err != nil {
			g.mu.Unlock()
			return nil, 0, [32]byte{}, err
		}
		for addr, s := range g.streams {
			if s.pending && s.ctx.Err() == nil && addr.key.purpose == byte(purpose) &&
				(member == 0 || member == addr.member && token == addr.key.token) {
				s.pending = false
				s.expiry.Stop()
				g.mu.Unlock()
				return comm.New(groupConn{s.app, s.drained}), addr.member, addr.key.token, nil
			}
		}
		changed := g.changed
		g.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, 0, [32]byte{}, ctx.Err()
		case <-g.ctx.Done():
			return nil, 0, [32]byte{}, io.EOF
		case <-changed:
		}
	}
}

func (g *Group) send(ctx context.Context, frame []byte) error {
	request := groupWrite{frame: frame, done: make(chan struct{})}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-g.ctx.Done():
		return io.EOF
	case g.out <- request:
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-g.ctx.Done():
		return io.EOF
	case <-request.done:
		return nil
	}
}

func (g *Group) write() {
	defer g.Close()
	for {
		select {
		case <-g.ctx.Done():
			return
		case request := <-g.out:
			if writeGroup(g.wire, request.frame) != nil {
				return
			}
			close(request.done)
		}
	}
}

func (g *Group) read() {
	defer g.Close()
	for {
		frame, err := g.wire.ReceiveWithDeadlineLimit(time.Now().Add(groupLifetime), groupHeader+groupPayload)
		if err != nil {
			return
		}
		op, member, key, valid := parseGroupFrame(frame)
		if !valid || op == groupAllow || member == g.id {
			return
		}
		addr := groupAddress{member, key}
		g.mu.Lock()
		switch op {
		case groupDepart:
			for address, s := range g.streams {
				if address.member == member {
					g.deliver(s, nil)
				}
			}
		case groupOpen:
			g.newStream(addr, true)
		case groupEnd, groupData:
			if s := g.streams[addr]; s != nil {
				if op == groupEnd {
					g.deliver(s, nil)
				} else {
					g.deliver(s, frame[groupHeader:])
				}
			}
		case groupAck:
			if s := g.streams[addr]; s != nil {
				select {
				case s.credit <- struct{}{}:
				default:
				}
			}
		}
		g.mu.Unlock()
	}
}

func (g *Group) deliver(s *groupStream, b []byte) {
	if s.inputEnded {
		return
	}
	s.inputEnded = len(b) == 0
	select {
	case s.in <- b:
	default:
		s.cancel()
	}
}

// newStream runs under mu. net.Pipe gives the virtual stream local deadlines,
// while bounded queues keep its reader from blocking unrelated streams.
func (g *Group) newStream(addr groupAddress, pending bool) *groupStream {
	if g.ctx.Err() != nil || g.streams[addr] != nil || len(g.streams) >= 64 {
		return nil
	}
	count := 0
	for address := range g.streams {
		if address.member == addr.member {
			count++
		}
	}
	if count >= 4 {
		return nil
	}
	pipe, app := net.Pipe()
	ctx, cancel := context.WithCancel(g.ctx)
	const window = 8
	s := &groupStream{pipe: pipe, app: app, ctx: ctx, cancel: cancel, in: make(chan []byte, window+1), credit: make(chan struct{}, window), drained: make(chan struct{}), pending: pending}
	for range window {
		s.credit <- struct{}{}
	}
	g.streams[addr] = s
	close(g.changed)
	g.changed = make(chan struct{})
	context.AfterFunc(ctx, func() { pipe.Close() })
	if pending {
		s.expiry = time.AfterFunc(15*time.Second, func() {
			g.mu.Lock()
			defer g.mu.Unlock()
			if s.pending {
				s.cancel()
			}
		})
	}
	go func() {
		defer s.cancel()
		for {
			select {
			case <-s.ctx.Done():
				return
			case b := <-s.in:
				if len(b) == 0 {
					return
				}
				if _, err := pipe.Write(b); err != nil {
					return
				}
				if g.send(s.ctx, makeGroupFrame(groupAck, addr.member, addr.key, nil)) != nil {
					return
				}
			}
		}
	}()
	go g.pump(addr, s)
	return s
}

func (g *Group) pump(addr groupAddress, s *groupStream) {
	defer close(s.drained)
	defer func() {
		s.cancel()
		g.mu.Lock()
		if s.expiry != nil {
			s.expiry.Stop()
		}
		delete(g.streams, addr)
		g.mu.Unlock()
		ctx, cancel := context.WithTimeout(g.ctx, time.Second)
		defer cancel()
		_ = g.send(ctx, makeGroupFrame(groupEnd, addr.member, addr.key, nil))
	}()
	buf := make([]byte, groupPayload)
	for {
		n, err := s.pipe.Read(buf)
		if n > 0 {
			wait, cancel := context.WithTimeout(s.ctx, groupWriteTimeout)
			select {
			case <-s.credit:
			case <-wait.Done():
				cancel()
				return
			}
			e := g.send(wait, makeGroupFrame(groupData, addr.member, addr.key, buf[:n]))
			cancel()
			if e != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

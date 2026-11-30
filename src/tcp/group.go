package tcp

import (
	"encoding/binary"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/schollz/croc/v11/src/comm"
	"golang.org/x/time/rate"
)

const (
	groupPrefix              = "@group-v1/"
	GroupOwner        uint32 = 1
	groupHeader              = 38 // operation, member ID, stream purpose, stream token
	groupPayload             = 32 << 10
	groupLifetime            = 30 * time.Minute
	groupWriteTimeout        = 10 * time.Second
)

const (
	groupOpen byte = iota + 1
	groupData
	groupEnd
	groupAck
	groupAllow
	groupDepart
)

var ErrGroupProtocol = errors.New("relay group protocol unavailable or invalid; use an upgraded croc relay")
var ErrGroupUnsupported = errors.New("relay supports pairwise rooms only; use an upgraded croc relay for mesh")

func parseGroupRoom(room string) (id string, limit int, senderOnly, valid bool) {
	parts := strings.Split(strings.TrimPrefix(room, groupPrefix), "/")
	if len(parts) != 2 || len(parts[0]) != 64 {
		return "", 0, false, false
	}
	raw, err := hex.DecodeString(parts[0])
	if err != nil || hex.EncodeToString(raw) != parts[0] {
		return "", 0, false, false
	}
	switch parts[1] {
	case "join", "receive":
		return parts[0], 0, parts[1] == "receive", true
	}
	capacity, senderOnly := strings.CutPrefix(parts[1], "send-")
	limit, err = strconv.Atoi(capacity)
	minimum := 1
	if senderOnly {
		minimum = 2
	}
	return parts[0], limit, senderOnly, err == nil && limit >= minimum && limit <= 20
}

type groupRegistry struct {
	sync.Mutex
	rooms map[string]*groupRoom
}

type groupRoom struct {
	peers      map[uint32]*groupMember
	next       uint32
	limit      int
	senderOnly bool
	expires    time.Time
}

type groupMember struct {
	wire     *comm.Comm
	out      chan []byte
	approved bool
}

func (s *server) serveGroup(c *comm.Comm, room string, confirm func(string) error) error {
	id, limit, senderOnly, _ := parseGroupRoom(room)
	g := &s.groups
	g.Lock()
	if g.rooms == nil {
		g.rooms = make(map[string]*groupRoom)
	}
	r := g.rooms[id]
	var rejected string
	switch {
	case limit != 0 && r != nil:
		rejected = "group already exists"
	case limit != 0 && len(g.rooms) >= s.maxRoomsOpen:
		rejected = "group unavailable"
	case limit != 0:
		r = &groupRoom{peers: make(map[uint32]*groupMember), limit: limit, senderOnly: senderOnly, expires: time.Now().Add(groupLifetime)}
		g.rooms[id] = r
	case r == nil || r.senderOnly != senderOnly || r.peers[GroupOwner] == nil:
		rejected = "group unavailable"
	case len(r.peers) >= r.limit+1 || r.next >= 101:
		rejected = "group full"
	}
	if rejected != "" {
		g.Unlock()
		return confirm(rejected)
	}
	r.next++
	self := r.next
	m := &groupMember{wire: c, out: make(chan []byte, 64), approved: self == GroupOwner}
	r.peers[self] = m
	g.Unlock()

	done := make(chan struct{})
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		// Admission is written before starting the forwarding loop.
		if c.Connection().SetWriteDeadline(time.Now().Add(groupWriteTimeout)) != nil || confirm("ok") != nil {
			c.Close()
			return
		}
		welcome := [5]byte{'G'}
		binary.BigEndian.PutUint32(welcome[1:], self)
		if writeGroup(c, welcome[:]) != nil {
			c.Close()
			return
		}
		for {
			select {
			case <-done:
				return
			case b := <-m.out:
				if writeGroup(c, b) != nil {
					c.Close()
					return
				}
			}
		}
	}()
	defer func() {
		close(done)
		c.Close()
		<-writerDone
		g.Lock()
		defer g.Unlock()
		delete(r.peers, self)
		if len(r.peers) == 0 {
			delete(g.rooms, id)
		}
		depart := makeGroupFrame(groupDepart, self, groupStreamKey{}, nil)
		for _, peer := range r.peers {
			// Departure is advisory. A slow queue must not block other members.
			select {
			case peer.out <- depart:
			default:
			}
		}
	}()
	pending := time.AfterFunc(25*time.Second, func() {
		g.Lock()
		defer g.Unlock()
		if !m.approved {
			c.Close()
		}
	})
	defer pending.Stop()

	streamOpens := rate.NewLimiter(16, 32)
	for {
		b, err := c.ReceiveWithDeadlineLimit(r.expires, groupHeader+groupPayload)
		if err != nil {
			return err
		}
		op, target, key, valid := parseGroupFrame(b)
		if !valid || target == self || op == groupDepart || (op == groupAllow && self != GroupOwner) {
			return ErrGroupProtocol
		}
		if op == groupOpen && !streamOpens.Allow() {
			return ErrGroupProtocol
		}
		g.Lock()
		dst := r.peers[target]
		switch {
		case dst == nil || (r.senderOnly && self != GroupOwner && target != GroupOwner):
			if op == groupOpen {
				select {
				case m.out <- makeGroupFrame(groupEnd, target, key, nil):
				default:
				}
			}
		case op == groupAllow:
			dst.approved = true
		case self == GroupOwner || target == GroupOwner || (m.approved && dst.approved):
			binary.BigEndian.PutUint32(b[1:5], self)
			select {
			case dst.out <- b:
			default:
				// A blocked receiver has a fixed buffer and cannot stall the room.
				dst.wire.Close()
			}
		}
		g.Unlock()
	}
}

type groupStreamKey struct {
	purpose byte
	token   [32]byte
}

func makeGroupFrame(op byte, member uint32, key groupStreamKey, payload []byte) []byte {
	b := make([]byte, groupHeader+len(payload))
	b[0] = op
	binary.BigEndian.PutUint32(b[1:5], member)
	b[5] = key.purpose
	copy(b[6:groupHeader], key.token[:])
	copy(b[groupHeader:], payload)
	return b
}

func parseGroupFrame(b []byte) (op byte, member uint32, key groupStreamKey, valid bool) {
	if len(b) < groupHeader {
		return
	}
	op, member = b[0], binary.BigEndian.Uint32(b[1:5])
	key.purpose = b[5]
	copy(key.token[:], b[6:groupHeader])
	switch op {
	case groupData:
		valid = len(b) > groupHeader && key.purpose != 0
	case groupOpen, groupEnd, groupAck:
		valid = len(b) == groupHeader && key.purpose != 0
	case groupAllow, groupDepart:
		valid = len(b) == groupHeader && key == (groupStreamKey{})
	}
	return op, member, key, valid && member != 0
}

func writeGroup(c *comm.Comm, frame []byte) error {
	if err := c.Connection().SetWriteDeadline(time.Now().Add(groupWriteTimeout)); err != nil {
		return err
	}
	return c.Send(frame)
}

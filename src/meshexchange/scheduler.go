package meshexchange

import (
	"math/rand/v2"
	"sync"
	"time"
)

type ChunkState uint8

const (
	Missing ChunkState = iota
	Requested
	Received
	Verified
)

type Request struct {
	ID       uint64
	Index    int
	Peer     string
	Deadline time.Time
}
type chunkState struct {
	state    ChunkState
	owners   map[uint64]Request
	attempts int
}
type peerAvailability struct {
	have           []bool
	inflight       int
	origin, banned bool
	coolUntil      time.Time
	expires        time.Time
	failures       int
}
type SchedulerStats struct {
	Outstanding, PeakOutstanding, Timeouts, Reassignments, Duplicates, StaleAvailability, CircuitBreaks int
	ResponseSamples                                                                                     int
	ResponseMicros                                                                                      int64
}

// ChunkScheduler is download request ownership, not another upload bandwidth
// limiter. It complements the native multi upload scheduler instead of copying it.
type ChunkScheduler struct {
	mu             sync.Mutex
	chunks         []chunkState
	peers          map[string]*peerAvailability
	next           uint64
	window         int
	timeout, grace time.Duration
	started        time.Time
	endgame        bool
	stats          SchedulerStats
	retired        map[uint64]Request
	retiredOrder   []uint64
	blocked        map[string]bool
	cursor         int
	start          int
	remaining      int
	active         map[int]bool
}

// setStart changes only tie-breaking, never chunk ownership or availability.
// A receiver can still fetch every chunk if its peers are absent or slow.
func (s *ChunkScheduler) setStart(start int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if start < 0 || start >= max(1, len(s.chunks)) || s.next != 0 {
		return ErrProtocol
	}
	s.start, s.cursor = start, start
	return nil
}

func (s *ChunkScheduler) rank(index int) int {
	return (index - s.start + len(s.chunks)) % len(s.chunks)
}

func NewChunkScheduler(count, window int, timeout, grace time.Duration, endgame bool) (*ChunkScheduler, error) {
	if count < 0 || count > MaxChunks || window < 1 || window > 4 || timeout < 100*time.Millisecond || timeout > 10*time.Second || grace < 0 || grace > 10*time.Second {
		return nil, ErrProtocol
	}
	return &ChunkScheduler{chunks: make([]chunkState, count), remaining: count, active: map[int]bool{}, peers: map[string]*peerAvailability{}, blocked: map[string]bool{}, retired: map[uint64]Request{}, window: window, timeout: timeout, grace: grace, started: time.Now(), endgame: endgame}, nil
}
func (s *ChunkScheduler) retire(r Request) {
	if len(s.retiredOrder) >= 128 {
		delete(s.retired, s.retiredOrder[0])
		s.retiredOrder = s.retiredOrder[1:]
	}
	s.retired[r.ID] = r
	s.retiredOrder = append(s.retiredOrder, r.ID)
}
func (s *ChunkScheduler) Known(id string, request uint64, index int) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if index < 0 || index >= len(s.chunks) {
		return false
	}
	if r, ok := s.retired[request]; ok {
		return r.Peer == id && r.Index == index
	}
	r, ok := s.chunks[index].owners[request]
	return ok && r.Peer == id
}
func (s *ChunkScheduler) AddPeer(id string, origin bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.peers[id]; ok || len(s.peers) >= 20 || s.blocked[id] || len(s.blocked) >= 100 {
		return ErrProtocol
	}
	s.peers[id] = &peerAvailability{have: make([]bool, len(s.chunks)), origin: origin}
	return nil
}
func (s *ChunkScheduler) dropOwnersLocked(id string) {
	for i := range s.active {
		c := &s.chunks[i]
		for key, r := range c.owners {
			if r.Peer == id {
				s.retire(r)
				delete(c.owners, key)
				s.stats.Outstanding--
				s.stats.Reassignments++
			}
		}
		if len(c.owners) == 0 && c.state == Requested {
			c.state = Missing
			delete(s.active, i)
		}
	}
}
func (s *ChunkScheduler) RemovePeer(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.dropOwnersLocked(id)
	delete(s.peers, id)
}
func (s *ChunkScheduler) Ban(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.dropOwnersLocked(id)
	if p := s.peers[id]; p != nil {
		s.blocked[id] = true
		p.banned = true
		p.inflight = 0
	}
}
func (s *ChunkScheduler) Have(id string, bitmap []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := s.peers[id]
	if p == nil || len(bitmap) != (len(s.chunks)+7)/8 {
		return ErrProtocol
	}
	for i := range p.have {
		p.have[i] = bitmap[i/8]&(1<<uint(i%8)) != 0
	}
	p.expires = time.Now().Add(6 * time.Second)
	return nil
}
func (s *ChunkScheduler) HaveChunk(id string, index int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	p := s.peers[id]
	if p == nil || index < 0 || index >= len(s.chunks) {
		return ErrProtocol
	}
	p.have[index] = true
	p.expires = time.Now().Add(6 * time.Second)
	return nil
}
func (s *ChunkScheduler) Expire(now time.Time) []Request {
	s.mu.Lock()
	defer s.mu.Unlock()
	var expired []Request
	for id, p := range s.peers {
		if !p.expires.IsZero() && !now.Before(p.expires) {
			s.dropOwnersLocked(id)
			p.inflight = 0
			clear(p.have)
			p.expires = time.Time{}
			s.stats.StaleAvailability++
		}
	}
	for i := range s.active {
		c := &s.chunks[i]
		if c.state != Requested {
			continue
		}
		for key, r := range c.owners {
			if !now.Before(r.Deadline) {
				expired = append(expired, r)
				s.retire(r)
				delete(c.owners, key)
				if p := s.peers[r.Peer]; p != nil {
					p.inflight--
					p.failures++
					base := min(2*time.Second, s.timeout*time.Duration(1<<min(p.failures-1, 4)))
					p.coolUntil = now.Add(base + time.Duration(rand.Int64N(int64(base/4)+1)))
					if p.failures >= 3 {
						p.coolUntil = now.Add(3 * time.Second)
						s.stats.CircuitBreaks++
					}
				}
				s.stats.Outstanding--
				s.stats.Timeouts++
				s.stats.Reassignments++
			}
		}
		if len(c.owners) == 0 {
			c.state = Missing
			delete(s.active, i)
		}
	}
	return expired
}
func (s *ChunkScheduler) Pick(now time.Time) ([]Request, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.chunks) > LegacyMaxChunks {
		return s.pickLarge(now)
	}
	var result []Request
	remaining := s.remaining
	for {
		bestIndex := -1
		bestPeer := ""
		bestRarity := 100
		bestLoad := 100
		bestOrigin := true
		for i := range s.chunks {
			c := &s.chunks[i]
			if c.state == Verified || c.state == Received {
				continue
			}
			duplicate := c.state == Requested
			if duplicate && (!s.endgame || remaining > 2 || len(c.owners) >= 2) {
				continue
			}
			if duplicate {
				oldEnough := false
				for _, r := range c.owners {
					oldEnough = oldEnough || now.After(r.Deadline.Add(-s.timeout/2))
				}
				if !oldEnough {
					continue
				}
			}
			if c.attempts >= 8 {
				if duplicate {
					continue
				}
				return result, ErrExhausted
			}
			rarity := 0
			for _, p := range s.peers {
				if !p.banned && now.Before(p.expires) && p.have[i] {
					rarity++
				}
			}
			for id, p := range s.peers {
				if p.banned || !now.Before(p.expires) || now.Before(p.coolUntil) || !p.have[i] || p.inflight >= s.window || p.origin && now.Sub(s.started) < s.grace {
					continue
				}
				owned := false
				for _, r := range c.owners {
					owned = owned || r.Peer == id
				}
				if owned {
					continue
				}
				if bestIndex < 0 || bestOrigin && !p.origin || p.origin == bestOrigin && (rarity < bestRarity || rarity == bestRarity && (p.inflight < bestLoad || p.inflight == bestLoad && (s.rank(i) < s.rank(bestIndex) || i == bestIndex && id < bestPeer))) {
					bestIndex = i
					bestPeer = id
					bestRarity = rarity
					bestLoad = p.inflight
					bestOrigin = p.origin
				}
			}
		}
		if bestIndex < 0 {
			break
		}
		c := &s.chunks[bestIndex]
		s.next++
		r := Request{s.next, bestIndex, bestPeer, now.Add(s.timeout)}
		if c.owners == nil {
			c.owners = map[uint64]Request{}
		}
		if len(c.owners) > 0 {
			s.stats.Duplicates++
		}
		c.owners[r.ID] = r
		s.active[bestIndex] = true
		c.state = Requested
		c.attempts++
		s.peers[bestPeer].inflight++
		s.stats.Outstanding++
		s.stats.PeakOutstanding = max(s.stats.PeakOutstanding, s.stats.Outstanding)
		result = append(result, r)
	}
	return result, nil
}
func (s *ChunkScheduler) Begin(id string, request uint64, index int) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if index < 0 || index >= len(s.chunks) {
		return false
	}
	c := &s.chunks[index]
	r, ok := c.owners[request]
	if !ok || r.Peer != id || c.state != Requested {
		return false
	}
	c.state = Received
	s.stats.ResponseSamples++
	s.stats.ResponseMicros += max(int64(0), time.Since(r.Deadline.Add(-s.timeout)).Microseconds())
	return true
}
func (s *ChunkScheduler) Finish(index int, valid bool) []Request {
	s.mu.Lock()
	defer s.mu.Unlock()
	c := &s.chunks[index]
	if c.state == Verified {
		return nil
	}
	delete(s.active, index)
	var cancelled []Request
	for _, r := range c.owners {
		cancelled = append(cancelled, r)
		s.retire(r)
		if p := s.peers[r.Peer]; p != nil {
			p.inflight--
			if valid {
				p.failures = 0
				p.coolUntil = time.Time{}
			}
		}
		s.stats.Outstanding--
	}
	c.owners = nil
	if valid {
		s.remaining--
		c.state = Verified
	} else {
		c.state = Missing
	}
	return cancelled
}
func (s *ChunkScheduler) Reject(id string, request uint64, index int, missing ...bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if index < 0 || index >= len(s.chunks) {
		return
	}
	c := &s.chunks[index]
	r, ok := c.owners[request]
	if ok && r.Peer == id {
		s.retire(r)
		delete(c.owners, request)
		if p := s.peers[id]; p != nil {
			p.inflight--
			if len(missing) == 0 || missing[0] {
				p.have[index] = false
			} else {
				p.coolUntil = time.Now().Add(50 * time.Millisecond)
			}
		}
		s.stats.Outstanding--
		s.stats.Reassignments++
		if len(c.owners) == 0 && c.state == Requested {
			c.state = Missing
			delete(s.active, index)
		}
	}
}
func (s *ChunkScheduler) Snapshot() SchedulerStats { s.mu.Lock(); defer s.mu.Unlock(); return s.stats }
func (s *ChunkScheduler) Complete() bool           { s.mu.Lock(); defer s.mu.Unlock(); return s.remaining == 0 }
func (s *ChunkScheduler) State(index int) ChunkState {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.chunks[index].state
}

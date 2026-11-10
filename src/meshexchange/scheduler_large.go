package meshexchange

import (
	"sort"
	"time"
)

// A bounded candidate scan avoids rescanning the entire2GiB manifest for every
// permit. Rarest-first applies inside this rotating window; a scan wraps even
// when the available chunks are sparse. No payload cache is retained.
func (s *ChunkScheduler) pickLarge(now time.Time) ([]Request, error) {
	type candidate struct {
		index, rarity int
		peer          bool
	}
	pool := make([]candidate, 0, 512)
	remaining := s.remaining
	limit := min(len(s.chunks), 512)
	if remaining <= 2 {
		limit = len(s.chunks)
	}
	for step := 0; step < limit; step++ {
		i := (s.cursor + step) % len(s.chunks)
		c := &s.chunks[i]
		if c.state == Verified || c.state == Received {
			continue
		}
		if c.state == Requested {
			if !s.endgame || remaining > 2 || len(c.owners) >= 2 {
				continue
			}
			old := false
			for _, r := range c.owners {
				old = old || now.After(r.Deadline.Add(-s.timeout/2))
			}
			if !old {
				continue
			}
		}
		if c.attempts >= 8 {
			if c.state == Requested {
				continue
			}
			return nil, ErrExhausted
		}
		item := candidate{index: i}
		for _, p := range s.peers {
			if !p.banned && now.Before(p.expires) && p.have[i] {
				item.rarity++
				item.peer = item.peer || !p.origin
			}
		}
		if item.rarity > 0 {
			pool = append(pool, item)
		}
	}
	s.cursor = (s.cursor + limit) % max(1, len(s.chunks))
	sort.Slice(pool, func(i, j int) bool {
		a, b := pool[i], pool[j]
		if a.peer != b.peer {
			return a.peer
		}
		if a.rarity != b.rarity {
			return a.rarity < b.rarity
		}
		return s.rank(a.index) < s.rank(b.index)
	})
	var result []Request
	for _, item := range pool {
		c := &s.chunks[item.index]
		id := ""
		best := int64(1 << 62)
		origin := true
		for key, p := range s.peers {
			if p.banned || !now.Before(p.expires) || now.Before(p.coolUntil) || !p.have[item.index] || p.inflight >= s.window || p.origin && now.Sub(s.started) < s.grace {
				continue
			}
			owned := false
			for _, r := range c.owners {
				owned = owned || r.Peer == key
			}
			if owned {
				continue
			}
			// Consecutive failures penalize weak peers independently of rarity.
			score := int64(p.inflight*10 + p.failures*20)
			if id == "" || origin && !p.origin || origin == p.origin && (score < best || score == best && key < id) {
				id, best, origin = key, score, p.origin
			}
		}
		if id == "" {
			continue
		}
		s.next++
		r := Request{s.next, item.index, id, now.Add(s.timeout)}
		if c.owners == nil {
			c.owners = map[uint64]Request{}
		}
		if len(c.owners) > 0 {
			s.stats.Duplicates++
		}
		c.owners[r.ID] = r
		s.active[item.index] = true
		c.state = Requested
		c.attempts++
		s.peers[id].inflight++
		s.stats.Outstanding++
		s.stats.PeakOutstanding = max(s.stats.PeakOutstanding, s.stats.Outstanding)
		result = append(result, r)
	}
	if len(result) > 0 {
		// Continue after admitted work instead of skipping 512 positions per
		// tick. Empty/sparse windows still advance by the full scan above.
		s.cursor = (result[len(result)-1].Index + 1) % len(s.chunks)
	}
	return result, nil
}

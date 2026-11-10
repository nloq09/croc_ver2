package meshexchange

import "time"

const speedRecheck = 2 * time.Second

type sourceChoice struct {
	id     string
	eta    time.Duration
	probe  bool
	origin bool
}

type chunkChoice struct {
	index, rarity int
	source        sourceChoice
}

func (s *ChunkScheduler) eligibleSource(id string, p *peerAvailability, index int, now time.Time) bool {
	if p.banned || !now.Before(p.expires) || now.Before(p.coolUntil) || !p.have[index] || p.origin && now.Sub(s.started) < s.grace {
		return false
	}
	for _, r := range s.chunks[index].owners {
		if r.Peer == id {
			return false
		}
	}
	return true
}

func (s *ChunkScheduler) sourceETA(p *peerAvailability) time.Duration {
	service := p.service
	if p.samples == 0 {
		service = min(s.timeout/2, 250*time.Millisecond)
	}
	return service * time.Duration(p.inflight+1) * time.Duration(1+min(p.failures, 4))
}

// A slow idle link need not receive another chunk just because the fastest link
// has filled its window. Compare it with waiting behind that link's queued work.
// New/idle links get bounded real-chunk trials, never synthetic network probes.
func (s *ChunkScheduler) chooseSource(index int, now time.Time) sourceChoice {
	best := sourceChoice{}
	soonest := time.Duration(1<<63 - 1)
	for id, p := range s.peers {
		if !s.eligibleSource(id, p, index, now) {
			continue
		}
		eta := s.sourceETA(p)
		soonest = min(soonest, eta)
		if p.inflight >= s.window {
			continue
		}
		probe := p.inflight == 0 && (p.lastPick.IsZero() || now.Sub(p.lastPick) >= speedRecheck)
		candidate := sourceChoice{id, eta, probe, p.origin}
		if best.id == "" || probe && !best.probe || probe == best.probe && (eta < best.eta || eta == best.eta && (best.origin && !p.origin || p.origin == best.origin && id < best.id)) {
			best = candidate
		}
	}
	if best.id != "" && !best.probe && best.eta > soonest+soonest/4 {
		return sourceChoice{}
	}
	return best
}

func (s *ChunkScheduler) betterChunk(a, b chunkChoice) bool {
	if b.index < 0 {
		return true
	}
	if a.source.probe != b.source.probe {
		return a.source.probe
	}
	if a.rarity != b.rarity {
		return a.rarity < b.rarity
	}
	if a.source.eta != b.source.eta {
		return a.source.eta < b.source.eta
	}
	if a.source.origin != b.source.origin {
		return !a.source.origin // equal measured cost can still offload the sender
	}
	if a.index != b.index {
		return s.rank(a.index) < s.rank(b.index)
	}
	return a.source.id < b.source.id
}

func (s *ChunkScheduler) recordPick(choice sourceChoice, now time.Time) {
	p := s.peers[choice.id]
	p.inflight++
	p.lastPick = now
	if choice.probe {
		s.stats.SpeedProbes++
	}
	if p.origin {
		s.stats.SenderRequests++
	} else {
		s.stats.PeerRequests++
	}
}

// Only the winning, hash-verified response trains the estimator. Advertised
// HAVE, corrupt bytes, cancelled endgame owners and late DATA earn no credit.
func (s *ChunkScheduler) recordVerified(c *chunkState, sample responseSample) {
	if _, owned := c.owners[sample.request.ID]; !owned || sample.bytes <= 0 || sample.bytes > 32*1024 {
		return
	}
	p := s.peers[sample.request.Peer]
	if p == nil {
		return
	}
	elapsed := sample.at.Sub(sample.request.Deadline.Add(-s.timeout))
	if elapsed < 0 {
		return
	}
	elapsed = min(elapsed, s.timeout*8)
	// Normalize the short tail; bound tiny-file noise and extreme observations.
	service := max(time.Millisecond, min(s.timeout*8, elapsed*32768/time.Duration(max(sample.bytes, 1024))))
	if p.samples == 0 {
		p.service = service
	} else {
		p.service = (3*p.service + service) / 4
	}
	p.samples++
	p.failures = 0
	p.coolUntil = time.Time{}
	s.stats.VerifiedSpeedSamples++
}

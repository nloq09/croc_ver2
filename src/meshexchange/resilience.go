package meshexchange

import (
	"errors"
	"time"

	"github.com/schollz/croc/v11/src/mesh"
)

var ErrInsufficientAvailability = errors.New("mesh insufficient availability: sender offline and verified chunks unavailable on live authorized peers")

// SourceOffline is called only by the authenticated control adapter. It grants
// no new authority; existing pair tickets still expire at their signed deadline.
func (e *Endpoint) SourceOffline() {
	e.mu.Lock()
	if e.sourceOffline.IsZero() {
		e.sourceOffline = time.Now()
	}
	e.mu.Unlock()
}

func (s *ChunkScheduler) Restore(v *mesh.VerifiedChunkSet, file mesh.FileID) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.chunks {
		if len(s.chunks[i].owners) != 0 {
			return ErrProtocol
		}
		if v.Has(mesh.ChunkID{File: file, Index: i}) && s.chunks[i].state != Verified {
			s.remaining--
			s.chunks[i].state = Verified
		}
	}
	return nil
}

// Available deliberately excludes stale or banned claims. Hash verification is
// still mandatory on DATA; a dishonest claim cannot make corrupt bytes valid.
func (s *ChunkScheduler) Available(now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, c := range s.chunks {
		if c.state == Verified || c.state == Received {
			continue
		}
		found := false
		for _, p := range s.peers {
			if !p.banned && now.Before(p.expires) && p.have[i] {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

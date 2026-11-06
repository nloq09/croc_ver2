package mesh

import (
	"context"
	"errors"
	"sort"
	"sync"
)

// PeerState is membership only; it makes no unverified seeder/have claims and
// carries no address or invitation. Authentication/admission precedes Register.
type PeerStatus string

const (
	PeerAdmitted     PeerStatus = "admitted"
	PeerReceiving    PeerStatus = "receiving"
	PeerDisconnected PeerStatus = "disconnected"
)

type PeerState struct {
	ID     string
	Status PeerStatus
}
type SwarmState struct {
	mu    sync.RWMutex
	id    SwarmID
	peers map[string]PeerState
}

func NewSwarmState(t *TrustedManifest) (*SwarmState, error) {
	if t == nil || len(t.files) == 0 || !validHex(string(t.manifest.Swarm), 32) {
		return nil, ErrManifest
	}
	return &SwarmState{id: t.manifest.Swarm, peers: make(map[string]PeerState)}, nil
}
func (s *SwarmState) Register(peer string) error {
	if !validHex(peer, 16) {
		return errors.New("invalid mesh peer identity")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.peers[peer]; ok {
		return errors.New("mesh peer already registered")
	}
	if len(s.peers) >= MaxPeers {
		return errors.New("mesh peer capacity reached")
	}
	s.peers[peer] = PeerState{ID: peer, Status: PeerAdmitted}
	return nil
}
func (s *SwarmState) SetStatus(peer string, status PeerStatus) error {
	if status != PeerAdmitted && status != PeerReceiving && status != PeerDisconnected {
		return errors.New("invalid mesh peer status")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	p, ok := s.peers[peer]
	if !ok {
		return errors.New("unknown mesh peer")
	}
	p.Status = status
	s.peers[peer] = p
	return nil
}
func (s *SwarmState) Remove(peer string) { s.mu.Lock(); delete(s.peers, peer); s.mu.Unlock() }
func (s *SwarmState) Peers(ctx context.Context, swarm SwarmID) ([]PeerState, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if swarm != s.id {
		return nil, errors.New("mesh swarm mismatch")
	}
	peers := make([]PeerState, 0, len(s.peers))
	for _, p := range s.peers {
		peers = append(peers, p)
	}
	sort.Slice(peers, func(i, j int) bool { return peers[i].ID < peers[j].ID })
	return peers, nil
}

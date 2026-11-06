package mesh

import (
	"context"
	"crypto/ed25519"
)

// SnapshotProvider serves independently owned copies of one authenticated
// immutable snapshot. It performs no discovery or networking.
type SnapshotProvider struct {
	swarm SwarmID
	wire  []byte
}

func NewSnapshotProvider(e Envelope, trustedSender ed25519.PublicKey) (*SnapshotProvider, error) {
	wire, err := Encode(e)
	if err != nil {
		return nil, err
	}
	copy, err := Decode(wire)
	if err != nil {
		return nil, err
	}
	if _, err = Authenticate(copy, trustedSender); err != nil {
		return nil, err
	}
	return &SnapshotProvider{swarm: copy.Manifest.Swarm, wire: wire}, nil
}

func (p *SnapshotProvider) Manifest(ctx context.Context, swarm SwarmID) (Envelope, error) {
	if err := ctx.Err(); err != nil {
		return Envelope{}, err
	}
	if p == nil || p.swarm != swarm {
		return Envelope{}, ErrManifest
	}
	return Decode(p.wire)
}

var _ ManifestProvider = (*SnapshotProvider)(nil)
var _ PeerCoordinator = (*SwarmState)(nil)

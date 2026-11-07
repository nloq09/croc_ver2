package meshcontrol

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"io"

	"github.com/schollz/croc/v11/src/mesh"
	"golang.org/x/crypto/hkdf"
)

const ChunkFeature = "mesh-chunks-v1"
const MaxChunkPacketBytes = 64 * 1024

// ChunkHandler is explicitly negotiated and signed into grants/pair tickets.
// Bootstrap runs on the PAKE-confirmed sender channel before any chunk traffic.
// A handler owns no native file Client and cannot change the authority's roster.
type ChunkHandler interface {
	Identity() (mesh.SwarmID, string)
	Bootstrap(context.Context, *Session, bool, mesh.SwarmID, string) error
	Run(context.Context, ChunkLink) error
}
type ChunkLink struct {
	Remote  Peer
	Origin  bool // set only for the actual authenticated sender control channel
	Send    func(json.RawMessage) error
	Receive <-chan json.RawMessage
	CanSeed func() bool // consent/liveness; handler must also check verified storage
}
type chunkOutbound struct {
	body json.RawMessage
	done chan error
}

func chunkCapability(h ChunkHandler) string {
	if h != nil {
		return ChunkFeature
	}
	return ""
}
func NewChunkInvitation() (string, error) { id, e := randomID(32); return "m3-" + id, e }
func (s *Session) enableChunkPackets() {
	// Switch once, before starting workers. Distinct payload keys avoid mixing
	// legacy random nonces with chunk counter nonces under the same key.
	if s.chunkMode {
		return
	}
	info := []byte(ChunkFeature + "/traffic/" + s.binding + "/" + s.channelID)
	derive := func(key []byte) []byte {
		next := make([]byte, 32)
		_, _ = io.ReadFull(hkdf.New(sha256.New, key, nil, info), next)
		return next
	}
	tx, rx := derive(s.tx), derive(s.rx)
	clear(s.tx)
	clear(s.rx)
	s.tx, s.rx = tx, rx
	s.maxPlain = MaxChunkPacketBytes
	s.chunkMode = true
}
func (s *Session) payloadLimit() int {
	if s.maxPlain != 0 {
		return s.maxPlain
	}
	return MaxControlBytes
}

func sendChunk(ctx context.Context, queue chan<- chunkOutbound, body json.RawMessage) error {
	if len(body) > MaxChunkPacketBytes-2048 {
		return ErrProtocol
	}
	item := chunkOutbound{append(json.RawMessage(nil), body...), make(chan error, 1)}
	select {
	case queue <- item:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case e := <-item.done:
		return e
	case <-ctx.Done():
		return ctx.Err()
	}
}
func dispatchChunk(ctx context.Context, in chan<- json.RawMessage, body json.RawMessage) error {
	if len(body) == 0 || len(body) > MaxChunkPacketBytes-2048 {
		return ErrProtocol
	}
	select {
	case in <- body:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	default:
		return ErrCapacity
	}
}

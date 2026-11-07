package mesh

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"sync"
)

var ErrChunk = errors.New("invalid mesh chunk")
var ErrDuplicate = errors.New("mesh chunk already verified")

type ChunkID struct {
	File  FileID
	Index int
}

// ChunkStore must consume data synchronously, respect the context and retain no
// mutable alias. Paths/offsets come only from the authenticated manifest.
type ChunkStore interface {
	WriteChunk(context.Context, ChunkID, int64, []byte) error
}
type ManifestProvider interface {
	Manifest(context.Context, SwarmID) (Envelope, error)
}
type PeerCoordinator interface {
	Peers(context.Context, SwarmID) ([]PeerState, error)
}

// VerifiedChunkSet has no unchecked Mark/Set API. A bit is published only after
// exact length/bounds and SHA-256 pass and the synchronous store succeeds.
type VerifiedChunkSet struct {
	mu      sync.RWMutex
	trusted *TrustedManifest
	bits    map[FileID][]byte
	count   int
}

func NewVerifiedChunkSet(t *TrustedManifest) (*VerifiedChunkSet, error) {
	if t == nil || len(t.manifest.Files) == 0 {
		return nil, ErrManifest
	}
	v := &VerifiedChunkSet{trusted: t, bits: make(map[FileID][]byte)}
	for _, f := range t.manifest.Files {
		v.bits[f.ID] = make([]byte, (f.ChunkCount+7)/8)
	}
	return v, nil
}

func (v *VerifiedChunkSet) Has(id ChunkID) bool {
	v.mu.RLock()
	defer v.mu.RUnlock()
	i, ok := v.trusted.files[id.File]
	if !ok || id.Index < 0 || id.Index >= v.trusted.manifest.Files[i].ChunkCount {
		return false
	}
	return v.bits[id.File][id.Index/8]&(1<<uint(id.Index%8)) != 0
}
func (v *VerifiedChunkSet) Count() int     { v.mu.RLock(); defer v.mu.RUnlock(); return v.count }
func (v *VerifiedChunkSet) Complete() bool { return v.Count() == v.trusted.TotalChunks() }

// Identity binds permission checks to the exact authenticated source snapshot.
func (v *VerifiedChunkSet) Identity() (SwarmID, string) {
	return v.trusted.manifest.Swarm, v.trusted.manifest.Digest
}

func (v *VerifiedChunkSet) Accept(ctx context.Context, id ChunkID, data []byte, store ChunkStore) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	i, ok := v.trusted.files[id.File]
	if !ok || id.Index < 0 {
		return ErrChunk
	}
	f := &v.trusted.manifest.Files[i]
	if id.Index >= f.ChunkCount {
		return ErrChunk
	}
	offset := int64(id.Index) * ChunkSize
	if int64(len(data)) != min(int64(ChunkSize), f.Size-offset) {
		return ErrChunk
	}
	h := sha256.Sum256(data)
	if hex.EncodeToString(h[:]) != f.Chunks[id.Index] {
		return ErrChunk
	}
	if store == nil {
		return ErrChunk
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if v.bits[id.File][id.Index/8]&(1<<uint(id.Index%8)) != 0 {
		return ErrDuplicate
	}
	if err := store.WriteChunk(ctx, id, offset, data); err != nil {
		return err
	}
	v.bits[id.File][id.Index/8] |= 1 << uint(id.Index%8)
	v.count++
	return nil
}

type existingStore struct{}

func (existingStore) WriteChunk(context.Context, ChunkID, int64, []byte) error { return nil }

// VerifyFile rechecks existing/recovered disk bytes, including the full digest
// and exact EOF. No network have/bitmap claim is accepted as evidence.
func (v *VerifiedChunkSet) VerifyFile(ctx context.Context, id FileID, r io.ReaderAt) error {
	i, ok := v.trusted.files[id]
	if !ok {
		return ErrChunk
	}
	f := v.trusted.manifest.Files[i]
	h := sha256.New()
	buf := make([]byte, ChunkSize)
	for n := range f.ChunkCount {
		if err := ctx.Err(); err != nil {
			return err
		}
		size := int(min(int64(ChunkSize), f.Size-int64(n)*ChunkSize))
		if read, err := r.ReadAt(buf[:size], int64(n)*ChunkSize); err != nil || read != size {
			return ErrChunk
		}
		h.Write(buf[:size])
		err := v.Accept(ctx, ChunkID{id, n}, buf[:size], existingStore{})
		if err != nil && !errors.Is(err, ErrDuplicate) {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	var extra [1]byte
	if n, err := r.ReadAt(extra[:], f.Size); n != 0 || err != io.EOF || hex.EncodeToString(h.Sum(nil)) != f.SHA256 {
		return ErrChunk
	}
	return nil
}

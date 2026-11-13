package meshexchange

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path"
	"strings"
	"time"

	"github.com/schollz/croc/v11/src/crypt"
	"github.com/schollz/croc/v11/src/mesh"
	"github.com/schollz/croc/v11/src/receivefs"
)

var ErrCheckpoint = errors.New("mesh checkpoint invalid, expired or belongs to another manifest; use a fresh output directory")

// Checkpoints are local hints, never membership credentials or proof of data.
// Reopening happens only after a fresh source PAKE and signed admission.
type checkpoint struct {
	Version           int          `json:"version"`
	Swarm             mesh.SwarmID `json:"swarm"`
	Digest            string       `json:"digest"`
	File              mesh.FileID  `json:"file"`
	Path, Staged      string
	Size              int64
	ChunkSize, Chunks int
	Verified          []byte
	Created, Updated  time.Time
}

type persistence struct {
	name             string
	key              [32]byte
	created, flushed time.Time
}

func newPersistentStore(ctx context.Context, t *mesh.TrustedManifest, directory, secret string) (_ *Store, result error) {
	// A crash after atomic publication is idempotent: rehash an existing final
	// regular file against the newly authenticated manifest, without replacing it.
	m, err := validateManifest(t)
	if err != nil {
		return nil, err
	}
	root, err := receivefs.OpenRoot(directory)
	if err != nil {
		return nil, err
	}
	if existing, err := openPublishedStore(ctx, t, root, m.Files[0]); !errors.Is(err, os.ErrNotExist) {
		if err != nil {
			root.Close()
			return nil, err
		}
		_ = root.Remove(checkpointName(secret))
		return existing, nil
	}
	root.Close()
	s, err := newReceiveStore(t, directory)
	if err != nil {
		return nil, err
	}
	ok := false
	defer func() {
		if !ok {
			s.Close()
		}
	}()
	key := sha256.Sum256([]byte("croc/mesh-checkpoint/key/v1/" + secret))
	p := &persistence{name: checkpointName(secret), key: key, created: time.Now()}
	f, err := s.root.Open(p.name)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, ErrCheckpoint
	}
	if err == nil {
		wire, readErr := io.ReadAll(io.LimitReader(f, 16385))
		f.Close()
		if readErr != nil || len(wire) > 16384 {
			return nil, ErrCheckpoint
		}
		plain, decryptErr := crypt.Decrypt(wire, p.key[:])
		var cp checkpoint
		if decryptErr != nil || json.Unmarshal(plain, &cp) != nil {
			return nil, ErrCheckpoint
		}
		clear(plain)
		m := t.Snapshot()
		if cp.Version != 1 || cp.Swarm != m.Swarm || cp.Digest != m.Digest || cp.File != s.entry.ID || cp.Path != s.entry.Path || cp.Size != s.entry.Size || cp.ChunkSize != mesh.ChunkSize || cp.Chunks != s.entry.ChunkCount || len(cp.Verified) != (cp.Chunks+7)/8 || cp.Created.After(time.Now()) || time.Since(cp.Created) > 5*time.Minute || cp.Updated.Before(cp.Created) || cp.Updated.After(time.Now()) || path.Dir(cp.Staged) != path.Dir(s.entry.Path) || !strings.HasPrefix(path.Base(cp.Staged), ".croc-mesh-part-") || len(strings.TrimPrefix(path.Base(cp.Staged), ".croc-mesh-part-")) != 24 {
			return nil, ErrCheckpoint
		}
		if _, err = hex.DecodeString(strings.TrimPrefix(path.Base(cp.Staged), ".croc-mesh-part-")); err != nil {
			return nil, ErrCheckpoint
		}
		old, err := s.root.Open(cp.Staged)
		if err != nil {
			return nil, ErrCheckpoint
		}
		defer old.Close()
		st, err := old.Stat()
		if err != nil || !st.Mode().IsRegular() || st.Size() != s.entry.Size {
			return nil, ErrCheckpoint
		}
		// Copy verified data to an exclusively owned new stage. Concurrent attempts
		// never share a mutable file descriptor or overwrite one another's chunks.
		buffer := make([]byte, mesh.ChunkSize)
		for i := range s.entry.ChunkCount {
			if err = ctx.Err(); err != nil {
				return nil, err
			}
			offset, size, _ := bounds(s.entry, i)
			if n, e := old.ReadAt(buffer[:size], offset); e != nil || n != size {
				return nil, ErrCheckpoint
			}
			err = s.verified.Accept(ctx, mesh.ChunkID{File: s.entry.ID, Index: i}, buffer[:size], fileSink{s.file})
			if err == nil {
				s.recovered += int64(size)
			} else if !errors.Is(err, mesh.ErrChunk) {
				return nil, err
			}
		}
		p.created = cp.Created
		// Publish the new durable mapping before retiring the old stage.
		s.persistence = p
		if err = s.flushLocked(true); err != nil {
			s.persistence = nil
			return nil, err
		}
		old.Close()
		_ = s.root.Remove(cp.Staged)
	} else {
		s.persistence = p
		if err = s.flushLocked(true); err != nil {
			s.persistence = nil
			return nil, err
		}
	}
	ok = true
	return s, nil
}

func checkpointName(secret string) string {
	id := sha256.Sum256([]byte("croc/mesh-checkpoint/name/v1/" + secret))
	return path.Join(".croc-mesh-resume", hex.EncodeToString(id[:])+".checkpoint")
}

func openPublishedStore(ctx context.Context, t *mesh.TrustedManifest, root *receivefs.Root, entry mesh.File) (*Store, error) {
	st, err := root.Lstat(entry.Path)
	if err != nil {
		return nil, err
	}
	if !st.Mode().IsRegular() {
		return nil, ErrStore
	}
	f, err := root.Open(entry.Path)
	if err != nil {
		return nil, err
	}
	v, _ := mesh.NewVerifiedChunkSet(t)
	if err = v.VerifyFile(ctx, entry.ID, f); err != nil {
		f.Close()
		return nil, ErrStore
	}
	return &Store{trusted: t, entry: entry, verified: v, file: f, root: root, published: true, bad: make([]bool, entry.ChunkCount), recovered: entry.Size}, nil
}

// Caller holds store.mu. Sync data before atomically replacing its encrypted map.
func (s *Store) flushLocked(force bool) error {
	p := s.persistence
	if p == nil || s.published || !force && time.Since(p.flushed) < 250*time.Millisecond {
		return nil
	}
	if err := s.file.Sync(); err != nil {
		return err
	}
	m := s.trusted.Snapshot()
	cp := checkpoint{Version: 1, Swarm: m.Swarm, Digest: m.Digest, File: s.entry.ID, Path: s.entry.Path, Staged: s.staged, Size: s.entry.Size, ChunkSize: mesh.ChunkSize, Chunks: s.entry.ChunkCount, Created: p.created, Updated: time.Now(), Verified: make([]byte, (s.entry.ChunkCount+7)/8)}
	for i := range s.entry.ChunkCount {
		if s.verified.Has(mesh.ChunkID{File: s.entry.ID, Index: i}) && !s.bad[i] {
			cp.Verified[i/8] |= 1 << uint(i%8)
		}
	}
	plain, err := json.Marshal(cp)
	if err != nil {
		return err
	}
	wire, err := crypt.Encrypt(plain, p.key[:])
	clear(plain)
	if err != nil {
		return err
	}
	if err = s.root.WriteFileAtomic(p.name, wire, 0600); err != nil {
		return err
	}
	p.flushed = time.Now()
	return nil
}

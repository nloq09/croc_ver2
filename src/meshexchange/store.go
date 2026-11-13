package meshexchange

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path"
	"strings"
	"sync"

	"github.com/schollz/croc/v11/src/mesh"
	"github.com/schollz/croc/v11/src/receivefs"
)

// Store never writes the final destination before all chunks and full SHA256
// pass. Native receivefs supplies containment and atomic no-replace publication.
type Store struct {
	mu          sync.RWMutex
	trusted     *mesh.TrustedManifest
	entry       mesh.File
	verified    *mesh.VerifiedChunkSet
	file        *os.File
	root        *receivefs.Root
	staged      string
	published   bool
	source      bool
	bad         []bool
	persistence *persistence
	keepPartial bool
	recovered   int64
}

func validateManifest(t *mesh.TrustedManifest) (mesh.Manifest, error) {
	if t == nil {
		return mesh.Manifest{}, ErrStore
	}
	m := t.Snapshot()
	if len(m.Files) != 1 || len(m.Directories) != 0 || m.Files[0].ChunkCount > MaxChunks {
		return m, ErrStore
	}
	for component := range strings.SplitSeq(m.Files[0].Path, "/") {
		key := receivefs.CollisionKey(component)
		if key == ".croc-mesh-resume" || strings.HasPrefix(key, ".croc-mesh-part-") {
			return m, ErrStore
		}
	}
	return m, nil
}
func newSourceStore(ctx context.Context, t *mesh.TrustedManifest, file string) (*Store, error) {
	m, e := validateManifest(t)
	if e != nil {
		return nil, e
	}
	st, e := os.Lstat(file)
	if e != nil || !st.Mode().IsRegular() {
		return nil, ErrStore
	}
	f, e := os.Open(file)
	if e != nil {
		return nil, e
	}
	opened, e := f.Stat()
	if e != nil || !os.SameFile(st, opened) {
		f.Close()
		return nil, ErrStore
	}
	v, e := mesh.NewVerifiedChunkSet(t)
	if e != nil {
		f.Close()
		return nil, e
	}
	if e = v.VerifyFile(ctx, m.Files[0].ID, f); e != nil {
		f.Close()
		return nil, e
	}
	return &Store{trusted: t, entry: m.Files[0], verified: v, file: f, source: true, published: true, bad: make([]bool, m.Files[0].ChunkCount)}, nil
}
func newReceiveStore(t *mesh.TrustedManifest, directory string) (*Store, error) {
	m, e := validateManifest(t)
	if e != nil {
		return nil, e
	}
	root, e := receivefs.OpenRoot(directory)
	if e != nil {
		return nil, e
	}
	if _, e = root.Lstat(m.Files[0].Path); !errors.Is(e, os.ErrNotExist) {
		root.Close()
		return nil, ErrStore
	}
	entry := m.Files[0]
	if e = prepareDestination(root, entry.Path); e != nil {
		root.Close()
		return nil, e
	}
	f, name, e := root.CreateTemp(path.Dir(entry.Path), ".croc-mesh-part-", 0600)
	if e != nil {
		root.Close()
		return nil, e
	}
	if e = f.Truncate(entry.Size); e != nil {
		f.Close()
		root.Remove(name)
		root.Close()
		return nil, e
	}
	v, e := mesh.NewVerifiedChunkSet(t)
	if e != nil {
		f.Close()
		root.Remove(name)
		root.Close()
		return nil, e
	}
	return &Store{trusted: t, entry: entry, verified: v, file: f, root: root, staged: name, bad: make([]bool, entry.ChunkCount)}, nil
}

func prepareDestination(root *receivefs.Root, name string) error {
	dir := path.Dir(name)
	if err := root.MkdirAll(dir, 0700); err != nil {
		return err
	}
	if ok, err := root.CanPublishNew(dir); err != nil || !ok {
		return ErrStore
	}
	return nil
}

type fileSink struct{ file *os.File }

func (w fileSink) WriteChunk(ctx context.Context, _ mesh.ChunkID, offset int64, data []byte) error {
	if e := ctx.Err(); e != nil {
		return e
	}
	n, e := w.file.WriteAt(data, offset)
	if e == nil && n != len(data) {
		return io.ErrShortWrite
	}
	return e
}
func (s *Store) Accept(ctx context.Context, index int, data []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.source || s.file == nil {
		return ErrStore
	}
	if err := s.verified.Accept(ctx, mesh.ChunkID{File: s.entry.ID, Index: index}, data, fileSink{s.file}); err != nil {
		return err
	}
	return s.flushLocked(false)
}
func (s *Store) Read(ctx context.Context, index int) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.file == nil || !s.verified.Has(mesh.ChunkID{File: s.entry.ID, Index: index}) {
		return nil, ErrStore
	}
	offset, size, e := bounds(s.entry, index)
	if e != nil {
		return nil, e
	}
	if e = ctx.Err(); e != nil {
		return nil, e
	}
	data := make([]byte, size)
	n, e := s.file.ReadAt(data, offset)
	if e != nil || n != size {
		return nil, ErrStore
	}
	hash := sha256.Sum256(data)
	if hex.EncodeToString(hash[:]) != s.entry.Chunks[index] {
		s.bad[index] = true
		return nil, mesh.ErrChunk
	}
	return data, nil
}
func (s *Store) Bitmap(allowed bool) []byte {
	s.mu.RLock()
	defer s.mu.RUnlock()
	b := make([]byte, (s.entry.ChunkCount+7)/8)
	if allowed {
		for i := range s.entry.ChunkCount {
			if !s.bad[i] && s.verified.Has(mesh.ChunkID{File: s.entry.ID, Index: i}) {
				b[i/8] |= 1 << uint(i%8)
			}
		}
	}
	return b
}
func (s *Store) Complete() bool { return s.verified.Complete() }
func (s *Store) Finalize(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.published {
		return nil
	}
	if s.file == nil || !s.verified.Complete() {
		return ErrStore
	}
	if e := s.verified.VerifyFile(ctx, s.entry.ID, s.file); e != nil {
		return e
	}
	if e := s.file.Sync(); e != nil {
		return e
	}
	if e := s.root.PublishNew(s.staged, s.entry.Path); e != nil {
		return e
	}
	s.staged = ""
	s.published = true
	if s.persistence != nil {
		if err := s.root.Remove(s.persistence.name); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		clear(s.persistence.key[:])
		s.persistence = nil
	}
	return nil
}
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	var result error
	if s.persistence != nil && s.file != nil {
		result = s.flushLocked(true)
	} else if s.keepPartial && !s.published && s.file != nil {
		result = s.file.Sync()
	}
	if s.file != nil {
		result = errors.Join(result, s.file.Close())
		s.file = nil
	}
	if s.root != nil {
		if s.staged != "" && s.persistence == nil && !s.keepPartial {
			result = errors.Join(result, s.root.Remove(s.staged))
			s.staged = ""
		}
		result = errors.Join(result, s.root.Close())
		s.root = nil
	}
	if s.persistence != nil {
		clear(s.persistence.key[:])
	}
	return result
}

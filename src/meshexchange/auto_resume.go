package meshexchange

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path"

	"github.com/schollz/croc/v11/src/mesh"
	"github.com/schollz/croc/v11/src/receivefs"
)

var ErrPartialInUse = errors.New("mesh partial file is already in use in this output directory")

// The partial's name depends on the destination and file bytes, so a new
// invitation and swarm can reuse it after authenticating a fresh manifest.
// Only chunk bytes that match that manifest enter the scheduler or get shared.
func newAutoResumeStore(ctx context.Context, t *mesh.TrustedManifest, directory, legacySecret string) (*Store, error) {
	m, err := validateManifest(t)
	if err != nil {
		return nil, err
	}
	entry := m.Files[0]
	root, err := receivefs.OpenRoot(directory)
	if err != nil {
		return nil, err
	}
	if existing, err := openPublishedStore(ctx, t, root, entry); !errors.Is(err, os.ErrNotExist) {
		if err != nil {
			root.Close()
		}
		return existing, err
	}
	nameKey := sha256.Sum256([]byte(receivefs.CollisionKey(entry.Path) + "\x00" + entry.SHA256))
	staged := path.Join(path.Dir(entry.Path), ".croc-mesh-part-"+hex.EncodeToString(nameKey[:]))
	_, stageErr := root.Lstat(staged)
	if legacySecret != "" && errors.Is(stageErr, os.ErrNotExist) {
		legacy := checkpointName(legacySecret)
		if _, err := root.Lstat(legacy); err == nil {
			root.Close()
			return newPersistentStore(ctx, t, directory, legacySecret)
		} else if !errors.Is(err, os.ErrNotExist) {
			root.Close()
			return nil, err
		}
	}
	if err := prepareDestination(root, entry.Path); err != nil {
		root.Close()
		return nil, err
	}
	s := &Store{trusted: t, entry: entry, root: root, staged: staged, keepPartial: true, bad: make([]bool, entry.ChunkCount)}
	if err := s.openAndVerifyPartial(ctx); err != nil {
		s.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) openAndVerifyPartial(ctx context.Context) error {
	st, err := s.root.Lstat(s.staged)
	switch {
	case errors.Is(err, os.ErrNotExist):
	case err != nil:
		return err
	case !st.Mode().IsRegular():
		return ErrStore
	}
	f, err := s.root.OpenFile(s.staged, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	if err := lockPartial(f); err != nil {
		f.Close()
		return err
	}
	s.file = f
	s.verified, err = mesh.NewVerifiedChunkSet(s.trusted)
	if err != nil {
		return err
	}
	info, err := f.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() > s.entry.Size {
		return ErrStore
	}
	st, err = s.root.Lstat(s.staged)
	if err != nil || !os.SameFile(info, st) {
		return ErrStore
	}
	if _, err := s.root.Lstat(s.entry.Path); !errors.Is(err, os.ErrNotExist) {
		return ErrStore
	}
	if info.Size() == 0 {
		return ctx.Err()
	}
	buf := make([]byte, mesh.ChunkSize)
	for i := range s.entry.ChunkCount {
		offset, size, _ := bounds(s.entry, i)
		if offset+int64(size) > info.Size() {
			break
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, err := f.ReadAt(buf[:size], offset); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return err
		}
		err := s.verified.Accept(ctx, mesh.ChunkID{File: s.entry.ID, Index: i}, buf[:size], existingPartial{})
		if err == nil {
			s.recovered += int64(size)
		} else if !errors.Is(err, mesh.ErrChunk) {
			return err
		}
	}
	return ctx.Err()
}

// Accept verifies the existing bytes before marking the chunk as available.
// The original partial stays in place, so resuming does not copy it on disk.
type existingPartial struct{}

func (existingPartial) WriteChunk(context.Context, mesh.ChunkID, int64, []byte) error {
	return nil
}

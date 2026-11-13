package meshexchange

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/schollz/croc/v11/src/mesh"
)

func TestAutoResumeReusesOnlyMatchingChunksAcrossSwarms(t *testing.T) {
	ctx := t.Context()
	payload := bytes.Repeat([]byte{37}, 3*mesh.ChunkSize+11)
	_, first := sourceFixture(t, ctx, payload)
	_, next := sourceFixture(t, ctx, payload)
	dir := t.TempDir()
	s, err := newAutoResumeStore(ctx, first, dir, "first")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	for _, i := range []int{0, 2} {
		if err := s.Accept(ctx, i, payload[i*mesh.ChunkSize:(i+1)*mesh.ChunkSize]); err != nil {
			t.Fatal(err)
		}
	}
	if other, err := newAutoResumeStore(ctx, next, dir, "second"); !errors.Is(err, ErrPartialInUse) {
		if other != nil {
			other.Close()
		}
		t.Fatalf("concurrent partial opened: %v", err)
	}
	stage := filepath.Join(dir, filepath.FromSlash(s.staged))
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(stage, os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.WriteAt([]byte{99}, 0)
	closeErr := f.Close()
	if err != nil || closeErr != nil {
		t.Fatal(err, closeErr)
	}
	changedPayload := bytes.Clone(payload)
	changedPayload[0] = 12
	_, changed := sourceFixture(t, ctx, changedPayload)
	different, err := newAutoResumeStore(ctx, changed, dir, "different")
	if err != nil {
		t.Fatal(err)
	}
	if different.recovered != 0 || different.staged == s.staged {
		t.Fatal("different contents reused the same partial")
	}
	if err := different.Close(); err != nil {
		t.Fatal(err)
	}

	r, err := newAutoResumeStore(ctx, next, dir, "second")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if r.recovered != mesh.ChunkSize || r.verified.Count() != 1 || r.Bitmap(true)[0] != 4 || r.staged != s.staged {
		t.Fatalf("unexpected resumed data: %d bytes, bitmap %v", r.recovered, r.Bitmap(true))
	}
	for _, i := range []int{0, 1, 3} {
		end := min(len(payload), (i+1)*mesh.ChunkSize)
		if err := r.Accept(ctx, i, payload[i*mesh.ChunkSize:end]); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Finalize(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(stage); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("completed partial still exists: %v", err)
	}
	if reused, err := newAutoResumeStore(ctx, first, dir, "third"); err != nil {
		t.Fatal(err)
	} else {
		defer reused.Close()
		if !reused.Complete() || reused.recovered != int64(len(payload)) {
			t.Fatal("completed file was not reused")
		}
	}
	if other, err := newAutoResumeStore(ctx, changed, dir, "different"); !errors.Is(err, ErrStore) {
		if other != nil {
			other.Close()
		}
		t.Fatalf("existing destination with different bytes was accepted: %v", err)
	}
}

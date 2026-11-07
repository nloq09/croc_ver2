package meshexchange

import (
	"bytes"
	"context"
	"crypto/sha256"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/schollz/croc/v11/src/mesh"
)

func TestStoreCorruptReorderedChunksAtomicNoOverwriteAndRehash(t *testing.T) {
	ctx := t.Context()
	payload := bytes.Repeat([]byte{0, 255, 128, 7}, 20000)
	source, trusted := sourceFixture(t, ctx, payload)
	dir := t.TempDir()
	store, e := newReceiveStore(trusted, dir)
	if e != nil {
		t.Fatal(e)
	}
	defer store.Close()
	corrupt := append([]byte(nil), payload[:mesh.ChunkSize]...)
	corrupt[0] ^= 1
	if store.Accept(ctx, 0, corrupt) == nil || store.verified.Count() != 0 {
		t.Fatal("corrupt chunk marked verified")
	}
	disk := make([]byte, mesh.ChunkSize)
	store.file.ReadAt(disk, 0)
	if !bytes.Equal(disk, make([]byte, len(disk))) {
		t.Fatal("corrupt bytes written")
	}
	if _, e = os.Stat(filepath.Join(dir, "payload.bin")); !os.IsNotExist(e) {
		t.Fatal("published before full verification")
	}
	for i := store.entry.ChunkCount - 1; i >= 0; i-- {
		off, size, _ := bounds(store.entry, i)
		if e = store.Accept(ctx, i, payload[int(off):int(off)+size]); e != nil {
			t.Fatal(e)
		}
	}
	if e = store.Finalize(ctx); e != nil {
		t.Fatal(e)
	}
	actual, _ := os.ReadFile(filepath.Join(dir, "payload.bin"))
	if sha256.Sum256(actual) != sha256.Sum256(payload) {
		t.Fatal("full file hash")
	}
	if _, e = newReceiveStore(trusted, dir); e == nil {
		t.Fatal("existing destination accepted")
	}
	// Local modification after receipt is detected again before serving.
	if _, e = store.file.WriteAt([]byte{99}, 0); e != nil {
		t.Fatal(e)
	}
	if _, e = store.Read(ctx, 0); e == nil {
		t.Fatal("modified stored bytes served")
	}
	if store.Bitmap(true)[0]&1 != 0 {
		t.Fatal("known corrupt chunk advertised")
	}
	if _, e = source.store.Read(ctx, 0); e != nil {
		t.Fatal(e)
	}
}
func TestPublicationRaceKeepsOriginalAndPartialCleanup(t *testing.T) {
	_, trusted := sourceFixture(t, t.Context(), []byte{0, 1, 2, 3})
	dir := t.TempDir()
	store, e := newReceiveStore(trusted, dir)
	if e != nil {
		t.Fatal(e)
	}
	if e = store.Accept(t.Context(), 0, []byte{0, 1, 2, 3}); e != nil {
		t.Fatal(e)
	}
	destination := filepath.Join(dir, "payload.bin")
	original := []byte("do not replace")
	os.WriteFile(destination, original, 0600)
	if store.Finalize(t.Context()) == nil {
		t.Fatal("replaced a raced destination")
	}
	actual, _ := os.ReadFile(destination)
	if !bytes.Equal(actual, original) {
		t.Fatal("original overwritten")
	}
	name := store.staged
	store.Close()
	if _, e = os.Stat(filepath.Join(dir, filepath.FromSlash(name))); !os.IsNotExist(e) {
		t.Fatal("partial file orphan")
	}
}
func TestProtocolBoundsIDsBitfieldAndUnknownFields(t *testing.T) {
	a, _ := sourceFixture(t, t.Context(), make([]byte, mesh.ChunkSize+3))
	f := a.frame("REQUEST", 0, 1)
	raw, _ := encodeFrame(f)
	if _, e := decodeFrame(raw, a.manifest); e != nil {
		t.Fatal(e)
	}
	for _, change := range []func(*Frame){func(f *Frame) { f.Index = math.MaxInt }, func(f *Frame) { f.Offset = -1 }, func(f *Frame) { f.Size = mesh.ChunkSize + 1 }, func(f *Frame) { f.File = mesh.FileID("forged") }, func(f *Frame) { f.Request = 0 }, func(f *Frame) { f.Version++ }, func(f *Frame) { f.Digest = "wrong" }, func(f *Frame) { f.Kind = "PATH" }} {
		bad := f
		change(&bad)
		raw, _ := encodeFrame(bad)
		if _, e := decodeFrame(raw, a.manifest); e == nil {
			t.Fatal("malformed message accepted", bad.Kind)
		}
	}
	bad := a.frame("BITFIELD", 0, 0)
	bad.Bitmap = []byte{255}
	raw, _ = encodeFrame(bad)
	if _, e := decodeFrame(raw, a.manifest); e == nil {
		t.Fatal("bitfield beyond manifest")
	}
	if _, e := decodeFrame([]byte(`{"kind":"PING","path":"../file"}`), a.manifest); e == nil {
		t.Fatal("unknown/path field")
	}
	if _, e := decodeFrame(make([]byte, MaxFrameBytes+1), a.manifest); e == nil {
		t.Fatal("oversized frame")
	}
	if e := a.store.Accept(context.Background(), 0, []byte{1}); e == nil {
		t.Fatal("source modified through receive store")
	}
}

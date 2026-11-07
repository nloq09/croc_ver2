package mesh

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func fixture(t *testing.T) (Envelope, *TrustedManifest, []byte, []SourceFile) {
	t.Helper()
	root := t.TempDir()
	payload := bytes.Repeat([]byte{0, 255, 17, 128, 4, 93, 0}, 10000)
	if err := os.WriteFile(filepath.Join(root, "data"), payload, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "empty"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	sources := []SourceFile{{"nested/data.bin", filepath.Join(root, "data")}, {"empty.bin", filepath.Join(root, "empty")}}
	swarm, err := NewSwarmID()
	if err != nil {
		t.Fatal(err)
	}
	m, err := Build(t.Context(), swarm, sources, []string{"empty-folder"})
	if err != nil {
		t.Fatal(err)
	}
	pub, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	e, err := Sign(m, private)
	if err != nil {
		t.Fatal(err)
	}
	trusted, err := Authenticate(e, pub)
	if err != nil {
		t.Fatal(err)
	}
	return e, trusted, payload, sources
}

func TestManifestCanonicalRoundTripAndIdentity(t *testing.T) {
	e, trusted, _, sources := fixture(t)
	b, err := Encode(e)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := Decode(b)
	if err != nil {
		t.Fatal(err)
	}
	if decoded.Manifest.Digest != e.Manifest.Digest {
		t.Fatal("serialization changed digest")
	}
	// Source enumeration does not affect canonical order/digest.
	sources[0], sources[1] = sources[1], sources[0]
	m, err := Build(t.Context(), e.Manifest.Swarm, sources, []string{"empty-folder"})
	if err != nil || m.Digest != e.Manifest.Digest {
		t.Fatal("noncanonical digest", err)
	}
	other, _ := NewSwarmID()
	otherManifest, err := Build(t.Context(), other, sources, []string{"empty-folder"})
	if err != nil || otherManifest.Digest == m.Digest || otherManifest.Files[0].ID == m.Files[0].ID {
		t.Fatal("file identity crossed swarms", err)
	}
	// Neither input envelope nor exported snapshots can mutate authenticated state.
	e.Manifest.Files[1].Chunks[0] = strings.Repeat("0", 64)
	snapshot := trusted.Snapshot()
	snapshot.Files[1].Chunks[0] = strings.Repeat("0", 64)
	if trusted.Snapshot().Files[1].Chunks[0] == snapshot.Files[1].Chunks[0] {
		t.Fatal("mutable manifest alias")
	}
}

func TestManifestRejectsTamperingAndWrongTrustAnchor(t *testing.T) {
	e, _, _, _ := fixture(t)
	wrong, _, _ := ed25519.GenerateKey(rand.Reader)
	if _, err := Authenticate(e, wrong); err == nil {
		t.Fatal("self-signed key accepted as trust root")
	}
	for _, change := range []func(*Envelope){
		func(e *Envelope) { e.Manifest.Files[1].Chunks[0] = strings.Repeat("1", 64) },
		func(e *Envelope) { e.Manifest.Files[1].Path = "../outside" },
		func(e *Envelope) { e.Manifest.Files[1].Size++ },
		func(e *Envelope) { e.Manifest.Swarm = SwarmID(strings.Repeat("a", 64)) },
		func(e *Envelope) { e.Signature[0] ^= 1 },
	} {
		wire, _ := Encode(e)
		copy, err := Decode(wire)
		if err != nil {
			t.Fatal(err)
		}
		change(&copy)
		if _, err := Authenticate(copy, ed25519.PublicKey(e.PublicKey)); err == nil {
			t.Fatal("tampered metadata accepted")
		}
	}
	// Even with a recomputed canonical digest, the sender signature must match.
	e.Manifest.Directories = []string{"other-folder"}
	e.Manifest.Digest = digest(e.Manifest)
	if _, err := Authenticate(e, ed25519.PublicKey(e.PublicKey)); err == nil {
		t.Fatal("digest without signature accepted")
	}
}

func TestManifestBoundsAndPortablePaths(t *testing.T) {
	e, _, _, sources := fixture(t)
	for _, name := range []string{"../out", "a/../../out", "/root", "C:/out", "a\\b", "a//b", "a/./b", ".ssh/key", ".croc-resume/x", "CROC-R~1/x", "CON", "a ", strings.Repeat("x", MaxPathBytes+1)} {
		copy := append([]SourceFile(nil), sources...)
		copy[0].Path = name
		if _, err := Build(t.Context(), e.Manifest.Swarm, copy, nil); err == nil {
			t.Fatalf("unsafe path accepted: %q", name)
		}
	}
	duplicates := []SourceFile{sources[0], {Path: "NESTED/DATA.bin", SourcePath: sources[0].SourcePath}}
	if _, err := Build(t.Context(), e.Manifest.Swarm, duplicates, nil); err == nil {
		t.Fatal("portable collision accepted")
	}
	for _, body := range [][]byte{nil, bytes.Repeat([]byte("x"), MaxEnvelopeBytes+1), []byte(`{"unknown":true}`)} {
		if _, err := Decode(body); err == nil {
			t.Fatal("invalid bounded JSON accepted")
		}
	}
	wire, _ := Encode(e)
	if _, err := Decode(append(wire, []byte(" {}")...)); err == nil {
		t.Fatal("trailing JSON accepted")
	}
	bad := e
	bad.Manifest.Files = append([]File(nil), e.Manifest.Files...)
	bad.Manifest.Files[1].ChunkCount = MaxChunks + 1
	b, _ := json.Marshal(bad)
	if _, err := Decode(b); err == nil {
		t.Fatal("invalid chunk count accepted")
	}
	if _, err := Build(t.Context(), e.Manifest.Swarm, make([]SourceFile, MaxFiles+1), nil); err == nil {
		t.Fatal("file count bound bypassed")
	}
	large := filepath.Join(t.TempDir(), "sparse")
	f, err := os.Create(large)
	if err != nil {
		t.Fatal(err)
	}
	err = f.Truncate(int64(MaxChunks)*ChunkSize + 1)
	f.Close()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Build(t.Context(), e.Manifest.Swarm, []SourceFile{{Path: "large", SourcePath: large}}, nil); err == nil {
		t.Fatal("chunk budget bypassed")
	}
}

func TestManifestSourceMutationAndCancellation(t *testing.T) {
	e, _, _, sources := fixture(t)
	changed := false
	_, err := build(t.Context(), e.Manifest.Swarm, sources, nil, func() {
		if changed {
			return
		}
		changed = true
		p := sources[0].SourcePath
		f, writeErr := os.OpenFile(p, os.O_WRONLY, 0600)
		if writeErr != nil {
			t.Fatal(writeErr)
		}
		_, writeErr = f.WriteAt([]byte{19}, 0)
		f.Close()
		if writeErr != nil {
			t.Fatal(writeErr)
		}
		future := time.Now().Add(time.Hour)
		if err := os.Chtimes(p, future, future); err != nil {
			t.Fatal(err)
		}
	})
	if err == nil {
		t.Fatal("same-size source mutation accepted")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := Build(ctx, e.Manifest.Swarm, sources, nil); !errors.Is(err, context.Canceled) {
		t.Fatal("hash cancellation ignored", err)
	}
	link := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(sources[0].SourcePath, link); err == nil {
		if _, err := Build(t.Context(), e.Manifest.Swarm, []SourceFile{{Path: "link", SourcePath: link}}, nil); err == nil {
			t.Fatal("source symlink accepted")
		}
	} else {
		t.Log("symlink creation unavailable; regular-file policy still checked by mode")
	}
}

type memoryStore struct {
	mu     sync.Mutex
	bytes  []byte
	writes int
	fail   bool
}

func (s *memoryStore) WriteChunk(ctx context.Context, _ ChunkID, offset int64, data []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.writes++
	if s.fail {
		return errors.New("test store unavailable")
	}
	copy(s.bytes[offset:], data)
	return nil
}

func TestVerifiedChunksRejectBeforeStoreAndPublishAfterWrite(t *testing.T) {
	_, trusted, payload, _ := fixture(t)
	v, _ := NewVerifiedChunkSet(trusted)
	f := trusted.Snapshot().Files[1]
	s := &memoryStore{bytes: make([]byte, len(payload))}
	for _, bad := range []struct {
		id   ChunkID
		data []byte
	}{
		{ChunkID{f.ID, -1}, payload[:ChunkSize]}, {ChunkID{f.ID, f.ChunkCount}, payload[:ChunkSize]},
		{ChunkID{FileID(strings.Repeat("a", 64)), 0}, payload[:ChunkSize]},
		{ChunkID{f.ID, 0}, payload[:ChunkSize-1]}, {ChunkID{f.ID, 0}, bytes.Repeat([]byte{3}, ChunkSize)},
		{ChunkID{f.ID, f.ChunkCount - 1}, payload[:ChunkSize]},
	} {
		if err := v.Accept(t.Context(), bad.id, bad.data, s); err == nil {
			t.Fatal("invalid chunk accepted")
		}
	}
	if s.writes != 0 || v.Count() != 0 {
		t.Fatal("unverified bytes reached store/bitmap")
	}
	s.fail = true
	if err := v.Accept(t.Context(), ChunkID{f.ID, 0}, payload[:ChunkSize], s); err == nil || v.Count() != 0 {
		t.Fatal("store failure published verified chunk")
	}
	s.fail = false
	var wg sync.WaitGroup
	for n := range f.ChunkCount {
		wg.Go(func() {
			start := n * ChunkSize
			end := min(start+ChunkSize, len(payload))
			if err := v.Accept(t.Context(), ChunkID{f.ID, n}, payload[start:end], s); err != nil {
				t.Error(err)
			}
		})
	}
	for range 12 {
		wg.Go(func() {
			for range 50 {
				_ = v.Has(ChunkID{f.ID, 0})
				_ = v.Count()
				_ = trusted.Snapshot()
			}
		})
	}
	wg.Wait()
	if !v.Complete() || !bytes.Equal(s.bytes, payload) {
		t.Fatal("assembly/verification incomplete")
	}
	if err := v.Accept(t.Context(), ChunkID{f.ID, 0}, payload[:ChunkSize], s); !errors.Is(err, ErrDuplicate) {
		t.Fatal("duplicate chunk accepted")
	}
	if err := v.VerifyFile(t.Context(), f.ID, bytes.NewReader(append(append([]byte(nil), payload...), 1))); err == nil {
		t.Fatal("trailing disk data accepted")
	}
	empty := trusted.Snapshot().Files[0]
	if err := v.VerifyFile(t.Context(), empty.ID, bytes.NewReader(nil)); err != nil {
		t.Fatal("empty file rejected", err)
	}
	h := sha256.Sum256(payload)
	t.Log("assembled SHA256", hex.EncodeToString(h[:]))
}

func TestEmptyVerifiedSetAndBoundedSwarmState(t *testing.T) {
	_, trusted, _, _ := fixture(t)
	if _, err := NewSwarmState(&TrustedManifest{}); err == nil {
		t.Fatal("uninitialized trust accepted")
	}
	if _, err := NewVerifiedChunkSet(nil); err == nil {
		t.Fatal("untrusted set created")
	}
	e := trusted.Snapshot()
	e.Files = e.Files[:1]
	e.Directories = nil
	e.Digest = digest(e)
	_, priv, _ := ed25519.GenerateKey(rand.Reader)
	signed, _ := Sign(e, priv)
	onlyEmpty, err := Authenticate(signed, priv.Public().(ed25519.PublicKey))
	if err != nil {
		t.Fatal(err)
	}
	v, _ := NewVerifiedChunkSet(onlyEmpty)
	if v.Count() != 0 || !v.Complete() || v.Has(ChunkID{e.Files[0].ID, 0}) {
		t.Fatal("zero-chunk set invented chunks")
	}
	s, _ := NewSwarmState(trusted)
	var wg sync.WaitGroup
	for i := range MaxPeers {
		wg.Go(func() {
			if err := s.Register(fmt.Sprintf("%032x", i+1)); err != nil {
				t.Error(err)
			}
			_, _ = s.Peers(t.Context(), e.Swarm)
		})
	}
	wg.Wait()
	peer := fmt.Sprintf("%032x", 1)
	if err := s.SetStatus(peer, PeerReceiving); err != nil {
		t.Fatal(err)
	}
	if err := s.SetStatus(peer, PeerStatus("seeder-without-proof")); err == nil {
		t.Fatal("unverified seeder status accepted")
	}
	if err := s.Register(strings.Repeat("f", 32)); err == nil {
		t.Fatal("unbounded peer admission")
	}
	if _, err := s.Peers(t.Context(), SwarmID(strings.Repeat("f", 64))); err == nil {
		t.Fatal("cross-swarm access")
	}
	s.Remove(fmt.Sprintf("%032x", 1))
	if err := s.Register(strings.Repeat("f", 32)); err != nil {
		t.Fatal("peer slot leaked")
	}
}

func TestSnapshotProviderOwnsAuthenticatedManifest(t *testing.T) {
	e, _, _, _ := fixture(t)
	p, err := NewSnapshotProvider(e, ed25519.PublicKey(e.PublicKey))
	if err != nil {
		t.Fatal(err)
	}
	first, err := p.Manifest(t.Context(), e.Manifest.Swarm)
	if err != nil {
		t.Fatal(err)
	}
	first.Manifest.Files[0].Path = "changed"
	second, err := p.Manifest(t.Context(), e.Manifest.Swarm)
	if err != nil || second.Manifest.Files[0].Path == "changed" {
		t.Fatal("provider snapshot alias", err)
	}
	if _, err := p.Manifest(t.Context(), SwarmID(strings.Repeat("b", 64))); err == nil {
		t.Fatal("provider served cross-swarm manifest")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := p.Manifest(ctx, e.Manifest.Swarm); !errors.Is(err, context.Canceled) {
		t.Fatal("provider ignored cancellation", err)
	}
}

func FuzzManifest(f *testing.F) {
	f.Add([]byte(`{}`))
	f.Add([]byte(`{"manifest":{"version":1}}`))
	f.Add([]byte{0, 255})
	f.Fuzz(func(t *testing.T, wire []byte) {
		if len(wire) > MaxEnvelopeBytes+1 {
			return
		}
		env, err := Decode(wire)
		if err == nil {
			if _, err = Encode(env); err != nil {
				t.Fatal(err)
			}
		}
	})
}

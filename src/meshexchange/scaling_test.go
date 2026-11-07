package meshexchange

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/schollz/croc/v11/src/mesh"
	"github.com/schollz/croc/v11/src/meshcontrol"
)

func TestScalableManifestBeyondLegacyAndRealPeerData(t *testing.T) {
	ctx, address, _ := relay(t)
	payload := bytes.Repeat([]byte{83, 19, 255, 0}, (33<<20)/4)
	// Build using the existing source fixture, then select the scalable handler.
	file := t.TempDir() + "/payload.bin"
	if err := os.WriteFile(file, payload, 0600); err != nil {
		t.Fatal(err)
	}
	swarm, _ := mesh.NewSwarmID()
	m, err := mesh.Build(ctx, swarm, []mesh.SourceFile{{Path: "payload.bin", SourcePath: file}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	pub, key, _ := ed25519.GenerateKey(rand.Reader)
	env, _ := mesh.Sign(m, key)
	trusted, _ := mesh.Authenticate(env, pub)
	if old, err := NewSource(ctx, env, file, Config{}); err == nil {
		old.Close()
		t.Fatal("large file entered legacy mode")
	}
	a, err := NewSource(ctx, env, file, Config{Scalable: true})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	code, _ := meshcontrol.NewScaleInvitation()
	o := meshcontrol.Options{Relay: address, Password: "private", Invitation: code, Chunks: a, Config: meshcontrol.Config{MaxPeers: 20, PeerDegree: 4}}
	authority, err := meshcontrol.Listen(ctx, o, trusted)
	if err != nil {
		t.Fatal(err)
	}
	defer authority.Close()
	b, _, _ := receiveContinuing(t, ctx, o, true, Config{Scalable: true})
	waitDone(t, b)
	c, _, _ := receiveContinuing(t, ctx, o, false, Config{Scalable: true, PeerGrace: time.Second})
	waitDone(t, c)
	if c.Snapshot().BytesFromPeers <= 0 || c.Snapshot().VerifiedChunks != 1056 {
		t.Fatal("no large authenticated peer exchange", c.Snapshot())
	}
}

func BenchmarkSchedulerLarge(b *testing.B) {
	for _, count := range []int{3200, 32768, 65536} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			s, _ := NewChunkScheduler(count, 2, time.Second, 0, false)
			s.AddPeer("source", true)
			bits := bytes.Repeat([]byte{255}, (count+7)/8)
			s.Have("source", bits)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				requests, err := s.Pick(time.Now())
				if err != nil {
					b.Fatal(err)
				}
				for _, r := range requests {
					s.Begin(r.Peer, r.ID, r.Index)
					s.Finish(r.Index, true)
				}
				if s.Complete() {
					b.StopTimer()
					s, _ = NewChunkScheduler(count, 2, time.Second, 0, false)
					s.AddPeer("source", true)
					s.Have("source", bits)
					b.StartTimer()
				}
			}
		})
	}
}

func FuzzChunkCodec(f *testing.F) {
	m := mesh.Manifest{Swarm: mesh.SwarmID(strings.Repeat("a", 64)), Digest: strings.Repeat("b", 64), Files: []mesh.File{{ID: "file", Size: 3, ChunkCount: 1}}}
	seed, _ := json.Marshal(Frame{Kind: "PING", Version: Version, Swarm: m.Swarm, Digest: m.Digest})
	f.Add(seed)
	f.Add([]byte(`{"kind":"DATA"}`))
	f.Add([]byte{0, 255})
	f.Fuzz(func(t *testing.T, raw []byte) {
		if len(raw) > MaxFrameBytes+1 {
			return
		}
		frame, err := decodeFrame(raw, m)
		if err == nil {
			wire, err := encodeFrame(frame)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = decodeFrame(wire, m); err != nil {
				t.Fatal(err)
			}
		}
	})
}

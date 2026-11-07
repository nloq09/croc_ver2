package meshexchange

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/schollz/croc/v11/src/mesh"
	"github.com/schollz/croc/v11/src/meshcontrol"
	"github.com/schollz/croc/v11/src/tcp"
)

func relay(t *testing.T) (context.Context, string, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	rctx, stop := context.WithCancel(ctx)
	l, e := net.Listen("tcp", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	done := make(chan error, 1)
	go func() {
		done <- tcp.RunWithListener(l, "private", tcp.WithCtx(rctx), tcp.WithLogLevel("error"), tcp.WithAdmissionLimits(256, 30, time.Minute))
	}()
	t.Cleanup(func() {
		stop()
		cancel()
		select {
		case e := <-done:
			if e != nil {
				t.Error(e)
			}
		case <-time.After(3 * time.Second):
			t.Error("relay cleanup")
		}
	})
	return ctx, l.Addr().String(), stop
}
func sourceFixture(t *testing.T, ctx context.Context, payload []byte) (*Endpoint, *mesh.TrustedManifest) {
	return sourceFixtureConfig(t, ctx, payload, Config{})
}
func sourceFixtureConfig(t *testing.T, ctx context.Context, payload []byte, cfg Config) (*Endpoint, *mesh.TrustedManifest) {
	t.Helper()
	file := filepath.Join(t.TempDir(), "payload.bin")
	if e := os.WriteFile(file, payload, 0600); e != nil {
		t.Fatal(e)
	}
	swarm, _ := mesh.NewSwarmID()
	m, e := mesh.Build(ctx, swarm, []mesh.SourceFile{{Path: "payload.bin", SourcePath: file}}, nil)
	if e != nil {
		t.Fatal(e)
	}
	pub, key, _ := ed25519.GenerateKey(rand.Reader)
	env, e := mesh.Sign(m, key)
	if e != nil {
		t.Fatal(e)
	}
	trusted, e := mesh.Authenticate(env, pub)
	if e != nil {
		t.Fatal(e)
	}
	endpoint, e := NewSource(ctx, env, file, cfg)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { endpoint.Close() })
	return endpoint, trusted
}
func waitDone(t *testing.T, e *Endpoint) {
	t.Helper()
	select {
	case <-e.Done():
		if err := e.Err(); err != nil {
			t.Fatal(err)
		}
	case <-time.After(20 * time.Second):
		t.Fatalf("transfer stalled: %+v", e.Snapshot())
	}
}
func receive(t *testing.T, ctx context.Context, o meshcontrol.Options, seed bool) (*Endpoint, *meshcontrol.Node, string) {
	t.Helper()
	dir := t.TempDir()
	e, err := NewReceiver(ctx, dir, Config{PeerGrace: time.Second, Endgame: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.Close() })
	o.Chunks = e
	n, err := meshcontrol.Join(ctx, o, seed)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(n.Close)
	return e, n, dir
}
func runDistribution(t *testing.T, payload []byte, seed bool) (Stats, Stats, Stats) {
	t.Helper()
	ctx, address, _ := relay(t)
	a, trusted := sourceFixture(t, ctx, payload)
	code, _ := meshcontrol.NewChunkInvitation()
	o := meshcontrol.Options{Relay: address, Password: "private", Invitation: code, Chunks: a}
	authority, e := meshcontrol.Listen(ctx, o, trusted)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(authority.Close)
	b, _, dirB := receive(t, ctx, o, seed)
	waitDone(t, b)
	c, _, dirC := receive(t, ctx, o, false)
	waitDone(t, c)
	for _, dir := range []string{dirB, dirC} {
		actual, e := os.ReadFile(filepath.Join(dir, "payload.bin"))
		if e != nil {
			t.Fatal(e)
		}
		if sha256.Sum256(actual) != sha256.Sum256(payload) {
			t.Fatal("assembled SHA256 mismatch")
		}
	}
	return a.Snapshot(), b.Snapshot(), c.Snapshot()
}
func TestLiveSenderToSeederToReceiver100BinaryChunks(t *testing.T) {
	payload := make([]byte, 100*mesh.ChunkSize-13)
	if _, e := rand.Read(payload); e != nil {
		t.Fatal(e)
	}
	a, b, c := runDistribution(t, payload, true)
	if b.BytesFromSender != int64(len(payload)) || b.PayloadBytesSent <= 0 || c.BytesFromPeers <= 0 || c.BytesFromSender+c.BytesFromPeers != int64(len(payload)) || c.VerifiedChunks != 100 {
		t.Fatalf("not a live B-C transfer: A=%+v B=%+v C=%+v", a, b, c)
	}
	baseline, _, baselineC := runDistribution(t, payload, false)
	if baselineC.BytesFromPeers != 0 || baseline.PayloadBytesSent != 2*int64(len(payload)) {
		t.Fatal("invalid measured independent baseline", baseline, baselineC)
	}
	saved := baseline.PayloadBytesSent - a.PayloadBytesSent
	if saved <= 0 {
		t.Fatalf("no measured sender savings: mesh=%+v baseline=%+v", a, baseline)
	}
	hash := sha256.Sum256(payload)
	t.Logf("A_to_B=%d B_to_C=%d source_payload=%d baseline_source_payload=%d sender_bytes_saved=%d chunks=%d SHA256=%s", b.BytesFromSender, c.BytesFromPeers, a.PayloadBytesSent, baseline.PayloadBytesSent, saved, c.VerifiedChunks, hex.EncodeToString(hash[:]))
}

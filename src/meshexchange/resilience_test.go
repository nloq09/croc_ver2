package meshexchange

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/schollz/croc/v11/src/mesh"
	"github.com/schollz/croc/v11/src/meshcontrol"
)

func eventually(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("condition deadline")
}

func TestRepeatedCancellationJoinsNetworkAndEndpointWorkers(t *testing.T) {
	baseline := runtime.NumGoroutine()
	ctx, address, stopRelay := relay(t)
	payload := bytes.Repeat([]byte{31}, 20*mesh.ChunkSize)
	a, trusted := sourceFixture(t, ctx, payload)
	a.beforeData = slowSource
	code, _ := meshcontrol.NewChunkInvitation()
	o := meshcontrol.Options{Relay: address, Password: "private", Invitation: code, Chunks: a}
	authority, err := meshcontrol.Listen(ctx, o, trusted)
	if err != nil {
		t.Fatal(err)
	}
	defer authority.Close()
	for range 10 {
		e, n, _ := receiveContinuing(t, ctx, o, false, Config{})
		eventually(t, func() bool { return e.Snapshot().VerifiedChunks >= 1 })
		n.Close()
		e.Close()
		e.mu.Lock()
		remaining := len(e.links)
		e.mu.Unlock()
		if remaining != 0 || e.Snapshot().Scheduler.Outstanding != 0 {
			t.Fatal("canceled transfer retained owned requests/workers")
		}
	}
	authority.Close()
	a.Close()
	stopRelay()
	eventually(t, func() bool { return runtime.NumGoroutine() <= baseline+6 })
}

func slowSource(ctx context.Context, m *Frame) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(15 * time.Millisecond):
		return nil
	}
}

func TestReceiverRestartFreshAdmissionRehashAndIndependentProgress(t *testing.T) {
	ctx, address, _ := relay(t)
	payload := bytes.Repeat([]byte{61}, 80*mesh.ChunkSize-17)
	a, trusted := sourceFixture(t, ctx, payload)
	a.beforeData = slowSource
	code, _ := meshcontrol.NewChunkInvitation()
	o := meshcontrol.Options{Relay: address, Password: "private", Invitation: code, Chunks: a}
	authority, err := meshcontrol.Listen(ctx, o, trusted)
	if err != nil {
		t.Fatal(err)
	}
	defer authority.Close()
	dir := t.TempDir()
	cfg := Config{ResumeSecret: code, Endgame: true}
	c, err := NewReceiver(ctx, dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	o.Chunks = c
	n, err := meshcontrol.Join(ctx, o, false)
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool { return c.Snapshot().VerifiedChunks >= 12 })
	oldID := n.Identity().ID
	n.Close()
	c.Close()
	r, err := NewReceiver(ctx, dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	o.Chunks = r
	next, err := meshcontrol.Join(ctx, o, false)
	if err != nil {
		t.Fatal(err)
	}
	defer next.Close()
	if next.Identity().ID == oldID || r.Snapshot().RecoveredBytes == 0 {
		t.Fatal("no fresh admission or verified recovery")
	}
	waitDone(t, r)
	stats := r.Snapshot()
	if stats.BytesFromSender+stats.RecoveredBytes != int64(len(payload)) {
		t.Fatal("recovered chunks downloaded again", stats)
	}
	got, err := os.ReadFile(filepath.Join(dir, "payload.bin"))
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatal("resumed file mismatch", err)
	}
}

func TestSourceOfflineOnlyExistingAuthorizedAvailabilityCanComplete(t *testing.T) {
	for _, enough := range []bool{true, false} {
		t.Run(map[bool]string{true: "complete_from_peer", false: "insufficient_availability"}[enough], func(t *testing.T) {
			ctx, address, _ := relay(t)
			payload := bytes.Repeat([]byte{72}, 80*mesh.ChunkSize-3)
			a, trusted := sourceFixture(t, ctx, payload)
			code, _ := meshcontrol.NewChunkInvitation()
			o := meshcontrol.Options{Relay: address, Password: "private", Invitation: code, Chunks: a, ContinuePeers: true}
			authority, err := meshcontrol.Listen(ctx, o, trusted)
			if err != nil {
				t.Fatal(err)
			}
			defer authority.Close()
			if enough {
				b, _, _ := receiveContinuing(t, ctx, o, true, Config{})
				waitDone(t, b)
				b.mu.Lock()
				b.beforeData = slowSource
				b.mu.Unlock()
			}
			c, n, dir := receiveContinuing(t, ctx, o, false, Config{PeerGrace: 10 * time.Second, Endgame: true})
			if enough {
				eventually(t, func() bool { return c.Snapshot().VerifiedChunks >= 8 })
			}
			authority.Close()
			select {
			case <-c.Done():
			case <-time.After(10 * time.Second):
				t.Fatal("offline transfer deadlock")
			}
			if enough {
				if err = c.Err(); err != nil {
					t.Fatal(err)
				}
				got, _ := os.ReadFile(filepath.Join(dir, "payload.bin"))
				if !bytes.Equal(got, payload) || c.Snapshot().BytesFromSender != 0 || c.Snapshot().BytesFromPeers != int64(len(payload)) {
					t.Fatal("source-independent assembly failed", c.Snapshot())
				}
			} else if !errors.Is(c.Err(), ErrInsufficientAvailability) {
				t.Fatal("missing explicit availability failure", c.Err())
			}
			n.Close()
			c.Close() // joins real network/link/worker goroutines, no fire-and-forget.
		})
	}
}

func receiveContinuing(t *testing.T, ctx context.Context, o meshcontrol.Options, seed bool, cfg Config) (*Endpoint, *meshcontrol.Node, string) {
	t.Helper()
	dir := t.TempDir()
	e, err := NewReceiver(ctx, dir, cfg)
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

func TestAvailabilityTTLBackoffCircuitAndSessionBan(t *testing.T) {
	s, _ := NewChunkScheduler(1, 1, 100*time.Millisecond, 0, false)
	s.AddPeer("peer", false)
	s.Have("peer", []byte{1})
	if !s.Available(time.Now()) {
		t.Fatal("availability")
	}
	s.Expire(time.Now().Add(7 * time.Second))
	if s.Available(time.Now()) || s.Snapshot().StaleAvailability != 1 {
		t.Fatal("stale availability trusted")
	}
	now := time.Now()
	for i := range 3 {
		s.Have("peer", []byte{1})
		requests, _ := s.Pick(now)
		if len(requests) != 1 {
			t.Fatal(i, requests)
		}
		now = now.Add(200 * time.Millisecond)
		s.Expire(now)
		s.mu.Lock()
		cooldown := s.peers["peer"].coolUntil
		s.mu.Unlock()
		if !cooldown.After(now) {
			t.Fatal("no backoff")
		}
		now = cooldown.Add(time.Millisecond)
	}
	if s.Snapshot().CircuitBreaks != 1 {
		t.Fatal("circuit not opened")
	}
	s.Ban("peer")
	s.RemovePeer("peer")
	if s.AddPeer("peer", false) == nil {
		t.Fatal("session blacklist lost on reconnect")
	}
}

func TestContinuePeersStillHonorsExplicitRevokeAndSignedExpiry(t *testing.T) {
	for _, mode := range []string{"revoke", "expire"} {
		t.Run(mode, func(t *testing.T) {
			ctx, address, _ := relay(t)
			payload := bytes.Repeat([]byte{19}, 80*mesh.ChunkSize-9)
			a, trusted := sourceFixture(t, ctx, payload)
			code, _ := meshcontrol.NewChunkInvitation()
			o := meshcontrol.Options{Relay: address, Password: "private", Invitation: code, Chunks: a, ContinuePeers: true, Config: meshcontrol.Config{OfferTTL: 3 * time.Second, HandshakeTimeout: time.Second, LeaseTTL: 15 * time.Second, IdleTimeout: 2 * time.Second, Heartbeat: 300 * time.Millisecond}}
			authority, err := meshcontrol.Listen(ctx, o, trusted)
			if err != nil {
				t.Fatal(err)
			}
			defer authority.Close()
			b, bn, _ := receiveContinuing(t, ctx, o, true, Config{})
			waitDone(t, b)
			if mode == "revoke" {
				if err = authority.RevokePeer(bn.Identity().ID); err != nil {
					t.Fatal(err)
				}
				select {
				case <-bn.Done():
				case <-time.After(2 * time.Second):
					t.Fatal("explicit revocation treated as transient source loss")
				}
				if !errors.Is(bn.Err(), meshcontrol.ErrRevoked) {
					t.Fatal("missing explicit revocation reason", bn.Err())
				}
				if bn.CanSeedChunk(b.store.verified, mesh.ChunkID{File: b.store.entry.ID, Index: 0}) {
					t.Fatal("revoked peer still allowed to seed")
				}
				return
			}
			b.mu.Lock()
			b.beforeData = func(ctx context.Context, m *Frame) error {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(150 * time.Millisecond):
					return nil
				}
			}
			b.mu.Unlock()
			c, _, _ := receiveContinuing(t, ctx, o, false, Config{PeerGrace: 10 * time.Second})
			eventually(t, func() bool { return c.Snapshot().VerifiedChunks >= 2 })
			authority.Close()
			select {
			case <-c.Done():
				if !errors.Is(c.Err(), ErrInsufficientAvailability) {
					t.Fatal("expired ticket permitted completion", c.Err())
				}
			case <-time.After(6 * time.Second):
				t.Fatal("signed expiry not enforced")
			}
		})
	}
}

func TestFourInflightRequestsFitServingTransactionBound(t *testing.T) {
	ctx, address, _ := relay(t)
	payload := bytes.Repeat([]byte{29}, 20*mesh.ChunkSize+1)
	a, trusted := sourceFixture(t, ctx, payload)
	a.beforeData = slowSource
	code, _ := meshcontrol.NewChunkInvitation()
	o := meshcontrol.Options{Relay: address, Password: "private", Invitation: code, Chunks: a}
	authority, err := meshcontrol.Listen(ctx, o, trusted)
	if err != nil {
		t.Fatal(err)
	}
	defer authority.Close()
	c, _, _ := receiveContinuing(t, ctx, o, false, Config{Inflight: 4})
	waitDone(t, c)
	if c.Snapshot().NotFound != 0 || c.Snapshot().Scheduler.PeakOutstanding != 4 {
		t.Fatal("supported window hit serving reject bound", c.Snapshot())
	}
}

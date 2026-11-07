package meshexchange

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/schollz/croc/v11/src/meshcontrol"
)

func TestMeshSlowSeederReassignsRealChunksToSender(t *testing.T) {
	ctx, address, _ := relay(t)
	a, trusted := sourceFixtureConfig(t, ctx, bytes.Repeat([]byte{0, 127, 255, 4}, (1<<20)/4), Config{Scalable: true})
	code, _ := meshcontrol.NewScaleInvitation()
	o := meshcontrol.Options{Relay: address, Password: "private", Invitation: code, Chunks: a}
	authority, e := meshcontrol.Listen(ctx, o, trusted)
	if e != nil {
		t.Fatal(e)
	}
	defer authority.Close()
	// B downloads normally, but its upload never completes before a request
	// deadline. Cancellation must unblock serving workers after reassignment.
	b, _, _ := receiveContinuing(t, ctx, o, true, Config{Scalable: true, Upload: func(ctx context.Context, _ string, _ int) (func(int64), error) { <-ctx.Done(); return nil, ctx.Err() }})
	waitDone(t, b)
	c, _, _ := receiveContinuing(t, ctx, o, false, Config{Scalable: true, Inflight: 1, RequestTimeout: 200 * time.Millisecond, PeerGrace: 500 * time.Millisecond})
	waitDone(t, c)
	stats := c.Snapshot()
	if stats.Scheduler.Timeouts == 0 || stats.BytesFromSender == 0 || stats.VerifiedChunks != 32 {
		t.Fatal("slow peer did not fall back to the authenticated source", stats)
	}
}
func TestLargeSchedulerSlowPeerFallsBackWithoutExhaustingRetries(t *testing.T) {
	s, _ := NewChunkScheduler(2048, 1, 100*time.Millisecond, 0, false)
	if e := s.AddPeer("peer", false); e != nil {
		t.Fatal(e)
	}
	if e := s.AddPeer("source", true); e != nil {
		t.Fatal(e)
	}
	bits := make([]byte, 256)
	bits[0] = 1
	s.Have("peer", bits)
	s.Have("source", bits)
	now := time.Now()
	first, e := s.Pick(now)
	if e != nil || len(first) != 1 || first[0].Peer != "peer" {
		t.Fatal(first, e)
	}
	s.Expire(now.Add(150 * time.Millisecond))
	// Candidate windows rotate; at most one complete wrap is needed.
	var retry []Request
	for range 4 {
		retry, e = s.Pick(now.Add(150 * time.Millisecond))
		if len(retry) > 0 {
			break
		}
	}
	if e != nil || len(retry) != 1 || retry[0].Peer != "source" {
		t.Fatal("source fallback failed", retry, e)
	}
}

package meshexchange

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/schollz/croc/v11/src/meshcontrol"
)

func speedDelay(delay time.Duration) func(context.Context, *Frame) error {
	return func(ctx context.Context, _ *Frame) error {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			return nil
		}
	}
}

func TestMeshSpeedSelectsFasterRealSource(t *testing.T) {
	for _, fast := range []string{"sender", "peer"} {
		t.Run(fast, func(t *testing.T) {
			ctx, address, _ := relay(t)
			payload := make([]byte, 2<<20)
			if _, err := rand.Read(payload); err != nil {
				t.Fatal(err)
			}
			a, trusted := sourceFixtureConfig(t, ctx, payload, Config{Scalable: true})
			code, _ := meshcontrol.NewScaleInvitation()
			o := meshcontrol.Options{Relay: address, Password: "private", Invitation: code, Chunks: a}
			authority, err := meshcontrol.Listen(ctx, o, trusted)
			if err != nil {
				t.Fatal(err)
			}
			defer authority.Close()
			// Preload only this test's seeder to isolate source selection from
			// availability. Production auto-transfer still starts cold cohorts.
			b, _, _ := receiveContinuing(t, ctx, o, true, Config{Scalable: true})
			waitDone(t, b)
			senderDelay, peerDelay := 2*time.Millisecond, 250*time.Millisecond
			if fast == "peer" {
				senderDelay, peerDelay = 150*time.Millisecond, 2*time.Millisecond
			}
			gate := make(chan struct{})
			a.mu.Lock()
			a.beforeData = func(ctx context.Context, frame *Frame) error {
				select {
				case <-gate:
					return speedDelay(senderDelay)(ctx, frame)
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			a.mu.Unlock()
			b.mu.Lock()
			b.beforeData = speedDelay(peerDelay)
			b.mu.Unlock()
			c, _, dir := receiveContinuing(t, ctx, o, false, Config{Scalable: true, RequestTimeout: time.Second})
			eventually(t, func() bool { return c.Snapshot().Scheduler.PeerRequests > 0 })
			close(gate) // both sources are available before racing their speeds
			waitDone(t, c)
			actual, err := os.ReadFile(filepath.Join(dir, "payload.bin"))
			if err != nil || sha256.Sum256(actual) != sha256.Sum256(payload) {
				t.Fatal("speed selection damaged file", err)
			}
			stats := c.Snapshot()
			if stats.BytesFromSender == 0 || stats.BytesFromPeers == 0 || stats.Scheduler.VerifiedSpeedSamples != 64 {
				t.Fatal("both sources were not measured with verified data", stats)
			}
			if fast == "sender" && stats.BytesFromSender <= stats.BytesFromPeers || fast == "peer" && stats.BytesFromPeers <= stats.BytesFromSender {
				t.Fatal("slower source dominated actual verified downloads", fast, stats)
			}
			t.Logf("faster=%s sender_bytes=%d peer_bytes=%d verified_speed_samples=%d timeouts=%d SHA256=verified", fast, stats.BytesFromSender, stats.BytesFromPeers, stats.Scheduler.VerifiedSpeedSamples, stats.Scheduler.Timeouts)
		})
	}
}

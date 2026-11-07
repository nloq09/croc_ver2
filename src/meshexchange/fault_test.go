package meshexchange

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/schollz/croc/v11/src/mesh"
	"github.com/schollz/croc/v11/src/meshcontrol"
)

func TestCorruptAndSlowSeederRetryOverAuthenticatedLinks(t *testing.T) {
	for _, mode := range []string{"corrupt", "slow", "leave", "missing"} {
		t.Run(mode, func(t *testing.T) {
			payload := make([]byte, 12*mesh.ChunkSize+7)
			for i := range payload {
				payload[i] = byte(i*131 + 17)
			}
			ctx, address, _ := relay(t)
			a, trusted := sourceFixture(t, ctx, payload)
			code, _ := meshcontrol.NewChunkInvitation()
			o := meshcontrol.Options{Relay: address, Password: "private", Invitation: code, Chunks: a}
			authority, err := meshcontrol.Listen(ctx, o, trusted)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(authority.Close)
			b, nodeB, _ := receive(t, ctx, o, true)
			waitDone(t, b)
			if mode == "missing" {
				b.store.mu.Lock()
				_, err = b.store.file.WriteAt([]byte{99}, 0)
				b.store.mu.Unlock()
				if err != nil {
					t.Fatal(err)
				}
			}
			var touched atomic.Bool
			b.mu.Lock()
			b.beforeData = func(ctx context.Context, m *Frame) error {
				touched.Store(true)
				switch mode {
				case "corrupt":
					m.Data[0] ^= 1
				case "slow", "leave":
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-time.After(time.Second):
					}
				}
				return nil
			}
			b.mu.Unlock()
			dir := t.TempDir()
			c, err := NewReceiver(ctx, dir, Config{RequestTimeout: 300 * time.Millisecond, PeerGrace: 2 * time.Second, Endgame: true})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { c.Close() })
			o.Chunks = c
			nodeC, err := meshcontrol.Join(ctx, o, false)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(nodeC.Close)
			if mode == "leave" {
				deadline := time.Now().Add(5 * time.Second)
				for !touched.Load() && time.Now().Before(deadline) {
					time.Sleep(10 * time.Millisecond)
				}
				nodeB.Leave()
			}
			waitDone(t, c)
			if !touched.Load() {
				t.Fatal("faulty B was never requested")
			}
			if c.Snapshot().BytesFromSender == 0 {
				t.Fatal("did not fall back to original sender")
			}
			if mode == "corrupt" && c.Snapshot().CorruptChunks == 0 {
				t.Fatal("corruption not detected")
			}
			if mode == "slow" && c.Snapshot().Scheduler.Timeouts == 0 {
				t.Fatal("slow peer not timed out")
			}
			if mode == "missing" && c.Snapshot().NotFound == 0 {
				t.Fatal("missing/corrupted stored chunk not refused")
			}
			actual, err := os.ReadFile(filepath.Join(dir, "payload.bin"))
			if err != nil || string(actual) != string(payload) {
				t.Fatal("retry produced wrong file", err)
			}
			if c.Snapshot().Scheduler.PeakOutstanding > 10 {
				t.Fatal("unbounded outstanding")
			}
		})
	}
}

func TestRevokingSeedDoesNotCancelOwnFileDownload(t *testing.T) {
	payload := make([]byte, 16*mesh.ChunkSize+3)
	for i := range payload {
		payload[i] = byte(i * 13)
	}
	ctx, address, _ := relay(t)
	a, trusted := sourceFixture(t, ctx, payload)
	a.mu.Lock()
	a.beforeData = func(ctx context.Context, m *Frame) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(20 * time.Millisecond):
			return nil
		}
	}
	a.mu.Unlock()
	code, _ := meshcontrol.NewChunkInvitation()
	o := meshcontrol.Options{Relay: address, Password: "private", Invitation: code, Chunks: a}
	authority, e := meshcontrol.Listen(ctx, o, trusted)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(authority.Close)
	b, node, dir := receive(t, ctx, o, true)
	if e = node.RevokeSeed(); e != nil {
		t.Fatal(e)
	}
	waitDone(t, b)
	if node.Snapshot().Seed {
		t.Fatal("seed consent not revoked")
	}
	actual, e := os.ReadFile(filepath.Join(dir, "payload.bin"))
	if e != nil || string(actual) != string(payload) {
		t.Fatal("own download cancelled or incorrect", e)
	}
}

func TestHaveRequiresConsentAndMissingStoreCannotSeed(t *testing.T) {
	ctx, address, _ := relay(t)
	a, trusted := sourceFixture(t, ctx, []byte{0, 255, 3})
	code, _ := meshcontrol.NewChunkInvitation()
	o := meshcontrol.Options{Relay: address, Password: "private", Invitation: code, Chunks: a}
	authority, e := meshcontrol.Listen(ctx, o, trusted)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(authority.Close)
	dir := t.TempDir()
	store, e := newReceiveStore(trusted, dir)
	if e != nil {
		t.Fatal(e)
	}
	defer store.Close()
	if _, e = store.Read(ctx, 0); e == nil {
		t.Fatal("unverified staged bytes served")
	}
	if store.Bitmap(true)[0] != 0 {
		t.Fatal("unverified HAVE")
	}
	peer := &endpointLink{id: "unconsenting", transport: meshcontrol.ChunkLink{Remote: meshcontrol.Peer{Seed: false}}}
	m := a.frame("HAVE", 0, 0)
	if a.handle(peer, m) == nil {
		t.Fatal("peer without seed permission advertised HAVE")
	}
}

// A test-only adapter duplicates a real encrypted DATA transaction by sending
// it twice through the actual native session (with distinct AEAD sequence numbers).
type duplicateHandler struct {
	*Endpoint
	once atomic.Bool
}

func (h *duplicateHandler) Run(ctx context.Context, link meshcontrol.ChunkLink) error {
	send := link.Send
	link.Send = func(raw json.RawMessage) error {
		var f Frame
		if err := json.Unmarshal(raw, &f); err != nil {
			return err
		}
		if err := send(raw); err != nil {
			return err
		}
		if f.Kind == "DATA" && h.once.CompareAndSwap(false, true) {
			return send(raw)
		}
		return nil
	}
	return h.Endpoint.Run(ctx, link)
}
func TestDuplicateDataReorderedResponsesAndZeroFile(t *testing.T) {
	for _, size := range []int{0, 8*mesh.ChunkSize + 3} {
		t.Run(string(rune('a'+size%23)), func(t *testing.T) {
			payload := make([]byte, size)
			for i := range payload {
				payload[i] = byte(i * 37)
			}
			ctx, address, _ := relay(t)
			a, trusted := sourceFixture(t, ctx, payload)
			a.beforeData = func(ctx context.Context, m *Frame) error {
				if m.Index%2 == 0 {
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-time.After(50 * time.Millisecond):
					}
				}
				return nil
			}
			wrapper := &duplicateHandler{Endpoint: a}
			code, _ := meshcontrol.NewChunkInvitation()
			o := meshcontrol.Options{Relay: address, Password: "private", Invitation: code, Chunks: wrapper}
			authority, err := meshcontrol.Listen(ctx, o, trusted)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(authority.Close)
			c, _, dir := receive(t, ctx, o, false)
			waitDone(t, c)
			actual, err := os.ReadFile(filepath.Join(dir, "payload.bin"))
			if err != nil || string(actual) != string(payload) {
				t.Fatal("reorder/duplicate/zero file integrity", err)
			}
			if size > 0 && c.Snapshot().LateData == 0 {
				t.Fatal("duplicate DATA did not reach receiver")
			}
			if c.Snapshot().BytesFromSender != int64(size) {
				t.Fatal("duplicate credited as unique payload")
			}
		})
	}
}

package meshexchange

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/schollz/croc/v11/src/mesh"
	"github.com/schollz/croc/v11/src/meshcontrol"
)

func TestFiveAndTenRealAuthorizedReceiversIndependentStores(t *testing.T) {
	for _, count := range []int{5, 10} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			ctx, address, _ := relay(t)
			payload := bytes.Repeat([]byte{83}, 4*mesh.ChunkSize+7)
			a, trusted := sourceFixture(t, ctx, payload)
			code, _ := meshcontrol.NewChunkInvitation()
			o := meshcontrol.Options{Relay: address, Password: "private", Invitation: code, Chunks: a, Config: meshcontrol.Config{MaxPeers: count, MaxPending: 5}}
			authority, err := meshcontrol.Listen(ctx, o, trusted)
			if err != nil {
				t.Fatal(err)
			}
			defer authority.Close()
			for range count {
				e, _, dir := receiveContinuing(t, ctx, o, true, Config{Endgame: true})
				waitDone(t, e)
				got, _ := os.ReadFile(filepath.Join(dir, "payload.bin"))
				if !bytes.Equal(got, payload) {
					t.Fatal("receiver data mismatch")
				}
			}
			if len(authority.Members()) != count {
				t.Fatal("membership not independent")
			}
		})
	}
}

type faultyPeerHandler struct {
	*Endpoint
	malformed bool
	once      atomic.Bool
}

func (h *faultyPeerHandler) Run(ctx context.Context, link meshcontrol.ChunkLink) error {
	send := link.Send
	link.Send = func(raw json.RawMessage) error {
		var f Frame
		if err := json.Unmarshal(raw, &f); err != nil {
			return err
		}
		if h.malformed && f.Kind == "DATA" && h.once.CompareAndSwap(false, true) {
			raw = append(append([]byte(nil), raw[:len(raw)-1]...), []byte(`,"unknown":true}`)...)
			return send(raw)
		}
		if err := send(raw); err != nil {
			return err
		}
		if !h.malformed && f.Kind == "REQUEST" && h.once.CompareAndSwap(false, true) {
			return send(raw)
		}
		return nil
	}
	return h.Endpoint.Run(ctx, link)
}

func TestMalformedPeerAndDuplicateRequestOverActualEncryptedSessions(t *testing.T) {
	for _, malformed := range []bool{false, true} {
		t.Run(fmt.Sprint(malformed), func(t *testing.T) {
			ctx, address, _ := relay(t)
			payload := bytes.Repeat([]byte{22}, 12*mesh.ChunkSize+9)
			a, trusted := sourceFixture(t, ctx, payload)
			code, _ := meshcontrol.NewChunkInvitation()
			o := meshcontrol.Options{Relay: address, Password: "private", Invitation: code, Chunks: a}
			authority, err := meshcontrol.Listen(ctx, o, trusted)
			if err != nil {
				t.Fatal(err)
			}
			defer authority.Close()
			c, err := NewReceiver(ctx, t.TempDir(), Config{PeerGrace: 2 * time.Second, Endgame: true})
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			var wrapper *faultyPeerHandler
			if malformed {
				// Use a seeder whose handler was installed before admission.
				dir := t.TempDir()
				be, err := NewReceiver(ctx, dir, Config{})
				if err != nil {
					t.Fatal(err)
				}
				defer be.Close()
				wrapper = &faultyPeerHandler{Endpoint: be, malformed: true}
				o.Chunks = wrapper
				bn, err := meshcontrol.Join(ctx, o, true)
				if err != nil {
					t.Fatal(err)
				}
				defer bn.Close()
				waitDone(t, be)
				o.Chunks = c
			} else {
				b, _, _ := receive(t, ctx, o, true)
				waitDone(t, b)
				wrapper = &faultyPeerHandler{Endpoint: c}
				o.Chunks = wrapper
			}
			n, err := meshcontrol.Join(ctx, o, false)
			if err != nil {
				t.Fatal(err)
			}
			defer n.Close()
			waitDone(t, c)
			if !wrapper.once.Load() {
				t.Fatal("fault not exercised")
			}
			if malformed && c.Snapshot().BytesFromSender == 0 {
				t.Fatal("malformed peer prevented failover")
			}
		})
	}
}

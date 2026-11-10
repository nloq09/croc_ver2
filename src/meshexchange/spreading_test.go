package meshexchange

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/schollz/croc/v11/src/meshcontrol"
)

func TestSchedulerChunkSpreadingAndUnrestrictedCompletion(t *testing.T) {
	for _, count := range []int{1, 64, 2048} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			first := map[int]bool{}
			for receiver := range 4 {
				s, _ := NewChunkScheduler(count, 2, time.Second, 0, false)
				start := receiver * count / 4
				if err := s.setStart(start); err != nil {
					t.Fatal(err)
				}
				s.AddPeer("sender", true)
				bits := bytes.Repeat([]byte{255}, (count+7)/8)
				s.Have("sender", bits)
				for round := 0; !s.Complete() && round < count; round++ {
					requests, err := s.Pick(time.Now())
					if err != nil || len(requests) == 0 {
						t.Fatal("receiver stranded outside its initial range", requests, err)
					}
					for j, r := range requests {
						if count >= 64 && round < 4 && r.Index != (start+round*2+j)%count {
							t.Fatal("scheduler skipped the receiver's initial chunk range", start, round, requests)
						}
						if round == 0 && count >= 8 {
							if first[r.Index] || r.Index != start+j {
								t.Fatal("cold receivers requested overlapping source chunks", start, requests)
							}
							first[r.Index] = true
						}
						if !s.Begin(r.Peer, r.ID, r.Index) {
							t.Fatal("lost request ownership")
						}
						s.Finish(r.Index, true)
					}
				}
				if !s.Complete() || s.Snapshot().Outstanding != 0 {
					t.Fatal("cyclic order failed to wrap", s.Snapshot())
				}
			}
		})
	}
}

func TestSchedulerSpreadPreservesRarityAndSlowPeerFallback(t *testing.T) {
	for _, count := range []int{64, 2048} {
		s, _ := NewChunkScheduler(count, 1, 100*time.Millisecond, 0, false)
		s.setStart(count - 2)
		s.AddPeer("peer", false)
		s.AddPeer("sender", true)
		bits := make([]byte, (count+7)/8)
		bits[0] = 1
		s.Have("peer", bits)
		s.Have("sender", bytes.Repeat([]byte{255}, len(bits)))
		now := time.Now()
		requests, err := s.Pick(now)
		if len(requests) == 2 && requests[0].Peer == "sender" {
			requests[0], requests[1] = requests[1], requests[0]
		}
		if err != nil || len(requests) != 2 || requests[0].Index != 0 || requests[0].Peer != "peer" || requests[1].Index != count-2 {
			t.Fatal("spread overrode available peer/rare source chunk", requests, err)
		}
		s.Begin("sender", requests[1].ID, requests[1].Index)
		s.Finish(requests[1].Index, true)
		s.Expire(now.Add(150 * time.Millisecond))
		// Other source-only chunks are rarer; make only the failed chunk
		// available so reassignment must eventually cross the cyclic boundary.
		s.Have("sender", bits)
		var retry []Request
		for range count/512 + 2 {
			retry, err = s.Pick(now.Add(150 * time.Millisecond))
			if len(retry) > 0 {
				break
			}
		}
		if err != nil || len(retry) != 1 || retry[0].Index != 0 || retry[0].Peer != "sender" {
			t.Fatal("spread prevented slow-peer source fallback", retry, err)
		}
	}
}

type spreadingSource struct {
	*Endpoint
	mu      sync.Mutex
	initial map[string][]int
}

func (s *spreadingSource) Run(ctx context.Context, link meshcontrol.ChunkLink) error {
	send := link.Send
	link.Send = func(raw json.RawMessage) error {
		var f Frame
		if err := json.Unmarshal(raw, &f); err != nil {
			return err
		}
		if err := send(raw); err != nil {
			return err
		}
		if f.Kind == "DATA" {
			s.mu.Lock()
			if len(s.initial[link.Remote.ID]) < 2 {
				s.initial[link.Remote.ID] = append(s.initial[link.Remote.ID], f.Index)
			}
			s.mu.Unlock()
		}
		return nil
	}
	return s.Endpoint.Run(ctx, link)
}

func TestColdCohortSpreadsSourceChunksAndExchangesVerifiedPeerData(t *testing.T) {
	ctx, address, _ := relay(t)
	payload := bytes.Repeat([]byte{19, 0, 255, 71}, (2<<20)/4)
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	a, trusted := sourceFixtureConfig(t, ctx, payload, Config{Scalable: true, RequestTimeout: 5 * time.Second, Upload: func(ctx context.Context, _ string, _ int) (func(int64), error) {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-tick.C:
			return func(int64) {}, nil
		}
	}})
	gate := make(chan struct{})
	a.beforeData = func(ctx context.Context, _ *Frame) error {
		select {
		case <-gate:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	source := &spreadingSource{Endpoint: a, initial: map[string][]int{}}
	code, _ := meshcontrol.NewScaleInvitation()
	o := meshcontrol.Options{Relay: address, Password: "private", Invitation: code, Chunks: source, Config: meshcontrol.Config{MaxPeers: 4}}
	authority, err := meshcontrol.Listen(ctx, o, trusted)
	if err != nil {
		t.Fatal(err)
	}
	defer authority.Close()
	var receivers []*Endpoint
	var directories []string
	for i := range 4 {
		start := i * 16
		e, _, dir := receiveContinuing(t, ctx, o, true, Config{Scalable: true, ChunkStart: &start, RequestTimeout: 5 * time.Second})
		receivers = append(receivers, e)
		directories = append(directories, dir)
	}
	eventually(t, func() bool {
		for _, e := range receivers {
			if e.Snapshot().Scheduler.Outstanding != 2 {
				return false
			}
		}
		return true
	})
	close(gate) // all receivers are cold; none can be a preloaded seeder
	var peerBytes int64
	for i, e := range receivers {
		waitDone(t, e)
		actual, err := os.ReadFile(filepath.Join(directories[i], "payload.bin"))
		if err != nil || sha256.Sum256(actual) != sha256.Sum256(payload) {
			t.Fatal("cold cohort SHA256 mismatch", err)
		}
		peerBytes += e.Snapshot().BytesFromPeers
	}
	source.mu.Lock()
	defer source.mu.Unlock()
	seen := map[int]bool{}
	if len(source.initial) != 4 {
		t.Fatal("missing actual source transfers", source.initial)
	}
	for _, indices := range source.initial {
		if len(indices) != 2 {
			t.Fatal("missing initial source window", source.initial)
		}
		for _, i := range indices {
			if seen[i] {
				t.Fatal("cold source windows overlap", source.initial)
			}
			seen[i] = true
		}
	}
	if peerBytes <= 0 || a.Snapshot().PayloadBytesSent >= 4*int64(len(payload)) {
		t.Fatal("spread did not produce useful verified peer exchange", a.Snapshot(), peerBytes)
	}
	t.Logf("cold_receivers=4 source_payload=%d independent_source_baseline=%d peer_bytes=%d all_sha256_verified=true", a.Snapshot().PayloadBytesSent, 4*len(payload), peerBytes)
}

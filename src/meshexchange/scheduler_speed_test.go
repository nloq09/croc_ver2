package meshexchange

import (
	"fmt"
	"testing"
	"time"
)

func speedHave(t *testing.T, s *ChunkScheduler, id string, indices ...int) {
	t.Helper()
	bitmap := make([]byte, (len(s.chunks)+7)/8)
	for _, i := range indices {
		bitmap[i/8] |= 1 << uint(i%8)
	}
	if err := s.Have(id, bitmap); err != nil {
		t.Fatal(err)
	}
}

func speedPick(t *testing.T, s *ChunkScheduler, now time.Time) []Request {
	t.Helper()
	for range len(s.chunks)/512 + 2 {
		r, err := s.Pick(now)
		if err != nil {
			t.Fatal(err)
		}
		if len(r) > 0 {
			return r
		}
	}
	return nil
}

func speedTrain(t *testing.T, s *ChunkScheduler, id string, index int, now time.Time, delay time.Duration) time.Time {
	t.Helper()
	for key := range s.peers {
		if key == id {
			speedHave(t, s, key, index)
		} else {
			speedHave(t, s, key)
		}
	}
	r := speedPick(t, s, now)
	if len(r) != 1 || r[0].Peer != id || !s.beginData(id, r[0].ID, index, 32768, now.Add(delay)) {
		t.Fatal("training request not owned", r)
	}
	s.Finish(index, true)
	return now.Add(delay + time.Millisecond)
}

func TestSchedulerSpeedSelectsFastSenderAndFastPeer(t *testing.T) {
	for _, count := range []int{64, 2048} {
		for _, fast := range []string{"sender", "peer"} {
			t.Run(fmt.Sprintf("%d/%s", count, fast), func(t *testing.T) {
				s, _ := NewChunkScheduler(count, 1, time.Second, 0, false)
				s.AddPeer("sender", true)
				s.AddPeer("peer", false)
				now := time.Now()
				for i, id := range []string{"peer", "sender"} {
					delay := 200 * time.Millisecond
					if id == fast {
						delay = 10 * time.Millisecond
					}
					now = speedTrain(t, s, id, i, now, delay)
				}
				speedHave(t, s, "peer", 2, 3)
				speedHave(t, s, "sender", 2, 3)
				r := speedPick(t, s, now)
				if len(r) != 1 || r[0].Peer != fast {
					t.Fatal("slow source filled a window instead of waiting for faster queued work", r)
				}
				if s.Snapshot().VerifiedSpeedSamples != 2 || s.Snapshot().Outstanding != 1 {
					t.Fatal("verified sampling/window accounting", s.Snapshot())
				}
			})
		}
	}
}

func TestSchedulerSpeedRechecksAndRecoversChangedSource(t *testing.T) {
	for _, count := range []int{64, 2048} {
		s, _ := NewChunkScheduler(count, 1, time.Second, 0, false)
		s.AddPeer("sender", true)
		s.AddPeer("peer", false)
		now := speedTrain(t, s, "sender", 0, time.Now(), 200*time.Millisecond)
		now = speedTrain(t, s, "peer", 1, now, 10*time.Millisecond)
		// An idle slow source becomes eligible for one real-chunk recheck,
		// even while the currently faster source has queued work.
		s.peers["sender"].lastPick = now.Add(-speedRecheck)
		speedHave(t, s, "peer", 2, 3)
		speedHave(t, s, "sender", 2, 3)
		r := speedPick(t, s, now)
		if len(r) != 2 {
			t.Fatal("idle source was never rechecked", r)
		}
		for _, request := range r {
			if !s.beginData(request.Peer, request.ID, request.Index, 32768, now.Add(time.Millisecond)) {
				t.Fatal("recheck ownership", request)
			}
			s.Finish(request.Index, true)
		}
		now = now.Add(2 * time.Millisecond)
		for i := 4; i < 24; i++ {
			now = speedTrain(t, s, "sender", i, now, time.Millisecond)
		}
		speedHave(t, s, "sender", 24)
		speedHave(t, s, "peer", 24)
		r = speedPick(t, s, now)
		if len(r) != 1 || r[0].Peer != "sender" {
			t.Fatal("EWMA never adapted after the source became faster", r)
		}
	}
}

func TestSchedulerSpeedCreditsOnlyVerifiedWinner(t *testing.T) {
	s, _ := NewChunkScheduler(2, 1, time.Second, 0, true)
	s.AddPeer("sender", true)
	s.AddPeer("peer", false)
	speedHave(t, s, "peer", 0)
	speedHave(t, s, "sender", 0)
	now := time.Now()
	first := speedPick(t, s, now)[0]
	second := speedPick(t, s, now.Add(600*time.Millisecond))[0]
	if !s.beginData(second.Peer, second.ID, 0, 32768, now.Add(610*time.Millisecond)) {
		t.Fatal("endgame response not owned")
	}
	s.Finish(0, true)
	if s.peers[second.Peer].samples != 1 || s.peers[first.Peer].samples != 0 || s.beginData(first.Peer, first.ID, 0, 32768, now.Add(620*time.Millisecond)) {
		t.Fatal("cancelled/late owner earned speed credit")
	}
	speedHave(t, s, "peer", 1)
	speedHave(t, s, "sender")
	r := speedPick(t, s, now.Add(630*time.Millisecond))[0]
	s.beginData(r.Peer, r.ID, 1, 32768, now.Add(640*time.Millisecond))
	s.Finish(1, false)
	if s.peers[r.Peer].samples != 0 || s.Snapshot().VerifiedSpeedSamples != 1 {
		t.Fatal("corrupt DATA trained speed estimator")
	}
}

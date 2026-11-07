package meshexchange

import (
	"testing"
	"time"
)

func TestSchedulerRarestAvailabilityWindowAndOwnership(t *testing.T) {
	s, e := NewChunkScheduler(4, 1, time.Second, 0, false)
	if e != nil {
		t.Fatal(e)
	}
	s.AddPeer("slow", false)
	s.AddPeer("fast", false)
	s.Have("slow", []byte{15})
	s.Have("fast", []byte{6})
	requests, e := s.Pick(time.Now())
	if e != nil || len(requests) != 2 {
		t.Fatal(requests, e)
	}
	if requests[0].Index != 0 || requests[0].Peer != "slow" || requests[1].Peer != "fast" {
		t.Fatal("not rarest-first/window bounded", requests)
	}
	r := requests[0]
	if s.Begin("forged", r.ID, r.Index) {
		t.Fatal("forged owner")
	}
	if !s.Begin(r.Peer, r.ID, r.Index) || s.State(r.Index) != Received {
		t.Fatal("received transition")
	}
	s.Finish(r.Index, true)
	if s.State(r.Index) != Verified {
		t.Fatal("verified transition")
	}
	stats := s.Snapshot()
	if stats.PeakOutstanding > 2 || stats.Outstanding != 1 {
		t.Fatal(stats)
	}
}
func TestSchedulerSlowPeerTimeoutReassignmentAndLateResponse(t *testing.T) {
	s, _ := NewChunkScheduler(1, 1, time.Second, 0, false)
	s.AddPeer("peer", false)
	s.AddPeer("sender", true)
	s.Have("peer", []byte{1})
	s.Have("sender", []byte{1})
	now := time.Now()
	initial, _ := s.Pick(now)
	if len(initial) != 1 || initial[0].Peer != "peer" {
		t.Fatal(initial)
	}
	expired := s.Expire(now.Add(2 * time.Second))
	if len(expired) != 1 {
		t.Fatal(expired)
	}
	retry, _ := s.Pick(now.Add(2 * time.Second))
	if len(retry) != 1 || retry[0].Peer != "sender" {
		t.Fatal("slow peer blocked sender", retry)
	}
	if s.Begin("peer", initial[0].ID, 0) || !s.Known("peer", initial[0].ID, 0) {
		t.Fatal("late data handling")
	}
	if !s.Begin("sender", retry[0].ID, 0) {
		t.Fatal("reassigned owner")
	}
	s.Finish(0, true)
	if s.Snapshot().Outstanding != 0 {
		t.Fatal("outstanding leak")
	}
}
func TestSchedulerControlledEndgameCancellationAndLeave(t *testing.T) {
	s, _ := NewChunkScheduler(1, 1, time.Second, 0, true)
	s.AddPeer("a", false)
	s.AddPeer("b", false)
	s.Have("a", []byte{1})
	s.Have("b", []byte{1})
	now := time.Now()
	first, _ := s.Pick(now)
	second, _ := s.Pick(now.Add(600 * time.Millisecond))
	if len(first) != 1 || len(second) != 1 || first[0].Peer == second[0].Peer || s.Snapshot().Outstanding != 2 {
		t.Fatal(first, second, s.Snapshot())
	}
	if !s.Begin(second[0].Peer, second[0].ID, 0) {
		t.Fatal("endgame data")
	}
	cancelled := s.Finish(0, true)
	if len(cancelled) != 2 || s.Snapshot().Outstanding != 0 {
		t.Fatal("endgame cancellation", cancelled, s.Snapshot())
	}
	s2, _ := NewChunkScheduler(1, 1, time.Second, 0, false)
	s2.AddPeer("a", false)
	s2.Have("a", []byte{1})
	s2.Pick(now)
	s2.RemovePeer("a")
	if s2.State(0) != Missing || s2.Snapshot().Outstanding != 0 {
		t.Fatal("leave cleanup")
	}
}
func TestSchedulerRetryBudgetAndNoUnboundedPeerRegistry(t *testing.T) {
	s, _ := NewChunkScheduler(1, 1, 100*time.Millisecond, 0, false)
	s.AddPeer("sender", true)
	now := time.Now()
	for range 8 {
		s.Have("sender", []byte{1})
		req, e := s.Pick(now)
		if e != nil || len(req) != 1 {
			t.Fatal(req, e)
		}
		s.Reject("sender", req[0].ID, 0)
	}
	s.Have("sender", []byte{1})
	if _, e := s.Pick(now); e != ErrExhausted {
		t.Fatal("unbounded retry", e)
	}
	for _, id := range []string{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l", "m", "n", "o", "p", "q", "r", "s"} {
		if e := s.AddPeer(id, false); e != nil {
			t.Fatal(e)
		}
	}
	if s.AddPeer("twentyfirst", false) == nil {
		t.Fatal("unbounded peers")
	}
}

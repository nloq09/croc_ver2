package tcp

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/schollz/croc/v11/src/comm"
)

func multiTestRelay(t *testing.T) (context.Context, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- RunWithListener(l, "pass", WithCtx(ctx), WithLogLevel("error")) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(3 * time.Second):
			t.Error("relay cleanup timed out")
		}
	})
	return ctx, l.Addr().String()
}

func TestMultiAllocationsLimitIsolationAndCleanup(t *testing.T) {
	ctx, addr := multiTestRelay(t)
	id := strings.Repeat("a", 64)
	parent, err := CreateMulti(ctx, addr, "pass", id, 5)
	if err != nil {
		t.Fatal(err)
	}
	defer parent.Close()
	seen := map[string]bool{}
	if _, err := CreateMulti(ctx, addr, "pass", id, 5); err == nil {
		t.Fatal("duplicate owner accepted")
	}
	if _, err := JoinMulti(ctx, addr, "pass", strings.Repeat("b", 64)); err == nil {
		t.Fatal("wrong invitation admitted")
	}
	for range 5 {
		got, err := JoinMulti(ctx, addr, "pass", id)
		if err != nil {
			t.Fatal(err)
		}
		owner, err := parent.Next()
		if err != nil || owner != got || seen[got] {
			t.Fatalf("allocation mismatch/replay: %v", err)
		}
		seen[got] = true
	}
	if _, err := JoinMulti(ctx, addr, "pass", id); err == nil || !strings.Contains(err.Error(), "max-receivers") {
		t.Fatalf("sixth join: %v", err)
	}
	parent.Close()
	// Server observes EOF asynchronously. Recreating the same parent proves cleanup.
	deadline := time.Now().Add(2 * time.Second)
	for {
		p, e := CreateMulti(ctx, addr, "pass", id, 2)
		if e == nil {
			p.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("parent not released: %v", e)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestMultiScaledTwentyConcurrentAndSlotReuse(t *testing.T) {
	ctx, addr := multiTestRelay(t)
	id := strings.Repeat("d", 64)
	parent, err := CreateMultiScaled(ctx, addr, "pass", id, 20)
	if err != nil {
		t.Fatal(err)
	}
	defer parent.Close()
	var first string
	for i := range 20 {
		nonce, err := JoinMulti(ctx, addr, "pass", id)
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			first = nonce
		}
		if got, err := parent.Next(); err != nil || got != nonce {
			t.Fatalf("scaled allocation: %v", err)
		}
	}
	if _, err := JoinMulti(ctx, addr, "pass", id); err == nil {
		t.Fatal("twenty-first concurrent receiver accepted")
	}
	if err := parent.Release(first); err != nil {
		t.Fatal(err)
	}
	// Release commands and fresh joins are independently scheduled by the relay.
	deadline := time.Now().Add(time.Second)
	for {
		nonce, err := JoinMulti(ctx, addr, "pass", id)
		if err == nil {
			if nonce == first {
				t.Fatal("child nonce replayed")
			}
			if _, err := parent.Next(); err != nil {
				t.Fatal(err)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestMultiScaledRequiresNewRelayCapability(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	done := make(chan struct{})
	go func() {
		defer close(done)
		conn, err := l.Accept()
		if err != nil {
			return
		}
		c := comm.New(conn)
		defer c.Close()
		_, _ = c.ReceiveWithDeadlineLimit(time.Now().Add(time.Second), 128)
		_ = c.Send([]byte(multiLifecycleVersion)) // phase02 relay cannot claim scaled support
	}()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if _, err := CreateMultiScaled(ctx, l.Addr().String(), "pass", strings.Repeat("e", 64), 20); err == nil || !strings.Contains(err.Error(), "upgrade") {
		t.Fatalf("old relay did not fail clearly: %v", err)
	}
	<-done
}

func TestMultiLegacyRelayAndCancellation(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	done := make(chan struct{})
	go func() {
		defer close(done)
		conn, e := l.Accept()
		if e == nil {
			c := comm.New(conn)
			defer c.Close()
			_, _ = c.ReceiveWithDeadlineLimit(time.Now().Add(time.Second), 128)
			_ = c.Send([]byte("legacy"))
		}
	}()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if _, err := CreateMulti(ctx, l.Addr().String(), "pass", strings.Repeat("a", 64), 2); err == nil || !strings.Contains(err.Error(), "upgrade") {
		t.Fatalf("legacy relay: %v", err)
	}
	<-done
	ctx, addr := multiTestRelay(t)
	ctx, stop := context.WithCancel(ctx)
	p, err := CreateMulti(ctx, addr, "pass", strings.Repeat("c", 64), 2)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	stop()
	if _, err := p.Next(); err == nil {
		t.Fatal("canceled parent still readable")
	}
}

func TestMultiExpiredParentAndRegistryCapacity(t *testing.T) {
	left, right := net.Pipe()
	defer right.Close()
	c := comm.New(left)
	s := newDefaultServer()
	defer s.stop.Cancel()
	id := strings.Repeat("a", 64)
	s.multi.parents = map[string]*multiParent{id: {expires: time.Now().Add(-time.Second)}}
	var response string
	admit := func(text string) error { response = text; return nil }
	if err := s.serveMulti(c, multiPrefix+"join/"+id+"/1", admit); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(response, "closed or unknown") {
		t.Fatalf("expired parent: %s", response)
	}
	for i := 0; i < 128; i++ {
		s.multi.parents[strconv.Itoa(i)] = &multiParent{}
	}
	response = ""
	if err := s.serveMulti(c, multiPrefix+"create/"+strings.Repeat("b", 64)+"/2", admit); err != nil {
		t.Fatal(err)
	}
	if response != "multi session unavailable" {
		t.Fatalf("registry capacity: %s", response)
	}
}

func TestMultiLifecycleSlotReuseAndReleaseReplay(t *testing.T) {
	ctx, addr := multiTestRelay(t)
	id := strings.Repeat("d", 64)
	parent, err := CreateMultiLifecycle(ctx, addr, "pass", id, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer parent.Close()
	join := func() string {
		t.Helper()
		nonce, e := JoinMulti(ctx, addr, "pass", id)
		if e != nil {
			t.Fatal(e)
		}
		got, e := parent.Next()
		if e != nil || got != nonce {
			t.Fatalf("allocation: %v", e)
		}
		return nonce
	}
	a, b := join(), join()
	if _, err := JoinMulti(ctx, addr, "pass", id); err == nil {
		t.Fatal("concurrency limit not enforced")
	}
	if err := parent.Activate(b); err != nil {
		t.Fatal(err)
	}
	if err := parent.Release(a); err != nil {
		t.Fatal(err)
	}
	var replacement string
	deadline := time.Now().Add(time.Second)
	for {
		replacement, err = JoinMulti(ctx, addr, "pass", id)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("slot not reclaimed")
		}
		time.Sleep(time.Millisecond)
	}
	if got, e := parent.Next(); e != nil || got != replacement || replacement == a {
		t.Fatalf("replacement: %v", e)
	}
	// Releasing the previous token twice cannot release the new allocation.
	_ = parent.Release(a)
	if _, err := JoinMulti(ctx, addr, "pass", id); err == nil {
		t.Fatal("old release revoked another child")
	}
	parent.Close()
	parent.Close()
}

func TestMultiLifecycleAdmissionBudgetsAndPendingTTL(t *testing.T) {
	now := time.Unix(1000, 0)
	p := &multiParent{active: map[string]time.Time{"expired": now.Add(-time.Second), "live": now.Add(time.Second)}}
	pruneMultiActive(p, now)
	if len(p.active) != 1 {
		t.Fatal("pending allocation not expired")
	}
	for _, sourceBudget := range []bool{false, true} {
		left, right := net.Pipe()
		c := comm.New(left)
		s := newDefaultServer()
		id := strings.Repeat("e", 64)
		p := &multiParent{lifecycle: true, limit: 5, expires: time.Now().Add(time.Minute), active: map[string]time.Time{}, sources: map[string]int{}, used: MultiMaxAttempts}
		if sourceBudget {
			p.used = 0
			p.sources["pipe"] = 20
		}
		s.multi.parents = map[string]*multiParent{id: p}
		response := ""
		if err := s.serveMulti(c, multiPrefix+"join/"+id+"/1", func(text string) error { response = text; return nil }); err != nil {
			t.Fatal(err)
		}
		if response != "multi session attempt budget exhausted" {
			t.Fatalf("budget: %s", response)
		}
		right.Close()
		s.stop.Cancel()
	}
}

func TestMultiLifecycleJoinStopRace(t *testing.T) {
	ctx, addr := multiTestRelay(t)
	for i := 0; i < 10; i++ {
		id := fmt.Sprintf("%064x", i+1)
		parent, err := CreateMultiLifecycle(ctx, addr, "pass", id, 2)
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan struct{})
		go func() { defer close(done); _, _ = JoinMulti(ctx, addr, "pass", id) }()
		parent.Close()
		parent.Close()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("join/stop stalled")
		}
	}
}

package tcp

import (
	"context"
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

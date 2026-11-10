package relayrooms

import (
	"context"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/schollz/croc/v11/src/tcp"
)

func relay(t *testing.T) (context.Context, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	socket, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		done <- tcp.RunWithListener(socket, "private", tcp.WithCtx(ctx), tcp.WithLogLevel("error"), tcp.WithAdmissionLimits(256, 30, time.Minute))
	}()
	t.Cleanup(func() { cancel(); <-done })
	return ctx, socket.Addr().String()
}

func TestClientRoomsAllocationCapacityAndReuse(t *testing.T) {
	ctx, address := relay(t)
	id := strings.Repeat("a", 64)
	listener, err := Listen(ctx, address, "private", id, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	first := ""
	for range 2 {
		nonce, err := Join(ctx, address, "private", id)
		if err != nil {
			listener.mu.Lock()
			count, attempts := len(listener.records), listener.attempts
			listener.mu.Unlock()
			t.Fatalf("join failed: %v records=%d attempts=%d", err, count, attempts)
		}
		got, err := listener.Next()
		if err != nil || nonce != got {
			t.Fatal("allocation mismatch", err)
		}
		if err = listener.Activate(nonce); err != nil {
			t.Fatal(err)
		}
		if first == "" {
			first = nonce
		}
	}
	if _, err = Join(ctx, address, "private", id); err == nil {
		t.Fatal("capacity exceeded")
	}
	listener.Release(first)
	fresh, err := Join(ctx, address, "private", id)
	if err != nil || fresh == first {
		t.Fatal("released capacity did not get a fresh nonce", err)
	}
	if got, err := listener.Next(); err != nil || got != fresh {
		t.Fatal("reused capacity delivery", err)
	}
	if listener.Activate(first) == nil {
		t.Fatal("retired allocation reactivated")
	}
}

func TestClientRoomsConcurrentJoinsUniqueAndBoundedClose(t *testing.T) {
	ctx, address := relay(t)
	id := strings.Repeat("b", 64)
	l, err := Listen(ctx, address, "private", id, 20)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	results := make(chan string, 20)
	failures := make(chan error, 20)
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			nonce, err := Join(ctx, address, "private", id)
			if err != nil {
				failures <- err
				return
			}
			results <- nonce
		})
	}
	wg.Wait()
	close(results)
	close(failures)
	for err := range failures {
		t.Error(err)
	}
	seen := map[string]bool{}
	for nonce := range results {
		if seen[nonce] {
			t.Fatal("nonce reused")
		}
		seen[nonce] = true
	}
	if len(seen) != 20 {
		t.Fatalf("only %d concurrent clients allocated", len(seen))
	}
	for range 20 {
		nonce, err := l.Next()
		if err != nil || !seen[nonce] {
			t.Fatal("unowned delivery", err)
		}
		l.Activate(nonce)
	}
	// Invalid/replayed activation cannot create another allocation.
	if l.Activate(strings.Repeat("0", 64)) == nil {
		t.Fatal("unissued nonce activated")
	}
	closed := make(chan struct{})
	go func() { l.Close(); close(closed) }()
	select {
	case <-closed:
	case <-time.After(time.Second):
		t.Fatal("lobby did not cancel promptly")
	}
}

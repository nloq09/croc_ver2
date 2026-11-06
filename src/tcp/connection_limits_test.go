package tcp

import (
	"net"
	"sync"
	"testing"
	"time"
)

func TestConnectionLimitIncludesEstablishedPairsAndReleases(t *testing.T) {
	s, address, stop := startConfiguredTestServer(t, WithMaxConnections(2), WithMaxPendingHandshakes(8))
	defer stop()
	first, _, _, err := ConnectToTCPServer(address, "pass123", "bounded-pair", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	second, _, _, err := ConnectToTCPServer(address, "pass123", "bounded-pair", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	deadline := time.Now().Add(time.Second)
	for s.connectionCount() != 2 {
		if time.Now().After(deadline) {
			t.Fatal("paired sockets not tracked")
		}
		time.Sleep(time.Millisecond)
	}
	if c, _, _, err := ConnectToTCPServer(address, "pass123", "denied-capacity", time.Second); err == nil {
		c.Close()
		t.Fatal("established peers bypassed total connection bound")
	}
	first.Close()
	second.Close()
	deadline = time.Now().Add(2 * time.Second)
	for s.connectionCount() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("sockets retained after pair close: %d", s.connectionCount())
		}
		time.Sleep(10 * time.Millisecond)
	}
	probe, _, _, err := ConnectToTCPServer(address, "pass123", "replacement", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	probe.Close()
}

func TestConnectionLimitOptionAndConcurrentClose(t *testing.T) {
	s := newDefaultServer()
	if err := WithMaxConnections(0)(s); err == nil {
		t.Fatal("zero connection limit accepted")
	}
	left, right := net.Pipe()
	defer right.Close()
	if !s.trackConnection(left) {
		t.Fatal("first socket rejected")
	}
	var workers sync.WaitGroup
	for range 10 {
		workers.Go(func() { s.closeTrackedConnection(left) })
	}
	workers.Wait()
	if s.connectionCount() != 0 {
		t.Fatal("double close retained socket")
	}
}

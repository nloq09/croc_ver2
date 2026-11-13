package tcp

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"
)

func TestGroupProtocolReadinessAndWrongPassword(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- RunWithListener(l, "pass", WithCtx(ctx), WithLogLevel("error")) }()
	t.Cleanup(func() { cancel(); <-done })
	address := l.Addr().String()
	_, port, _ := net.SplitHostPort(address)
	if err := CheckGroupReadiness(ctx, address, "pass", []string{port}); err != nil {
		t.Fatal(err)
	}
	if err := CheckGroupReadiness(ctx, address, "wrong-secret", []string{port}); err == nil || strings.Contains(err.Error(), "wrong-secret") {
		t.Fatal("bad password accepted or logged")
	}
	if err := CheckGroupReadiness(ctx, address, "pass", []string{port, port}); err == nil {
		t.Fatal("duplicate ports accepted")
	}
	dead, cancel := context.WithCancel(ctx)
	cancel()
	start := time.Now()
	if err := CheckGroupReadiness(dead, address, "pass", []string{port}); err == nil || time.Since(start) > time.Second {
		t.Fatal("cancelled healthcheck stalled")
	}
}

func TestGroupReadinessRejectsNonCrocTCPListener(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	done := make(chan struct{})
	go func() {
		defer close(done)
		c, err := listener.Accept()
		if err == nil {
			defer c.Close()
			c.Write([]byte("HTTP/1.1 200 OK\r\n\r\n"))
		}
	}()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	if err := CheckGroupReadiness(ctx, listener.Addr().String(), "pass", nil); err == nil {
		t.Fatal("unrelated TCP service accepted as ready")
	}
	<-done
}

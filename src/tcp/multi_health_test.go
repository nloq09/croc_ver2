package tcp

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"
)

func TestMultiProtocolReadinessAndWrongPassword(t *testing.T) {
	ctx, address := multiTestRelay(t)
	_, port, _ := net.SplitHostPort(address)
	if err := CheckMultiReadiness(ctx, address, "pass", []string{port}); err != nil {
		t.Fatal(err)
	}
	if err := CheckMultiReadiness(ctx, address, "wrong-secret", []string{port}); err == nil || strings.Contains(err.Error(), "wrong-secret") {
		t.Fatal("bad password accepted or logged")
	}
	if err := CheckMultiReadiness(ctx, address, "pass", []string{port, port}); err == nil {
		t.Fatal("duplicate ports accepted")
	}
	dead, cancel := context.WithCancel(ctx)
	cancel()
	start := time.Now()
	if err := CheckMultiReadiness(dead, address, "pass", []string{port}); err == nil || time.Since(start) > time.Second {
		t.Fatal("cancelled healthcheck stalled")
	}
}

func TestMultiReadinessRejectsNonCrocTCPListener(t *testing.T) {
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
	if err := CheckMultiReadiness(ctx, listener.Addr().String(), "pass", nil); err == nil {
		t.Fatal("unrelated TCP service accepted as ready")
	}
	<-done
}

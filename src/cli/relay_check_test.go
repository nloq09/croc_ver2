package cli

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/schollz/croc/v11/src/tcp"
)

func TestRelayCheckUsesPasswordFileAndChecksBothPorts(t *testing.T) {
	t.Setenv("CROC_PASS", "private-relay-fixture")
	var listeners []net.Listener
	var ports []string
	for range 2 {
		l, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners = append(listeners, l)
		_, port, _ := net.SplitHostPort(l.Addr().String())
		ports = append(ports, port)
	}
	for _, l := range listeners {
		l.Close()
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	done := make(chan error, 1)
	go func() {
		done <- newApp().RunContext(ctx, []string{"croc", "relay", "--host", "127.0.0.1", "--ports", strings.Join(ports, ","),
			"--max-connections", "16"})
	}()
	defer func() {
		cancel()
		select {
		case err := <-done:
			if err != nil && !errors.Is(err, context.Canceled) {
				t.Error(err)
			}
		case <-time.After(2 * time.Second):
			t.Error("CLI relay did not stop")
		}
	}()
	for _, port := range ports {
		addr := net.JoinHostPort("127.0.0.1", port)
		ready := time.Now().Add(2 * time.Second)
		for tcp.PingServer(addr) != nil {
			if time.Now().After(ready) {
				t.Fatal("configured CLI listener failed to start")
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	// Readiness must use the same legacy file/whitespace password policy as
	// relay and transfer commands, rather than authenticate with the filename.
	passwordFile := filepath.Join(t.TempDir(), "relay-password")
	if err := os.WriteFile(passwordFile, []byte(" private-relay-fixture\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := newApp().RunContext(ctx, []string{"croc", "--pass", passwordFile, "--relay", net.JoinHostPort("127.0.0.1", ports[0]),
		"relay-check", "--ports", strings.Join(ports, ",")}); err != nil {
		t.Fatal("readiness did not preserve the existing password-file policy:", err)
	}
}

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

// Exercise the actual command used by Compose and both listener paths. Parsing
// captured flags alone would miss wiring a duration to just the control port.
func TestRelayRoomLifetimeAppliesToControlAndDataPorts(t *testing.T) {
	t.Setenv("CROC_PASS", "private-ttl-fixture")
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
			"--metrics", "--max-connections", "16", "--room-ttl", "120ms", "--room-cleanup-interval", "10ms"})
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
		c, _, _, err := tcp.ConnectToTCPServer(addr, "private-ttl-fixture", "expires", time.Second)
		if err != nil {
			t.Fatal(err)
		}
		deadline := time.Now().Add(time.Second)
		for err == nil {
			_, err = c.ReceiveWithDeadlineLimit(deadline, 128)
		}
		c.Close()
		var timeout net.Error
		if errors.As(err, &timeout) && timeout.Timeout() {
			t.Fatal("room TTL was not applied on port", port)
		}
	}
	// Readiness must use the same legacy file/whitespace password policy as
	// relay and transfer commands, rather than authenticate with the filename.
	passwordFile := filepath.Join(t.TempDir(), "relay-password")
	if err := os.WriteFile(passwordFile, []byte(" private-ttl-fixture\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := newApp().RunContext(ctx, []string{"croc", "--pass", passwordFile, "--relay", net.JoinHostPort("127.0.0.1", ports[0]),
		"relay-check", "--ports", strings.Join(ports, ",")}); err != nil {
		t.Fatal("readiness did not preserve the existing password-file policy:", err)
	}
}

func TestRelayRejectsNonPositiveRoomLifetimes(t *testing.T) {
	for _, name := range []string{"room-ttl", "room-cleanup-interval"} {
		for _, value := range []string{"0s", "-1s"} {
			err := newApp().Run([]string{"croc", "relay", "--" + name + "=" + value})
			if err == nil || err.Error() != "--"+name+" must be positive" {
				t.Fatalf("unsafe lifetime accepted: %s=%s: %v", name, value, err)
			}
		}
	}
}

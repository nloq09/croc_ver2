package cli

import (
	"context"
	"errors"
	"flag"
	"net"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/schollz/croc/v11/internal/cli"
	"github.com/schollz/croc/v11/src/tcp"
	"github.com/stretchr/testify/require"
)

func TestRelayMaxRoomsOpenConfiguration(t *testing.T) {
	t.Run("default", func(t *testing.T) {
		unsetEnv(t, "CROC_MAX_ROOMS_OPEN")
		got := runRelayWithCapturedMaxRooms(t, []string{"croc", "relay"})
		if got != tcp.DEFAULT_MAX_ROOMS_OPEN {
			t.Fatalf("default max rooms open = %d, want %d", got, tcp.DEFAULT_MAX_ROOMS_OPEN)
		}
	})

	t.Run("flag", func(t *testing.T) {
		unsetEnv(t, "CROC_MAX_ROOMS_OPEN")
		got := runRelayWithCapturedMaxRooms(t, []string{"croc", "relay", "--max-rooms-open", "17"})
		if got != 17 {
			t.Fatalf("flag max rooms open = %d, want 17", got)
		}
	})

	t.Run("environment", func(t *testing.T) {
		t.Setenv("CROC_MAX_ROOMS_OPEN", "23")
		got := runRelayWithCapturedMaxRooms(t, []string{"croc", "relay"})
		if got != 23 {
			t.Fatalf("environment max rooms open = %d, want 23", got)
		}
	})
}

func TestRelayRejectsNonPositiveMaxRoomsOpen(t *testing.T) {
	for _, value := range []string{"0", "-1"} {
		t.Run(value, func(t *testing.T) {
			unsetEnv(t, "CROC_MAX_ROOMS_OPEN")
			app := newApp()
			err := app.Run([]string{"croc", "relay", "--max-rooms-open=" + value})
			if err == nil {
				t.Fatalf("--max-rooms-open=%s unexpectedly succeeded", value)
			}
			if got := err.Error(); got != "--max-rooms-open must be positive" {
				t.Fatalf("unexpected error: %q", got)
			}
		})
	}
}

func TestRelayStopsPromptlyWhenCommandContextIsCanceled(t *testing.T) {
	listeners := make([]net.Listener, 0, 2)
	ports := make([]string, 0, 2)
	for range 2 {
		listener, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners = append(listeners, listener)
		_, port, err := net.SplitHostPort(listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		ports = append(ports, port)
	}
	for _, listener := range listeners {
		_ = listener.Close()
	}

	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		result <- newApp().RunContext(ctx, []string{
			"croc", "relay", "--host", "127.0.0.1", "--ports", strings.Join(ports, ","),
		})
	}()
	address := net.JoinHostPort("127.0.0.1", ports[0])
	require.Eventually(t, func() bool { return tcp.PingServer(address) == nil }, 2*time.Second, 10*time.Millisecond)
	started := time.Now()
	cancel()
	select {
	case err := <-result:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("relay cancellation returned %v", err)
		}
		if elapsed := time.Since(started); elapsed >= 500*time.Millisecond {
			t.Fatalf("relay cancellation took %s", elapsed)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("relay did not stop after command context cancellation")
	}
}

func TestRelayHandshakeGuardConfiguration(t *testing.T) {
	for _, key := range []string{"CROC_MAX_PENDING_HANDSHAKES_PER_SOURCE", "CROC_FIRST_MESSAGE_TIMEOUT"} {
		unsetEnv(t, key)
	}
	t.Run("defaults", func(t *testing.T) {
		unsetEnv(t, "CROC_MAX_PENDING_HANDSHAKES")
		unsetEnv(t, "CROC_HANDSHAKE_TIMEOUT")
		got := runRelayWithCapturedConfig(t, []string{"croc", "relay"})
		if got.maxPendingHandshakes != tcp.DEFAULT_MAX_PENDING_HANDSHAKES {
			t.Fatalf("default max pending handshakes = %d, want %d", got.maxPendingHandshakes, tcp.DEFAULT_MAX_PENDING_HANDSHAKES)
		}
		if got.handshakeTimeout != tcp.DEFAULT_HANDSHAKE_TIMEOUT {
			t.Fatalf("default handshake timeout = %s, want %s", got.handshakeTimeout, tcp.DEFAULT_HANDSHAKE_TIMEOUT)
		}
		if got.maxPendingHandshakesPerSource != tcp.DEFAULT_MAX_PENDING_HANDSHAKES_PER_SOURCE || got.firstMessageTimeout != tcp.DEFAULT_FIRST_MESSAGE_TIMEOUT {
			t.Fatalf("unexpected source/first-message defaults: %+v", got)
		}
	})

	t.Run("flags", func(t *testing.T) {
		unsetEnv(t, "CROC_MAX_PENDING_HANDSHAKES")
		unsetEnv(t, "CROC_HANDSHAKE_TIMEOUT")
		got := runRelayWithCapturedConfig(t, []string{
			"croc", "relay",
			"--max-pending-handshakes", "19",
			"--handshake-timeout", "7m",
			"--max-pending-handshakes-per-source", "83",
			"--first-message-timeout", "9m",
		})
		if got.maxPendingHandshakes != 19 {
			t.Fatalf("max pending handshakes = %d, want 19", got.maxPendingHandshakes)
		}
		if got.handshakeTimeout != 7*time.Minute {
			t.Fatalf("handshake timeout = %s, want 7m", got.handshakeTimeout)
		}
		if got.maxPendingHandshakesPerSource != 83 || got.firstMessageTimeout != 9*time.Minute {
			t.Fatalf("unexpected source/first-message flags: %+v", got)
		}
	})

	t.Run("environment", func(t *testing.T) {
		t.Setenv("CROC_MAX_PENDING_HANDSHAKES", "23")
		t.Setenv("CROC_HANDSHAKE_TIMEOUT", "8m")
		t.Setenv("CROC_MAX_PENDING_HANDSHAKES_PER_SOURCE", "31")
		t.Setenv("CROC_FIRST_MESSAGE_TIMEOUT", "10m")
		got := runRelayWithCapturedConfig(t, []string{"croc", "relay"})
		if got.maxPendingHandshakes != 23 {
			t.Fatalf("max pending handshakes = %d, want 23", got.maxPendingHandshakes)
		}
		if got.handshakeTimeout != 8*time.Minute {
			t.Fatalf("handshake timeout = %s, want 8m", got.handshakeTimeout)
		}
		if got.maxPendingHandshakesPerSource != 31 || got.firstMessageTimeout != 10*time.Minute {
			t.Fatalf("unexpected source/first-message environment: %+v", got)
		}
	})
	t.Run("flags override environment", func(t *testing.T) {
		t.Setenv("CROC_MAX_PENDING_HANDSHAKES_PER_SOURCE", "8")
		t.Setenv("CROC_FIRST_MESSAGE_TIMEOUT", "2m")
		got := runRelayWithCapturedConfig(t, []string{"croc", "relay", "--max-pending-handshakes-per-source=3", "--first-message-timeout=7s"})
		if got.maxPendingHandshakesPerSource != 3 || got.firstMessageTimeout != 7*time.Second {
			t.Fatalf("flags did not override environment: %+v", got)
		}
	})
}

func TestRelayRejectsNonPositiveHandshakeGuards(t *testing.T) {
	tests := []struct {
		name string
		arg  string
		want string
	}{
		{name: "zero pending", arg: "--max-pending-handshakes=0", want: "--max-pending-handshakes must be positive"},
		{name: "negative pending", arg: "--max-pending-handshakes=-1", want: "--max-pending-handshakes must be positive"},
		{name: "zero source pending", arg: "--max-pending-handshakes-per-source=0", want: "--max-pending-handshakes-per-source must be positive"},
		{name: "negative source pending", arg: "--max-pending-handshakes-per-source=-1", want: "--max-pending-handshakes-per-source must be positive"},
		{name: "zero first message timeout", arg: "--first-message-timeout=0s", want: "--first-message-timeout must be positive"},
		{name: "negative first message timeout", arg: "--first-message-timeout=-1s", want: "--first-message-timeout must be positive"},
		{name: "zero timeout", arg: "--handshake-timeout=0s", want: "--handshake-timeout must be positive"},
		{name: "negative timeout", arg: "--handshake-timeout=-1s", want: "--handshake-timeout must be positive"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			unsetEnv(t, "CROC_MAX_PENDING_HANDSHAKES")
			unsetEnv(t, "CROC_HANDSHAKE_TIMEOUT")
			unsetEnv(t, "CROC_MAX_PENDING_HANDSHAKES_PER_SOURCE")
			unsetEnv(t, "CROC_FIRST_MESSAGE_TIMEOUT")
			err := newApp().Run([]string{"croc", "relay", tt.arg})
			if err == nil {
				t.Fatalf("%s unexpectedly succeeded", tt.arg)
			}
			if err.Error() != tt.want {
				t.Fatalf("unexpected error: %q", err)
			}
		})
	}
}

func TestRelayAdmissionLimitConfiguration(t *testing.T) {
	for _, key := range []string{"CROC_SOURCE_JOIN_LIMIT", "CROC_ROOM_JOIN_LIMIT", "CROC_JOIN_LIMIT_WINDOW"} {
		unsetEnv(t, key)
	}
	t.Run("defaults", func(t *testing.T) {
		got := runRelayWithCapturedConfig(t, []string{"croc", "relay"})
		if got.sourceJoinLimit != tcp.DEFAULT_SOURCE_JOIN_LIMIT ||
			got.roomJoinLimit != tcp.DEFAULT_ROOM_JOIN_LIMIT ||
			got.joinLimitWindow != tcp.DEFAULT_JOIN_LIMIT_WINDOW {
			t.Fatalf("unexpected default admission configuration: %+v", got)
		}
	})
	t.Run("flags", func(t *testing.T) {
		got := runRelayWithCapturedConfig(t, []string{
			"croc", "relay",
			"--source-join-limit", "12",
			"--room-join-limit", "5",
			"--join-limit-window", "45s",
		})
		if got.sourceJoinLimit != 12 || got.roomJoinLimit != 5 || got.joinLimitWindow != 45*time.Second {
			t.Fatalf("unexpected flag admission configuration: %+v", got)
		}
	})
	t.Run("environment", func(t *testing.T) {
		t.Setenv("CROC_SOURCE_JOIN_LIMIT", "13")
		t.Setenv("CROC_ROOM_JOIN_LIMIT", "4")
		t.Setenv("CROC_JOIN_LIMIT_WINDOW", "30s")
		got := runRelayWithCapturedConfig(t, []string{"croc", "relay"})
		if got.sourceJoinLimit != 13 || got.roomJoinLimit != 4 || got.joinLimitWindow != 30*time.Second {
			t.Fatalf("unexpected environment admission configuration: %+v", got)
		}
	})
}

func TestRelayRejectsNonPositiveAdmissionLimits(t *testing.T) {
	tests := []struct {
		arg  string
		want string
	}{
		{arg: "--source-join-limit=0", want: "--source-join-limit must be positive"},
		{arg: "--room-join-limit=-1", want: "--room-join-limit must be positive"},
		{arg: "--join-limit-window=0s", want: "--join-limit-window must be positive"},
	}
	for _, tt := range tests {
		t.Run(tt.arg, func(t *testing.T) {
			for _, key := range []string{"CROC_SOURCE_JOIN_LIMIT", "CROC_ROOM_JOIN_LIMIT", "CROC_JOIN_LIMIT_WINDOW"} {
				unsetEnv(t, key)
			}
			err := newApp().Run([]string{"croc", "relay", tt.arg})
			if err == nil || err.Error() != tt.want {
				t.Fatalf("error = %v, want %q", err, tt.want)
			}
		})
	}
}

func runRelayWithCapturedMaxRooms(t *testing.T, args []string) int {
	t.Helper()
	return runRelayWithCapturedConfig(t, args).maxRoomsOpen
}

type capturedRelayConfig struct {
	maxRoomsOpen                  int
	maxPendingHandshakes          int
	maxPendingHandshakesPerSource int
	firstMessageTimeout           time.Duration
	handshakeTimeout              time.Duration
	sourceJoinLimit               int
	roomJoinLimit                 int
	joinLimitWindow               time.Duration
}

func runRelayWithCapturedConfig(t *testing.T, args []string) capturedRelayConfig {
	t.Helper()
	app := newApp()
	var got capturedRelayConfig
	for _, command := range app.Commands {
		if command.Name != "relay" {
			continue
		}
		command.Action = func(ctx *cli.Context) error {
			got.maxRoomsOpen = ctx.Int("max-rooms-open")
			got.maxPendingHandshakes = ctx.Int("max-pending-handshakes")
			got.maxPendingHandshakesPerSource = ctx.Int("max-pending-handshakes-per-source")
			got.firstMessageTimeout = ctx.Duration("first-message-timeout")
			got.handshakeTimeout = ctx.Duration("handshake-timeout")
			got.sourceJoinLimit = ctx.Int("source-join-limit")
			got.roomJoinLimit = ctx.Int("room-join-limit")
			got.joinLimitWindow = ctx.Duration("join-limit-window")
			return nil
		}
		if err := app.Run(args); err != nil {
			t.Fatalf("parse relay configuration: %v", err)
		}
		return got
	}
	t.Fatal("relay command not found")
	return capturedRelayConfig{}
}

func unsetEnv(t *testing.T, key string) {
	t.Helper()
	oldValue, wasSet := os.LookupEnv(key)
	if err := os.Unsetenv(key); err != nil {
		t.Fatalf("unset %s: %v", key, err)
	}
	t.Cleanup(func() {
		if wasSet {
			if err := os.Setenv(key, oldValue); err != nil {
				t.Errorf("restore %s: %v", key, err)
			}
			return
		}
		if err := os.Unsetenv(key); err != nil {
			t.Errorf("clear %s: %v", key, err)
		}
	})
}

// determinePass should trim a pass from --pass/CROC_PASS, not just from a file.
func TestDeterminePassTrimsEnvValue(t *testing.T) {
	set := flag.NewFlagSet("test", flag.ContinueOnError)
	set.String("pass", "", "")
	if err := set.Set("pass", "pass123\n"); err != nil {
		t.Fatalf("failed to set flag: %v", err)
	}
	ctx := cli.NewContext(nil, set, nil)

	got := determinePass(ctx)
	want := "pass123"
	if got != want {
		t.Errorf("determinePass(%q) = %q, want %q", "pass123\\n", got, want)
	}
}

func TestServeIsNotRegistered(t *testing.T) {
	for _, command := range newApp().Commands {
		if command.Name == "serve" {
			t.Fatal("serve belongs to the standalone croc-web binary")
		}
	}
	if err := newApp().Run([]string{"croc", "serve"}); err == nil || err.Error() != "the web server has moved to the standalone croc-web binary" {
		t.Fatalf("croc serve error = %v", err)
	}
}

func TestParseRelayPorts(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want []string
	}{
		{
			name: "plain comma separated",
			in:   "9009,9010,9011",
			want: []string{"9009", "9010", "9011"},
		},
		{
			name: "spaces after commas are trimmed",
			in:   "9009, 9010, 9011",
			want: []string{"9009", "9010", "9011"},
		},
		{
			name: "surrounding and trailing empties are dropped",
			in:   " 9009 ,, 9010 ,",
			want: []string{"9009", "9010"},
		},
		{
			name: "single port",
			in:   "9009",
			want: []string{"9009"},
		},
		{
			name: "empty string yields no ports",
			in:   "",
			want: nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := parseRelayPorts(tt.in)
			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("parseRelayPorts(%q) = %#v, want %#v", tt.in, got, tt.want)
			}
		})
	}
}

package autotransfer

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/schollz/croc/v11/src/tcp"
)

func testRelay(t *testing.T) (context.Context, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	socket, e := net.Listen("tcp", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	done := make(chan error, 1)
	go func() {
		done <- tcp.RunWithListener(socket, "private", tcp.WithCtx(ctx), tcp.WithLogLevel("error"), tcp.WithAdmissionLimits(256, 30, time.Minute))
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case e := <-done:
			if e != nil {
				t.Error(e)
			}
		case <-time.After(3 * time.Second):
			t.Error("relay worker did not stop")
		}
	})
	return ctx, socket.Addr().String()
}
func TestAutoControlAuthenticatedConsentSelectionAndCancellation(t *testing.T) {
	ctx, address := testRelay(t)
	code, _ := NewInvitation()
	l, e := Listen(ctx, address, "private", code, 2)
	if e != nil {
		t.Fatal(e)
	}
	defer l.Close()
	var blocked, active *Peer
	for _, seed := range []bool{true, false} {
		client, e := Join(ctx, address, "private", code, seed)
		if e != nil {
			t.Fatal(e)
		}
		defer client.Close()
		server, e := l.Accept(ctx)
		if e != nil {
			t.Fatal(e)
		}
		blocked, active = client, server
		if server.Seed != seed {
			t.Fatal("seed consent not authenticated")
		}
		done := make(chan error, 1)
		go func() { done <- server.Send(Message{Kind: "SELECTION", Round: 1, Mode: Mesh}) }()
		message, e := client.Receive(time.Now().Add(time.Second))
		if e != nil || message.Mode != Mesh || message.Round != 1 {
			t.Fatal(message, e)
		}
		if e = <-done; e != nil {
			t.Fatal(e)
		}
		if e = client.Send(Message{Kind: "ACK", Round: 1, Success: true}); e != nil {
			t.Fatal(e)
		}
		if m, e := server.Receive(time.Now().Add(time.Second)); e != nil || !m.Success {
			t.Fatal(m, e)
		}
	}
	if extra, err := Join(ctx, address, "private", code, false); err == nil {
		extra.Close()
		t.Fatal("cohort exceeded its limit")
	}
	l.Seal()
	if extra, err := Join(ctx, address, "private", code, false); err == nil {
		extra.Close()
		t.Fatal("sealed admission still open")
	}
	if e = active.Send(Message{Kind: "ALIVE"}); e != nil {
		t.Fatal(e)
	}
	if m, err := blocked.Receive(time.Now().Add(time.Second)); err != nil || m.Kind != "ALIVE" {
		t.Fatal("sealing killed an established planning session", m, err)
	}
	done := make(chan error, 1)
	go func() { _, e := blocked.Receive(time.Now().Add(10 * time.Second)); done <- e }()
	l.Close()
	select {
	case e = <-done:
		if e == nil {
			t.Fatal("authority close left control alive")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("control cancellation leaked a reader")
	}
}
func TestAutoInvitationAndWrongAdmissionFailClosed(t *testing.T) {
	ctx, address := testRelay(t)
	code, _ := NewInvitation()
	l, e := Listen(ctx, address, "private", code, 1)
	if e != nil {
		t.Fatal(e)
	}
	defer l.Close()
	for _, bad := range []string{"m4-" + strings.Repeat("a", 64), "a1-" + strings.Repeat("A", 64), "a1-short"} {
		if ValidInvitation(bad) {
			t.Fatal("invalid invitation accepted")
		}
		if _, e := Join(ctx, address, "private", bad, false); e == nil {
			t.Fatal("invalid mode admitted")
		}
	}
	wrong, _ := NewInvitation()
	if _, e := Join(ctx, address, "private", wrong, false); e == nil {
		t.Fatal("wrong invitation admitted")
	}
	if _, e := Join(ctx, address, "wrong-password", code, false); e == nil {
		t.Fatal("wrong relay password admitted")
	}
}

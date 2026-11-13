package tcp

import (
	"bytes"
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"
)

func TestRelayGroupRoutesPeersAndIsolatesBlockedStreams(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	socket, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- RunWithListener(socket, "private", WithCtx(ctx), WithLogLevel("error")) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	address, room := socket.Addr().String(), strings.Repeat("a", 64)
	for _, command := range []string{"create4/" + room + "/2", "join/" + room + "/1"} {
		old, _, _, _, err := ConnectToTCPServerControlContext(ctx, address, "private", retiredMultiPrefix+command, time.Second)
		if err == nil {
			old.Close()
			t.Fatal("relay accepted a retired multi-room request")
		}
	}
	host, err := CreateGroup(ctx, address, "private", room, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer host.Close()
	a, err := JoinGroup(ctx, address, "private", room)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	b, err := JoinGroup(ctx, address, "private", room)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	if extra, err := JoinGroup(ctx, address, "private", room); err == nil {
		extra.Close()
		t.Fatal("group accepted a third receiver")
	}

	early := [32]byte{1}
	beforeApproval, err := a.Dial(ctx, b.ID(), GroupPeer, early)
	if err != nil {
		t.Fatal(err)
	}
	rejected, stop := context.WithTimeout(ctx, 150*time.Millisecond)
	_, _, _, err = b.Accept(rejected, GroupPeer, a.ID(), early)
	stop()
	beforeApproval.Close()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("unapproved member reached its peer: %v", err)
	}
	for _, peer := range []*Group{a, b} {
		if err := host.Allow(ctx, peer.ID()); err != nil {
			t.Fatal(err)
		}
	}
	// The host's confirmation travels behind its approval frames on the wire.
	control, err := host.Dial(ctx, a.ID(), GroupMesh, [32]byte{})
	if err != nil {
		t.Fatal(err)
	}
	defer control.Close()
	ack, source, _, err := a.Accept(ctx, GroupMesh, GroupOwner, [32]byte{})
	if err != nil || source != GroupOwner {
		t.Fatal(source, err)
	}
	defer ack.Close()

	slowKey := [32]byte{2}
	slow, err := a.Dial(ctx, b.ID(), GroupPeer, slowKey)
	if err != nil {
		t.Fatal(err)
	}
	defer slow.Close()
	blocked, _, _, err := b.Accept(ctx, GroupPeer, a.ID(), slowKey)
	if err != nil {
		t.Fatal(err)
	}
	defer blocked.Close()
	// More than the stream's credit window, with no read on the far end.
	started := make(chan struct{})
	writeDone := make(chan error, 1)
	go func() {
		close(started)
		writeDone <- slow.Send(make([]byte, 12*groupPayload))
	}()
	<-started

	key := [32]byte{3}
	fast, err := a.Dial(ctx, b.ID(), GroupPeer, key)
	if err != nil {
		t.Fatal(err)
	}
	defer fast.Close()
	remote, source, _, err := b.Accept(ctx, GroupPeer, a.ID(), key)
	if err != nil || source != a.ID() {
		t.Fatal(source, err)
	}
	defer remote.Close()
	payload := bytes.Repeat([]byte("verified chunk"), 6000)
	if err := fast.Send(payload); err != nil {
		t.Fatal(err)
	}
	got, err := remote.ReceiveWithDeadlineLimit(time.Now().Add(2*time.Second), len(payload))
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("blocked stream stalled a different stream: %v", err)
	}
	select {
	case <-writeDone:
		t.Fatal("blocked receiver did not apply backpressure")
	default:
	}
	blocked.Close()
	select {
	case err := <-writeDone:
		if err == nil {
			t.Fatal("closed receiver acknowledged incomplete send")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("closed receiver did not release blocked writer")
	}
}

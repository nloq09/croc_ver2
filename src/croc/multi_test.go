package croc

import (
	"context"
	"crypto/sha256"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/schollz/croc/v11/src/codephrase"
	"github.com/schollz/croc/v11/src/tcp"
)

func TestMultiInvitationAndIndependentChildSecrets(t *testing.T) {
	a, err := GenerateMultiCode()
	if err != nil {
		t.Fatal(err)
	}
	b, err := GenerateMultiCode()
	if err != nil || a == b {
		t.Fatal("invitation generation failed")
	}
	if _, err := multiID(a); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"m1-", "m1-" + strings.Repeat("g", 64), "old-code"} {
		if _, err := multiID(bad); err == nil {
			t.Fatal("invalid invitation accepted")
		}
	}
	c1, err := codephrase.Parse(multiChildCode(a, strings.Repeat("a", 64)))
	if err != nil {
		t.Fatal(err)
	}
	c2, err := codephrase.Parse(multiChildCode(a, strings.Repeat("b", 64)))
	if err != nil {
		t.Fatal(err)
	}
	wrong, err := codephrase.Parse(multiChildCode(b, strings.Repeat("a", 64)))
	if err != nil {
		t.Fatal(err)
	}
	if c1.RoomName == c2.RoomName || c1.PAKEPassphrase == c2.PAKEPassphrase || c1.PAKEPassphrase == wrong.PAKEPassphrase || c1.RoomName != wrong.RoomName {
		t.Fatal("child room/key isolation failed")
	}
}

func TestMultiFailedPAKEDoesNotBreakOtherReceiver(t *testing.T) {
	t.Chdir(t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	relay := startTestRelayWithContext(t, ctx, 1)
	if err := os.Mkdir("source", 0700); err != nil {
		t.Fatal(err)
	}
	data := []byte(strings.Repeat("independent transfer\n", 1000))
	if err := os.WriteFile("source/payload.bin", data, 0600); err != nil {
		t.Fatal(err)
	}
	files, folders, total, err := GetFilesInfo([]string{"source/payload.bin"}, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	code, err := GenerateMultiCode()
	if err != nil {
		t.Fatal(err)
	}
	o := Options{IsSender: true, SharedSecret: code, RelayAddress: relay.address, RelayPassword: "pass123", Curve: "siec", NoPrompt: true, DisableLocal: true, DisableClipboard: true, Transport: TransportRelay}
	ready := make(chan struct{})
	sent := make(chan error, 1)
	go func() { sent <- SendMulti(ctx, o, 2, files, folders, total, func(string) { close(ready) }) }()
	select {
	case <-ready:
	case err := <-sent:
		t.Fatalf("sender startup: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	id, _ := multiID(code)
	nonce, err := tcp.JoinMulti(ctx, relay.address, "pass123", id)
	if err != nil {
		t.Fatal(err)
	}
	bad := o
	bad.IsSender = false
	bad.Transport = TransportAuto
	bad.SharedSecret = "mc1-" + nonce + "-" + strings.Repeat("0", 64)
	client, err := NewCtx(ctx, bad)
	if err != nil {
		t.Fatal(err)
	}
	failed := make(chan error, 1)
	go func() { failed <- client.Receive() }()
	good := o
	good.IsSender = false
	good.Transport = TransportAuto
	if err := ReceiveMulti(ctx, good); err != nil {
		t.Fatalf("healthy receiver failed: %v", err)
	}
	got, err := os.ReadFile("payload.bin")
	if err != nil || sha256.Sum256(got) != sha256.Sum256(data) {
		t.Fatalf("healthy receiver checksum: %v", err)
	}
	if err := <-failed; err == nil {
		t.Fatal("wrong PAKE password accepted")
	}
	if err := <-sent; err == nil {
		t.Fatal("sender failed to report failed receiver")
	}
}

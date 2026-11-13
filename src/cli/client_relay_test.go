package cli

import (
	"context"
	"errors"
	"flag"
	"strings"
	"testing"

	internalcli "github.com/schollz/croc/v11/internal/cli"
	"github.com/schollz/croc/v11/src/codephrase"
	"github.com/schollz/croc/v11/src/publicrelay"
)

func TestRetiredMultiCodeRejectedBeforeNetwork(t *testing.T) {
	for _, prefix := range []string{"m1-", "mc1-"} {
		t.Setenv("CROC_SECRET", prefix+strings.Repeat("a", 64))
		err := newApp().RunContext(context.Background(), []string{"croc", "--no-update-check", "--relay", "127.0.0.1:1"})
		if !errors.Is(err, codephrase.ErrRetiredMultiCode) {
			t.Fatalf("%s: expected retired invitation error, got %v", prefix, err)
		}
	}
}

func TestClientRelayPinnedAcrossInvitationAndStreams(t *testing.T) {
	pool := publicrelay.Relays()
	code := "a1-" + strings.Repeat("a", 64)
	index, _ := codephrase.RelayIndex(code, len(pool))
	for range 2 {
		global := flag.NewFlagSet("croc", flag.ContinueOnError)
		global.String("relay", "unused-default", "")
		parent := internalcli.NewContext(newApp(), global, nil)
		child := internalcli.NewContext(newApp(), flag.NewFlagSet("auto-transfer", flag.ContinueOnError), parent)
		if err := resolveClientRelay(child, code); err != nil {
			t.Fatal(err)
		}
		if child.String("relay") != pool[index] || !child.IsSet("relay") {
			t.Fatal("public route not pinned", child.String("relay"))
		}
		if err := resolveClientRelay(child, "different child invitation"); err != nil || child.String("relay") != pool[index] {
			t.Fatal("child changed the pinned relay", err)
		}
	}
}

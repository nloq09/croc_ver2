package cli

import (
	"context"
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"

	internalcli "github.com/schollz/croc/v11/internal/cli"
	"github.com/schollz/croc/v11/src/codephrase"
	"github.com/schollz/croc/v11/src/publicrelay"
)

func TestClientRelayManualMultiDoesNotRequireExplicitRelay(t *testing.T) {
	t.Setenv("CROC_SECRET", "")
	t.Setenv("CROC_RELAY", "")
	t.Setenv("LOGGER", "")
	missing := filepath.Join(t.TempDir(), "missing.bin")
	for _, mode := range []string{"--multi", "--mesh"} {
		err := newApp().RunContext(context.Background(), []string{"croc", "--no-update-check", "--ignore-stdin", "send", mode, missing})
		// Reaching local file validation proves that default multi routing
		// accepts a public relay; this fails before any network connection.
		if !os.IsNotExist(err) {
			t.Fatalf("%s: expected local missing file, got %v", mode, err)
		}
	}
}

func TestClientRelayPinnedAcrossInvitationAndChildRooms(t *testing.T) {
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

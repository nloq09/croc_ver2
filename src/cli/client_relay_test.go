package cli

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"

	internalcli "github.com/schollz/croc/v11/internal/cli"
	"github.com/schollz/croc/v11/src/codephrase"
)

func TestRetiredMultiCodeRejectedBeforeNetwork(t *testing.T) {
	for prefix, want := range map[string]error{
		"m1-":  codephrase.ErrRetiredMultiCode,
		"mc1-": codephrase.ErrRetiredMultiCode,
		"a1-":  codephrase.ErrRetiredAutoCode,
	} {
		t.Setenv("CROC_SECRET", prefix+strings.Repeat("a", 64))
		err := newApp().RunContext(context.Background(), []string{"croc", "--no-update-check", "--relay", "127.0.0.1:1"})
		if !errors.Is(err, want) {
			t.Fatalf("%s: expected %v, got %v", prefix, want, err)
		}
	}
}

func TestClientRelayDefaultAndOverrides(t *testing.T) {
	const envRelay = "127.0.0.1:9009"
	const flagRelay = "127.0.0.1:9010"
	for _, tt := range []struct {
		name, env, flag, want string
	}{
		{name: "default", want: "54.252.249.132:19009"},
		{name: "environment", env: envRelay, want: envRelay},
		{name: "flag takes precedence", env: envRelay, flag: flagRelay, want: flagRelay},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("CROC_RELAY", tt.env)
			if tt.env == "" {
				if err := os.Unsetenv("CROC_RELAY"); err != nil {
					t.Fatal(err)
				}
			}
			app := newApp()
			app.Commands = []*internalcli.Command{{Name: "probe", Action: func(c *internalcli.Context) error {
				if got := groupRelayAddress(c); got != tt.want {
					t.Fatalf("group relay = %q, want %q", got, tt.want)
				}
				return nil
			}}}
			args := []string{"croc"}
			if tt.flag != "" {
				args = append(args, "--relay", tt.flag)
			}
			if err := app.RunContext(t.Context(), append(args, "probe")); err != nil {
				t.Fatal(err)
			}
		})
	}
}

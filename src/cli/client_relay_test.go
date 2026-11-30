package cli

import (
	"os"
	"testing"

	internalcli "github.com/schollz/croc/v11/internal/cli"
)

func TestClientRelayDefaultAndOverrides(t *testing.T) {
	const envRelay = "127.0.0.1:19009"
	const flagRelay = "127.0.0.1:9010"
	for _, tt := range []struct {
		name, env, flag, want string
	}{
		{name: "default", want: "127.0.0.1:9009"},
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

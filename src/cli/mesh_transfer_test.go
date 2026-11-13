package cli

import (
	"strings"
	"testing"
)

func TestMeshTransferFlagValidation(t *testing.T) {
	t.Setenv("LOGGER", "")
	t.Setenv("CROC_SECRET", "")
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"mesh-transfer"}, "upgraded m3 invitation"},
		{[]string{"--relay", "127.0.0.1:1", "mesh-transfer", "--scalable", "--max-peers", "21"}, "invalid mesh-transfer limits"},
		{[]string{"--relay", "127.0.0.1:1", "mesh-transfer", "--mesh-relay-only=false"}, "direct/DERP transport is not implemented"},
		{[]string{"--relay", "127.0.0.1:1", "mesh-transfer", "--max-peers", "11"}, "invalid mesh-transfer limits"},
		{[]string{"--relay", "127.0.0.1:1", "mesh-transfer", "--duration", "0s"}, "invalid mesh-transfer limits"},
		{[]string{"--relay", "127.0.0.1:1", "mesh-transfer", "--seed=false"}, "always share verified chunks"},
		{[]string{"--relay", "127.0.0.1:1", "mesh-transfer", "--listen", "file", "--seed"}, "sender cannot"},
		{[]string{"--relay", "127.0.0.1:1", "mesh-transfer", "--inflight", "9"}, "invalid mesh chunk"},
		{[]string{"--relay", "127.0.0.1:1", "mesh-transfer"}, "upgraded m3 invitation"},
	} {
		e := newApp().RunContext(t.Context(), append([]string{"croc", "--no-update-check"}, tc.args...))
		if e == nil || !strings.Contains(e.Error(), tc.want) {
			t.Fatalf("%v: %v", tc.args, e)
		}
	}
}
func TestMeshTransferInvitationCannotUseLegacyReceive(t *testing.T) {
	t.Setenv("LOGGER", "")
	t.Setenv("CROC_SECRET", "m3-"+strings.Repeat("a", 64))
	e := newApp().RunContext(t.Context(), []string{"croc", "--no-update-check", "--relay", "127.0.0.1:1"})
	if e == nil || !strings.Contains(e.Error(), "requires mesh-transfer") {
		t.Fatal(e)
	}
}

func TestMeshScalableInvitationCannotEnterLegacyReceive(t *testing.T) {
	t.Setenv("LOGGER", "")
	t.Setenv("CROC_SECRET", "m4-"+strings.Repeat("a", 64))
	err := newApp().RunContext(t.Context(), []string{"croc", "--no-update-check", "--relay", "127.0.0.1:1"})
	if err == nil || !strings.Contains(err.Error(), "requires mesh-transfer") {
		t.Fatal(err)
	}
}

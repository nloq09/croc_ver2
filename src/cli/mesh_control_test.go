package cli

import (
	"context"
	"strings"
	"testing"
)

func TestMeshControlFlagValidation(t *testing.T) {
	t.Setenv("LOGGER", "")
	t.Setenv("CROC_SECRET", "")
	for _, test := range []struct {
		args []string
		want string
	}{
		{[]string{"mesh-control"}, "capability mismatch"},
		{[]string{"--relay", "127.0.0.1:1", "mesh-control", "--max-peers", "6"}, "invalid mesh-control limits"},
		{[]string{"--relay", "127.0.0.1:1", "mesh-control", "--duration", "0s"}, "invalid mesh-control limits"},
		{[]string{"--relay", "127.0.0.1:1", "mesh-control", "--stop-seed-after", "1s"}, "requires explicit --seed"},
		{[]string{"--relay", "127.0.0.1:1", "mesh-control", "--listen", "file", "--seed"}, "sender authority cannot"},
		{[]string{"--relay", "127.0.0.1:1", "mesh-control", "invitation"}, "no positional invitation"},
	} {
		e := newApp().RunContext(context.Background(), append([]string{"croc", "--no-update-check"}, test.args...))
		if e == nil || !strings.Contains(e.Error(), test.want) {
			t.Fatalf("%v: %v", test.args, e)
		}
	}
}

func TestMeshControlRejectsVerboseEnvironment(t *testing.T) {
	t.Setenv("LOGGER", "trace")
	e := newApp().RunContext(t.Context(), []string{"croc", "--relay", "127.0.0.1:1", "mesh-control"})
	if e == nil || !strings.Contains(e.Error(), "disallows verbose LOGGER") {
		t.Fatal(e)
	}
}

func TestMeshControlInvitationCannotUseFileReceive(t *testing.T) {
	t.Setenv("LOGGER", "")
	t.Setenv("CROC_SECRET", "m2-"+strings.Repeat("a", 64))
	e := newApp().RunContext(t.Context(), []string{"croc", "--no-update-check", "--relay", "127.0.0.1:1"})
	if e == nil || !strings.Contains(e.Error(), "requires mesh-control") {
		t.Fatal(e)
	}
}

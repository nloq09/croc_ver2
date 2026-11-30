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
		{[]string{"mesh-transfer"}, "g1- or scalable g2- group invitation"},
		{[]string{"--relay", "127.0.0.1:1", "mesh-transfer", "--scalable", "--max-peers", "21"}, "invalid mesh-transfer limits"},
		{[]string{"--relay", "127.0.0.1:1", "mesh-transfer", "--max-peers", "11"}, "invalid mesh-transfer limits"},
		{[]string{"--relay", "127.0.0.1:1", "mesh-transfer", "--duration", "0s"}, "invalid mesh-transfer limits"},
		{[]string{"mesh-transfer", "--seed"}, "flag provided but not defined"},
		{[]string{"mesh-transfer", "--continue-peers"}, "flag provided but not defined"},
		{[]string{"mesh-transfer", "--listen", "file", "--max-peers", "1"}, "max-peers 2..10"},
		{[]string{"mesh-transfer", "--listen", "file", "--resume=false"}, "--resume is a receiver option"},
		{[]string{"--relay", "127.0.0.1:1", "mesh-transfer", "--inflight", "9"}, "invalid mesh chunk"},
	} {
		e := newApp().RunContext(t.Context(), append([]string{"croc"}, tc.args...))
		if e == nil || !strings.Contains(e.Error(), tc.want) {
			t.Fatalf("%v: %v", tc.args, e)
		}
	}
}
func TestRetiredTransferCommandsAndInvitations(t *testing.T) {
	t.Setenv("LOGGER", "")
	for _, command := range []string{"send", "store", "ssh", "mesh-control", "auto-transfer"} {
		err := newApp().RunContext(t.Context(), []string{"croc", command})
		if err == nil || !strings.Contains(err.Error(), "was retired") {
			t.Errorf("%s: expected a retired command error, got %v", command, err)
		}
	}
	for _, prefix := range []string{"m1-", "mc1-", "a1-", "m2-", "m3-", "m4-"} {
		t.Setenv("CROC_SECRET", prefix+strings.Repeat("a", 64))
		err := newApp().RunContext(t.Context(), []string{"croc", "mesh-transfer"})
		if err == nil || !strings.Contains(err.Error(), "g1- or scalable g2- group invitation") {
			t.Errorf("%s: expected a group invitation error, got %v", prefix, err)
		}
	}
}

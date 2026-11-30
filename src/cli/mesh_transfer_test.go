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
		{[]string{"mesh-transfer"}, "a g1-, g2-, m3- or m4- invitation"},
		{[]string{"mesh-transfer", "--listen", "file", "--scalable", "--max-peers", "21"}, "invalid mesh-transfer limits"},
		{[]string{"mesh-transfer", "--listen", "file", "--max-peers", "11"}, "invalid mesh-transfer limits"},
		{[]string{"mesh-transfer", "--listen", "file", "--duration", "0s"}, "invalid mesh-transfer limits"},
		{[]string{"mesh-transfer", "--seed"}, "flag provided but not defined"},
		{[]string{"mesh-transfer", "--listen", "file", "--p2p", "--continue-peers"}, "require a P2P receiver"},
		{[]string{"mesh-transfer", "--listen", "file", "--max-peers", "1"}, "max-peers 2..10"},
		{[]string{"mesh-transfer", "--listen", "file", "--resume=false"}, "--resume is a receiver option"},
		{[]string{"mesh-transfer", "--listen", "file", "--inflight", "9"}, "invalid mesh chunk"},
	} {
		e := newApp().RunContext(t.Context(), append([]string{"croc"}, tc.args...))
		if e == nil || !strings.Contains(e.Error(), tc.want) {
			t.Fatalf("%v: %v", tc.args, e)
		}
	}
}
func TestRetiredGroupInvitations(t *testing.T) {
	t.Setenv("LOGGER", "")
	for _, prefix := range []string{"m1-", "mc1-", "a1-", "m2-"} {
		t.Setenv("CROC_SECRET", prefix+strings.Repeat("a", 64))
		err := newApp().RunContext(t.Context(), []string{"croc", "mesh-transfer"})
		if err == nil || !strings.Contains(err.Error(), "a g1-, g2-, m3- or m4- invitation") {
			t.Errorf("%s: expected a group invitation error, got %v", prefix, err)
		}
	}
}

func TestMeshTransferInviteControlsReceiverMode(t *testing.T) {
	for _, prefix := range []string{"g1-", "g2-"} {
		t.Setenv("CROC_SECRET", prefix+strings.Repeat("a", 64))
		err := newApp().RunContext(t.Context(), []string{"croc", "mesh-transfer", "--peer-grace", "1s"})
		if err == nil || !strings.Contains(err.Error(), "require a P2P receiver") {
			t.Fatalf("%s: expected a P2P receiver error, got %v", prefix, err)
		}
	}
	for _, prefix := range []string{"m3-", "m4-"} {
		t.Setenv("CROC_SECRET", prefix+strings.Repeat("a", 64))
		err := newApp().RunContext(t.Context(), []string{"croc", "mesh-transfer", "--p2p=false"})
		if err == nil || !strings.Contains(err.Error(), "flags do not match") {
			t.Fatalf("%s: expected an invitation mismatch, got %v", prefix, err)
		}
	}
}

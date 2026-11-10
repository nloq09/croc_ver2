package meshcontrol

import (
	"testing"
	"time"

	"github.com/schollz/croc/v11/src/pakekey"
	"github.com/schollz/croc/v11/src/relayrooms"
	"github.com/schollz/croc/v11/src/tcp"
)

func TestClientRelayKeepsPAKEConsentIdentityAndSenderRevocation(t *testing.T) {
	ctx, address, _ := relayFixture(t)
	code, _ := NewInvitation()
	o := Options{Relay: address, Password: "private-pass", Invitation: code, ClientRelay: true, Config: Config{MaxPeers: 3}}
	a, err := Listen(ctx, o, trustedFixture(t))
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	parent, _ := parentID(code)
	nonce, err := relayrooms.Join(ctx, address, o.Password, parent)
	if err != nil {
		t.Fatal(err)
	}
	c, _, _, _, err := tcp.ConnectToTCPServerControlContext(ctx, address, o.Password, admissionRoom(nonce), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	secret, binding := admissionMaterial(code, parent, nonce)
	secret[0] ^= 1
	if session, err := Handshake(ctx, c, secret, 0, pakekey.PurposeMeshAdmission, binding, time.Second); err == nil {
		session.Close()
		t.Fatal("routing nonce bypassed PAKE")
	}
	clear(secret)
	if len(a.Members()) != 0 {
		t.Fatal("unconfirmed member admitted")
	}
	good := joinFixture(t, ctx, o, true)
	attacker := joinFixture(t, ctx, o, false)
	if !good.Identity().Seed || attacker.Identity().Seed {
		t.Fatal("seed consent changed")
	}
	if err := attacker.session.Send(Control{Kind: "PING", Version: Version, Swarm: a.swarm, PeerID: good.Identity().ID, Expires: attacker.Identity().Expires}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-attacker.Done():
	case <-time.After(3 * time.Second):
		t.Fatal("identity spoof survived")
	}
	eventually(t, "healthy peer isolated from spoof", func() bool { return len(a.Members()) == 1 && good.ctx.Err() == nil })
	if err := a.RevokePeer(good.Identity().ID); err != nil {
		t.Fatal(err)
	}
	select {
	case <-good.Done():
	case <-time.After(3 * time.Second):
		t.Fatal("sender revocation ignored")
	}
}

package meshcontrol

import (
	"crypto/ed25519"
	"testing"
	"time"
)

func TestPairSecretsOnlyReachTheirTwoPeersAndOfferReplay(t *testing.T) {
	a := testAuthority(t)
	for range 3 {
		g, e := a.issue("allocation", false, 0)
		if e != nil {
			t.Fatal(e)
		}
		p := &controlPeer{cancel: func() {}, queue: make(chan Control, 32)}
		if e = a.activate(g, "allocation", p); e != nil {
			t.Fatal(e)
		}
	}
	a.planLocked()
	if len(a.pairs) != 3 {
		t.Fatal("pair graph")
	}
	secrets := map[string]int{}
	var first *Offer
	var target Peer
	for id, p := range a.peers {
		for range 2 {
			m := <-p.queue
			if m.Kind != "PEER_OFFER" || m.Offer == nil {
				t.Fatal("missing offer")
			}
			o := m.Offer
			if o.Ticket.A.ID != id && o.Ticket.B.ID != id {
				t.Fatal("third party received link secret")
			}
			secrets[string(o.Secret)]++
			if verifyOffer(*o, a.public, a.swarm, a.manifestDigest, p.peer, time.Now()) != nil {
				t.Fatal("invalid authority offer")
			}
			first = o
			target = p.peer
		}
	}
	if len(secrets) != 3 {
		t.Fatal("shared pair secret")
	}
	for _, count := range secrets {
		if count != 2 {
			t.Fatal("link secret copied beyond two endpoints")
		}
	}
	n := &Node{ctx: t.Context(), public: a.public, swarm: a.swarm, manifestDigest: a.manifestDigest, self: target}
	// Replay is checked before any network dial; pre-mark a genuinely signed offer.
	n.seen = map[string]bool{first.Ticket.Session: true}
	if n.acceptOffer(*first) == nil {
		t.Fatal("replayed offer")
	}
	bad := *first
	bad.Signature = append([]byte(nil), first.Signature...)
	bad.Signature[0] ^= 1
	if ed25519.Verify(a.public, ticketBytes(bad.Ticket), bad.Signature) {
		t.Fatal("forged authority signature")
	}
}

func TestPendingGrantTTLAndLimits(t *testing.T) {
	a := testAuthority(t)
	a.config.MaxPending = 1
	g, e := a.issue("allocation", false, 0)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = a.issue("allocation", false, 0); e == nil {
		t.Fatal("pending quota bypass")
	}
	future := time.UnixMilli(g.Expires + 1)
	a.now = func() time.Time { return future }
	a.prunePendingLocked()
	if len(a.pending) != 0 {
		t.Fatal("expired pending grant retained")
	}
	if _, e = a.issue("allocation", false, 0); e != nil {
		t.Fatal("expired admission did not free quota", e)
	}
}

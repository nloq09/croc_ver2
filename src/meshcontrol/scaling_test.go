package meshcontrol

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestScalableRingDegreeRemainsBoundedAcrossTwentyMembersAndChurn(t *testing.T) {
	a := testAuthority(t)
	a.config.MaxPeers = 20
	a.config.PeerDegree = 4
	for i := range 20 {
		p := Peer{ID: fmt.Sprintf("%032x", i+1), Seed: true, Expires: time.Now().Add(time.Minute).UnixMilli()}
		a.peers[p.ID] = &controlPeer{peer: p, queue: make(chan Control, 128), cancel: func() {}}
	}
	a.planLocked()
	if len(a.pairs) != 40 {
		t.Fatal("expected bounded ring edges", len(a.pairs))
	}
	check := func() {
		degree := map[string]int{}
		for _, pair := range a.pairs {
			degree[pair.offer.Ticket.A.ID]++
			degree[pair.offer.Ticket.B.ID]++
		}
		for _, n := range degree {
			if n > 4 {
				t.Fatal("unbounded peer degree", n)
			}
		}
	}
	check()
	for id := range a.peers {
		delete(a.peers, id)
		break
	}
	a.planLocked()
	check()
}

func TestScalablePacketBudgetAndCapabilityKeySeparation(t *testing.T) {
	secret := bytes.Repeat([]byte{5}, 32)
	a, b, ea, eb := sessionPair(t, secret, secret, strings.Repeat("1", 64), strings.Repeat("1", 64))
	if ea != nil || eb != nil {
		t.Fatal(ea, eb)
	}
	defer a.Close()
	defer b.Close()
	a.enableChunkPacketsFor(ScaleFeature)
	b.enableChunkPacketsFor(ScaleFeature)
	a.txSeq, b.rxSeq = 10000, 10000
	done := make(chan error, 1)
	go func() { done <- a.Send(Control{Kind: "CHUNK"}) }()
	var m Control
	if err := b.Receive(&m, time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if a.WireSent() <= 0 || a.messageLimit() != 400000 {
		t.Fatal("packet budget/actual wire counter")
	}
}

func TestScaleAndLegacyPayloadKeysCannotMix(t *testing.T) {
	a := &Session{tx: bytes.Repeat([]byte{1}, 32), rx: bytes.Repeat([]byte{2}, 32), binding: "same", channelID: "same"}
	b := &Session{tx: bytes.Repeat([]byte{1}, 32), rx: bytes.Repeat([]byte{2}, 32), binding: "same", channelID: "same"}
	a.enableChunkPackets()
	b.enableChunkPacketsFor(ScaleFeature)
	if bytes.Equal(a.tx, b.tx) || bytes.Equal(a.rx, b.rx) || a.messageLimit() != 10000 {
		t.Fatal("capability/direction key domains mixed")
	}
}

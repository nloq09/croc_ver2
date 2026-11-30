package meshcontrol

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/schollz/croc/v11/src/comm"
	"github.com/schollz/croc/v11/src/mesh"
	"github.com/schollz/croc/v11/src/pakekey"
	"github.com/schollz/croc/v11/src/tcp"
)

func openGroupAdmission(t *testing.T, ctx context.Context, o Options) (*tcp.Group, *comm.Comm, []byte, string) {
	t.Helper()
	parent, _ := parentID(o.Invitation)
	group, e := tcp.JoinGroup(ctx, o.Relay, o.Password, parent)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(group.Close)
	var token [32]byte
	if _, e := rand.Read(token[:]); e != nil {
		t.Fatal(e)
	}
	c, e := group.Dial(ctx, tcp.GroupOwner, tcp.GroupMesh, token)
	if e != nil {
		t.Fatal(e)
	}
	secret, binding := admissionMaterial(o.Invitation, parent, hex.EncodeToString(token[:]))
	return group, c, secret, binding
}

func TestUnauthorizedWrongSecretSpoofAndForeignSwarm(t *testing.T) {
	a, o, ctx, _ := coordinatorFixture(t)
	group, c, secret, binding := openGroupAdmission(t, ctx, o)
	secret[0] ^= 1
	if s, e := Handshake(ctx, c, secret, 0, pakekey.PurposeMeshAdmission, binding, time.Second); e == nil {
		s.Close()
		t.Fatal("wrong allocation secret authenticated")
	}
	group.Close()
	clear(secret)
	if len(a.Members()) != 0 {
		t.Fatal("unauthenticated peer discovered/admitted")
	}
	wrong := o
	wrong.Invitation, _ = NewChunkInvitation()
	if n, e := Join(ctx, wrong, false); e == nil {
		n.Close()
		t.Fatal("wrong invitation")
	}
	good := joinFixture(t, ctx, o, true)
	attacker := joinFixture(t, ctx, o, false)
	if !good.Identity().Seed || attacker.Identity().Seed {
		t.Fatal("seed consent changed")
	}
	if e := attacker.session.Send(Control{Kind: "PING", Version: Version, Swarm: a.swarm, PeerID: good.Identity().ID, Expires: attacker.Identity().Expires}); e != nil {
		t.Fatal(e)
	}
	select {
	case <-attacker.Done():
	case <-time.After(3 * time.Second):
		t.Fatal("spoofed identity survived")
	}
	eventually(t, "spoof isolated from healthy peer", func() bool { return len(a.Members()) == 1 && good.ctx.Err() == nil })
	// Same invitation reused by a later coordinator still gets a distinct swarm;
	// a ticket cannot move between them even when its signature/key is supplied.
	foreign := trustedFixture(t).Snapshot().Swarm
	if _, e := a.Peers(ctx, foreign); e == nil {
		t.Fatal("cross swarm discovery")
	}
	malicious := joinFixture(t, ctx, o, false)
	if e := malicious.send(Control{Kind: "PEER_OFFER", Offer: &Offer{}}); e != nil {
		t.Fatal(e)
	}
	select {
	case <-malicious.Done():
	case <-time.After(3 * time.Second):
		t.Fatal("peer invented authority offer")
	}
	eventually(t, "forged offer isolated", func() bool { return len(a.Members()) == 1 && good.ctx.Err() == nil })
	if e := a.RevokePeer(good.Identity().ID); e != nil {
		t.Fatal(e)
	}
	select {
	case <-good.Done():
	case <-time.After(3 * time.Second):
		t.Fatal("sender revocation ignored")
	}
}
func TestLeaseExpiryBlockedAdmissionAndOfferRenewal(t *testing.T) {
	ctx, addr, _ := relayFixture(t)
	code, _ := NewChunkInvitation()
	cfg := Config{MaxPeers: 3, MaxPending: 1, HandshakeTimeout: time.Second, LeaseTTL: 4 * time.Second, OfferTTL: time.Second, IdleTimeout: 2 * time.Second, Heartbeat: 300 * time.Millisecond}
	trusted := trustedFixture(t)
	o := Options{Relay: addr, Password: "private-pass", Invitation: code, Config: cfg, Chunks: testChunkHandler{trusted}}
	a, e := Listen(ctx, o, trusted)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(a.Close)
	group, c, secret, binding := openGroupAdmission(t, ctx, o)
	idle, e := Handshake(ctx, c, secret, 0, pakekey.PurposeMeshAdmission, binding, time.Second)
	clear(secret)
	if e != nil {
		t.Fatal(e)
	}
	defer idle.Close()
	// A PAKE-authenticated but blocked participant receives no roster or grant
	// until HELLO and cannot occupy the pending slot beyond its deadline.
	var response Control
	if idle.Receive(&response, time.Now().Add(2*time.Second)) == nil {
		t.Fatal("idle participant received discovery")
	}
	if len(a.Members()) != 0 {
		t.Fatal("blocked HELLO admitted")
	}
	group.Close()
	first := joinFixture(t, ctx, o, false)
	second := joinFixture(t, ctx, o, false)
	eventually(t, "authenticated pair", func() bool {
		return first.Snapshot().ConnectedLinks > 0 && second.Snapshot().ConnectedLinks > 0
	})
	first.mu.Lock()
	initialSeen := len(first.seen)
	first.mu.Unlock()
	eventually(t, "expired pair ticket renewed with fresh session", func() bool {
		first.mu.Lock()
		defer first.mu.Unlock()
		return len(first.seen) > initialSeen && len(first.links) > 0
	})
	select {
	case <-first.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("expired lease remained active")
	}
	eventually(t, "expired member cleanup", func() bool { return len(a.Members()) == 0 })
}
func TestSeedConsentRequiresVerifiedChunkAndMatchingManifest(t *testing.T) {
	trusted := trustedFixture(t)
	snapshot := trusted.Snapshot()
	v, e := mesh.NewVerifiedChunkSet(trusted)
	if e != nil {
		t.Fatal(e)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	n := &Node{ctx: ctx, cancel: cancel, swarm: snapshot.Swarm, manifestDigest: snapshot.Digest, self: Peer{Seed: true}}
	id := mesh.ChunkID{File: snapshot.Files[0].ID, Index: 0}
	if n.CanSeedChunk(v, id) {
		t.Fatal("consent alone allowed seed")
	}
	if e = v.Accept(ctx, id, []byte{0, 255, 1, 0, 128}, discardVerified{}); e != nil {
		t.Fatal(e)
	}
	if !n.CanSeedChunk(v, id) {
		t.Fatal("verified chunk not permitted")
	}
	other, _ := mesh.NewVerifiedChunkSet(trustedFixture(t))
	if n.CanSeedChunk(other, id) {
		t.Fatal("cross manifest permission")
	}
	n.seedRevoked = true
	if n.CanSeedChunk(v, id) {
		t.Fatal("revoked peer allowed seed")
	}
	n.seedRevoked = false
	n.self.Seed = false
	if n.CanSeedChunk(v, id) {
		t.Fatal("seed default not enforced")
	}
}

type discardVerified struct{}

func (discardVerified) WriteChunk(context.Context, mesh.ChunkID, int64, []byte) error { return nil }

func TestHandshakeBlockedReadsCancellationVersionAndOversizedHeader(t *testing.T) {
	for _, scenario := range []string{"cancel", "version", "oversize"} {
		t.Run(scenario, func(t *testing.T) {
			left, right := net.Pipe()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			secret := make([]byte, 32)
			rand.Read(secret)
			binding := strings.Repeat("a", 64)
			done := make(chan error, 1)
			go func() {
				s, e := Handshake(ctx, comm.New(left), secret, 1, pakekey.PurposeMeshPair, binding, time.Second)
				if s != nil {
					s.Close()
				}
				done <- e
			}()
			switch scenario {
			case "cancel":
				cancel()
			case "version":
				rawSend(comm.New(right), handshake{Version: 99, Feature: Feature, Binding: binding, Value: []byte{1}})
			case "oversize":
				var header [8]byte
				copy(header[:4], comm.MAGIC_BYTES)
				binary.LittleEndian.PutUint32(header[4:], 64*1024*1024)
				right.Write(header[:])
			}
			defer right.Close()
			select {
			case e := <-done:
				if e == nil {
					t.Fatal("invalid handshake succeeded")
				}
			case <-time.After(2 * time.Second):
				t.Fatal("handshake blocked/leaked")
			}
		})
	}
}

func TestPairAndAdmissionPurposesCannotBeCrossWired(t *testing.T) {
	left, right := net.Pipe()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	secret := make([]byte, 32)
	if _, e := rand.Read(secret); e != nil {
		t.Fatal(e)
	}
	binding := strings.Repeat("a", 64)
	done := make(chan error, 1)
	go func() {
		s, e := Handshake(ctx, comm.New(left), secret, 0, pakekey.PurposeMeshPair, binding, time.Second)
		if s != nil {
			s.Close()
		}
		done <- e
	}()
	s, e := Handshake(ctx, comm.New(right), secret, 1, pakekey.PurposeMeshAdmission, binding, time.Second)
	if s != nil {
		s.Close()
	}
	if e == nil || <-done == nil {
		t.Fatal("purpose confusion confirmed")
	}
}

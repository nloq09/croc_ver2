package meshcontrol

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/schollz/croc/v11/src/comm"
	"github.com/schollz/croc/v11/src/crypt"
	"github.com/schollz/croc/v11/src/mesh"
	"github.com/schollz/croc/v11/src/pakekey"
	"github.com/schollz/croc/v11/src/tcp"
)

func trustedFixture(t *testing.T) *mesh.TrustedManifest {
	t.Helper()
	file := filepath.Join(t.TempDir(), "manifest-source.bin")
	if e := os.WriteFile(file, []byte{0, 255, 1, 0, 128}, 0600); e != nil {
		t.Fatal(e)
	}
	swarm, e := mesh.NewSwarmID()
	if e != nil {
		t.Fatal(e)
	}
	m, e := mesh.Build(t.Context(), swarm, []mesh.SourceFile{{Path: "manifest-source.bin", SourcePath: file}}, nil)
	if e != nil {
		t.Fatal(e)
	}
	pub, key, e := ed25519.GenerateKey(rand.Reader)
	if e != nil {
		t.Fatal(e)
	}
	env, e := mesh.Sign(m, key)
	if e != nil {
		t.Fatal(e)
	}
	v, e := mesh.Authenticate(env, pub)
	if e != nil {
		t.Fatal(e)
	}
	return v
}
func relayFixture(t *testing.T) (context.Context, string, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	relayCtx, stopRelay := context.WithCancel(ctx)
	l, e := net.Listen("tcp", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	done := make(chan error, 1)
	go func() {
		done <- tcp.RunWithListener(l, "private-pass", tcp.WithCtx(relayCtx), tcp.WithLogLevel("error"), tcp.WithAdmissionLimits(256, 30, time.Minute))
	}()
	t.Cleanup(func() {
		stopRelay()
		cancel()
		select {
		case e := <-done:
			if e != nil {
				t.Error(e)
			}
		case <-time.After(3 * time.Second):
			t.Error("relay did not stop")
		}
	})
	return ctx, l.Addr().String(), stopRelay
}
func eventually(t *testing.T, description string, predicate func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if predicate() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("timeout: " + description)
}
func coordinatorFixture(t *testing.T) (*Coordinator, Options, context.Context, context.CancelFunc) {
	t.Helper()
	ctx, addr, drop := relayFixture(t)
	code, e := NewChunkInvitation()
	if e != nil {
		t.Fatal(e)
	}
	trusted := trustedFixture(t)
	o := Options{Relay: addr, Password: "private-pass", Invitation: code, Chunks: testChunkHandler{trusted}}
	a, e := Listen(ctx, o, trusted)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(a.Close)
	return a, o, ctx, drop
}

// testChunkHandler keeps the chunk link active while the tests exercise
// membership and ticket handling. File I/O is covered in meshexchange.
type testChunkHandler struct{ trusted *mesh.TrustedManifest }

func (h testChunkHandler) Identity() (mesh.SwarmID, string) {
	snapshot := h.trusted.Snapshot()
	return snapshot.Swarm, snapshot.Digest
}

func (h testChunkHandler) Bootstrap(_ context.Context, _ *Session, _ bool, swarm mesh.SwarmID, digest string) error {
	if expectedSwarm, expectedDigest := h.Identity(); swarm != expectedSwarm || digest != expectedDigest {
		return ErrAuth
	}
	return nil
}

func (testChunkHandler) Run(ctx context.Context, link ChunkLink) error {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-link.Receive:
		case <-ticker.C:
			if err := link.Send(json.RawMessage("{}")); err != nil {
				return err
			}
		}
	}
}

func joinFixture(t *testing.T, ctx context.Context, o Options, seed bool) *Node {
	t.Helper()
	n, e := Join(ctx, o, seed)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(n.Close)
	return n
}

func TestThreePeersDiscoverRevokeLeaveRejoin(t *testing.T) {
	a, o, ctx, _ := coordinatorFixture(t)
	peers := []*Node{joinFixture(t, ctx, o, true), joinFixture(t, ctx, o, false), joinFixture(t, ctx, o, true)}
	eventually(t, "all three real pair links authenticated", func() bool {
		for _, n := range peers {
			s := n.Snapshot()
			if s.Peers != 2 || s.ConnectedLinks != 2 {
				return false
			}
		}
		return true
	})
	if len(a.Members()) != 3 {
		t.Fatal("membership")
	}
	for _, n := range peers {
		if n.Snapshot().LinkFailures != 0 {
			t.Fatal("pair setup failed")
		}
	}
	if e := peers[0].RevokeSeed(); e != nil {
		t.Fatal(e)
	}
	eventually(t, "seed revoked without leaving receiving membership", func() bool {
		return !peers[0].Snapshot().Seed && peers[0].Snapshot().ConnectedLinks == 2 && len(a.Members()) == 3
	})
	old := peers[1].Identity().ID
	peers[1].Leave()
	eventually(t, "left peer removed and surviving link retained", func() bool {
		return len(a.Members()) == 2 && peers[0].Snapshot().ConnectedLinks == 1 && peers[2].Snapshot().ConnectedLinks == 1
	})
	peers[1] = joinFixture(t, ctx, o, false)
	if peers[1].Identity().ID == old {
		t.Fatal("rejoin reused identity")
	}
	eventually(t, "rejoin fresh pair sessions", func() bool {
		for _, n := range peers {
			if n.Snapshot().ConnectedLinks != 2 {
				return false
			}
		}
		return true
	})
}
func TestConcurrentJoinsCapacityAndRelayDrop(t *testing.T) {
	a, o, ctx, drop := coordinatorFixture(t)
	var wg sync.WaitGroup
	nodes := make(chan *Node, 5)
	errs := make(chan error, 5)
	for range 5 {
		wg.Go(func() {
			n, e := Join(ctx, o, false)
			if e != nil {
				errs <- e
			} else {
				nodes <- n
			}
		})
	}
	wg.Wait()
	close(nodes)
	close(errs)
	for e := range errs {
		t.Error(e)
	}
	var peers []*Node
	for n := range nodes {
		peers = append(peers, n)
		t.Cleanup(n.Close)
	}
	if t.Failed() {
		return
	}
	t.Cleanup(func() {
		if t.Failed() {
			for _, n := range peers {
				t.Logf("peer stats: %+v", n.Snapshot())
			}
		}
	})
	eventually(t, "five peers ten real pair links", func() bool {
		for _, n := range peers {
			if n.Snapshot().ConnectedLinks != 4 {
				return false
			}
		}
		return len(a.Members()) == 5
	})
	if n, e := Join(ctx, o, false); e == nil {
		n.Close()
		t.Fatal("sixth peer admitted")
	}
	drop()
	if ctx.Err() != nil {
		t.Fatal("relay drop cancelled participant contexts")
	}
	for _, n := range peers {
		select {
		case <-n.Done():
		case <-time.After(3 * time.Second):
			t.Error("node survived relay drop")
		}
	}
	a.Close()
}

func testAuthority(t *testing.T) *Coordinator {
	t.Helper()
	pub, priv, e := ed25519.GenerateKey(rand.Reader)
	if e != nil {
		t.Fatal(e)
	}
	cfg, _ := Config{}.defaults()
	m := trustedFixture(t).Snapshot()
	return &Coordinator{config: cfg, swarm: m.Swarm, manifestDigest: m.Digest, public: pub, private: priv, pending: map[string]Grant{}, peers: map[string]*controlPeer{}, pairs: map[string]pairRecord{}, now: time.Now, newID: randomID}
}
func TestAdmissionForgeryReplayExpiryCollisionAndCapacity(t *testing.T) {
	a := testAuthority(t)
	channel := strings.Repeat("a", 64)
	g, e := a.issue(channel, true, 0)
	if e != nil {
		t.Fatal(e)
	}
	p := func() *controlPeer { return &controlPeer{cancel: func() {}, queue: make(chan Control, 32)} }
	forged := g
	forged.Peer.Seed = false
	if a.activate(forged, channel, p()) == nil {
		t.Fatal("forged permission")
	}
	if a.activate(g, strings.Repeat("b", 64), p()) == nil {
		t.Fatal("wrong channel")
	}
	wrongSwarm := g
	wrongSwarm.Swarm = mesh.SwarmID(strings.Repeat("f", 64))
	if a.activate(wrongSwarm, channel, p()) == nil {
		t.Fatal("cross swarm")
	}
	if e = a.activate(g, channel, p()); e != nil {
		t.Fatal(e)
	}
	if a.activate(g, channel, p()) == nil {
		t.Fatal("token replay")
	}
	a.newID = func(size int) (string, error) {
		if size == 16 {
			return g.Peer.ID, nil
		}
		return randomID(size)
	}
	if _, e = a.issue(channel, false, 0); e == nil {
		t.Fatal("peer ID collision")
	}
	a.newID = randomID
	expired, e := a.issue(channel, false, 0)
	if e != nil {
		t.Fatal(e)
	}
	future := time.UnixMilli(expired.Expires + 1)
	a.now = func() time.Time { return future }
	if a.activate(expired, channel, p()) == nil {
		t.Fatal("expired grant")
	}
	a.now = time.Now
	for len(a.peers) < a.config.MaxPeers {
		next, e := a.issue(channel, false, 0)
		if e != nil {
			t.Fatal(e)
		}
		if e = a.activate(next, channel, p()); e != nil {
			t.Fatal(e)
		}
	}
	if _, e = a.issue(channel, false, 0); !errors.Is(e, ErrCapacity) {
		t.Fatal("capacity", e)
	}
}
func TestOfferSignatureIsolationExpiryAndBinding(t *testing.T) {
	a := testAuthority(t)
	now := time.Now()
	p := Peer{strings.Repeat("1", 32), false, now.Add(time.Minute).UnixMilli(), 0}
	q := Peer{strings.Repeat("2", 32), true, p.Expires, 0}
	ticket := Ticket{Version: Version, Swarm: a.swarm, Digest: a.manifestDigest, Session: strings.Repeat("a", 64), A: p, B: q, Expires: now.Add(20 * time.Second).UnixMilli()}
	offer := Offer{ticket, ed25519.Sign(a.private, ticketBytes(ticket)), make([]byte, 32)}
	if e := verifyOffer(offer, a.public, a.swarm, a.manifestDigest, p, now); e != nil {
		t.Fatal(e)
	}
	for _, change := range []func(*Offer){func(o *Offer) { o.Ticket.Swarm = mesh.SwarmID(strings.Repeat("b", 64)) }, func(o *Offer) { o.Ticket.B.ID = p.ID }, func(o *Offer) { o.Ticket.Version++ }, func(o *Offer) { o.Ticket.Digest = strings.Repeat("c", 64) }, func(o *Offer) { o.Ticket.A.Seed = true }, func(o *Offer) { o.Ticket.Expires = now.Add(-time.Second).UnixMilli() }} {
		bad := offer
		change(&bad)
		if verifyOffer(bad, a.public, a.swarm, a.manifestDigest, p, now) == nil {
			t.Fatal("forged ticket accepted")
		}
		if ticketBinding(bad.Ticket) == ticketBinding(ticket) {
			t.Fatal("ticket binding ignored field")
		}
	}
	other, _ := mesh.NewSwarmID()
	if verifyOffer(offer, a.public, other, a.manifestDigest, p, now) == nil {
		t.Fatal("other swarm accepted")
	}
	if verifyOffer(offer, a.public, a.swarm, a.manifestDigest, Peer{strings.Repeat("3", 32), false, p.Expires, 0}, now) == nil {
		t.Fatal("third party accepted ticket")
	}
}

func sessionPair(t *testing.T, secretA, secretB []byte, bindingA, bindingB string) (*Session, *Session, error, error) {
	t.Helper()
	left, right := net.Pipe()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	t.Cleanup(cancel)
	aCh := make(chan *Session, 1)
	errCh := make(chan error, 1)
	go func() {
		s, e := Handshake(ctx, comm.New(left), secretA, 0, pakekey.PurposeMeshPair, bindingA, time.Second)
		aCh <- s
		errCh <- e
	}()
	b, eb := Handshake(ctx, comm.New(right), secretB, 1, pakekey.PurposeMeshPair, bindingB, time.Second)
	a, ea := <-aCh, <-errCh
	if a != nil {
		t.Cleanup(a.Close)
	}
	if b != nil {
		t.Cleanup(b.Close)
	}
	return a, b, ea, eb
}
func TestPairwiseKeysWrongSecretContextReplayReflectionAndBounds(t *testing.T) {
	secret := make([]byte, 32)
	rand.Read(secret)
	binding := strings.Repeat("1", 64)
	a, b, ea, eb := sessionPair(t, secret, secret, binding, binding)
	if ea != nil || eb != nil {
		t.Fatal(ea, eb)
	}
	c, d, ec, ed := sessionPair(t, secret, secret, binding, binding)
	if ec != nil || ed != nil {
		t.Fatal(ec, ed)
	}
	_ = d
	if string(a.tx) == string(c.tx) || string(a.tx) == string(a.rx) || string(a.tx) != string(b.rx) {
		t.Fatal("link or direction key reuse")
	}
	if a.ChannelID() != b.ChannelID() || a.ChannelID() == c.ChannelID() {
		t.Fatal("PAKE transcript channel binding reused")
	}
	packetBytes, _ := jsonMarshalPacket(binding, 1, Control{Kind: "PING", Version: Version})
	cipher, e := crypt.Encrypt(packetBytes, a.tx)
	if e != nil {
		t.Fatal(e)
	}
	send := func(s *Session, payload []byte) chan error {
		done := make(chan error, 1)
		go func() { done <- s.c.Send(payload) }()
		return done
	}
	done := send(a, cipher)
	var got Control
	if e = b.Receive(&got, time.Now().Add(time.Second)); e != nil {
		t.Fatal(e)
	}
	if e = <-done; e != nil {
		t.Fatal(e)
	}
	done = send(a, cipher)
	if b.Receive(&got, time.Now().Add(time.Second)) == nil {
		t.Fatal("ciphertext replay")
	}
	<-done
	done = send(c, cipher)
	if d.Receive(&got, time.Now().Add(time.Second)) == nil {
		t.Fatal("cross-link ciphertext")
	}
	<-done
	x, y, ex, ey := sessionPair(t, secret, secret, binding, binding)
	if ex != nil || ey != nil {
		t.Fatal(ex, ey)
	}
	reflected, _ := crypt.Encrypt(packetBytes, x.tx)
	done = send(y, reflected)
	if x.Receive(&got, time.Now().Add(time.Second)) == nil {
		t.Fatal("reflection")
	}
	<-done
	wrong := append([]byte(nil), secret...)
	wrong[0] ^= 1
	_, _, ea, eb = sessionPair(t, secret, wrong, binding, binding)
	if ea == nil || eb == nil {
		t.Fatal("wrong secret")
	}
	_, _, ea, eb = sessionPair(t, secret, secret, binding, strings.Repeat("2", 64))
	if ea == nil || eb == nil {
		t.Fatal("wrong binding")
	}
	z, w, ez, ew := sessionPair(t, secret, secret, binding, binding)
	if ez != nil || ew != nil {
		t.Fatal(ez, ew)
	}
	_ = w
	if z.Send(strings.Repeat("x", MaxControlBytes)) == nil {
		t.Fatal("oversized frame")
	}
}
func jsonMarshalPacket(binding string, seq uint64, body Control) ([]byte, error) {
	b, e := json.Marshal(body)
	if e != nil {
		return nil, e
	}
	return json.Marshal(packet{Version, binding, seq, b})
}

package meshcontrol

import (
	"context"
	"crypto/ed25519"
	"fmt"
	"sync"
	"time"

	"github.com/schollz/croc/v11/src/mesh"
	"github.com/schollz/croc/v11/src/pakekey"
	"github.com/schollz/croc/v11/src/tcp"
	"golang.org/x/time/rate"
)

type Stats struct {
	Peers                 int    `json:"peers"`
	ConnectedLinks        int    `json:"connected_links"`
	AuthenticatedPings    uint64 `json:"authenticated_pings"`
	AuthenticatedMetadata uint64 `json:"authenticated_metadata"`
	LinkFailures          int    `json:"link_failures"`
	Seed                  bool   `json:"seed"`
}
type peerLink struct {
	ticket    Ticket
	ctx       context.Context
	cancel    context.CancelFunc
	connected bool
}

// Node is a control-plane participant. It has no chunk/file send API. Seed is
// an explicitly granted future permission, not a claim that data was received.
type Node struct {
	mu             sync.Mutex
	options        Options
	config         Config
	ctx            context.Context
	cancel         context.CancelFunc
	session        *Session
	public         ed25519.PublicKey
	swarm          mesh.SwarmID
	manifestDigest string
	self           Peer
	peers          map[string]Peer
	links          map[string]*peerLink
	seen           map[string]bool
	stats          Stats
	seedRevoked    bool
	wg             sync.WaitGroup
}

func Join(ctx context.Context, o Options, seed bool) (*Node, error) {
	cfg, e := o.Config.defaults()
	if e != nil || o.Relay == "" {
		return nil, ErrProtocol
	}
	parent, e := parentID(o.Invitation)
	if e != nil {
		return nil, e
	}
	ctx, cancel := context.WithCancel(ctx)
	stage := "allocation"
	fail := func() (*Node, error) { cancel(); return nil, fmt.Errorf("%w: %s", ErrAdmission, stage) }
	authCtx, authCancel := context.WithTimeout(ctx, cfg.HandshakeTimeout)
	nonce, e := tcp.JoinMulti(authCtx, o.Relay, o.Password, parent)
	authCancel()
	if e != nil {
		return fail()
	}
	stage = "control room"
	authCtx, authCancel = context.WithTimeout(ctx, cfg.HandshakeTimeout)
	c, _, _, _, e := tcp.ConnectToTCPServerControlContext(authCtx, o.Relay, o.Password, admissionRoom(nonce), cfg.HandshakeTimeout)
	authCancel()
	if e != nil {
		return fail()
	}
	secret, binding := admissionMaterial(o.Invitation, parent, nonce)
	stage = "PAKE confirmation"
	s, e := Handshake(ctx, c, secret, 0, pakekey.PurposeMeshAdmission, binding, cfg.HandshakeTimeout)
	clear(secret)
	if e != nil {
		return fail()
	}
	cleanup := true
	stage = "HELLO"
	defer func() {
		if cleanup {
			s.Close()
		}
	}()
	if s.Send(Control{Kind: "HELLO", Version: Version, Seed: seed, Expires: time.Now().Add(cfg.HandshakeTimeout).UnixMilli()}) != nil {
		return fail()
	}
	var welcome Control
	if s.Receive(&welcome, time.Now().Add(cfg.HandshakeTimeout)) != nil || welcome.Kind != "HELLO" || welcome.Version != Version || !hexID(string(welcome.Swarm), 32) || !hexID(welcome.Digest, 32) || len(welcome.PublicKey) != ed25519.PublicKeySize || welcome.Grant == nil {
		return fail()
	}
	g := *welcome.Grant
	stage = "signed grant"
	now := time.Now().UnixMilli()
	if g.Version != Version || g.Swarm != welcome.Swarm || g.Digest != welcome.Digest || g.Peer.ID != welcome.PeerID || !hexID(g.Peer.ID, 16) || g.Peer.Seed != seed || g.Channel != s.ChannelID() || !hexID(g.Token, 32) || g.Expires <= now || g.Expires > time.Now().Add(30*time.Second).UnixMilli() || g.Peer.Expires <= now || g.Peer.Expires > time.Now().Add(5*time.Minute).UnixMilli() || !ed25519.Verify(welcome.PublicKey, grantBytes(g), g.Signature) {
		return fail()
	}
	if s.Send(Control{Kind: "PEER_ACCEPT", Version: Version, Swarm: g.Swarm, PeerID: g.Peer.ID, Expires: g.Expires, Grant: &g}) != nil {
		return fail()
	}
	stage = "grant acceptance"
	var accepted Control
	if s.Receive(&accepted, time.UnixMilli(g.Expires)) != nil || accepted.Kind != "HELLO" || accepted.Version != Version || accepted.Swarm != g.Swarm || accepted.PeerID != g.Peer.ID || accepted.Member == nil || *accepted.Member != g.Peer {
		return fail()
	}
	n := &Node{options: o, config: cfg, ctx: ctx, cancel: cancel, session: s, public: append([]byte(nil), welcome.PublicKey...), swarm: g.Swarm, manifestDigest: g.Digest, self: g.Peer, peers: map[string]Peer{}, links: map[string]*peerLink{}, seen: map[string]bool{}}
	cleanup = false
	n.wg.Add(2)
	go n.readControl()
	go n.heartbeat()
	return n, nil
}
func (n *Node) Done() <-chan struct{} { return n.ctx.Done() }
func (n *Node) Close()                { n.cancel(); n.session.Close(); n.wg.Wait() }
func (n *Node) Leave()                { _ = n.send(Control{Kind: "PEER_LEAVE"}); n.Close() }
func (n *Node) Snapshot() Stats {
	n.mu.Lock()
	defer n.mu.Unlock()
	s := n.stats
	s.Peers = len(n.peers)
	s.Seed = n.self.Seed && !n.seedRevoked
	for _, l := range n.links {
		if l.connected && l.ctx.Err() == nil {
			s.ConnectedLinks++
		}
	}
	return s
}
func (n *Node) Identity() Peer { n.mu.Lock(); defer n.mu.Unlock(); return n.self }

// CanSeedChunk is a permission gate for a future data plane. Consent or a peer
// have-map alone is insufficient: the chunk must already pass phase01 SHA256
// verification against this exact sender-bound swarm/manifest. There is no file
// serving API in this phase; future serving must also verify the bytes read.
func (n *Node) CanSeedChunk(verified *mesh.VerifiedChunkSet, id mesh.ChunkID) bool {
	n.mu.Lock()
	allowed := n.self.Seed && !n.seedRevoked && n.ctx.Err() == nil
	n.mu.Unlock()
	if !allowed || verified == nil {
		return false
	}
	swarm, hash := verified.Identity()
	return swarm == n.swarm && hash == n.manifestDigest && verified.Has(id)
}
func (n *Node) send(m Control) error {
	n.mu.Lock()
	m.Version = Version
	m.Swarm = n.swarm
	m.PeerID = n.self.ID
	m.Expires = n.self.Expires
	n.mu.Unlock()
	return n.session.Send(m)
}

// RevokeSeed closes this peer's links immediately, then informs the authority.
// It leaves the authority control channel and unrelated file receive intact.
// Re-enabling requires a new admission; one peer cannot revoke another peer.
func (n *Node) RevokeSeed() error {
	n.mu.Lock()
	if !n.self.Seed || n.seedRevoked {
		n.mu.Unlock()
		return ErrAdmission
	}
	n.seedRevoked = true
	for _, l := range n.links {
		l.cancel()
	}
	n.mu.Unlock()
	return n.send(Control{Kind: "PEER_REVOKE"})
}
func (n *Node) heartbeat() {
	defer n.wg.Done()
	defer n.cancel()
	ticker := time.NewTicker(n.config.Heartbeat)
	defer ticker.Stop()
	for {
		select {
		case <-n.ctx.Done():
			return
		case <-ticker.C:
			if n.send(Control{Kind: "PING"}) != nil {
				return
			}
		}
	}
}
func (n *Node) readControl() {
	defer n.wg.Done()
	defer n.cancel()
	for {
		var m Control
		if n.session.Receive(&m, time.Now().Add(n.config.IdleTimeout)) != nil || m.Version != Version || m.Swarm != n.swarm || m.PeerID != n.self.ID || m.Expires <= time.Now().UnixMilli() {
			return
		}
		switch m.Kind {
		case "PING":
			if len(m.Peers) > n.config.MaxPeers {
				return
			}
			peers := map[string]Peer{}
			for _, p := range m.Peers {
				if !hexID(p.ID, 16) || p.Expires <= time.Now().UnixMilli() || peers[p.ID].ID != "" {
					return
				}
				if p.ID != n.self.ID {
					peers[p.ID] = p
				}
			}
			n.mu.Lock()
			n.peers = peers
			n.mu.Unlock()
		case "PEER_OFFER":
			if m.Offer == nil || n.acceptOffer(*m.Offer) != nil {
				return
			}
		case "PEER_REVOKE":
			n.mu.Lock()
			if l := n.links[m.LinkID]; l != nil {
				l.cancel()
			}
			n.mu.Unlock()
		case "PEER_LEAVE":
			if m.Member == nil {
				return
			}
			n.mu.Lock()
			delete(n.peers, m.Member.ID)
			for _, l := range n.links {
				if l.ticket.A.ID == m.Member.ID || l.ticket.B.ID == m.Member.ID {
					l.cancel()
				}
			}
			n.mu.Unlock()
		case "HELLO":
			if m.Member == nil {
				return
			}
			n.mu.Lock()
			valid := m.Member.ID == n.self.ID && m.Member.Expires == n.self.Expires && !m.Member.Seed
			if valid {
				n.self.Seed = false
			}
			n.mu.Unlock()
			if !valid {
				return
			}
		default:
			return
		}
	}
}
func verifyOffer(o Offer, pub ed25519.PublicKey, swarm mesh.SwarmID, manifestDigest string, self Peer, now time.Time) error {
	t := o.Ticket
	if len(pub) != ed25519.PublicKeySize || len(o.Secret) != 32 || t.Version != Version || t.Swarm != swarm || t.Digest != manifestDigest || !hexID(t.Session, 32) || !hexID(t.A.ID, 16) || !hexID(t.B.ID, 16) || t.A.ID >= t.B.ID || t.Expires <= now.UnixMilli() || t.Expires > now.Add(time.Minute).UnixMilli() || t.Expires > min(t.A.Expires, t.B.Expires) || !ed25519.Verify(pub, ticketBytes(t), o.Signature) {
		return ErrAuth
	}
	target := t.A
	if target.ID != self.ID {
		target = t.B
	}
	if target != self {
		return ErrAuth
	}
	return nil
}
func (n *Node) acceptOffer(o Offer) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.ctx.Err() != nil {
		return ErrAdmission
	}
	if n.seedRevoked && (o.Ticket.A.ID == n.self.ID && o.Ticket.A.Seed || o.Ticket.B.ID == n.self.ID && o.Ticket.B.Seed) {
		return nil
	}
	if verifyOffer(o, n.public, n.swarm, n.manifestDigest, n.self, time.Now()) != nil || n.seen[o.Ticket.Session] || len(n.seen) >= 512 {
		return ErrAuth
	}
	// Revoke messages can race the old link's cleanup; count only live links.
	active := 0
	for _, l := range n.links {
		select {
		case <-n.ctx.Done():
			return ErrAdmission
		default:
		}
		if l.ctx.Err() == nil {
			active++
		}
	}
	if active >= n.config.MaxPeers-1 {
		return ErrCapacity
	}
	n.seen[o.Ticket.Session] = true
	ctx, cancel := context.WithDeadline(n.ctx, time.UnixMilli(o.Ticket.Expires))
	link := &peerLink{ticket: o.Ticket, ctx: ctx, cancel: cancel}
	n.links[o.Ticket.Session] = link
	other := o.Ticket.A
	if other.ID == n.self.ID {
		other = o.Ticket.B
	}
	n.peers[other.ID] = other
	n.wg.Add(1)
	go n.runLink(ctx, o, link)
	return nil
}

type peerMessage struct {
	Kind           string       `json:"kind"`
	Version        int          `json:"version"`
	Swarm          mesh.SwarmID `json:"swarm_id"`
	PeerID         string       `json:"peer_id"`
	RemoteID       string       `json:"remote_id"`
	Session        string       `json:"session_id"`
	ManifestDigest string       `json:"manifest_digest"`
	Expires        int64        `json:"expires"`
	Seed           bool         `json:"seed"`
}

func pairRoom(t Ticket) string { return digest([]byte(Feature + "/pair-room/" + t.Session)) }
func (n *Node) runLink(ctx context.Context, o Offer, link *peerLink) {
	defer n.wg.Done()
	defer link.cancel()
	defer func() {
		n.mu.Lock()
		delete(n.links, o.Ticket.Session)
		if ctx.Err() == nil {
			n.stats.LinkFailures++
		}
		n.mu.Unlock()
		clear(o.Secret)
	}()
	t := o.Ticket
	role := 0
	me, other := t.A, t.B
	if n.self.ID != t.A.ID {
		role = 1
		me, other = t.B, t.A
	}
	authCtx, authCancel := context.WithTimeout(ctx, n.config.HandshakeTimeout)
	c, _, _, _, e := tcp.ConnectToTCPServerControlContext(authCtx, n.options.Relay, n.options.Password, pairRoom(t), n.config.HandshakeTimeout)
	authCancel()
	if e != nil {
		return
	}
	s, e := Handshake(ctx, c, o.Secret, role, pakekey.PurposeMeshPair, ticketBinding(t), n.config.HandshakeTimeout)
	if e != nil {
		return
	}
	defer s.Close()
	makeMessage := func(kind string) peerMessage {
		return peerMessage{kind, Version, t.Swarm, me.ID, other.ID, t.Session, t.Digest, t.Expires, me.Seed}
	}
	valid := func(m peerMessage) bool {
		return m.Version == Version && m.Swarm == t.Swarm && m.PeerID == other.ID && m.RemoteID == me.ID && m.Session == t.Session && m.ManifestDigest == t.Digest && m.Expires == t.Expires && m.Expires > time.Now().UnixMilli() && m.Seed == other.Seed
	}
	var hello peerMessage
	if role == 0 {
		if s.Send(makeMessage("HELLO")) != nil || s.Receive(&hello, time.UnixMilli(t.Expires)) != nil {
			return
		}
	} else {
		if s.Receive(&hello, time.UnixMilli(t.Expires)) != nil || s.Send(makeMessage("HELLO")) != nil {
			return
		}
	}
	if !valid(hello) || hello.Kind != "HELLO" {
		return
	}
	n.mu.Lock()
	link.connected = true
	n.mu.Unlock()
	if n.send(Control{Kind: "PEER_ACCEPT", LinkID: t.Session}) != nil {
		return
	}
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		defer link.cancel()
		if s.Send(makeMessage("METADATA")) != nil {
			return
		}
		ticker := time.NewTicker(n.config.Heartbeat)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if s.Send(makeMessage("PING")) != nil {
					return
				}
			}
		}
	}()
	defer func() { link.cancel(); <-writerDone }()
	limit := rate.NewLimiter(10, 10)
	for {
		var m peerMessage
		if s.Receive(&m, minTime(time.Now().Add(n.config.IdleTimeout), time.UnixMilli(t.Expires))) != nil || !valid(m) || !limit.Allow() {
			return
		}
		n.mu.Lock()
		switch m.Kind {
		case "PING":
			n.stats.AuthenticatedPings++
		case "METADATA":
			n.stats.AuthenticatedMetadata++
		default:
			n.mu.Unlock()
			return
		}
		n.mu.Unlock()
	}
}
func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

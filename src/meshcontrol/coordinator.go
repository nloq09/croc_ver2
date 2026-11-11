package meshcontrol

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/schollz/croc/v11/src/comm"
	"github.com/schollz/croc/v11/src/mesh"
	"github.com/schollz/croc/v11/src/pakekey"
	"github.com/schollz/croc/v11/src/relayrooms"
	"github.com/schollz/croc/v11/src/tcp"
	"golang.org/x/crypto/hkdf"
	"golang.org/x/time/rate"
)

type Config struct {
	MaxPeers, MaxPending                                         int
	PeerDegree                                                   int
	LeaseTTL, OfferTTL, IdleTimeout, HandshakeTimeout, Heartbeat time.Duration
}

func (c Config) defaults() (Config, error) {
	if c.MaxPeers == 0 {
		c.MaxPeers = 5
	}
	if c.MaxPending == 0 {
		c.MaxPending = 5
	}
	if c.LeaseTTL == 0 {
		c.LeaseTTL = 2 * time.Minute
	}
	if c.OfferTTL == 0 {
		c.OfferTTL = 30 * time.Second
	}
	if c.IdleTimeout == 0 {
		c.IdleTimeout = 10 * time.Second
	}
	if c.HandshakeTimeout == 0 {
		c.HandshakeTimeout = 10 * time.Second
	}
	if c.Heartbeat == 0 {
		c.Heartbeat = time.Second
	}
	// Control-only uses10/s for up to5 members; negotiated chunk mode uses32/s
	// to allow up to9 renewed-offer acknowledgements plus heartbeats.
	if c.MaxPeers < 1 || c.MaxPeers > 20 || c.MaxPending < 1 || c.MaxPending > 10 || (c.PeerDegree != 0 && c.PeerDegree != 2 && c.PeerDegree != 4) ||
		c.LeaseTTL < time.Second || c.LeaseTTL > 30*time.Minute ||
		c.HandshakeTimeout < 100*time.Millisecond || c.HandshakeTimeout > 30*time.Second ||
		c.OfferTTL < time.Second || c.OfferTTL < c.HandshakeTimeout || c.OfferTTL > time.Minute ||
		c.IdleTimeout < 2*c.Heartbeat || c.IdleTimeout > 30*time.Second ||
		c.Heartbeat < 200*time.Millisecond || c.Heartbeat > 5*time.Second || c.LeaseTTL < c.IdleTimeout {
		return c, ErrProtocol
	}
	return c, nil
}

type Options struct {
	Relay, Password, Invitation string
	Config                      Config
	Chunks                      ChunkHandler
	// ContinuePeers retains only existing signed, expiring pair leases if the
	// source connection disappears. No offline join, renewal or new authority.
	ContinuePeers bool
	// ClientRelay uses only ordinary two-party rooms on unmodified croc relays.
	ClientRelay bool
	// GroupRelay creates or joins a relay group. Group borrows an existing
	// member connection, as used when auto-transfer starts its file engine.
	GroupRelay bool
	Group      *tcp.Group
}

func NewInvitation() (string, error) { s, e := randomID(32); return "m2-" + s, e }
func parentID(code string) (string, error) {
	if !(strings.HasPrefix(code, "m2-") || strings.HasPrefix(code, "m3-") || strings.HasPrefix(code, "m4-")) || !hexID(code[3:], 32) {
		return "", ErrAuth
	}
	return digest([]byte("croc/mesh-control-parent/v1/" + code)), nil
}
func admissionMaterial(code, parent, nonce string) ([]byte, string) {
	binding := digest([]byte(Feature + "/admission/" + parent + "/" + nonce))
	secret := make([]byte, 32)
	// High-entropy invitation, domain-separated allocation secret; never a data key.
	_, _ = io.ReadFull(hkdf.New(sha256.New, []byte(code), []byte(nonce), []byte(binding)), secret)
	return secret, binding
}
func admissionRoom(nonce string) string { return digest([]byte(Feature + "/room/" + nonce)) }

type Peer struct {
	ID      string `json:"id"`
	Seed    bool   `json:"seed"`
	Expires int64  `json:"expires"`
	Route   uint32 `json:"route,omitempty"`
}
type Grant struct {
	Version    int          `json:"version"`
	Swarm      mesh.SwarmID `json:"swarm_id"`
	Digest     string       `json:"manifest_digest"`
	Peer       Peer         `json:"peer"`
	Token      string       `json:"token"`
	Channel    string       `json:"channel"`
	Expires    int64        `json:"expires"`
	Signature  []byte       `json:"signature,omitempty"`
	Capability string       `json:"capability,omitempty"`
}
type Ticket struct {
	Version    int          `json:"version"`
	Swarm      mesh.SwarmID `json:"swarm_id"`
	Digest     string       `json:"manifest_digest"`
	Session    string       `json:"session_id"`
	A          Peer         `json:"a"`
	B          Peer         `json:"b"`
	Expires    int64        `json:"expires"`
	Capability string       `json:"capability,omitempty"`
}
type Offer struct {
	Ticket    Ticket `json:"ticket"`
	Signature []byte `json:"signature"`
	Secret    []byte `json:"secret"`
}

func ticketBinding(t Ticket) string {
	b, _ := json.Marshal(t)
	return digest(append([]byte(Feature+"/pair/"), b...))
}
func grantBytes(g Grant) []byte {
	g.Signature = nil
	b, _ := json.Marshal(g)
	return append([]byte(Feature+"/admit/"), b...)
}
func ticketBytes(t Ticket) []byte {
	b, _ := json.Marshal(t)
	return append([]byte(Feature+"/offer/"), b...)
}

type Control struct {
	Kind       string          `json:"kind"`
	Version    int             `json:"version"`
	Swarm      mesh.SwarmID    `json:"swarm_id"`
	PeerID     string          `json:"peer_id"`
	Expires    int64           `json:"expires"`
	Digest     string          `json:"manifest_digest,omitempty"`
	PublicKey  []byte          `json:"public_key,omitempty"`
	Grant      *Grant          `json:"grant,omitempty"`
	Offer      *Offer          `json:"offer,omitempty"`
	Member     *Peer           `json:"member,omitempty"`
	Peers      []Peer          `json:"peers,omitempty"`
	LinkID     string          `json:"link_id,omitempty"`
	Seed       bool            `json:"seed,omitempty"`
	Capability string          `json:"capability,omitempty"`
	Payload    json.RawMessage `json:"payload,omitempty"`
}

type controlPeer struct {
	peer     Peer
	session  *Session
	cancel   context.CancelFunc
	queue    chan Control
	lastSeen time.Time
}
type pairRecord struct{ offer Offer }

// Coordinator is the sender authority for one trusted immutable phase01
// manifest. It signs admissions and pair tickets independently of the relay.
// Up to10 chunk peers (5 control-only),10 pending and100 total join attempts.
type Coordinator struct {
	mu             sync.Mutex
	options        Options
	config         Config
	swarm          mesh.SwarmID
	manifestDigest string
	public         ed25519.PublicKey
	private        ed25519.PrivateKey
	parent         relayrooms.Parent
	ctx            context.Context
	cancel         context.CancelFunc
	closeOnce      sync.Once
	wg             sync.WaitGroup
	pending        map[string]Grant
	peers          map[string]*controlPeer
	pairs          map[string]pairRecord
	attempts       int
	joins          *rate.Limiter
	now            func() time.Time
	newID          func(int) (string, error)
}

func Listen(ctx context.Context, o Options, trusted *mesh.TrustedManifest) (*Coordinator, error) {
	cfg, e := o.Config.defaults()
	if e != nil || trusted == nil || (o.Relay == "" && o.Group == nil) {
		return nil, ErrProtocol
	}
	if o.Chunks == nil && (cfg.MaxPeers > 5 || o.ContinuePeers) {
		return nil, ErrCapability
	}
	if !validChunkInvitation(o.Invitation, o.Chunks) || chunkCapability(o.Chunks) != ScaleFeature && (cfg.MaxPeers > 10 || cfg.LeaseTTL > 5*time.Minute || cfg.PeerDegree != 0) {
		return nil, ErrCapability
	}
	if o.Chunks != nil {
		swarm, hash := o.Chunks.Identity()
		m := trusted.Snapshot()
		if swarm != m.Swarm || hash != m.Digest {
			return nil, ErrAuth
		}
	}
	id, e := parentID(o.Invitation)
	if e != nil {
		return nil, e
	}
	pub, priv, e := ed25519.GenerateKey(rand.Reader)
	if e != nil {
		return nil, e
	}
	ctx, cancel := context.WithCancel(ctx)
	var parent relayrooms.Parent
	if o.Group != nil {
		if o.Group.ID() != tcp.GroupOwner {
			cancel()
			return nil, ErrProtocol
		}
	} else if o.GroupRelay {
		o.Group, e = tcp.CreateGroup(ctx, o.Relay, o.Password, id, cfg.MaxPeers)
	} else if o.ClientRelay {
		parent, e = relayrooms.Listen(ctx, o.Relay, o.Password, id, min(20, cfg.MaxPeers+cfg.MaxPending))
	} else {
		parent, e = tcp.CreateMultiScaled(ctx, o.Relay, o.Password, id, min(20, cfg.MaxPeers+cfg.MaxPending))
	}
	if e != nil {
		cancel()
		clear(priv)
		return nil, fmt.Errorf("%w: relay allocation unavailable: %w", ErrAdmission, e)
	}
	m := trusted.Snapshot()
	a := &Coordinator{options: o, config: cfg, swarm: m.Swarm, manifestDigest: m.Digest, public: pub, private: priv, parent: parent, ctx: ctx, cancel: cancel, pending: map[string]Grant{}, peers: map[string]*controlPeer{}, pairs: map[string]pairRecord{}, joins: rate.NewLimiter(1, 10), now: time.Now, newID: randomID}
	if chunkCapability(o.Chunks) == ScaleFeature {
		a.joins = rate.NewLimiter(4, 20)
	}
	a.wg.Add(2)
	go a.acceptLoop(id)
	go a.cleanupLoop()
	return a, nil
}
func (a *Coordinator) Close() {
	a.closeOnce.Do(func() {
		a.cancel()
		if a.parent != nil {
			a.parent.Close()
		}
	})
	a.wg.Wait()
}
func (a *Coordinator) Members() []Peer { a.mu.Lock(); defer a.mu.Unlock(); return a.snapshotLocked() }

// Peers implements the phase01 discovery interface without exposing room names,
// addresses, invitations or admission capabilities.
func (a *Coordinator) Peers(ctx context.Context, swarm mesh.SwarmID) ([]mesh.PeerState, error) {
	if e := ctx.Err(); e != nil {
		return nil, e
	}
	if swarm != a.swarm {
		return nil, ErrAuth
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]mesh.PeerState, 0, len(a.peers))
	for id := range a.peers {
		out = append(out, mesh.PeerState{ID: id, Status: mesh.PeerAdmitted})
	}
	return out, nil
}
func (a *Coordinator) Done() <-chan struct{} { return a.ctx.Done() }

// RevokePeer is sender-only authority; peer control messages cannot name another
// peer for revocation. Closing membership cancels every associated pair link.
func (a *Coordinator) RevokePeer(id string) error {
	a.mu.Lock()
	p := a.peers[id]
	if p == nil {
		a.mu.Unlock()
		return ErrAdmission
	}
	a.revokePairsLocked(id)
	peer := p.peer
	a.mu.Unlock()
	// Write the authenticated terminal notice before closing its connection.
	// If that path is already lost, surviving pair tickets still have a hard TTL.
	_ = p.session.Send(Control{Kind: "SESSION_REVOKE", Version: Version, Swarm: a.swarm, PeerID: peer.ID, Expires: peer.Expires})
	p.cancel()
	return nil
}

var _ mesh.PeerCoordinator = (*Coordinator)(nil)

func (a *Coordinator) snapshotLocked() []Peer {
	peers := make([]Peer, 0, len(a.peers))
	for _, p := range a.peers {
		peers = append(peers, p.peer)
	}
	return peers
}
func (a *Coordinator) acceptLoop(parent string) {
	defer a.wg.Done()
	slots := make(chan struct{}, a.config.MaxPending)
	for {
		var nonce string
		var wire *comm.Comm
		var member uint32
		var e error
		if a.options.Group != nil {
			var token [32]byte
			wire, member, token, e = a.options.Group.Accept(a.ctx, tcp.GroupMesh, 0, [32]byte{})
			nonce = hex.EncodeToString(token[:])
		} else {
			nonce, e = a.parent.Next()
		}
		if e != nil {
			a.cancel()
			return
		}
		a.mu.Lock()
		allowed := a.attempts < 100 && a.joins.Allow()
		if allowed {
			a.attempts++
		}
		a.mu.Unlock()
		reject := func() {
			if wire != nil {
				wire.Close()
			} else {
				_ = a.parent.Release(nonce)
			}
		}
		if !allowed {
			reject()
			continue
		}
		select {
		case slots <- struct{}{}:
			a.wg.Go(func() {
				var once sync.Once
				release := func() { once.Do(func() { <-slots }) }
				defer release()
				a.serve(parent, nonce, member, wire, release)
			})
		default:
			reject()
		}
	}
}

// issue/activate are called only after authenticated HELLO. A grant is signed,
// single-use, channel-bound and held in the bounded pending table until ack.
func (a *Coordinator) issue(channel string, seed bool, route uint32) (Grant, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.prunePendingLocked()
	if len(a.peers)+len(a.pending) >= a.config.MaxPeers || len(a.pending) >= a.config.MaxPending {
		return Grant{}, ErrCapacity
	}
	if route != 0 {
		for _, peer := range a.peers {
			if peer.peer.Route == route {
				return Grant{}, ErrAdmission
			}
		}
		for _, grant := range a.pending {
			if grant.Peer.Route == route {
				return Grant{}, ErrAdmission
			}
		}
	}
	id := ""
	for range 4 {
		candidate, e := a.newID(16)
		if e != nil {
			return Grant{}, e
		}
		if !hexID(candidate, 16) {
			return Grant{}, ErrAuth
		}
		collision := a.peers[candidate] != nil
		for _, g := range a.pending {
			collision = collision || g.Peer.ID == candidate
		}
		if !collision {
			id = candidate
			break
		}
	}
	if id == "" {
		return Grant{}, ErrAdmission
	}
	token, e := a.newID(32)
	if e != nil || !hexID(token, 32) {
		return Grant{}, ErrAuth
	}
	if _, exists := a.pending[token]; exists {
		return Grant{}, ErrAdmission
	}
	now := a.now()
	g := Grant{Version: Version, Swarm: a.swarm, Digest: a.manifestDigest, Peer: Peer{ID: id, Seed: seed, Expires: now.Add(a.config.LeaseTTL).UnixMilli(), Route: route}, Token: token, Channel: channel, Expires: now.Add(a.config.HandshakeTimeout).UnixMilli()}
	g.Capability = chunkCapability(a.options.Chunks)
	g.Signature = ed25519.Sign(a.private, grantBytes(g))
	a.pending[token] = g
	return g, nil
}
func (a *Coordinator) activate(g Grant, channel string, p *controlPeer) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.prunePendingLocked()
	expected, ok := a.pending[g.Token]
	if !ok || g.Channel != channel || expected.Channel != channel || g.Version != Version || g.Swarm != a.swarm || g.Digest != a.manifestDigest || !ed25519.Verify(a.public, grantBytes(g), g.Signature) || string(grantBytes(g)) != string(grantBytes(expected)) || a.peers[g.Peer.ID] != nil {
		return ErrAdmission
	}
	delete(a.pending, g.Token)
	p.peer = g.Peer
	p.lastSeen = a.now()
	a.peers[p.peer.ID] = p
	return nil
}
func (a *Coordinator) prunePendingLocked() {
	now := a.now().UnixMilli()
	for token, g := range a.pending {
		if g.Expires <= now {
			delete(a.pending, token)
		}
	}
}
func (a *Coordinator) enqueueLocked(p *controlPeer, m Control) {
	if m.Member != nil {
		copy := *m.Member
		m.Member = &copy
	}
	m.Version = Version
	m.Swarm = a.swarm
	m.PeerID = p.peer.ID
	m.Expires = p.peer.Expires
	select {
	case p.queue <- m:
	default:
		p.cancel()
	}
}
func (a *Coordinator) revokePairsLocked(peer string) {
	for id, r := range a.pairs {
		if peer == "" || r.offer.Ticket.A.ID == peer || r.offer.Ticket.B.ID == peer {
			for _, idPeer := range []string{r.offer.Ticket.A.ID, r.offer.Ticket.B.ID} {
				if p := a.peers[idPeer]; p != nil {
					a.enqueueLocked(p, Control{Kind: "PEER_REVOKE", LinkID: r.offer.Ticket.Session})
				}
			}
			clear(r.offer.Secret)
			delete(a.pairs, id)
		}
	}
}
func (a *Coordinator) planLocked() {
	peers := a.snapshotLocked()
	sort.Slice(peers, func(i, j int) bool { return peers[i].ID < peers[j].ID })
	wanted := map[string]bool{}
	for i, p := range peers {
		for j, q := range peers {
			if i >= j {
				continue
			}
			if chunkCapability(a.options.Chunks) == ScaleFeature && !p.Seed && !q.Seed {
				continue
			}
			if a.config.PeerDegree > 0 {
				distance := min(j-i, len(peers)-(j-i))
				if distance > (a.config.PeerDegree+1)/2 {
					continue
				}
			}
			wanted[p.ID+q.ID] = true
		}
	}
	for key, r := range a.pairs {
		if !wanted[key] {
			for _, p := range []Peer{r.offer.Ticket.A, r.offer.Ticket.B} {
				if live := a.peers[p.ID]; live != nil {
					a.enqueueLocked(live, Control{Kind: "PEER_REVOKE", LinkID: r.offer.Ticket.Session})
				}
			}
			clear(r.offer.Secret)
			delete(a.pairs, key)
		}
	}
	for i, left := range peers {
		for _, right := range peers[i+1:] {
			p, q := left, right
			if p.ID > q.ID {
				p, q = q, p
			}
			key := p.ID + q.ID
			if !wanted[key] {
				continue
			}
			if _, exists := a.pairs[key]; exists {
				continue
			}
			id, e := a.newID(32)
			if e != nil {
				continue
			}
			secret := make([]byte, 32)
			if _, e = rand.Read(secret); e != nil {
				continue
			}
			expires := min(a.now().Add(a.config.OfferTTL).UnixMilli(), p.Expires, q.Expires)
			if expires <= a.now().UnixMilli() {
				continue
			}
			t := Ticket{Version: Version, Swarm: a.swarm, Digest: a.manifestDigest, Session: id, A: p, B: q, Expires: expires, Capability: chunkCapability(a.options.Chunks)}
			offer := Offer{t, ed25519.Sign(a.private, ticketBytes(t)), secret}
			a.pairs[key] = pairRecord{offer}
			// Independently owned copies avoid mutable aliases across channel writers.
			for _, peer := range []*controlPeer{a.peers[p.ID], a.peers[q.ID]} {
				own := offer
				own.Secret = append([]byte(nil), secret...)
				a.enqueueLocked(peer, Control{Kind: "PEER_OFFER", Offer: &own})
			}
		}
	}
}
func (a *Coordinator) remove(p *controlPeer) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.peers[p.peer.ID] != p {
		return
	}
	a.revokePairsLocked(p.peer.ID)
	delete(a.peers, p.peer.ID)
	for _, other := range a.peers {
		a.enqueueLocked(other, Control{Kind: "PEER_LEAVE", Member: &p.peer})
	}
}
func (a *Coordinator) serve(parent, nonce string, member uint32, c *comm.Comm, releasePending func()) {
	ctx, cancel := context.WithCancel(a.ctx)
	defer cancel()
	if a.parent != nil {
		defer a.parent.Release(nonce)
		authCtx, authCancel := context.WithTimeout(ctx, a.config.HandshakeTimeout)
		var e error
		c, _, _, _, e = tcp.ConnectToTCPServerControlContext(authCtx, a.options.Relay, a.options.Password, admissionRoom(nonce), a.config.HandshakeTimeout)
		authCancel()
		if e != nil {
			return
		}
	}
	secret, binding := admissionMaterial(a.options.Invitation, parent, nonce)
	s, e := Handshake(ctx, c, secret, 1, pakekey.PurposeMeshAdmission, binding, a.config.HandshakeTimeout)
	clear(secret)
	if e != nil {
		return
	}
	defer s.Close()
	var hello Control
	if s.Receive(&hello, time.Now().Add(a.config.HandshakeTimeout)) != nil || hello.Kind != "HELLO" || hello.Version != Version || hello.Swarm != "" || hello.PeerID != "" || hello.Expires <= time.Now().UnixMilli() {
		return
	}
	if hello.Capability != chunkCapability(a.options.Chunks) {
		_ = s.Send(Control{Kind: "ERROR", Version: Version, Capability: chunkCapability(a.options.Chunks)})
		return
	}
	g, e := a.issue(s.ChannelID(), hello.Seed, member)
	if e != nil {
		_ = s.Send(Control{Kind: "ERROR", Version: Version})
		return
	}
	defer func() { a.mu.Lock(); delete(a.pending, g.Token); a.mu.Unlock() }()
	welcome := Control{Kind: "HELLO", Version: Version, Swarm: a.swarm, PeerID: g.Peer.ID, Expires: g.Expires, Digest: a.manifestDigest, PublicKey: a.public, Grant: &g}
	if s.Send(welcome) != nil {
		return
	}
	var ack Control
	if s.Receive(&ack, time.UnixMilli(g.Expires)) != nil || ack.Kind != "PEER_ACCEPT" || ack.Version != Version || ack.Swarm != a.swarm || ack.PeerID != g.Peer.ID || ack.Grant == nil {
		return
	}
	p := &controlPeer{session: s, cancel: cancel, queue: make(chan Control, 4*a.config.MaxPeers+8)}
	if a.activate(*ack.Grant, s.ChannelID(), p) != nil {
		return
	}
	defer a.remove(p)
	if a.options.Group != nil {
		e = a.options.Group.Allow(ctx, member)
	} else {
		e = a.parent.Activate(nonce)
	}
	if e != nil {
		return
	}
	if s.Send(Control{Kind: "HELLO", Version: Version, Swarm: a.swarm, PeerID: p.peer.ID, Expires: p.peer.Expires, Member: &p.peer}) != nil {
		return
	}
	if a.options.Chunks != nil {
		if e = a.options.Chunks.Bootstrap(ctx, s, true, a.swarm, a.manifestDigest); e != nil {
			return
		}
		s.enableChunkPacketsFor(chunkCapability(a.options.Chunks))
	}
	// Pending-handshake quota is released before the long-lived control session.
	releasePending()
	a.mu.Lock()
	a.planLocked()
	a.mu.Unlock()
	writerDone := make(chan struct{})
	dataIn := make(chan json.RawMessage, 8)
	dataOut := make(chan chunkOutbound, 4)
	go func() {
		defer close(writerDone)
		defer cancel()
		for {
			select {
			case item := <-dataOut:
				err := s.Send(Control{Kind: "CHUNK", Version: Version, Swarm: a.swarm, PeerID: p.peer.ID, Expires: p.peer.Expires, Capability: chunkCapability(a.options.Chunks), Payload: item.body})
				item.done <- err
				if err != nil {
					return
				}
			case m := <-p.queue:
				if s.Send(m) != nil {
					return
				}
			case <-ctx.Done():
				return
			}
		}
	}()
	defer func() { cancel(); <-writerDone }()
	if a.options.Chunks != nil {
		dataDone := make(chan struct{})
		a.mu.Lock()
		remote := p.peer
		a.mu.Unlock()
		go func() {
			defer close(dataDone)
			defer cancel()
			_ = a.options.Chunks.Run(ctx, ChunkLink{Remote: remote, Send: func(b json.RawMessage) error { return sendChunk(ctx, dataOut, b) }, Receive: dataIn, CanSeed: func() bool { return ctx.Err() == nil }, WireSent: s.WireSent})
		}()
		defer func() { cancel(); <-dataDone }()
	}
	limit := rate.NewLimiter(10, 10)
	if a.options.Chunks != nil {
		limit = rate.NewLimiter(32, 32)
	}
	dataLimit := rate.NewLimiter(1024, 32)
	if chunkCapability(a.options.Chunks) == ScaleFeature {
		dataLimit = rate.NewLimiter(8192, 256)
	}
	for {
		var m Control
		if s.Receive(&m, time.Now().Add(a.config.IdleTimeout)) != nil || m.Version != Version || m.Swarm != a.swarm || m.PeerID != p.peer.ID || m.Expires <= a.now().UnixMilli() || m.Expires > p.peer.Expires {
			return
		}
		if m.Kind == "CHUNK" {
			if a.options.Chunks == nil || m.Capability != chunkCapability(a.options.Chunks) || !dataLimit.Allow() || dispatchChunk(ctx, dataIn, m.Payload) != nil {
				return
			}
			a.mu.Lock()
			p.lastSeen = a.now()
			a.mu.Unlock()
			continue
		}
		if !limit.Allow() {
			return
		}
		a.mu.Lock()
		p.lastSeen = a.now()
		switch m.Kind {
		case "PING":
			a.enqueueLocked(p, Control{Kind: "PING", Peers: a.snapshotLocked()})
		case "PEER_ACCEPT": // An ack grants no authority; a retired offer may race revocation.
			if !hexID(m.LinkID, 32) {
				a.mu.Unlock()
				return
			}
		case "PEER_REVOKE":
			// A peer can revoke its own seed permission; enabling it again requires a
			// new admission. Existing receiving/file sessions are outside this control plane.
			if m.Seed || !p.peer.Seed {
				a.mu.Unlock()
				return
			}
			p.peer.Seed = false
			a.revokePairsLocked(p.peer.ID)
			a.enqueueLocked(p, Control{Kind: "HELLO", Member: &p.peer})
			a.planLocked()
		case "PEER_LEAVE":
			a.mu.Unlock()
			return
		default:
			a.mu.Unlock()
			return
		}
		a.mu.Unlock()
	}
}
func (a *Coordinator) cleanupLoop() {
	defer a.wg.Done()
	tick := time.NewTicker(min(a.config.Heartbeat, time.Second))
	defer tick.Stop()
	for {
		select {
		case <-a.ctx.Done():
			return
		case <-tick.C:
			a.mu.Lock()
			a.prunePendingLocked()
			now := a.now()
			for _, p := range a.peers {
				if p.peer.Expires <= now.UnixMilli() || now.Sub(p.lastSeen) >= a.config.IdleTimeout {
					p.cancel()
				}
			}
			for key, r := range a.pairs {
				if r.offer.Ticket.Expires <= now.UnixMilli() {
					for _, id := range []string{r.offer.Ticket.A.ID, r.offer.Ticket.B.ID} {
						if p := a.peers[id]; p != nil {
							a.enqueueLocked(p, Control{Kind: "PEER_REVOKE", LinkID: r.offer.Ticket.Session})
						}
					}
					clear(r.offer.Secret)
					delete(a.pairs, key)
				}
			}
			a.planLocked()
			a.mu.Unlock()
		}
	}
}

package autotransfer

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/schollz/croc/v11/src/comm"
	"github.com/schollz/croc/v11/src/meshcontrol"
	"github.com/schollz/croc/v11/src/pakekey"
	"github.com/schollz/croc/v11/src/tcp"
	"golang.org/x/crypto/hkdf"
)

const Version = 1

var ErrProtocol = errors.New("auto-transfer authenticated plan rejected")

// Message stays inside an existing PAKE-confirmed, replay-protected Session.
// Secrets are fresh per file session and never emitted in aggregate status.
type Message struct {
	Version    int    `json:"version"`
	Kind       string `json:"kind"`
	Round      int    `json:"round,omitempty"`
	Seed       bool   `json:"seed,omitempty"`
	Mode       string `json:"mode,omitempty"`
	Secret     string `json:"secret,omitempty"`
	Receivers  int    `json:"receivers,omitempty"`
	ChunkStart int    `json:"chunk_start,omitempty"`
	Probe      bool   `json:"probe,omitempty"` // legacy plans are decoded only to reject them
	Name       string `json:"name,omitempty"`
	Bytes      int64  `json:"bytes,omitempty"`
	SHA256     string `json:"sha256,omitempty"`
	Success    bool   `json:"success,omitempty"`
	PeerBytes  int64  `json:"peer_payload_bytes,omitempty"`
	Reason     string `json:"reason,omitempty"`
}

func NewInvitation() (string, error) {
	b := make([]byte, 32)
	_, e := rand.Read(b)
	return "a1-" + hex.EncodeToString(b), e
}
func ValidInvitation(s string) bool {
	if len(s) != 67 || s[:3] != "a1-" {
		return false
	}
	b, e := hex.DecodeString(s[3:])
	return e == nil && len(b) == 32 && hex.EncodeToString(b) == s[3:]
}
func hash(s string) string { b := sha256.Sum256([]byte(s)); return hex.EncodeToString(b[:]) }
func material(code, nonce string) ([]byte, string) {
	binding := hash("croc/auto-transfer/v1/admission/" + hash(code) + "/" + nonce)
	key := make([]byte, 32)
	_, _ = io.ReadFull(hkdf.New(sha256.New, []byte(code), []byte(nonce), []byte(binding)), key)
	return key, binding
}

type Peer struct {
	Session *meshcontrol.Session
	Seed    bool
	Group   *tcp.Group
}

func (p *Peer) Send(m Message) error { m.Version = Version; return p.Session.Send(m) }
func (p *Peer) Receive(deadline time.Time) (Message, error) {
	var m Message
	e := p.Session.Receive(&m, deadline)
	if e == nil && m.Version != Version {
		e = ErrProtocol
	}
	return m, e
}
func (p *Peer) Close() {
	p.Session.Close()
	if p.Group != nil {
		p.Group.Close()
	}
}

type Listener struct {
	group      *tcp.Group
	ctx        context.Context
	cancel     context.CancelFunc
	stopAccept context.CancelFunc
	wg         sync.WaitGroup
	mu         sync.Mutex
	accepted   chan *Peer
	members    map[uint32]bool
	limit      int
	sealed     bool
}

func Listen(ctx context.Context, relay, password, code string, count int) (*Listener, error) {
	if !ValidInvitation(code) || count < 1 || count > 20 || relay == "" {
		return nil, ErrProtocol
	}
	ctx, cancel := context.WithCancel(ctx)
	id := hash("croc/auto-transfer/v1/parent/" + code)
	group, err := tcp.CreateGroup(ctx, relay, password, id, count)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("auto-transfer relay admission: %w", err)
	}
	acceptCtx, stopAccept := context.WithCancel(ctx)
	l := &Listener{group: group, ctx: ctx, cancel: cancel, stopAccept: stopAccept, accepted: make(chan *Peer, count), members: make(map[uint32]bool), limit: count}
	l.wg.Go(func() {
		defer func() {
			l.mu.Lock()
			defer l.mu.Unlock()
			if !l.sealed {
				cancel()
			}
		}()
		slots := make(chan struct{}, count)
		for range 100 {
			wire, member, token, err := group.Accept(acceptCtx, tcp.GroupAuto, 0, [32]byte{})
			if err != nil {
				return
			}
			select {
			case slots <- struct{}{}:
				l.wg.Go(func() {
					defer func() { <-slots }()
					l.admit(wire, member, code, hex.EncodeToString(token[:]))
				})
			default:
				wire.Close()
			}
		}
	})
	return l, nil
}

func (l *Listener) admit(wire *comm.Comm, member uint32, code, nonce string) {
	key, binding := material(code, nonce)
	s, err := meshcontrol.Handshake(l.ctx, wire, key, 1, pakekey.PurposeMeshAdmission, binding, 10*time.Second)
	clear(key)
	if err != nil {
		return
	}
	p := &Peer{Session: s}
	m, err := p.Receive(time.Now().Add(10 * time.Second))
	if err != nil || m.Kind != "HELLO" || m.Round != 0 || m.Mode != "" || m.Secret != "" {
		p.Close()
		return
	}
	p.Seed = m.Seed
	l.mu.Lock()
	if l.sealed || len(l.members) >= l.limit || l.members[member] {
		l.mu.Unlock()
		p.Close()
		return
	}
	l.members[member] = true
	l.mu.Unlock()
	if l.group.Allow(l.ctx, member) != nil || p.Send(Message{Kind: "ADMITTED"}) != nil {
		l.mu.Lock()
		delete(l.members, member)
		l.mu.Unlock()
		p.Close()
		return
	}
	select {
	case l.accepted <- p:
	case <-l.ctx.Done():
		p.Close()
	}
}

// Seal ends planning admission while retaining the shared member connection.
func (l *Listener) Seal() {
	l.mu.Lock()
	l.sealed = true
	l.stopAccept()
	l.mu.Unlock()
}
func (l *Listener) Accept(ctx context.Context) (*Peer, error) {
	select {
	case p := <-l.accepted:
		return p, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-l.ctx.Done():
		return nil, ErrProtocol
	}
}
func (l *Listener) Group() *tcp.Group { return l.group }
func (l *Listener) Close() {
	l.cancel()
	l.group.Close()
	l.wg.Wait()
}

func Join(ctx context.Context, relay, password, code string, seed bool) (*Peer, error) {
	if !ValidInvitation(code) || relay == "" {
		return nil, ErrProtocol
	}
	id := hash("croc/auto-transfer/v1/parent/" + code)
	group, err := tcp.JoinGroup(ctx, relay, password, id)
	if err != nil {
		return nil, fmt.Errorf("auto-transfer relay admission: %w", err)
	}
	admitted := false
	defer func() {
		if !admitted {
			group.Close()
		}
	}()
	var token [32]byte
	if _, err = rand.Read(token[:]); err != nil {
		return nil, err
	}
	auth, stop := context.WithTimeout(ctx, 10*time.Second)
	c, err := group.Dial(auth, tcp.GroupOwner, tcp.GroupAuto, token)
	stop()
	if err != nil {
		return nil, err
	}
	key, binding := material(code, hex.EncodeToString(token[:]))
	defer clear(key)
	s, err := meshcontrol.Handshake(ctx, c, key, 0, pakekey.PurposeMeshAdmission, binding, 10*time.Second)
	if err != nil {
		return nil, ErrProtocol
	}
	p := &Peer{Session: s, Seed: seed, Group: group}
	if p.Send(Message{Kind: "HELLO", Seed: seed}) != nil {
		p.Close()
		return nil, ErrProtocol
	}
	m, err := p.Receive(time.Now().Add(10 * time.Second))
	if err != nil || m.Kind != "ADMITTED" {
		p.Close()
		return nil, ErrProtocol
	}
	admitted = true
	return p, nil
}

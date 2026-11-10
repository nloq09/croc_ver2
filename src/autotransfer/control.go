package autotransfer

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"sync"
	"time"

	"github.com/schollz/croc/v11/src/meshcontrol"
	"github.com/schollz/croc/v11/src/pakekey"
	"github.com/schollz/croc/v11/src/relayrooms"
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
func material(code, nonce string) ([]byte, string, string) {
	binding := hash("croc/auto-transfer/v1/admission/" + hash(code) + "/" + nonce)
	key := make([]byte, 32)
	_, _ = io.ReadFull(hkdf.New(sha256.New, []byte(code), []byte(nonce), []byte(binding)), key)
	return key, binding, hash("croc/auto-transfer/v1/room/" + nonce)
}

type Peer struct {
	Session *meshcontrol.Session
	Seed    bool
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
func (p *Peer) Close() { p.Session.Close() }

type Listener struct {
	parent          relayrooms.Parent
	ctx             context.Context
	cancel          context.CancelFunc
	wg              sync.WaitGroup
	mu              sync.Mutex // MultiControl permits only one writer for Activate/Release
	accepted        chan *Peer
	limit, admitted int
	sealed          bool
}

func Listen(ctx context.Context, relay, password, code string, count int) (*Listener, error) {
	if !ValidInvitation(code) || count < 1 || count > 20 || relay == "" {
		return nil, ErrProtocol
	}
	ctx, cancel := context.WithCancel(ctx)
	parent, e := relayrooms.Listen(ctx, relay, password, hash("croc/auto-transfer/v1/parent/"+code), count)
	if e != nil {
		cancel()
		return nil, errors.New("auto-transfer could not connect to croc relay; check password and capacity")
	}
	l := &Listener{parent: parent, ctx: ctx, cancel: cancel, accepted: make(chan *Peer, count), limit: count}
	l.wg.Go(func() {
		defer func() {
			l.mu.Lock()
			sealed := l.sealed
			l.mu.Unlock()
			if !sealed {
				cancel()
			}
		}()
		slots := make(chan struct{}, count)
		for range 100 {
			nonce, e := parent.Next()
			if e != nil {
				return
			}
			select {
			case slots <- struct{}{}:
			default:
				l.release(nonce)
				continue
			}
			l.wg.Go(func() {
				defer func() { <-slots }()
				defer l.release(nonce)
				auth, stop := context.WithTimeout(ctx, 10*time.Second)
				key, binding, room := material(code, nonce)
				c, _, _, _, e := tcp.ConnectToTCPServerControlContext(auth, relay, password, room, 10*time.Second)
				stop()
				if e != nil {
					clear(key)
					return
				}
				s, e := meshcontrol.Handshake(ctx, c, key, 1, pakekey.PurposeMeshAdmission, binding, 10*time.Second)
				clear(key)
				if e != nil {
					return
				}
				p := &Peer{Session: s}
				m, e := p.Receive(time.Now().Add(10 * time.Second))
				if e != nil || m.Kind != "HELLO" || m.Round != 0 || m.Mode != "" || m.Secret != "" {
					p.Close()
					return
				}
				p.Seed = m.Seed
				l.mu.Lock()
				if l.sealed || l.admitted >= l.limit {
					l.mu.Unlock()
					p.Close()
					return
				}
				e = parent.Activate(nonce)
				if e == nil {
					l.admitted++
				}
				l.mu.Unlock()
				if e != nil {
					p.Close()
					return
				}
				if p.Send(Message{Kind: "ADMITTED"}) != nil {
					l.mu.Lock()
					l.admitted--
					l.mu.Unlock()
					p.Close()
					return
				}
				select {
				case l.accepted <- p:
				case <-ctx.Done():
					p.Close()
				}
			})
		}
	})
	return l, nil
}
func (l *Listener) release(nonce string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	_ = l.parent.Release(nonce)
}

// Seal revokes rendezvous admission while keeping the already confirmed
// planning sessions alive. The cohort cannot grow after selection starts.
func (l *Listener) Seal() { l.mu.Lock(); l.sealed = true; l.parent.Close(); l.mu.Unlock() }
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
func (l *Listener) Close() { l.cancel(); l.parent.Close(); l.wg.Wait() }

func Join(ctx context.Context, relay, password, code string, seed bool) (*Peer, error) {
	if !ValidInvitation(code) || relay == "" {
		return nil, ErrProtocol
	}
	auth, stop := context.WithTimeout(ctx, 10*time.Second)
	nonce, e := relayrooms.Join(auth, relay, password, hash("croc/auto-transfer/v1/parent/"+code))
	stop()
	if e != nil {
		return nil, ErrProtocol
	}
	key, binding, room := material(code, nonce)
	defer clear(key)
	auth, stop = context.WithTimeout(ctx, 10*time.Second)
	c, _, _, _, e := tcp.ConnectToTCPServerControlContext(auth, relay, password, room, 10*time.Second)
	stop()
	if e != nil {
		return nil, ErrProtocol
	}
	s, e := meshcontrol.Handshake(ctx, c, key, 0, pakekey.PurposeMeshAdmission, binding, 10*time.Second)
	if e != nil {
		return nil, ErrProtocol
	}
	p := &Peer{Session: s, Seed: seed}
	if p.Send(Message{Kind: "HELLO", Seed: seed}) != nil {
		p.Close()
		return nil, ErrProtocol
	}
	m, e := p.Receive(time.Now().Add(10 * time.Second))
	if e != nil || m.Kind != "ADMITTED" {
		p.Close()
		return nil, ErrProtocol
	}
	return p, nil
}

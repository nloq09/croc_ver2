// Package meshcontrol implements sender-authorized discovery and relay-only
// pairwise control sessions. Chunk payloads require the explicit mesh-chunks-v1
// handler capability; control-only mode retains its original bounded format.
package meshcontrol

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/schollz/croc/v11/src/comm"
	"github.com/schollz/croc/v11/src/crypt"
	"github.com/schollz/croc/v11/src/pakekey"
	"golang.org/x/crypto/hkdf"
)

const Feature = "mesh-control-v1"
const Version = 1
const MaxControlBytes = 16 * 1024
const maxMessages = 10000

var ErrAuth = errors.New("mesh authentication rejected")
var ErrProtocol = errors.New("invalid mesh control message")
var ErrAdmission = errors.New("mesh admission rejected")
var ErrCapacity = errors.New("mesh control capacity reached")
var ErrRevoked = errors.New("mesh membership revoked by sender")
var ErrCapability = errors.New("mesh capability mismatch: upgrade mesh-transfer endpoints and use matching m3 (v1) or m4 (v2/scalable) invitations")

func decode(b []byte, value any) error {
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	if err := d.Decode(value); err != nil {
		return ErrProtocol
	}
	if d.Decode(new(any)) != io.EOF {
		return ErrProtocol
	}
	return nil
}
func hexID(s string, size int) bool {
	b, e := hex.DecodeString(s)
	return e == nil && len(b) == size && hex.EncodeToString(b) == s
}
func randomID(size int) (string, error) {
	b := make([]byte, size)
	_, e := rand.Read(b)
	return hex.EncodeToString(b), e
}
func digest(b []byte) string { h := sha256.Sum256(b); return hex.EncodeToString(h[:]) }

type handshake struct {
	Version int    `json:"version"`
	Feature string `json:"feature"`
	Binding string `json:"binding"`
	Value   []byte `json:"value,omitempty"`
	Salt    []byte `json:"salt,omitempty"`
	Confirm []byte `json:"confirm,omitempty"`
}

// Session owns one reader and a serialized writer. Native croc framing, SPAKE2,
// transcript key confirmation, HKDF and AES-GCM are reused. The extra sequence
// and channel binding reject replay/reflection even after valid AEAD decoding.
type Session struct {
	c            *comm.Comm
	tx, rx       []byte
	binding      string
	channelID    string
	maxPlain     int // immutable after authenticated bootstrap, before workers start
	chunkMode    bool
	sendMu       sync.Mutex
	txSeq, rxSeq uint64
	stop         func() bool
	packetBudget uint64
	wireSent     atomic.Int64
}

func (s *Session) WireSent() int64 { return s.wireSent.Load() }
func (s *Session) messageLimit() uint64 {
	if s.packetBudget != 0 {
		return s.packetBudget
	}
	return maxMessages
}

func rawSend(c *comm.Comm, value any) error {
	b, e := json.Marshal(value)
	if e != nil || len(b) > 4096 {
		return ErrProtocol
	}
	// Comm.Receive clears stale connection deadlines. A close timer additionally
	// bounds writes even while another goroutine is reading that same Comm.
	timer := time.AfterFunc(3*time.Second, c.Close)
	defer timer.Stop()
	return c.Send(b)
}
func rawRead(c *comm.Comm, deadline time.Time, binding string) (handshake, error) {
	// Skip only native relay waiting-room keepalives, within the same absolute
	// deadline and a fixed count; these never count as authenticated heartbeats.
	var b []byte
	var e error
	for skipped := 0; ; skipped++ {
		b, e = c.ReceiveWithDeadlineLimit(deadline, 4096)
		if e != nil || !bytes.Equal(b, []byte{1}) {
			break
		}
		if skipped >= 32 {
			return handshake{}, ErrProtocol
		}
	}
	if e != nil {
		return handshake{}, e
	}
	var h handshake
	if decode(b, &h) != nil || h.Version != Version || h.Feature != Feature || h.Binding != binding {
		return h, ErrAuth
	}
	return h, nil
}

// Handshake consumes c on failure. role0 initiates, role1 responds. Binding is
// a SHA256 digest of the complete admission or signed pair-ticket context.
func Handshake(ctx context.Context, c *comm.Comm, secret []byte, role int, purpose, binding string, timeout time.Duration) (_ *Session, err error) {
	stage := "parameters"
	defer func() {
		if err != nil {
			err = fmt.Errorf("%w: %s", err, stage)
		}
	}()
	if c == nil || len(secret) != 32 || !hexID(binding, 32) || (role != 0 && role != 1) || (purpose != pakekey.PurposeMeshAdmission && purpose != pakekey.PurposeMeshPair) || timeout <= 0 || timeout > 30*time.Second {
		if c != nil {
			c.Close()
		}
		return nil, ErrAuth
	}
	hctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	stop := context.AfterFunc(hctx, c.Close)
	defer stop()
	defer func() {
		if err != nil {
			c.Close()
		}
	}()
	deadline, _ := hctx.Deadline()
	room := Feature + "/" + binding
	p, e := pakekey.Init(secret, role, "siec", purpose, room)
	if e != nil {
		return nil, ErrAuth
	}
	base := handshake{Version: Version, Feature: Feature, Binding: binding}
	var a, b, salt []byte
	if role == 0 {
		stage = "initiator hello"
		a = append([]byte(nil), p.Bytes()...)
		first := base
		first.Value = a
		if rawSend(c, first) != nil {
			return nil, ErrAuth
		}
		reply, e := rawRead(c, deadline, binding)
		if e != nil || len(reply.Confirm) != 0 || len(reply.Salt) != 32 || len(reply.Value) == 0 {
			return nil, ErrAuth
		}
		b, salt = reply.Value, reply.Salt
		if p.Update(b) != nil {
			return nil, ErrAuth
		}
	} else {
		stage = "responder hello"
		first, e := rawRead(c, deadline, binding)
		if e != nil || len(first.Value) == 0 || len(first.Salt) != 0 || len(first.Confirm) != 0 {
			return nil, ErrAuth
		}
		a = first.Value
		if p.Update(a) != nil {
			return nil, ErrAuth
		}
		b = append([]byte(nil), p.Bytes()...)
		salt = make([]byte, 32)
		if _, e = rand.Read(salt); e != nil {
			return nil, ErrAuth
		}
		reply := base
		reply.Value = b
		reply.Salt = salt
		if rawSend(c, reply) != nil {
			return nil, ErrAuth
		}
	}
	shared, e := p.SessionKey()
	stage = "key derivation"
	if e != nil {
		return nil, ErrAuth
	}
	keys, e := pakekey.Derive(shared, pakekey.Context{Purpose: purpose, Room: room, Curve: "siec", Initiator: a, Responder: b, Salt: salt})
	clear(shared)
	if e != nil {
		return nil, ErrAuth
	}
	defer clear(keys.EncryptionKey)
	confirm := base
	if role == 0 {
		stage = "responder confirmation"
		confirm.Confirm = keys.ConfirmationA
		if rawSend(c, confirm) != nil {
			return nil, ErrAuth
		}
		got, e := rawRead(c, deadline, binding)
		if e != nil || len(got.Value) != 0 || len(got.Salt) != 0 || !pakekey.Confirm(keys.ConfirmationB, got.Confirm) {
			return nil, ErrAuth
		}
	} else {
		stage = "initiator confirmation"
		got, e := rawRead(c, deadline, binding)
		if e != nil || len(got.Value) != 0 || len(got.Salt) != 0 || !pakekey.Confirm(keys.ConfirmationA, got.Confirm) {
			return nil, ErrAuth
		}
		confirm.Confirm = keys.ConfirmationB
		if rawSend(c, confirm) != nil {
			return nil, ErrAuth
		}
	}
	material := make([]byte, 64)
	if _, e = io.ReadFull(hkdf.New(sha256.New, keys.EncryptionKey, salt, []byte(Feature+"/directions/"+binding)), material); e != nil {
		return nil, ErrAuth
	}
	confirmed := append(append([]byte(Feature+"/confirmed/"), keys.ConfirmationA...), keys.ConfirmationB...)
	s := &Session{c: c, binding: binding, channelID: digest(confirmed), tx: append([]byte(nil), material[:32]...), rx: append([]byte(nil), material[32:]...)}
	clear(material)
	if role == 1 {
		s.tx, s.rx = s.rx, s.tx
	}
	s.stop = context.AfterFunc(ctx, c.Close)
	return s, nil
}

// ChannelID binds admission to this completed PAKE transcript, not merely its
// relay room/nonce. A grant cannot be moved to another connection in that room.
func (s *Session) ChannelID() string { return s.channelID }

type packet struct {
	Version  int             `json:"version"`
	Binding  string          `json:"binding"`
	Sequence uint64          `json:"sequence"`
	Body     json.RawMessage `json:"body"`
}

func (s *Session) Close() {
	if s.stop != nil {
		s.stop()
	}
	s.c.Close()
}
func (s *Session) Send(value any) error {
	s.sendMu.Lock()
	defer s.sendMu.Unlock()
	if s.txSeq >= s.messageLimit() {
		s.Close()
		return ErrProtocol
	}
	body, e := json.Marshal(value)
	if e != nil {
		return ErrProtocol
	}
	b, e := json.Marshal(packet{Version, s.binding, s.txSeq + 1, body})
	if e != nil || len(b) > s.payloadLimit() {
		return ErrProtocol
	}
	var cipher []byte
	if s.chunkMode {
		aead, err := crypt.NewAESGCM(s.tx)
		if err != nil {
			return err
		}
		nonce := make([]byte, aead.NonceSize())
		binary.BigEndian.PutUint64(nonce[len(nonce)-8:], s.txSeq+1)
		cipher = aead.Seal(nonce, nonce, b, nil)
	} else {
		cipher, e = crypt.Encrypt(b, s.tx)
	}
	if e != nil {
		return ErrProtocol
	}
	timer := time.AfterFunc(3*time.Second, s.c.Close)
	defer timer.Stop()
	if e = s.c.Send(cipher); e != nil {
		s.Close()
		return e
	}
	s.txSeq++
	s.wireSent.Add(int64(len(cipher) + 8))
	return nil
}
func (s *Session) Receive(value any, deadline time.Time) error {
	b, e := s.c.ReceiveWithDeadlineLimit(deadline, s.payloadLimit()+32)
	if e != nil {
		s.Close()
		return e
	}
	if s.chunkMode {
		expected := make([]byte, 12)
		binary.BigEndian.PutUint64(expected[4:], s.rxSeq+1)
		if len(b) < 12 || !bytes.Equal(b[:12], expected) {
			s.Close()
			return ErrAuth
		}
	}
	b, e = crypt.Decrypt(b, s.rx)
	if e != nil {
		s.Close()
		return ErrAuth
	}
	var p packet
	if len(b) > s.payloadLimit() || decode(b, &p) != nil || p.Version != Version || p.Binding != s.binding || p.Sequence != s.rxSeq+1 || p.Sequence > s.messageLimit() || decode(p.Body, value) != nil {
		s.Close()
		return ErrProtocol
	}
	s.rxSeq = p.Sequence
	return nil
}

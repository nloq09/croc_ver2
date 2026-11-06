package tcp

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/schollz/croc/v11/src/comm"
)

const (
	multiProbe            = "croc-multi-capability-v1?"
	multiVersion          = "croc-multi-v1"
	multiPrefix           = "@multi-v1/"
	multiLifecycleProbe   = "croc-multi-lifecycle-v1?"
	multiLifecycleVersion = "croc-multi-lifecycle-v1"
	multiScaledProbe      = "croc-multi-scaled-v1?"
	multiScaledVersion    = "croc-multi-scaled-v1"
	MultiTTL              = 30 * time.Minute
	MultiPendingTTL       = 45 * time.Second
	MultiMaxAttempts      = 100
)

type multiParent struct {
	owner       *comm.Comm
	used, limit int
	expires     time.Time
	lifecycle   bool
	scaled      bool
	active      map[string]time.Time
	sources     map[string]int
	events      chan string
}

type multiRegistry struct {
	sync.Mutex
	parents map[string]*multiParent
}

func validMultiID(id string) bool {
	b, err := hex.DecodeString(id)
	return err == nil && len(b) == 32 && id == strings.ToLower(id)
}

// serveMulti runs only after the existing password-authenticated relay handshake.
// The registry never sees a transfer password, key, manifest, or plaintext file.
func (s *server) serveMulti(c *comm.Comm, room string, admit func(string) error) error {
	defer s.closeTrackedConnection(c.Connection())
	parts := strings.Split(strings.TrimPrefix(room, multiPrefix), "/")
	if len(parts) != 3 || !validMultiID(parts[1]) {
		return admit("invalid multi-v1 request")
	}
	id := parts[1]
	r := &s.multi
	r.Lock()
	if r.parents == nil {
		r.parents = make(map[string]*multiParent)
	}
	if parts[0] == "create" || parts[0] == "create2" || parts[0] == "create4" {
		limit, err := strconv.Atoi(parts[2])
		scaled := parts[0] == "create4"
		if err != nil || (!scaled && (limit < 2 || limit > 5)) || (scaled && (limit < 1 || limit > 20)) {
			r.Unlock()
			return admit("invalid max-receivers for multi capability")
		}
		if len(r.parents) >= 128 || r.parents[id] != nil {
			r.Unlock()
			return admit("multi session unavailable")
		}
		p := &multiParent{owner: c, limit: limit, expires: time.Now().Add(MultiTTL), lifecycle: parts[0] != "create", scaled: scaled, active: make(map[string]time.Time), sources: make(map[string]int), events: make(chan string, limit)}
		r.parents[id] = p
		r.Unlock()
		defer func() {
			r.Lock()
			if r.parents[id] == p {
				delete(r.parents, id)
			}
			r.Unlock()
		}()
		if err := admit("ok"); err != nil {
			return err
		}
		version := multiVersion
		if p.lifecycle {
			version = multiLifecycleVersion
		}
		if p.scaled {
			version = multiScaledVersion
		}
		if err := c.Send([]byte(version)); err != nil {
			return err
		}
		return s.runMultiOwner(c, p)
	}
	p := r.parents[id]
	if parts[0] != "join" || parts[2] != "1" {
		r.Unlock()
		return admit("invalid multi-v1 operation")
	}
	if p == nil || time.Now().After(p.expires) {
		r.Unlock()
		return admit("multi session closed or unknown; check invitation")
	}
	pruneMultiActive(p, time.Now())
	source := canonicalSource(c.Connection().RemoteAddr())
	sourceBudget := 20
	if p.scaled {
		sourceBudget = MultiMaxAttempts
	}
	if p.lifecycle && (p.used >= MultiMaxAttempts || p.sources[source] >= sourceBudget) {
		r.Unlock()
		return admit("multi session attempt budget exhausted")
	}
	if (!p.lifecycle && p.used >= p.limit) || (p.lifecycle && len(p.active) >= p.limit) {
		r.Unlock()
		return admit("multi session full: max-receivers reached")
	}
	var nonce [32]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		r.Unlock()
		return err
	}
	token := hex.EncodeToString(nonce[:])
	// Reserve under the lock, then let the owner's sole writer perform network I/O.
	select {
	case p.events <- token:
	default:
		r.Unlock()
		return admit("multi sender disconnected")
	}
	p.used++
	p.active[token] = time.Now().Add(MultiPendingTTL)
	p.sources[source]++
	r.Unlock()
	if err := admit("ok"); err != nil {
		return err
	}
	return c.Send([]byte(token))
}

func pruneMultiActive(p *multiParent, now time.Time) {
	for token, expires := range p.active {
		if !now.Before(expires) {
			delete(p.active, token)
		}
	}
}

// A parent owns one bounded command reader and one writer, never I/O under registry locks.
func (s *server) runMultiOwner(c *comm.Comm, p *multiParent) error {
	commands := make(chan string, 1)
	done := make(chan struct{})
	ownerDone := make(chan struct{})
	defer func() { close(ownerDone); c.Close(); <-done }()
	go func() {
		defer close(done)
		defer close(commands)
		for {
			b, err := c.ReceiveWithDeadlineLimit(p.expires, 128)
			if err != nil {
				return
			}
			select {
			case commands <- string(b):
			case <-s.stop.ctx.Done():
				return
			case <-ownerDone:
				return
			}
			if !p.lifecycle {
				return
			}
		}
	}()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-s.stop.ctx.Done():
			return nil
		case command, ok := <-commands:
			if !ok || !p.lifecycle {
				return nil
			}
			parts := strings.Split(command, "/")
			if len(parts) != 2 || !validMultiID(parts[1]) {
				return errors.New("invalid lifecycle command")
			}
			s.multi.Lock()
			_, exists := p.active[parts[1]]
			if parts[0] == "release" {
				delete(p.active, parts[1])
			} else if parts[0] == "active" && exists {
				p.active[parts[1]] = p.expires
			}
			s.multi.Unlock()
			if parts[0] != "release" && parts[0] != "active" {
				return errors.New("invalid lifecycle operation")
			}
		case token := <-p.events:
			_ = c.Connection().SetWriteDeadline(time.Now().Add(5 * time.Second))
			if err := c.Send([]byte(token)); err != nil {
				return err
			}
		case now := <-ticker.C:
			s.multi.Lock()
			pruneMultiActive(p, now)
			s.multi.Unlock()
			if !now.Before(p.expires) {
				return nil
			}
		}
	}
}

// MultiControl owns a parent connection; closing it revokes all future joins.
type MultiControl struct {
	c    *comm.Comm
	stop func() bool
}

func (m *MultiControl) Close()                      { m.stop(); m.c.Close() }
func (m *MultiControl) Release(nonce string) error  { return m.command("release", nonce) }
func (m *MultiControl) Activate(nonce string) error { return m.command("active", nonce) }
func (m *MultiControl) command(op, nonce string) error {
	if !validMultiID(nonce) {
		return errors.New("invalid allocation")
	}
	_ = m.c.Connection().SetWriteDeadline(time.Now().Add(5 * time.Second))
	return m.c.Send([]byte(op + "/" + nonce))
}
func (m *MultiControl) Next() (string, error) {
	b, err := m.c.ReceiveWithDeadlineLimit(time.Now().Add(MultiTTL), 128)
	if err != nil {
		return "", err
	}
	if !validMultiID(string(b)) {
		return "", errors.New("invalid multi-v1 allocation")
	}
	return string(b), nil
}

func openMulti(ctx context.Context, address, password, room string, lifecycle ...bool) (*MultiControl, error) {
	probeText, version := multiProbe, multiVersion
	if len(lifecycle) > 0 && lifecycle[0] {
		probeText, version = multiLifecycleProbe, multiLifecycleVersion
	}
	return openMultiCapability(ctx, address, password, room, probeText, version)
}

func openMultiCapability(ctx context.Context, address, password, room, probeText, version string) (*MultiControl, error) {
	probe, err := comm.NewConnectionContext(ctx, address, 5*time.Second)
	if err != nil {
		return nil, err
	}
	stopProbe := context.AfterFunc(ctx, func() { probe.Close() })
	err = probe.Send([]byte(probeText))
	var response []byte
	if err == nil {
		response, err = probe.ReceiveWithDeadlineLimit(time.Now().Add(5*time.Second), 128)
	}
	stopProbe()
	probe.Close()
	if err != nil || string(response) != version {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errors.New("relay does not support requested multi capability; upgrade your self-hosted relay")
	}
	authCtx, cancelAuth := context.WithTimeout(ctx, 10*time.Second)
	c, _, _, _, err := ConnectToTCPServerControlContext(authCtx, address, password, room, 10*time.Second)
	cancelAuth()
	if err != nil {
		return nil, err
	}
	m := &MultiControl{c: c}
	m.stop = context.AfterFunc(ctx, func() { c.Close() })
	return m, nil
}

// CreateMultiScaled explicitly negotiates 1..20 concurrent lifecycle children.
// Receiver joins remain compatible with the existing opaque child allocation.
func CreateMultiScaled(ctx context.Context, address, password, id string, limit int) (*MultiControl, error) {
	if !validMultiID(id) || limit < 1 || limit > 20 {
		return nil, errors.New("invalid multi parent or max-receivers (1..20)")
	}
	m, err := openMultiCapability(ctx, address, password, fmt.Sprintf("%screate4/%s/%d", multiPrefix, id, limit), multiScaledProbe, multiScaledVersion)
	if err != nil {
		return nil, err
	}
	b, err := m.c.ReceiveWithDeadlineLimit(time.Now().Add(5*time.Second), 128)
	if err != nil || string(b) != multiScaledVersion {
		m.Close()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errors.New("scaled multi negotiation failed; upgrade relay")
	}
	return m, nil
}

func CreateMultiLifecycle(ctx context.Context, address, password, id string, limit int) (*MultiControl, error) {
	if !validMultiID(id) || limit < 2 || limit > 5 {
		return nil, errors.New("invalid multi parent or max-receivers (2..5)")
	}
	m, err := openMulti(ctx, address, password, fmt.Sprintf("%screate2/%s/%d", multiPrefix, id, limit), true)
	if err != nil {
		return nil, err
	}
	b, err := m.c.ReceiveWithDeadlineLimit(time.Now().Add(5*time.Second), 128)
	if err != nil || string(b) != multiLifecycleVersion {
		m.Close()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errors.New("multi lifecycle negotiation failed; upgrade relay")
	}
	return m, nil
}

func CreateMulti(ctx context.Context, address, password, id string, limit int) (*MultiControl, error) {
	if !validMultiID(id) || limit < 2 || limit > 5 {
		return nil, errors.New("invalid multi parent or max-receivers (2..5)")
	}
	m, err := openMulti(ctx, address, password, fmt.Sprintf("%screate/%s/%d", multiPrefix, id, limit))
	if err != nil {
		return nil, err
	}
	b, err := m.c.ReceiveWithDeadlineLimit(time.Now().Add(5*time.Second), 128)
	if err != nil || string(b) != multiVersion {
		m.Close()
		return nil, errors.New("multi-v1 parent negotiation failed")
	}
	return m, nil
}

func JoinMulti(ctx context.Context, address, password, id string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	if !validMultiID(id) {
		return "", errors.New("invalid multi parent")
	}
	m, err := openMulti(ctx, address, password, multiPrefix+"join/"+id+"/1")
	if err != nil {
		return "", err
	}
	defer m.Close()
	return m.Next()
}

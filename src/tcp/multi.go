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
	multiProbe   = "croc-multi-capability-v1?"
	multiVersion = "croc-multi-v1"
	multiPrefix  = "@multi-v1/"
	MultiTTL     = 30 * time.Minute
)

type multiParent struct {
	owner       *comm.Comm
	used, limit int
	expires     time.Time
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
	defer c.Close()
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
	if parts[0] == "create" {
		limit, err := strconv.Atoi(parts[2])
		if err != nil || limit < 2 || limit > 5 {
			r.Unlock()
			return admit("max-receivers must be 2..5")
		}
		if len(r.parents) >= 128 || r.parents[id] != nil {
			r.Unlock()
			return admit("multi session unavailable")
		}
		p := &multiParent{owner: c, limit: limit, expires: time.Now().Add(MultiTTL)}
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
		if err := c.Send([]byte(multiVersion)); err != nil {
			return err
		}
		// EOF, explicit close, relay cancellation, and TTL all remove the parent.
		_, err = c.ReceiveWithDeadlineLimit(p.expires, 32)
		return err
	}
	defer r.Unlock()
	p := r.parents[id]
	if parts[0] != "join" || parts[2] != "1" {
		return admit("invalid multi-v1 operation")
	}
	if p == nil || time.Now().After(p.expires) {
		return admit("multi session closed or unknown; check invitation")
	}
	if p.used >= p.limit {
		return admit("multi session full: max-receivers reached")
	}
	var nonce [32]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return err
	}
	token := hex.EncodeToString(nonce[:])
	// A bounded write and at most five one-use allocations prevent unbounded queues.
	_ = p.owner.Connection().SetWriteDeadline(time.Now().Add(5 * time.Second))
	if err := p.owner.Send([]byte(token)); err != nil {
		return admit("multi sender disconnected")
	}
	p.used++
	if err := admit("ok"); err != nil {
		return err
	}
	return c.Send([]byte(token))
}

// MultiControl owns a parent connection; closing it revokes all future joins.
type MultiControl struct {
	c    *comm.Comm
	stop func() bool
}

func (m *MultiControl) Close() { m.stop(); m.c.Close() }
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

func openMulti(ctx context.Context, address, password, room string) (*MultiControl, error) {
	probe, err := comm.NewConnectionContext(ctx, address, 5*time.Second)
	if err != nil {
		return nil, err
	}
	stopProbe := context.AfterFunc(ctx, func() { probe.Close() })
	err = probe.Send([]byte(multiProbe))
	var response []byte
	if err == nil {
		response, err = probe.ReceiveWithDeadlineLimit(time.Now().Add(5*time.Second), 128)
	}
	stopProbe()
	probe.Close()
	if err != nil || string(response) != multiVersion {
		return nil, errors.New("relay does not support multi-v1; upgrade your self-hosted relay")
	}
	c, _, _, _, err := ConnectToTCPServerControlContext(ctx, address, password, room, 10*time.Second)
	if err != nil {
		return nil, err
	}
	m := &MultiControl{c: c}
	m.stop = context.AfterFunc(ctx, func() { c.Close() })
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

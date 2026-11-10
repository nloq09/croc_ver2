// Package relayrooms owns multi-receiver allocation entirely in the client.
// The relay sees only ordinary, opaque two-party croc rooms, never @multi-v1.
package relayrooms

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strconv"
	"sync"
	"time"

	"github.com/schollz/croc/v11/src/comm"
	"github.com/schollz/croc/v11/src/tcp"
)

// Parent is also implemented by the historical extended-relay MultiControl.
type Parent interface {
	Next() (string, error)
	Activate(string) error
	Release(string) error
	Close()
}

var ErrClosed = errors.New("client rendezvous closed")
var ErrCapacity = errors.New("client rendezvous full or allocation budget exhausted")

const lobbyLanes = 4

type Listener struct {
	ctx      context.Context
	cancel   context.CancelFunc
	mu       sync.Mutex
	records  map[string]time.Time // zero expiry means an authenticated active session
	attempts int
	limit    int
	ready    chan string
	done     chan struct{}
}

func validID(id string) bool {
	b, err := hex.DecodeString(id)
	return err == nil && len(b) == 32 && hex.EncodeToString(b) == id
}

func lobby(id string, lane int) string {
	h := sha256.Sum256([]byte("croc/client-rendezvous/v1/" + id + "/" + strconv.Itoa(lane)))
	return hex.EncodeToString(h[:])
}

func connect(ctx context.Context, address, password, room string) (*comm.Comm, error) {
	auth, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	c, _, _, _, err := tcp.ConnectToTCPServerControlContext(auth, address, password, room, 5*time.Second)
	return c, err
}

func receive(c *comm.Comm, deadline time.Time) ([]byte, error) {
	for range 2048 { // stock relays emit one-byte waiting-room keepalives
		// A genuine waiting room sends keepalives. Once paired, a silent
		// endpoint must not hold one of the bounded admission lanes forever.
		readDeadline := time.Now().Add(5 * time.Second)
		if deadline.Before(readDeadline) {
			readDeadline = deadline
		}
		b, err := c.ReceiveWithDeadlineLimit(readDeadline, 128)
		if err != nil || len(b) != 1 || b[0] != 1 {
			return b, err
		}
	}
	return nil, ErrClosed
}

func Listen(ctx context.Context, address, password, id string, limit int) (*Listener, error) {
	if ctx == nil || address == "" || !validID(id) || limit < 1 || limit > 20 {
		return nil, ErrClosed
	}
	ctx, cancel := context.WithCancel(ctx)
	var connections []*comm.Comm
	for lane := range lobbyLanes {
		c, err := connect(ctx, address, password, lobby(id, lane))
		if err != nil {
			cancel()
			for _, opened := range connections {
				opened.Close()
			}
			return nil, err
		}
		connections = append(connections, c)
	}
	l := &Listener{ctx: ctx, cancel: cancel, records: map[string]time.Time{}, limit: limit, ready: make(chan string, limit), done: make(chan struct{})}
	var workers sync.WaitGroup
	for lane, c := range connections {
		workers.Go(func() { l.loop(address, password, lobby(id, lane), c) })
	}
	go func() { workers.Wait(); close(l.done) }()
	return l, nil
}

// The lobby nonce is deliberately untrusted routing metadata, not a credential.
// Callers MUST authenticate the fresh per-allocation session before Activate.
// Existing PAKE confirmation, channel-bound grants and signed pair tickets remain
// responsible for authority. The relay cannot use a nonce to bypass them.
func (l *Listener) allocate() (string, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for id, expires := range l.records {
		if !expires.IsZero() && time.Now().After(expires) {
			delete(l.records, id)
		}
	}
	if len(l.records) >= l.limit || l.attempts >= 100 {
		return "", ErrCapacity
	}
	var random [32]byte
	if _, err := rand.Read(random[:]); err != nil {
		return "", err
	}
	nonce := hex.EncodeToString(random[:])
	l.records[nonce] = time.Now().Add(45 * time.Second)
	l.attempts++
	return nonce, nil
}

func (l *Listener) serve(c *comm.Comm) {
	stop := context.AfterFunc(l.ctx, c.Close)
	defer stop()
	defer c.Close()
	deadline, ok := l.ctx.Deadline()
	if !ok {
		deadline = time.Now().Add(30 * time.Minute)
	}
	hello, err := receive(c, deadline)
	if err != nil || string(hello) != "croc-client-join-v1" {
		return
	}
	nonce, err := l.allocate()
	if err != nil {
		_ = c.Send([]byte("croc-client-full-v1"))
		return
	}
	_ = c.Connection().SetWriteDeadline(time.Now().Add(5 * time.Second))
	if c.Send([]byte("croc-client-allocation-v1/"+nonce)) != nil {
		_ = l.Release(nonce)
		return
	}
	ack, err := receive(c, time.Now().Add(5*time.Second))
	if err != nil || string(ack) != "croc-client-ack-v1/"+nonce {
		_ = l.Release(nonce)
		return
	}
	select {
	case l.ready <- nonce:
	case <-l.ctx.Done():
		_ = l.Release(nonce)
	}
}

func pause(ctx context.Context, base time.Duration) bool {
	var jitter [1]byte
	_, _ = rand.Read(jitter[:])
	timer := time.NewTimer(base + time.Duration(jitter[0])*base/128)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

func (l *Listener) loop(address, password, room string, c *comm.Comm) {
	backoff := 500 * time.Millisecond
	for l.ctx.Err() == nil {
		if c == nil {
			var err error
			c, err = connect(l.ctx, address, password, room)
			if err != nil {
				if !pause(l.ctx, backoff) {
					return
				}
				backoff = min(8*time.Second, 2*backoff)
				continue
			}
			backoff = 500 * time.Millisecond
		}
		l.serve(c)
		c = nil
	}
	if c != nil {
		c.Close()
	}
}

func (l *Listener) Next() (string, error) {
	select {
	case nonce := <-l.ready:
		return nonce, nil
	case <-l.ctx.Done():
		return "", ErrClosed
	case <-l.done:
		return "", ErrClosed
	}
}

func (l *Listener) Activate(nonce string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	expires, ok := l.records[nonce]
	if !ok || !expires.IsZero() && time.Now().After(expires) {
		return ErrClosed
	}
	l.records[nonce] = time.Time{}
	return nil
}

func (l *Listener) Release(nonce string) error {
	l.mu.Lock()
	delete(l.records, nonce)
	l.mu.Unlock()
	return nil
}

func (l *Listener) Close() { l.cancel(); <-l.done }

func Join(ctx context.Context, address, password, id string) (string, error) {
	if ctx == nil || !validID(id) || address == "" {
		return "", ErrClosed
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	for ctx.Err() == nil {
		var random [1]byte
		_, _ = rand.Read(random[:])
		c, err := connect(ctx, address, password, lobby(id, int(random[0])%lobbyLanes))
		if err == nil {
			stop := context.AfterFunc(ctx, c.Close)
			err = c.Send([]byte("croc-client-join-v1"))
			var response []byte
			if err == nil {
				deadline, _ := ctx.Deadline()
				response, err = receive(c, deadline)
			}
			text := string(response)
			if err == nil && text == "croc-client-full-v1" {
				stop()
				c.Close()
				return "", ErrCapacity
			}
			const prefix = "croc-client-allocation-v1/"
			if err == nil && len(text) == len(prefix)+64 && text[:len(prefix)] == prefix && validID(text[len(prefix):]) {
				nonce := text[len(prefix):]
				err = c.Send([]byte("croc-client-ack-v1/" + nonce))
				stop()
				c.Close()
				if err == nil {
					return nonce, nil
				}
			} else {
				stop()
				c.Close()
			}
		}
		if !pause(ctx, 300*time.Millisecond) {
			break
		}
	}
	return "", ErrClosed
}

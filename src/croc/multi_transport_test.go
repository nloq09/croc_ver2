package croc

import (
	"context"
	"errors"
	"net"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/schollz/croc/v11/src/comm"
	"github.com/schollz/croc/v11/src/message"
	"github.com/schollz/croc/v11/src/tailcattransport"
)

// This helper is run only as a child test process by the real CLI E2E harness.
// It closes actual Tailcat data streams while retaining the native control path;
// all transport setup, PAKE, checkpoint and retry code remains production code.
func TestMultiHybridDropProcessHelper(t *testing.T) {
	if os.Getenv("CROC_MULTI_DROP_HELPER") != "1" {
		t.Skip("private subprocess helper")
	}
	if !tailcattransport.Available() {
		t.Fatal("Tailcat unavailable")
	}
	if err := os.Chdir(os.Getenv("CROC_MULTI_RECEIVE_DIR")); err != nil {
		t.Fatal(err)
	}
	threshold, err := strconv.ParseInt(os.Getenv("CROC_MULTI_DROP_AFTER"), 10, 64)
	if err != nil || threshold < 0 {
		t.Fatal("invalid private drop threshold")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	provider := &dropMultiTailcat{config: tailcatBuildConfig(), threshold: threshold}
	o := Options{SharedSecret: os.Getenv("CROC_SECRET"), RelayAddress: os.Getenv("CROC_MULTI_RELAY"), RelayPassword: os.Getenv("CROC_PASS"), Curve: "siec", NoPrompt: true, Overwrite: true, DisableLocal: true, DisableClipboard: true}
	if threshold > 0 {
		o.multiTailcat = provider
	}
	if err := ReceiveMulti(ctx, o); err != nil {
		t.Fatal(err)
	}
	if threshold > 0 && !provider.dropped.Load() {
		t.Fatal("native Tailcat data plane was never interrupted")
	}
}

type dropMultiTailcat struct {
	productionTailcatDataTransport
	threshold int64
	read      atomic.Int64
	dropped   atomic.Bool
}

type dropMultiConn struct {
	net.Conn
	parent *dropMultiTailcat
	bundle *tailcatDataBundle
}

func (c *dropMultiConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if c.parent.read.Add(int64(n)) >= c.parent.threshold && c.parent.dropped.CompareAndSwap(false, true) {
		go c.bundle.Close()
	}
	return n, err
}

func (p *dropMultiTailcat) Dial(ctx context.Context, offer string, key []byte, events tailcattransport.PathEvent) (*tailcatDataBundle, error) {
	b, err := p.productionTailcatDataTransport.Dial(ctx, offer, key, events)
	if err != nil {
		return nil, err
	}
	for i, conn := range b.connections {
		b.connections[i] = &dropMultiConn{conn, p, b}
	}
	return b, nil
}

func TestMultiHybridProtocolFailuresNeverBecomeRouteRetries(t *testing.T) {
	for _, err := range []error{tailcattransport.ErrInvalidOffer, comm.ErrMessageTooLarge, message.ErrMessageTooLarge,
		tailcatProtocolError{err: errors.New("bad encrypted status")}, pakeHandshakeError{err: errors.New("bad key confirmation")}, recoveryError{"manifest identity mismatch"}} {
		if !isMultiRouteProtocolError(transferDisconnectError{err: err}) {
			t.Fatalf("protocol error downgraded: %T", err)
		}
	}
}

func TestMultiHybridFallbackPreferenceSurvivesCheckpoint(t *testing.T) {
	t.Chdir(t.TempDir())
	code, err := GenerateMultiCode()
	if err != nil {
		t.Fatal(err)
	}
	cp := grantCheckpoint(t, code, resumeFixture([]byte("file"), "payload"))
	if cp.preferRelay() {
		t.Fatal("new receiver already forced to relay")
	}
	if err := cp.fallbackToRelay(); err != nil {
		t.Fatal(err)
	}
	cp.close()
	cp, err = openResumeCheckpoint(code)
	if err != nil {
		t.Fatal(err)
	}
	defer cp.close()
	if !cp.preferRelay() || cp.token() == "" {
		t.Fatal("route recovery lost authenticated identity")
	}
}

func TestMultiHybridRouteTelemetryAllowlistAndIsolation(t *testing.T) {
	a, b := newReceiverTracker("", "a", 1, time.Now), newReceiverTracker("", "b", 1, time.Now)
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() { a.route("tailcat-direct"); a.route("secret=invitation") })
	}
	wg.Wait()
	if a.snapshot().Transport != "tailcat-direct" || b.snapshot().Transport != "" {
		t.Fatal("route state crossed receiver or accepted unsafe event")
	}
	a.transition(ReceiverFailed, "connection lost")
	a.route("croc-relay")
	if a.snapshot().Transport != "tailcat-direct" {
		t.Fatal("old terminal route mutated")
	}
}

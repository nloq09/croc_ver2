//go:build !croc_no_tailcat && (linux || windows || darwin || freebsd || openbsd)

package tailcattransport

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"tailscale.com/derp/derpserver"
	"tailscale.com/tailcfg"
	"tailscale.com/types/key"
	"tailscale.com/types/logger"
)

func TestLocalPinnedTLSBootstrap(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	d := derpserver.New(key.NewNode(), logger.Discard)
	defer d.Close()
	h := httptest.NewUnstartedServer(derpserver.AddWebSocketSupport(d, derpserver.Handler(d)))
	h.Config.TLSNextProto = make(map[string]func(*http.Server, *tls.Conn, http.Handler))
	h.StartTLS()
	defer h.Close()
	digest := sha256.Sum256(h.Certificate().Raw)
	r := &tailcfg.DERPRegion{RegionID: 1, RegionCode: "private", Nodes: []*tailcfg.DERPNode{{Name: "local", RegionID: 1, HostName: "127.0.0.1", IPv4: "127.0.0.1", IPv6: "none", STUNPort: -1, DERPPort: h.Listener.Addr().(*net.TCPAddr).Port, CertName: "sha256-raw:" + hex.EncodeToString(digest[:])}}}
	config := Config{StreamCount: 1, BootstrapRegion: r}
	l, err := Listen(ctx, bytes.Repeat([]byte{0x17}, 32), config, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	accepted := make(chan *Bundle, 1)
	errs := make(chan error, 1)
	go func() {
		b, err := l.Accept(ctx)
		if err != nil {
			errs <- err
			return
		}
		accepted <- b
	}()
	c, err := Dial(ctx, l.Offer(), bytes.Repeat([]byte{0x17}, 32), config, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	var s *Bundle
	select {
	case s = <-accepted:
	case err = <-errs:
		t.Fatal(err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	defer s.Close()
	go func() { _, err := s.Connections()[0].Write([]byte("private TLS bootstrap")); errs <- err }()
	b := make([]byte, len("private TLS bootstrap"))
	if _, err = io.ReadFull(c.Connections()[0], b); err != nil {
		t.Fatal(err)
	}
	if err = <-errs; err != nil {
		t.Fatal(err)
	}
	t.Logf("verified local TLS DERP + native Tailcat bytes; sender path=%s receiver path=%s", s.Stats().Path, c.Stats().Path)
}

func TestLocalPinnedTLSBootstrapRejectsWrongCertificate(t *testing.T) {
	d := derpserver.New(key.NewNode(), logger.Discard)
	defer d.Close()
	h := httptest.NewTLSServer(derpserver.Handler(d))
	defer h.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	config := Config{StreamCount: 1, BootstrapRegion: &tailcfg.DERPRegion{RegionID: 1, Nodes: []*tailcfg.DERPNode{{
		Name: "local", RegionID: 1, HostName: "127.0.0.1", IPv4: "127.0.0.1", IPv6: "none", STUNPort: -1,
		DERPPort: h.Listener.Addr().(*net.TCPAddr).Port, CertName: "sha256-raw:" + strings.Repeat("00", 32),
	}}}}
	l, err := Listen(ctx, bytes.Repeat([]byte{0x19}, 32), config, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	start := time.Now()
	b, err := Dial(ctx, l.Offer(), bytes.Repeat([]byte{0x19}, 32), config, nil)
	if b != nil {
		b.Close()
	}
	if err == nil || time.Since(start) > 5*time.Second {
		t.Fatal("wrong pinned certificate accepted or cancellation ignored")
	}
}

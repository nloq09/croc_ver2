// A private TLS DERP fixture for transport E2Es. It never binds public addresses.
package main

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/signal"
	"time"

	"tailscale.com/derp/derpserver"
	"tailscale.com/tailcfg"
	"tailscale.com/types/key"
	"tailscale.com/types/logger"
)

func main() {
	output := flag.String("output", "", "path for public region JSON")
	lifetime := flag.Duration("lifetime", 3*time.Minute, "bounded fixture lifetime")
	flag.Parse()
	if *output == "" || *lifetime <= 0 || *lifetime > 10*time.Minute {
		fmt.Fprintln(os.Stderr, "output and lifetime (0..10m) required")
		os.Exit(2)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		fmt.Fprintln(os.Stderr, "fixture listener failed")
		os.Exit(1)
	}
	derp := derpserver.New(key.NewNode(), logger.Discard)
	defer derp.Close()
	server := httptest.NewUnstartedServer(derpserver.AddWebSocketSupport(derp, derpserver.Handler(derp)))
	server.Listener.Close()
	server.Listener = listener
	server.Config.TLSNextProto = make(map[string]func(*http.Server, *tls.Conn, http.Handler))
	server.StartTLS()
	defer server.Close()
	digest := sha256.Sum256(server.Certificate().Raw)
	region := tailcfg.DERPRegion{RegionID: 1, RegionCode: "private-fixture", RegionName: "Private E2E TLS DERP", Nodes: []*tailcfg.DERPNode{{Name: "local", RegionID: 1, HostName: "127.0.0.1", IPv4: "127.0.0.1", IPv6: "none", STUNPort: -1, DERPPort: listener.Addr().(*net.TCPAddr).Port, CertName: "sha256-raw:" + hex.EncodeToString(digest[:])}}}
	b, err := json.MarshalIndent(region, "", "  ")
	if err != nil || os.WriteFile(*output, append(b, '\n'), 0600) != nil {
		fmt.Fprintln(os.Stderr, "fixture region write failed")
		os.Exit(1)
	}
	fmt.Println("private TLS DERP fixture ready (certificate pin enabled)")
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	timer := time.NewTimer(*lifetime)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}

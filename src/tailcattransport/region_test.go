package tailcattransport

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"tailscale.com/tailcfg"
)

func TestSelfHostedRegionBoundsAndTLS(t *testing.T) {
	valid := &tailcfg.DERPRegion{RegionID: 1, Nodes: []*tailcfg.DERPNode{{Name: "relay", RegionID: 1, HostName: "127.0.0.1", CertName: "sha256-raw:" + strings.Repeat("a", 64)}}}
	if err := ValidateRegion(valid); err != nil {
		t.Fatal(err)
	}
	for _, alter := range []func(*tailcfg.DERPRegion){
		func(r *tailcfg.DERPRegion) { r.Nodes[0].InsecureForTests = true },
		func(r *tailcfg.DERPRegion) { r.Nodes[0].CertName = "sha256-raw:invalid" },
		func(r *tailcfg.DERPRegion) { r.Nodes[0].DERPPort = 65536 },
		func(r *tailcfg.DERPRegion) { r.Nodes[0].RegionID = 2 },
		func(r *tailcfg.DERPRegion) { r.Nodes[0].HostName = "x\nsecret" },
		func(r *tailcfg.DERPRegion) { r.Nodes = make([]*tailcfg.DERPNode, 17) },
	} {
		r := valid.Clone()
		alter(r)
		if err := ValidateRegion(r); err == nil {
			t.Fatal("unsafe region accepted")
		}
	}
	name := filepath.Join(t.TempDir(), "region.json")
	for _, content := range []string{strings.Repeat("x", 65537), `{"RegionID":1,"Unknown":true}`, `{} {}`} {
		if err := os.WriteFile(name, []byte(content), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := LoadRegionFile(name); err == nil {
			t.Fatal("malformed region file accepted")
		}
	}
}

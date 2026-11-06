// Package tailcattransport binds croc's authenticated session key to an
// in-process Tailcat data plane.
package tailcattransport

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"tailscale.com/tailcfg"
)

const (
	MinStreamCount = 1
	MaxStreamCount = 16
	MaxOfferSize   = 4 * 1024
	FirstTCPPort   = 40000
)

var (
	ErrUnsupported  = errors.New("Tailcat transport is unavailable on this platform")
	ErrInvalidOffer = errors.New("invalid Tailcat offer")
)

// Config controls the number of parallel TCP streams in a transfer.
type Config struct {
	StreamCount     int
	BootstrapRegion *tailcfg.DERPRegion
}

// Prepared is an opaque, session-independent Tailcat bootstrap selection.
// It deliberately contains no node identity or transfer key material.
type Prepared struct {
	region *tailcfg.DERPRegion
}

// Validate checks that the configured stream count is supported.
func (c Config) Validate() error {
	if c.StreamCount < MinStreamCount || c.StreamCount > MaxStreamCount {
		return fmt.Errorf("Tailcat stream count must be between %d and %d", MinStreamCount, MaxStreamCount)
	}
	if c.BootstrapRegion != nil {
		return ValidateRegion(c.BootstrapRegion)
	}
	return nil
}

// LoadRegionFile reads an explicitly selected self-hosted bootstrap region.
// The region is public routing configuration; it never contains croc keys.
func LoadRegionFile(filename string) (*tailcfg.DERPRegion, error) {
	f, err := os.Open(filename)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, 65537))
	if err != nil {
		return nil, err
	}
	if len(b) > 65536 {
		return nil, errors.New("Tailcat region exceeds 64 KiB")
	}
	var region tailcfg.DERPRegion
	d := json.NewDecoder(strings.NewReader(string(b)))
	d.DisallowUnknownFields()
	if err = d.Decode(&region); err != nil {
		return nil, errors.New("invalid Tailcat region JSON")
	}
	if err = d.Decode(new(any)); err != io.EOF {
		return nil, errors.New("trailing Tailcat region JSON")
	}
	if err = ValidateRegion(&region); err != nil {
		return nil, err
	}
	return &region, nil
}

func ValidateRegion(region *tailcfg.DERPRegion) error {
	if region == nil || region.RegionID <= 0 || len(region.Nodes) == 0 || len(region.Nodes) > 16 {
		return errors.New("Tailcat region requires a positive ID and 1..16 TLS DERP nodes")
	}
	for _, node := range region.Nodes {
		if node == nil || node.RegionID != region.RegionID || node.HostName == "" || len(node.HostName) > 253 || strings.ContainsAny(node.HostName, "/\\\r\n\x00") || node.STUNOnly || node.InsecureForTests || node.DERPPort < 0 || node.DERPPort > 65535 || node.STUNPort < -1 || node.STUNPort > 65535 {
			return errors.New("invalid Tailcat DERP node; TLS verification must remain enabled")
		}
		if pin, ok := strings.CutPrefix(node.CertName, "sha256-raw:"); ok {
			if raw, err := hex.DecodeString(pin); err != nil || len(raw) != 32 {
				return errors.New("invalid DERP TLS certificate SHA-256 pin")
			}
		}
	}
	return nil
}

// PathEvent receives sanitized transport lifecycle and path changes.
type PathEvent func(string)

// BundleStats is a final or point-in-time Tailcat connection summary.
type BundleStats struct {
	Path          string
	StreamCount   int
	SetupDuration time.Duration
	BytesSent     int64
	BytesReceived int64
}

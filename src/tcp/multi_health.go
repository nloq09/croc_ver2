package tcp

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"net"
	"strconv"
	"time"
)

// CheckMultiReadiness verifies the framed protocol on every declared data port,
// then authenticates a short-lived scaled parent on the control port. No
// invitation, manifest or payload is exposed, and no receiver slot is allocated.
func CheckMultiReadiness(ctx context.Context, address, password string, ports []string) error {
	host, controlPort, err := net.SplitHostPort(address)
	if err != nil || host == "" {
		return errors.New("readiness requires an explicit host:control-port")
	}
	if len(ports) == 0 {
		ports = []string{controlPort}
	}
	if len(ports) > 9 {
		return errors.New("readiness accepts at most nine control/data ports")
	}
	seen := make(map[string]bool)
	for _, port := range ports {
		n, err := strconv.Atoi(port)
		if err != nil || n < 1 || n > 65535 || seen[port] {
			return errors.New("invalid or duplicate readiness port")
		}
		seen[port] = true
		if _, err := MeasureServerLatencyContext(ctx, net.JoinHostPort(host, port), time.Second); err != nil {
			return errors.New("relay protocol readiness failed on a configured port")
		}
	}
	var id [32]byte
	if _, err = rand.Read(id[:]); err != nil {
		return err
	}
	parent, err := CreateMultiScaled(ctx, address, password, hex.EncodeToString(id[:]), 1)
	if err != nil {
		return errors.New("multi readiness authentication/capability failed; check relay password and upgrade relay")
	}
	parent.Close()
	return nil
}

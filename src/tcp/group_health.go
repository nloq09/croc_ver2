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

// CheckGroupReadiness verifies the framed protocol on each declared port and
// authenticates a short-lived group owner on the control port.
func CheckGroupReadiness(ctx context.Context, address, password string, ports []string) error {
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
	group, err := CreateDistributionGroup(ctx, address, password, hex.EncodeToString(id[:]), 2)
	if err != nil {
		return errors.New("group readiness authentication or room capability failed; check relay password and build")
	}
	group.Close()
	return nil
}

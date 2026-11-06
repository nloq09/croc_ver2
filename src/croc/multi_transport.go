package croc

import (
	"errors"
	"time"

	"github.com/schollz/croc/v11/src/comm"
	"github.com/schollz/croc/v11/src/message"
	"github.com/schollz/croc/v11/src/tailcattransport"
)

const multiHybridFeature = "multi-hybrid-v1"

type multiRouteDisconnect struct{ err error }

func (e multiRouteDisconnect) Error() string {
	return "multi Tailcat connection lost; recovering over croc relay"
}
func (e multiRouteDisconnect) Unwrap() error { return e.err }

func isMultiRouteProtocolError(err error) bool {
	var protocol tailcatProtocolError
	var pake pakeHandshakeError
	var recovery recoveryError
	return errors.Is(err, tailcattransport.ErrInvalidOffer) || errors.Is(err, comm.ErrMessageTooLarge) || errors.Is(err, message.ErrMessageTooLarge) || errors.As(err, &protocol) || errors.As(err, &pake) || errors.As(err, &recovery)
}

func (c *Client) activateMultiRecoveryTransport(attempt *transferAttemptState) error {
	if c.Options.IsSender && c.Options.multiRecovery.forceRelay {
		if c.Options.Transport != TransportAuto {
			return recoveryError{"relay recovery forbidden by strict transport policy"}
		}
		if err := message.Send(c.connection(0), c.Key, message.Message{Type: message.TypeTransportSelect, Message: string(TransportRelay)}); err != nil {
			return err
		}
		return c.activateRelayDataChannels(attempt)
	}
	return c.activateSecureChannel(attempt)
}

func (c *Client) updateMultiTailcatRoute(path string) {
	if c.selectedDataTransport.Load() != selectedTransportTailcat {
		return
	}
	switch path {
	case "direct":
		c.Options.multiProgress.route("tailcat-direct")
	case "derp":
		c.Options.multiProgress.route("tailcat-derp")
	default:
		c.Options.multiProgress.route("tailcat-connecting")
	}
}

func (c *Client) multiRelayDelay() time.Duration { return 5 * time.Second }

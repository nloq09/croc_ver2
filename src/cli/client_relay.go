package cli

import (
	"errors"

	"github.com/schollz/croc/v11/internal/cli"
	"github.com/schollz/croc/v11/src/codephrase"
	"github.com/schollz/croc/v11/src/publicrelay"
)

// Pin one ordinary relay for the whole invitation, before deriving child rooms.
// No synthetic file probes, public multi extensions or hidden relay switching.
func resolveClientRelay(c *cli.Context, invitation string) error {
	if c.IsSet("relay") {
		return nil
	}
	pool := publicrelay.Relays()
	index, err := codephrase.RelayIndex(invitation, len(pool))
	if err != nil {
		return err
	}
	for _, scope := range c.Lineage() {
		if err := scope.Set("relay", pool[index]); err == nil {
			return nil
		}
	}
	return errors.New("relay setting unavailable")
}

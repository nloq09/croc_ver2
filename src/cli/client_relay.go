package cli

import "github.com/schollz/croc/v11/internal/cli"

const defaultGroupRelay = "127.0.0.1:9009"

// Group commands default to a relay that supports group rooms. The global
// relay flag and CROC_RELAY both count as explicit overrides.
func groupRelayAddress(c *cli.Context) string {
	if c.IsSet("relay") {
		return c.String("relay")
	}
	return defaultGroupRelay
}

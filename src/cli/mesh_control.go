package cli

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/schollz/croc/v11/internal/cli"
	"github.com/schollz/croc/v11/src/mesh"
	"github.com/schollz/croc/v11/src/meshcontrol"
)

func meshControlCommand() *cli.Command {
	return &cli.Command{Name: "mesh-control", Usage: "experimental sender-authorized peer discovery and pairwise heartbeat; relay-only, no file sharing", Flags: []cli.Flag{
		&cli.StringFlag{Name: "listen", Usage: "sender authority: hash this regular file into a new phase01 manifest; no file bytes are sent"},
		&cli.IntFlag{Name: "max-peers", Value: 5, Usage: "maximum control participants (1..5)"},
		&cli.BoolFlag{Name: "seed", Usage: "explicitly consent to future seeding permission; this phase exchanges metadata only"},
		&cli.DurationFlag{Name: "duration", Value: 30 * time.Second, Usage: "bounded control demo lifetime (1s..90s)"},
		&cli.IntFlag{Name: "expect-peers", Usage: "require this many confirmed links with authenticated heartbeat and metadata before exit"},
		&cli.DurationFlag{Name: "stop-seed-after", Usage: "revoke this participant's seed permission while keeping membership"},
	}, Action: runMeshControl}
}
func runMeshControl(c *cli.Context) error {
	switch strings.ToLower(strings.TrimSpace(os.Getenv("LOGGER"))) {
	case "", "info", "warn", "error":
	default:
		return errors.New("mesh-control disallows verbose LOGGER configuration")
	}
	if !c.IsSet("relay") {
		return errors.New("mesh-control requires explicit self-hosted --relay")
	}
	if c.Bool("debug") || c.Bool("quiet") || c.Bool("local") || c.String("ip") != "" {
		return errors.New("mesh-control requires relay-only mode without debug, quiet, local or ip")
	}
	setDebugLevel(c)
	maxPeers := c.Int("max-peers")
	duration := c.Duration("duration")
	expect := c.Int("expect-peers")
	stopSeed := c.Duration("stop-seed-after")
	if maxPeers < 1 || maxPeers > 5 || duration < time.Second || duration > 90*time.Second || expect < 0 || expect >= maxPeers || stopSeed < 0 || stopSeed >= duration {
		return errors.New("invalid mesh-control limits: peers 1..5, duration 1s..90s, expect-peers 0..max-1, stop-seed-after below duration")
	}
	if c.Args().Len() != 0 {
		return errors.New("mesh-control reads its m2 invitation from CROC_SECRET; no positional invitation")
	}
	if stopSeed > 0 && !c.Bool("seed") {
		return errors.New("stop-seed-after requires explicit --seed")
	}
	if c.String("listen") != "" && (c.Bool("seed") || expect > 0 || stopSeed > 0) {
		return errors.New("sender authority cannot use receiver seed/expect options")
	}
	code := os.Getenv("CROC_SECRET")
	if code == "" && c.String("listen") != "" {
		var e error
		code, e = meshcontrol.NewInvitation()
		if e != nil {
			return e
		}
	}
	o := meshcontrol.Options{Relay: c.String("relay"), Password: determinePass(c), Invitation: code, Config: meshcontrol.Config{MaxPeers: maxPeers}}
	ctx, cancel := context.WithTimeout(c.Context, duration)
	defer cancel()
	if c.String("listen") != "" {
		swarm, e := mesh.NewSwarmID()
		if e != nil {
			return e
		}
		m, e := mesh.Build(ctx, swarm, []mesh.SourceFile{{Path: filepath.Base(c.String("listen")), SourcePath: c.String("listen")}}, nil)
		if e != nil {
			return errors.New("mesh-control source manifest rejected")
		}
		pub, key, e := ed25519.GenerateKey(rand.Reader)
		if e != nil {
			return e
		}
		envelope, e := mesh.Sign(m, key)
		clear(key)
		if e != nil {
			return e
		}
		trusted, e := mesh.Authenticate(envelope, pub)
		if e != nil {
			return e
		}
		authority, e := meshcontrol.Listen(ctx, o, trusted)
		if e != nil {
			return e
		}
		defer authority.Close()
		// This is an explicit invitation display, never repeated in status logs.
		fmt.Fprintln(os.Stdout, "Mesh control ready:", code)
		select {
		case <-ctx.Done():
		case <-authority.Done():
			if ctx.Err() == nil {
				return errors.New("mesh control coordinator disconnected")
			}
		}
		if c.Context.Err() != nil {
			return c.Context.Err()
		}
		return nil
	}
	node, e := meshcontrol.Join(ctx, o, c.Bool("seed"))
	if e != nil {
		return e
	}
	defer node.Leave()
	fmt.Fprintln(os.Stdout, "Mesh control admitted (relay-only; metadata only)")
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	var revoke <-chan time.Time
	var revokeTimer *time.Timer
	if stopSeed > 0 {
		revokeTimer = time.NewTimer(stopSeed)
		defer revokeTimer.Stop()
		revoke = revokeTimer.C
	}
	proved := expect == 0
	observe := func() {
		s := node.Snapshot()
		fmt.Fprintf(os.Stdout, "mesh_control peers=%d links=%d pings=%d metadata=%d seed=%t failures=%d\n", s.Peers, s.ConnectedLinks, s.AuthenticatedPings, s.AuthenticatedMetadata, s.Seed, s.LinkFailures)
		if s.ConnectedLinks >= expect && s.AuthenticatedPings >= uint64(expect) && s.AuthenticatedMetadata >= uint64(expect) {
			proved = true
		}
	}
	for {
		select {
		case <-tick.C:
			observe()
		case <-revoke:
			revoke = nil
			if e = node.RevokeSeed(); e != nil {
				return e
			}
			fmt.Fprintln(os.Stdout, "Mesh seed permission revoked; membership retained")
		case <-ctx.Done():
			observe()
			if c.Context.Err() != nil {
				return c.Context.Err()
			}
			if !proved {
				return errors.New("mesh control did not confirm expected peer heartbeats and metadata")
			}
			return nil
		case <-node.Done():
			if ctx.Err() != nil {
				observe()
				if !proved {
					return errors.New("mesh control did not confirm expected peers")
				}
				return nil
			}
			return errors.New("mesh control membership disconnected")
		}
	}
}

package cli

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/schollz/croc/v11/internal/cli"
	"github.com/schollz/croc/v11/src/codephrase"
	"github.com/schollz/croc/v11/src/croc"
	"github.com/schollz/croc/v11/src/mesh"
	"github.com/schollz/croc/v11/src/meshcontrol"
	"github.com/schollz/croc/v11/src/meshexchange"
)

func meshTransferCommand() *cli.Command {
	return &cli.Command{Name: "mesh-transfer", Usage: "verified peer chunk exchange in one room on an upgraded croc relay", Flags: []cli.Flag{
		&cli.StringFlag{Name: "listen", Usage: "sender: share one regular file (32 MiB, or 2 GiB with --scalable)"},
		&cli.StringFlag{Name: "out", Value: ".", Usage: "receiver destination directory; existing files are never replaced"},
		&cli.BoolFlag{Name: "seed", Hidden: true},
		&cli.IntFlag{Name: "max-peers", Aliases: []string{"mesh-max-peers"}, Value: 5, Usage: "sender room capacity; transfer starts with the first receiver (up to 10, or 20 with --scalable)"},
		&cli.BoolFlag{Name: "scalable", Usage: "experimental m4/mesh-chunks-v2: up to 2 GiB and 20 receivers"},
		&cli.BoolFlag{Name: "mesh-relay-only", Value: true, Usage: "use the relay group room for peer traffic; disabling is unsupported"},
		&cli.BoolFlag{Name: "metrics", Value: true, Usage: "emit redacted aggregate JSON status"},
		&cli.IntFlag{Name: "seed-concurrency", Value: 2, Usage: "bounded seed workers per link,1..4"},
		&cli.BoolFlag{Name: "resume", Value: true, Usage: "receiver: automatically reuse verified chunks from earlier attempts; --resume=false disables resume"},
		&cli.BoolFlag{Name: "continue-peers", Usage: "receiver: continue on existing authorized peer links until their signed tickets expire if source disconnects"},
		&cli.StringFlag{Name: "max-upload-rate", Value: "1MiB/s", Usage: "aggregate seed payload ceiling shared by all links; 0 unlimited"},
		&cli.StringFlag{Name: "per-link-upload-rate", Value: "0", Usage: "optional payload ceiling per mesh link; uses native multi scheduler"},
		&cli.IntFlag{Name: "inflight", Value: 2, Usage: "outstanding chunk requests per peer, 1..4"},
		&cli.DurationFlag{Name: "request-timeout", Value: 2 * time.Second, Usage: "chunk deadline before reassignment, 100ms..10s"},
		&cli.DurationFlag{Name: "peer-grace", Usage: "optional initial peer-discovery window before requesting from sender, 0..10s"},
		&cli.DurationFlag{Name: "duration", Value: 60 * time.Second, Usage: "session deadline: 1s..90s legacy, up to 30m scalable; receivers share verified chunks while connected"},
	}, Action: runMeshTransfer}
}

func runMeshTransfer(c *cli.Context) error {
	code := os.Getenv("CROC_SECRET")
	if strings.HasPrefix(code, "a1-") {
		return codephrase.ErrRetiredAutoCode
	}
	switch strings.ToLower(strings.TrimSpace(os.Getenv("LOGGER"))) {
	case "", "info", "warn", "error":
	default:
		return errors.New("mesh-transfer disallows verbose LOGGER configuration")
	}
	if c.Bool("debug") || c.Bool("quiet") || c.Bool("local") || c.String("ip") != "" {
		return errors.New("mesh-transfer requires relay-only mode without debug, quiet, local or ip")
	}
	setDebugLevel(c)
	isSender := c.String("listen") != ""
	duration := c.Duration("duration")
	maxPeers := c.Int("max-peers")
	scalable := c.Bool("scalable") || strings.HasPrefix(code, "m4-")
	limit, durationLimit := 10, 90*time.Second
	if scalable {
		limit, durationLimit = 20, 30*time.Minute
	}
	if !isSender && !c.IsSet("max-peers") {
		maxPeers = limit
	}
	if !c.Bool("mesh-relay-only") {
		return errors.New("mesh peer direct/DERP transport is not implemented; use --mesh-relay-only")
	}
	if duration < time.Second || duration > durationLimit || maxPeers < 1 || maxPeers > limit || c.Args().Len() != 0 {
		return fmt.Errorf("invalid mesh-transfer limits: duration 1s..%s, max-peers 1..%d; invitation is environment-only", durationLimit, limit)
	}
	if c.IsSet("seed") && !c.Bool("seed") {
		return errors.New("mesh-transfer receivers always share verified chunks while connected")
	}
	if isSender && (c.Bool("seed") || c.IsSet("resume") || c.Bool("continue-peers")) {
		return errors.New("sender cannot use receiver seed, resume or continue-peers options")
	}
	config := meshexchange.Config{Scalable: scalable, SeedConcurrency: c.Int("seed-concurrency"), Inflight: c.Int("inflight"), RequestTimeout: c.Duration("request-timeout"), PeerGrace: c.Duration("peer-grace"), Endgame: true}
	if _, err := meshexchange.NewChunkScheduler(0, config.Inflight, config.RequestTimeout, config.PeerGrace, config.Endgame); err != nil {
		return err
	}
	var err error
	if code == "" && isSender {
		if scalable {
			code, err = meshcontrol.NewScaleInvitation()
		} else {
			code, err = meshcontrol.NewChunkInvitation()
		}
		if err != nil {
			return err
		}
	}
	if !(strings.HasPrefix(code, "m3-") && !scalable || strings.HasPrefix(code, "m4-") && scalable) {
		return errors.New("mesh-transfer requires an upgraded m3 invitation or scalable m4 invitation from CROC_SECRET")
	}
	ctx, cancel := context.WithTimeout(c.Context, duration)
	defer cancel()
	totalRate, err := croc.ParseMultiUploadRate(c.String("max-upload-rate"))
	if err != nil {
		return err
	}
	perRate, err := croc.ParseMultiUploadRate(c.String("per-link-upload-rate"))
	if err != nil {
		return err
	}
	if legacyRate := c.String("throttleUpload"); legacyRate != "" {
		legacy, err := croc.ParseMultiUploadRate(legacyRate)
		if err != nil {
			return err
		}
		if legacy > 0 && (perRate == 0 || legacy < perRate) {
			perRate = legacy
		}
	}
	if config.SeedConcurrency < 1 || config.SeedConcurrency > 4 {
		return errors.New("seed-concurrency must be1..4")
	}
	budget, err := croc.NewMeshUploadBudget(ctx, maxPeers, config.Inflight, totalRate, perRate)
	if err != nil {
		return err
	}
	defer budget.Close()
	config.Upload, config.ReleaseUpload = budget.Acquire, budget.ReleaseLink
	if !isSender && c.Bool("resume") {
		config.AutoResume = true
		config.ResumeSecret = code
	}
	controlConfig := meshcontrol.Config{MaxPeers: maxPeers}
	if scalable {
		controlConfig.PeerDegree = 4
		controlConfig.LeaseTTL = 30 * time.Minute
	}
	options := meshcontrol.Options{Relay: groupRelayAddress(c), Password: determinePass(c), Invitation: code, Config: controlConfig, ContinuePeers: c.Bool("continue-peers")}
	printStats := func(role string, e *meshexchange.Endpoint) {
		if !c.Bool("metrics") {
			return
		}
		wire, _ := json.Marshal(struct {
			Role  string             `json:"role"`
			Stats meshexchange.Stats `json:"stats"`
		}{role, e.Snapshot()})
		fmt.Println("mesh_transfer", string(wire))
	}
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	if isSender {
		swarm, err := mesh.NewSwarmID()
		if err != nil {
			return err
		}
		m, err := mesh.Build(ctx, swarm, []mesh.SourceFile{{Path: filepath.Base(c.String("listen")), SourcePath: c.String("listen")}}, nil)
		if err != nil {
			return errors.New("mesh source manifest rejected")
		}
		pub, key, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			return err
		}
		envelope, err := mesh.Sign(m, key)
		clear(key)
		if err != nil {
			return err
		}
		trusted, err := mesh.Authenticate(envelope, pub)
		if err != nil {
			return err
		}
		endpoint, err := meshexchange.NewSource(ctx, envelope, c.String("listen"), config)
		if err != nil {
			return err
		}
		defer endpoint.Close()
		defer printStats("sender", endpoint)
		options.Chunks = endpoint
		authority, err := meshcontrol.Listen(ctx, options, trusted)
		if err != nil {
			return err
		}
		defer authority.Close()
		fmt.Println("Mesh transfer ready:", code)
		for {
			select {
			case <-ticker.C:
				printStats("sender", endpoint)
			case <-ctx.Done():
				if c.Context.Err() != nil {
					return c.Context.Err()
				}
				return nil
			case <-authority.Done():
				if ctx.Err() != nil {
					return nil
				}
				return errors.New("mesh sender authority disconnected")
			}
		}
	}
	if err = os.MkdirAll(c.String("out"), 0700); err != nil {
		return err
	}
	endpoint, err := meshexchange.NewReceiver(ctx, c.String("out"), config)
	if err != nil {
		return err
	}
	defer endpoint.Close()
	defer printStats("receiver", endpoint)
	options.Chunks = endpoint
	node, err := meshcontrol.Join(ctx, options, true)
	if err != nil {
		return err
	}
	defer node.Leave()
	fmt.Println("Mesh transfer admitted; sender-authenticated manifest pinned")
	done := endpoint.Done()
	complete := false
	for {
		select {
		case <-ticker.C:
			printStats("receiver", endpoint)
		case <-done:
			if err = endpoint.Err(); err != nil {
				return err
			}
			complete = true
			done = nil
			printStats("receiver", endpoint)
			fmt.Println("Mesh file verified and published (SHA256 matched); sharing verified chunks while connected")
		case <-node.Done():
			if complete {
				return nil
			}
			if err = node.Err(); err != nil {
				return err
			}
			if err = endpoint.Err(); err != nil {
				return err
			}
			if c.Bool("continue-peers") {
				return meshexchange.ErrInsufficientAvailability
			}
			return errors.New("mesh membership disconnected before file verification")
		case <-ctx.Done():
			if c.Context.Err() != nil {
				return c.Context.Err()
			}
			if !complete {
				return errors.New("mesh transfer deadline before verification")
			}
			return nil
		}
	}
}

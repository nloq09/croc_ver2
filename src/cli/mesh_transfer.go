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
	"github.com/schollz/croc/v11/src/croc"
	log "github.com/schollz/croc/v11/src/logger"
	"github.com/schollz/croc/v11/src/mesh"
	"github.com/schollz/croc/v11/src/meshcontrol"
	"github.com/schollz/croc/v11/src/meshexchange"
)

func meshTransferCommand() *cli.Command {
	return &cli.Command{Name: "mesh-transfer", Usage: "send one file to multiple receivers through a relay", Flags: []cli.Flag{
		&cli.StringFlag{Name: "listen", Usage: "sender: share one regular file (32 MiB, or 2 GiB with --scalable)"},
		&cli.StringFlag{Name: "out", Value: ".", Usage: "receiver destination directory; existing files are never replaced"},
		&cli.IntFlag{Name: "max-peers", Aliases: []string{"mesh-max-peers"}, Value: 5, Usage: "room capacity; transfer starts with the first receiver (up to 10, or 20 with --scalable)"},
		&cli.BoolFlag{Name: "scalable", Usage: "support up to 2 GiB and 20 receivers"},
		&cli.BoolFlag{Name: "metrics", Value: true, Usage: "emit redacted aggregate JSON status"},
		&cli.IntFlag{Name: "seed-concurrency", Value: 2, Usage: "sender upload workers per receiver, 1..4"},
		&cli.BoolFlag{Name: "resume", Value: true, Usage: "receiver: automatically reuse verified chunks from earlier attempts; --resume=false disables resume"},
		&cli.StringFlag{Name: "max-upload-rate", Value: "1MiB/s", Usage: "total payload upload ceiling; 0 unlimited"},
		&cli.StringFlag{Name: "per-link-upload-rate", Value: "0", Usage: "payload upload ceiling per receiver; 0 unlimited"},
		&cli.IntFlag{Name: "inflight", Value: 2, Usage: "outstanding chunk requests per link, 1..4"},
		&cli.DurationFlag{Name: "request-timeout", Value: 2 * time.Second, Usage: "chunk deadline before reassignment, 100ms..10s"},
		&cli.DurationFlag{Name: "duration", Value: 60 * time.Second, Usage: "session deadline, 1s..90s or up to 30m with a scalable invitation"},
	}, Action: runMeshTransfer}
}

func runMeshTransfer(c *cli.Context) error {
	code := os.Getenv("CROC_SECRET")
	switch strings.ToLower(strings.TrimSpace(os.Getenv("LOGGER"))) {
	case "", "info", "warn", "error":
	default:
		return errors.New("mesh-transfer disallows verbose LOGGER configuration")
	}
	if c.Bool("debug") {
		return errors.New("mesh-transfer disallows debug logging")
	}
	log.SetLevel("info")
	isSender := c.String("listen") != ""
	duration := c.Duration("duration")
	maxPeers := c.Int("max-peers")
	scalable := c.Bool("scalable") || strings.HasPrefix(code, meshcontrol.ScalableDistributionPrefix)
	limit, durationLimit := 10, 90*time.Second
	if scalable {
		limit, durationLimit = 20, 30*time.Minute
	}
	if !isSender && !c.IsSet("max-peers") {
		maxPeers = limit
	}
	minPeers := 1
	if isSender {
		minPeers = 2
	}
	if duration < time.Second || duration > durationLimit || maxPeers < minPeers || maxPeers > limit || c.Args().Len() != 0 {
		return fmt.Errorf("invalid mesh-transfer limits: duration 1s..%s, max-peers %d..%d; invitation is environment-only", durationLimit, minPeers, limit)
	}
	if isSender && c.IsSet("resume") {
		return errors.New("--resume is a receiver option")
	}
	config := meshexchange.Config{Scalable: scalable, SeedConcurrency: c.Int("seed-concurrency"), Inflight: c.Int("inflight"), RequestTimeout: c.Duration("request-timeout"), Endgame: true}
	if _, err := meshexchange.NewChunkScheduler(0, config.Inflight, config.RequestTimeout, 0, config.Endgame); err != nil {
		return err
	}
	var err error
	if code == "" && isSender {
		code, err = meshcontrol.NewDistributionInvitation(scalable)
		if err != nil {
			return err
		}
	}
	prefix := meshcontrol.DistributionPrefix
	if scalable {
		prefix = meshcontrol.ScalableDistributionPrefix
	}
	if !strings.HasPrefix(code, prefix) {
		return errors.New("mesh-transfer requires a g1- or scalable g2- group invitation in CROC_SECRET")
	}
	ctx, cancel := context.WithTimeout(c.Context, duration)
	defer cancel()
	if config.SeedConcurrency < 1 || config.SeedConcurrency > 4 {
		return errors.New("seed-concurrency must be 1..4")
	}
	if !isSender && c.Bool("resume") {
		config.AutoResume = true
		config.ResumeSecret = code
	}
	controlConfig := meshcontrol.Config{MaxPeers: maxPeers}
	if scalable {
		controlConfig.LeaseTTL = 30 * time.Minute
	}
	options := meshcontrol.Options{Relay: c.String("relay"), Password: determinePass(c), Invitation: code, Config: controlConfig}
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
		budget, err := croc.NewMeshUploadBudget(ctx, maxPeers, config.Inflight, totalRate, perRate)
		if err != nil {
			return err
		}
		defer budget.Close()
		config.Upload, config.ReleaseUpload = budget.Acquire, budget.ReleaseLink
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
	node, err := meshcontrol.Join(ctx, options, false)
	if err != nil {
		return err
	}
	defer node.Leave()
	fmt.Println("Mesh transfer admitted. Sender manifest authenticated.")
receiving:
	for {
		select {
		case <-ticker.C:
			printStats("receiver", endpoint)
		case <-endpoint.Done():
			break receiving
		case <-node.Done():
			break receiving
		case <-ctx.Done():
			break receiving
		}
	}
	select {
	case <-endpoint.Done():
		if err := endpoint.Err(); err != nil {
			return err
		}
		fmt.Println("Mesh file verified and published (SHA256 matched)")
		return nil
	default:
	}
	if c.Context.Err() != nil {
		return c.Context.Err()
	}
	if err := node.Err(); err != nil {
		return err
	}
	if ctx.Err() != nil {
		return errors.New("mesh transfer deadline before verification")
	}
	return errors.New("mesh membership disconnected before file verification")
}

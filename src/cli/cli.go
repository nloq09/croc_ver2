package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/schollz/croc/v11/internal/cli"
	log "github.com/schollz/croc/v11/src/logger"
	"github.com/schollz/croc/v11/src/models"
	"github.com/schollz/croc/v11/src/publicrelay"
	"github.com/schollz/croc/v11/src/tcp"
	buildversion "github.com/schollz/croc/v11/src/version"
)

// Version specifies the version
var Version = buildversion.Value

// Run will run the command line program
func Run() (err error) {
	return RunContext(context.Background())
}

// RunContext runs the command line program and propagates cancellation to
// context-aware commands such as croc ssh.
func RunContext(ctx context.Context) (err error) {
	// use all of the processors
	runtime.GOMAXPROCS(runtime.NumCPU())

	err = newApp().RunContext(ctx, os.Args)
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	return err
}

func newApp() *cli.App {
	app := cli.NewApp()
	app.Name = "croc"
	app.Version = Version
	app.Compiled = time.Now()
	app.Usage = "securely send a file to multiple receivers through a relay"
	app.UsageText = "croc [GLOBAL OPTIONS] COMMAND [COMMAND OPTIONS]"
	app.Commands = []*cli.Command{
		meshTransferCommand(),
		{
			Name: "relay-check", Usage: "verify self-hosted relay protocol, ports, group room support and password",
			Flags: []cli.Flag{&cli.StringFlag{Name: "ports", Usage: "comma-separated control/data ports; defaults to control port"}, &cli.DurationFlag{Name: "timeout", Value: 8 * time.Second, Usage: "overall readiness deadline (1s..30s)"}},
			Action: func(c *cli.Context) error {
				if c.Duration("timeout") < time.Second || c.Duration("timeout") > 30*time.Second {
					return errors.New("readiness timeout must be 1s..30s")
				}
				ctx, cancel := context.WithTimeout(c.Context, c.Duration("timeout"))
				defer cancel()
				if err := tcp.CheckGroupReadiness(ctx, c.String("relay"), determinePass(c), parseRelayPorts(c.String("ports"))); err != nil {
					return err
				}
				fmt.Fprintln(os.Stdout, "relay ready: croc protocol, group room support and password verified")
				return nil
			},
		},
		{
			Name:        "update",
			Aliases:     []string{"upgrade"},
			Usage:       "prepare croc-update to install the latest croc release",
			Description: "install or update the adjacent croc-update utility, then print the command to update croc; package-managed installs use their package manager",
			Flags: []cli.Flag{
				&cli.BoolFlag{Name: "check", Usage: "check for a newer release without installing it"},
				&cli.BoolFlag{Name: "yes", Usage: "install the updater without confirmation (OS authentication may still be required)"},
				&cli.BoolFlag{Name: "register-installer", Hidden: true},
				&cli.StringFlag{Name: "internal-install-version", Hidden: true},
			},
			HelpName: "croc update",
			Action:   updateCommand,
		},
		{
			Name:        "relay",
			Usage:       "start your own relay (optional)",
			Description: "start relay",
			HelpName:    "croc relay",
			Action:      relay,
			Flags: []cli.Flag{
				&cli.StringFlag{Name: "host", Usage: "host of the relay"},
				&cli.StringFlag{Name: "ports", Value: "9009,9010,9011,9012,9013", Usage: "ports of the relay", EnvVars: []string{"CROC_PORTS"}},
				&cli.IntFlag{Name: "port", Value: 9009, Usage: "base port for the relay", EnvVars: []string{"CROC_PORT"}},
				&cli.IntFlag{Name: "transfers", Value: 5, Usage: "number of ports to use for relay"},
				&cli.IntFlag{Name: "max-rooms-open", Value: tcp.DEFAULT_MAX_ROOMS_OPEN, Usage: "maximum waiting rooms per relay port", EnvVars: []string{"CROC_MAX_ROOMS_OPEN"}},
				&cli.DurationFlag{Name: "room-ttl", Value: tcp.DEFAULT_ROOM_TTL, Usage: "maximum relay room lifetime", EnvVars: []string{"CROC_ROOM_TTL"}},
				&cli.DurationFlag{Name: "room-cleanup-interval", Value: tcp.DEFAULT_ROOM_CLEANUP_INTERVAL, Usage: "interval between relay room expiration checks", EnvVars: []string{"CROC_ROOM_CLEANUP_INTERVAL"}},
				&cli.IntFlag{Name: "max-pending-handshakes", Value: tcp.DEFAULT_MAX_PENDING_HANDSHAKES, Usage: "maximum incomplete handshakes per relay port", EnvVars: []string{"CROC_MAX_PENDING_HANDSHAKES"}},
				&cli.IntFlag{Name: "max-connections", Value: tcp.DefaultMaxConnections, Usage: "maximum live sockets per relay port, including established pairs", EnvVars: []string{"CROC_MAX_CONNECTIONS"}},
				&cli.IntFlag{Name: "max-pending-handshakes-per-source", Value: tcp.DEFAULT_MAX_PENDING_HANDSHAKES_PER_SOURCE, Usage: "maximum incomplete handshakes per source IP per relay port", EnvVars: []string{"CROC_MAX_PENDING_HANDSHAKES_PER_SOURCE"}},
				&cli.DurationFlag{Name: "first-message-timeout", Value: tcp.DEFAULT_FIRST_MESSAGE_TIMEOUT, Usage: "maximum time from accepting a connection to its first complete protocol message", EnvVars: []string{"CROC_FIRST_MESSAGE_TIMEOUT"}},
				&cli.DurationFlag{Name: "handshake-timeout", Value: tcp.DEFAULT_HANDSHAKE_TIMEOUT, Usage: "maximum time for an initial relay handshake", EnvVars: []string{"CROC_HANDSHAKE_TIMEOUT"}},
				&cli.BoolFlag{Name: "metrics", Usage: "emit aggregate relay TCP byte/connection counters without identifiers"},
				&cli.IntFlag{Name: "source-join-limit", Value: tcp.DEFAULT_SOURCE_JOIN_LIMIT, Usage: "maximum room joins per source IP in the admission window", EnvVars: []string{"CROC_SOURCE_JOIN_LIMIT"}},
				&cli.IntFlag{Name: "room-join-limit", Value: tcp.DEFAULT_ROOM_JOIN_LIMIT, Usage: "maximum joins per room in the admission window", EnvVars: []string{"CROC_ROOM_JOIN_LIMIT"}},
				&cli.DurationFlag{Name: "join-limit-window", Value: tcp.DEFAULT_JOIN_LIMIT_WINDOW, Usage: "sliding window for relay admission limits", EnvVars: []string{"CROC_JOIN_LIMIT_WINDOW"}},
			},
		},
		{
			Name:   "generate-fish-completion",
			Usage:  "generate fish completion and output to stdout",
			Hidden: true,
			Action: func(ctx *cli.Context) error {
				completion, err := ctx.App.ToFishCompletion()
				if err != nil {
					return err
				}
				fmt.Print(completion)
				return nil
			},
		},
	}
	app.Flags = []cli.Flag{
		&cli.BoolFlag{Name: "debug", Usage: "enable relay debug logging"},
		&cli.StringFlag{Name: "relay", Value: "127.0.0.1:9009", Usage: "address of the group relay", EnvVars: []string{"CROC_RELAY"}},
		&cli.StringFlag{Name: "pass", Value: models.DEFAULT_PASSPHRASE, Usage: "password or password file for the relay", EnvVars: []string{"CROC_PASS"}},
		&cli.StringFlag{Name: "throttleUpload", Usage: "throttle the upload speed per receiver, e.g. 500k"},
	}
	app.EnableBashCompletion = true
	app.Action = func(c *cli.Context) error {
		switch c.Args().First() {
		case "serve":
			return errors.New("the web server has moved to the standalone croc-web binary")
		case "send", "store", "ssh", "mesh-control", "auto-transfer":
			return fmt.Errorf("%s was retired; use mesh-transfer for group sending", c.Args().First())
		}
		if c.Args().Present() || os.Getenv("CROC_SECRET") != "" || os.Getenv("CROC_STORE_TOKEN") != "" {
			return errors.New("group transfer requires mesh-transfer and a g1- or g2- invitation in CROC_SECRET")
		}
		return cli.ShowAppHelp(c)
	}

	return app
}

func determinePass(c *cli.Context) (pass string) {
	pass = c.String("pass")
	b, err := os.ReadFile(pass)
	if err == nil {
		pass = string(b)
	}
	pass = strings.TrimSpace(pass)
	return
}

func parseRelayPorts(portsFlag string) []string {
	var ports []string
	for p := range strings.SplitSeq(portsFlag, ",") {
		if p = strings.TrimSpace(p); p != "" {
			ports = append(ports, p)
		}
	}
	return ports
}

func relay(c *cli.Context) (err error) {
	log.Infof("starting croc relay version %v", Version)
	maxRoomsOpen := c.Int("max-rooms-open")
	maxConnections := c.Int("max-connections")
	if maxConnections <= 0 {
		return errors.New("--max-connections must be positive")
	}
	if maxRoomsOpen <= 0 {
		return fmt.Errorf("--max-rooms-open must be positive")
	}
	roomTTL := c.Duration("room-ttl")
	if roomTTL <= 0 {
		return errors.New("--room-ttl must be positive")
	}
	roomCleanupInterval := c.Duration("room-cleanup-interval")
	if roomCleanupInterval <= 0 {
		return errors.New("--room-cleanup-interval must be positive")
	}
	maxPendingHandshakes := c.Int("max-pending-handshakes")
	if maxPendingHandshakes <= 0 {
		return fmt.Errorf("--max-pending-handshakes must be positive")
	}
	maxPendingHandshakesPerSource := c.Int("max-pending-handshakes-per-source")
	if maxPendingHandshakesPerSource <= 0 {
		return fmt.Errorf("--max-pending-handshakes-per-source must be positive")
	}
	firstMessageTimeout := c.Duration("first-message-timeout")
	if firstMessageTimeout <= 0 {
		return fmt.Errorf("--first-message-timeout must be positive")
	}
	handshakeTimeout := c.Duration("handshake-timeout")
	if handshakeTimeout <= 0 {
		return fmt.Errorf("--handshake-timeout must be positive")
	}
	sourceJoinLimit := c.Int("source-join-limit")
	if sourceJoinLimit <= 0 {
		return fmt.Errorf("--source-join-limit must be positive")
	}
	roomJoinLimit := c.Int("room-join-limit")
	if roomJoinLimit <= 0 {
		return fmt.Errorf("--room-join-limit must be positive")
	}
	joinLimitWindow := c.Duration("join-limit-window")
	if joinLimitWindow <= 0 {
		return fmt.Errorf("--join-limit-window must be positive")
	}
	debugString := "info"
	if c.Bool("debug") {
		debugString = "debug"
	}
	host := c.String("host")
	var ports []string

	if c.IsSet("ports") {
		ports = parseRelayPorts(c.String("ports"))
	} else {
		portString := c.Int("port")
		if portString == 0 {
			portString = 9009
		}
		transfersString := c.Int("transfers")
		if transfersString == 0 {
			transfersString = 4
		}
		ports = make([]string, transfersString)
		for i := range ports {
			ports[i] = strconv.Itoa(portString + i)
		}
	}
	if len(ports) < 2 {
		return fmt.Errorf("relay requires at least two ports; specify --ports with two or more ports or set --transfers to 2+")
	}

	var roomPaired func()
	var roomProtocol func(tcp.RoomProtocol)
	umamiURL := strings.TrimSpace(os.Getenv("UMAMI_URL"))
	umamiWebsiteID := strings.TrimSpace(os.Getenv("UMAMI_WEBSITE_ID"))
	umamiSrc := strings.TrimSpace(os.Getenv("UMAMI_SRC"))
	siteURL := strings.TrimSpace(os.Getenv("SITE_URL"))
	if umamiURL != "" && umamiWebsiteID != "" && siteURL != "" {
		reporter, reporterErr := publicrelay.NewUmamiReporter(umamiURL, umamiWebsiteID, siteURL, Version)
		if reporterErr != nil {
			log.Warnf("relay analytics disabled: %v", reporterErr)
		} else {
			defer reporter.Close()
			eventName := func(event string) string {
				if umamiSrc != "" {
					return event + "-" + umamiSrc
				}
				return event
			}
			roomPaired = func() {
				reporter.Track(eventName("relay-session"))
			}
			roomProtocol = func(protocol tcp.RoomProtocol) {
				if protocol == tcp.RoomProtocolSSH {
					reporter.Track(eventName("ssh-rendezvous"))
				}
			}
		}
	}

	var traffic *tcp.TrafficCounters
	if c.Bool("metrics") {
		traffic = &tcp.TrafficCounters{}
		trafficCtx, stopTraffic := context.WithCancel(c.Context)
		trafficDone := make(chan struct{})
		defer func() { stopTraffic(); <-trafficDone }()
		go func() {
			defer close(trafficDone)
			ticker := time.NewTicker(200 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-trafficCtx.Done():
					return
				case <-ticker.C:
					wire, _ := json.Marshal(traffic.Snapshot())
					fmt.Fprintln(os.Stdout, "relay_metrics", string(wire))
				}
			}
		}()
	}
	tcpPorts := strings.Join(ports[1:], ",")
	capabilitySet, capabilityErr := tcp.NewRelayCapabilitySet(min(len(ports)-1, 8))
	if capabilityErr != nil {
		return capabilityErr
	}
	for i, port := range ports {
		if i == 0 {
			continue
		}
		go func(portStr string) {
			err := tcp.RunWithOptionsAsync(
				host,
				portStr,
				determinePass(c),
				tcp.WithLogLevel(debugString),
				tcp.WithMaxRoomsOpen(maxRoomsOpen),
				tcp.WithMaxConnections(maxConnections),
				tcp.WithRoomTTL(roomTTL),
				tcp.WithRoomCleanupInterval(roomCleanupInterval),
				tcp.WithMaxPendingHandshakes(maxPendingHandshakes),
				tcp.WithMaxPendingHandshakesPerSource(maxPendingHandshakesPerSource),
				tcp.WithFirstMessageTimeout(firstMessageTimeout),
				tcp.WithHandshakeTimeout(handshakeTimeout),
				tcp.WithAdmissionLimits(sourceJoinLimit, roomJoinLimit, joinLimitWindow),
				tcp.WithFastAdmission(capabilitySet),
				tcp.WithTrafficCounters(traffic),
				tcp.WithCtx(c.Context),
			)
			if err != nil {
				panic(err)
			}
		}(port)
	}
	return tcp.RunWithOptionsAsync(
		host,
		ports[0],
		determinePass(c),
		tcp.WithBanner(tcpPorts),
		tcp.WithLogLevel(debugString),
		tcp.WithMaxRoomsOpen(maxRoomsOpen),
		tcp.WithMaxConnections(maxConnections),
		tcp.WithRoomTTL(roomTTL),
		tcp.WithRoomCleanupInterval(roomCleanupInterval),
		tcp.WithMaxPendingHandshakes(maxPendingHandshakes),
		tcp.WithMaxPendingHandshakesPerSource(maxPendingHandshakesPerSource),
		tcp.WithFirstMessageTimeout(firstMessageTimeout),
		tcp.WithHandshakeTimeout(handshakeTimeout),
		tcp.WithAdmissionLimits(sourceJoinLimit, roomJoinLimit, joinLimitWindow),
		tcp.WithFastAdmission(capabilitySet),
		tcp.WithTrafficCounters(traffic),
		tcp.WithCtx(c.Context),
		tcp.WithRoomPairedCallback(roomPaired),
		tcp.WithRoomProtocolCallback(roomProtocol),
	)
}

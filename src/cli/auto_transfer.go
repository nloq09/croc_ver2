package cli

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/schollz/croc/v11/internal/cli"
	"github.com/schollz/croc/v11/src/autotransfer"
	"github.com/schollz/croc/v11/src/croc"
	"github.com/schollz/croc/v11/src/meshcontrol"
	"github.com/schollz/croc/v11/src/receivefs"
)

func autoTransferCommand() *cli.Command {
	return &cli.Command{Name: "auto-transfer", Usage: "experimental measured native/mesh selection before a private-relay single-file transfer", Flags: []cli.Flag{
		&cli.StringFlag{Name: "listen", Usage: "sender: one regular file, at most 2 GiB"},
		&cli.IntFlag{Name: "receivers", Value: 2, Usage: "sender: exact cohort to await, 1..20"},
		&cli.StringFlag{Name: "out", Value: ".", Usage: "receiver: destination; existing files are never replaced"},
		&cli.BoolFlag{Name: "seed", Usage: "receiver consent to upload verified mesh chunks, including probes"},
		&cli.StringFlag{Name: "max-upload-rate", Value: "0", Usage: "sender aggregate payload ceiling; receiver seed ceiling (default receiver 1MiB/s)"},
		&cli.IntFlag{Name: "probe-small-bytes", Value: 256 * 1024, Usage: "sender: small real-engine probe, 64KiB..1MiB"},
		&cli.IntFlag{Name: "probe-large-bytes", Value: 4 * 1024 * 1024, Usage: "sender: large real-engine probe, twice small..8MiB"},
		&cli.DurationFlag{Name: "join-timeout", Value: 2 * time.Minute, Usage: "sender wait for entire cohort, 5s..5m"},
		&cli.DurationFlag{Name: "round-timeout", Value: 5 * time.Minute, Usage: "each probe/file deadline, 5s..30m"},
		&cli.DurationFlag{Name: "duration", Value: 30 * time.Minute, Usage: "whole coordinated session deadline, 10s..30m"},
		&cli.DurationFlag{Name: "request-timeout", Value: 2 * time.Second, Usage: "receiver mesh request deadline before source reassignment, 100ms..10s"},
	}, Action: runAutoTransfer}
}
func autoStatus(event string, value any) {
	wire, _ := json.Marshal(struct {
		Event string `json:"event"`
		Value any    `json:"value"`
	}{event, value})
	fmt.Fprintln(os.Stdout, "auto_transfer", string(wire))
}
func runAutoTransfer(c *cli.Context) error {
	if !c.IsSet("relay") || c.String("relay") == "" {
		return errors.New("auto-transfer requires explicit self-hosted --relay")
	}
	if c.Bool("debug") || c.Bool("quiet") || c.Bool("local") || c.String("ip") != "" || c.String("throttleUpload") != "" {
		return errors.New("auto-transfer requires private relay without debug, quiet, local, ip or throttleUpload; use max-upload-rate")
	}
	switch strings.ToLower(strings.TrimSpace(os.Getenv("LOGGER"))) {
	case "", "info", "warn", "error":
	default:
		return errors.New("auto-transfer disallows verbose LOGGER")
	}
	if c.Args().Len() != 0 || c.Duration("duration") < 10*time.Second || c.Duration("duration") > 30*time.Minute || c.Duration("round-timeout") < 5*time.Second || c.Duration("round-timeout") > 30*time.Minute || c.Duration("join-timeout") < 5*time.Second || c.Duration("join-timeout") > 5*time.Minute || c.Int("receivers") < 1 || c.Int("receivers") > 20 || c.Duration("request-timeout") < 100*time.Millisecond || c.Duration("request-timeout") > 10*time.Second {
		return errors.New("invalid auto-transfer limits; see --help")
	}
	small, large := c.Int("probe-small-bytes"), c.Int("probe-large-bytes")
	if small < 64*1024 || small > 1024*1024 || large < 2*small || large > 8*1024*1024 {
		return errors.New("invalid auto probe byte bounds; see --help")
	}
	if _, e := croc.ParseMultiUploadRate(c.String("max-upload-rate")); e != nil {
		return e
	}
	setDebugLevel(c)
	ctx, cancel := context.WithTimeout(c.Context, c.Duration("duration"))
	defer cancel()
	code := os.Getenv("CROC_SECRET")
	if c.String("listen") != "" {
		if c.Bool("seed") {
			return errors.New("sender cannot use --seed")
		}
		if code == "" {
			var e error
			code, e = autotransfer.NewInvitation()
			if e != nil {
				return e
			}
		}
		if !autotransfer.ValidInvitation(code) {
			return errors.New("auto-transfer requires an a1 invitation in CROC_SECRET; clear it on sender to generate one")
		}
		return autoSend(ctx, c, code)
	}
	if !autotransfer.ValidInvitation(code) {
		return errors.New("auto-transfer receiver requires an a1 invitation from CROC_SECRET; upgrade all endpoints")
	}
	return autoReceive(ctx, c, code)
}
func autoHash(ctx context.Context, file string) (string, int64, error) {
	entry, err := os.Lstat(file)
	if err != nil || !entry.Mode().IsRegular() {
		return "", 0, errors.New("auto-transfer requires a regular file without symlinks")
	}
	f, e := os.Open(file)
	if e != nil {
		return "", 0, e
	}
	defer f.Close()
	info, e := f.Stat()
	if e != nil || !info.Mode().IsRegular() {
		return "", 0, errors.New("auto-transfer requires a regular file")
	}
	h := sha256.New()
	buf := make([]byte, 64*1024)
	for {
		if e = ctx.Err(); e != nil {
			return "", 0, e
		}
		n, err := f.Read(buf)
		if n > 0 {
			_, _ = h.Write(buf[:n])
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return "", 0, err
		}
	}
	return hex.EncodeToString(h.Sum(nil)), info.Size(), nil
}
func autoSend(ctx context.Context, c *cli.Context, code string) error {
	file, e := filepath.Abs(c.String("listen"))
	if e != nil {
		return e
	}
	info, e := os.Lstat(file)
	if e != nil || !info.Mode().IsRegular() || info.Size() > 2<<30 {
		return errors.New("auto-transfer supports one regular file up to 2 GiB")
	}
	name := filepath.Base(file)
	if !autoName(name) {
		return errors.New("auto-transfer source filename is not portable")
	}
	sha, size, e := autoHash(ctx, file)
	if e != nil {
		return e
	}
	n := c.Int("receivers")
	relay, password := c.String("relay"), determinePass(c)
	l, e := autotransfer.Listen(ctx, relay, password, code, n)
	if e != nil {
		return e
	}
	defer l.Close()
	fmt.Fprintln(os.Stdout, "Auto transfer ready:", code)
	join, stop := context.WithTimeout(ctx, c.Duration("join-timeout"))
	peers := make([]*autotransfer.Peer, 0, n)
	seeds := 0
	for range n {
		p, err := l.Accept(join)
		if err != nil {
			stop()
			return errors.New("auto-transfer cohort incomplete before join deadline")
		}
		peers = append(peers, p)
		if p.Seed {
			seeds++
		}
		autoStatus("admitted", len(peers))
	}
	stop()
	l.Seal()
	defer func() {
		for _, p := range peers {
			p.Close()
		}
	}()
	rate, _ := croc.ParseMultiUploadRate(c.String("max-upload-rate"))
	small, large := autotransfer.ProbeSizes(int64(c.Int("probe-small-bytes")), int64(c.Int("probe-large-bytes")), n, rate)
	preliminary := autotransfer.Preliminary(size, n, seeds, large)
	if large == 0 {
		preliminary = "probe_budget_exceeded"
	}
	decision := autotransfer.Decision{Mode: autotransfer.Native, Reason: preliminary}
	dir, e := os.MkdirTemp("", "croc-auto-probe-")
	if e != nil {
		return e
	}
	defer os.RemoveAll(dir)
	samples := []autotransfer.Sample{}
	round := 0
	probeStart := time.Now()
	var modes []string
	if preliminary == "" {
		modes = []string{autotransfer.Native, autotransfer.Mesh}
	}
	for _, mode := range modes {
		lengths := []int64{small, large}
		for _, length := range lengths {
			probe := filepath.Join(dir, "probe.bin")
			data := make([]byte, length)
			if _, e = rand.Read(data); e != nil {
				return e
			}
			if e = os.WriteFile(probe, data, 0600); e != nil {
				return e
			}
			clear(data)
			hash, bytes, err := autoHash(ctx, probe)
			if err != nil {
				return err
			}
			round++
			sample, err := autoRound(ctx, c, peers, round, mode, probe, hash, bytes, true)
			if err != nil {
				return err
			}
			samples = append(samples, sample)
			autoStatus("probe", sample)
		}
	}
	if preliminary == "" {
		decision = autotransfer.Select(size, rate, n, samples)
	}
	autoStatus("selection", decision)
	autoStatus("probe_seconds", time.Since(probeStart).Seconds())
	current, e := os.Stat(file)
	if e != nil || current.Size() != info.Size() || !current.ModTime().Equal(info.ModTime()) {
		return errors.New("auto-transfer source changed during preflight")
	}
	round++
	result, e := autoRound(ctx, c, peers, round, decision.Mode, file, sha, size, false)
	if e != nil {
		return e
	}
	autoStatus("completed", result)
	for _, p := range peers {
		if e = p.Send(autotransfer.Message{Kind: "FINISH", Round: round}); e != nil {
			return autotransfer.ErrProtocol
		}
	}
	return autoReplies(ctx, peers, "FINISHED", round, nil)
}
func autoReplies(ctx context.Context, peers []*autotransfer.Peer, kind string, round int, visit func(autotransfer.Message)) error {
	type reply struct {
		m autotransfer.Message
		e error
	}
	responses := make(chan reply, len(peers))
	var wg sync.WaitGroup
	deadline, _ := ctx.Deadline()
	for _, p := range peers {
		wg.Go(func() { m, e := p.Receive(deadline); responses <- reply{m, e} })
	}
	// Caller retains the same deadline; every read is context-owned and bounded.
	defer wg.Wait()
	var result error
	for range peers {
		r := <-responses
		if r.e != nil || r.m.Kind != kind || r.m.Round != round || !r.m.Success || r.m.PeerBytes < 0 || r.m.PeerBytes > 1<<40 {
			result = autotransfer.ErrProtocol
			for _, p := range peers {
				p.Close()
			}
		}
		if visit != nil && r.e == nil {
			visit(r.m)
		}
	}
	return result
}
func autoRound(ctx context.Context, c *cli.Context, peers []*autotransfer.Peer, round int, mode, file, sha string, size int64, probe bool) (autotransfer.Sample, error) {
	ctx, cancel := context.WithTimeout(ctx, c.Duration("round-timeout"))
	defer cancel()
	secret, e := croc.GenerateMultiCode()
	if mode == autotransfer.Mesh {
		secret, e = meshcontrol.NewScaleInvitation()
	}
	if e != nil {
		return autotransfer.Sample{}, e
	}
	n := strconv.Itoa(len(peers))
	duration := c.Duration("round-timeout").String()
	var args []string
	if mode == autotransfer.Mesh {
		args = []string{"mesh-transfer", "--scalable", "--listen", file, "--max-peers", n, "--max-upload-rate", c.String("max-upload-rate"), "--duration", duration, "--request-timeout", "10s", "--peer-grace", "0s"}
	} else {
		args = []string{"--yes", "--ignore-stdin", "--disable-clipboard", "--no-compress", "send", "--multi", "--multi-resume", "--max-receivers", n, "--multi-until", n, "--multi-duration", duration, "--max-upload-rate", c.String("max-upload-rate"), "--transport", "relay", file}
	}
	begin := time.Now()
	child, e := startAutoChild(ctx, c.String("relay"), determinePass(c), secret, args)
	if e != nil {
		return autotransfer.Sample{}, e
	}
	defer child.stop()
	if !probe {
		progressCtx, stopProgress := context.WithCancel(ctx)
		progressDone := make(chan struct{})
		go func() {
			defer close(progressDone)
			ticker := time.NewTicker(time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-progressCtx.Done():
					return
				case <-ticker.C:
					payload, _ := child.log.snapshot()
					autoStatus("progress", struct {
						Mode    string `json:"mode"`
						Payload int64  `json:"sender_payload_bytes"`
					}{mode, payload})
				}
			}
		}()
		defer func() { stopProgress(); <-progressDone }()
	}
	if e = child.ready(ctx); e != nil {
		return autotransfer.Sample{}, e
	}
	command := autotransfer.Message{Kind: "RUN", Round: round, Mode: mode, Secret: secret, Receivers: len(peers), Probe: probe, Name: filepath.Base(file), Bytes: size, SHA256: sha}
	deadline, _ := ctx.Deadline()
	ordered := append([]*autotransfer.Peer(nil), peers...)
	if mode == autotransfer.Mesh {
		for i, p := range ordered {
			if p.Seed {
				ordered[0], ordered[i] = ordered[i], ordered[0]
				break
			}
		}
	}
	var preloaded *autotransfer.Peer
	for i, p := range ordered {
		if e = p.Send(command); e != nil {
			return autotransfer.Sample{}, autotransfer.ErrProtocol
		}
		m, err := p.Receive(deadline)
		if err != nil || m.Kind != "STARTED" || m.Round != round || !m.Success {
			return autotransfer.Sample{}, autotransfer.ErrProtocol
		}
		if mode == autotransfer.Mesh && i == 0 {
			autoStatus("preload", struct {
				Round int  `json:"round"`
				Probe bool `json:"probe"`
			}{round, probe})
			if !p.Seed {
				return autotransfer.Sample{}, autotransfer.ErrProtocol
			}
			if e = autoReplies(ctx, []*autotransfer.Peer{p}, "DONE", round, nil); e != nil {
				return autotransfer.Sample{}, e
			}
			preloaded = p
		}
	}
	sample := autotransfer.Sample{Mode: mode, Bytes: size, Arrival: "bounded sequential starts"}
	remaining := peers
	if preloaded != nil {
		sample.Arrival = "one completed consenting seeder before fanout; preload included"
		remaining = nil
		for _, p := range peers {
			if p != preloaded {
				remaining = append(remaining, p)
			}
		}
	}
	e = autoReplies(ctx, remaining, "DONE", round, nil)
	if e != nil {
		return sample, errors.New("auto-transfer engine or integrity probe failed; session stopped")
	}
	sample.Seconds = time.Since(begin).Seconds()
	if mode == autotransfer.Native {
		select {
		case <-child.done:
			if child.err != nil {
				return sample, errors.New("auto-transfer native sender failed")
			}
		case <-ctx.Done():
			return sample, ctx.Err()
		}
	} else {
		select {
		case <-time.After(250 * time.Millisecond):
		case <-ctx.Done():
			return sample, ctx.Err()
		}
	}
	sample.SenderBytes, _ = child.log.snapshot()
	for _, p := range peers {
		if p.Send(autotransfer.Message{Kind: "STOP", Round: round}) != nil {
			return sample, autotransfer.ErrProtocol
		}
	}
	if e = autoReplies(ctx, peers, "STOPPED", round, func(m autotransfer.Message) { sample.PeerBytes += m.PeerBytes }); e != nil {
		return sample, e
	}
	return sample, nil
}

func autoName(name string) bool {
	normalized, e := receivefs.Normalize(name, false)
	key := receivefs.CollisionKey(name)
	return e == nil && normalized == name && name != "" && !strings.ContainsAny(name, "/\\") && len(name) <= 255 && key != ".croc-resume" && !strings.HasPrefix(key, ".croc-auto-")
}
func autoRunValid(m autotransfer.Message, round int) bool {
	if m.Kind != "RUN" || m.Round != round || m.Receivers < 1 || m.Receivers > 20 || m.Bytes < 0 || m.Bytes > 2<<30 || !autoName(m.Name) || len(m.SHA256) != 64 {
		return false
	}
	h, e := hex.DecodeString(m.SHA256)
	if e != nil || len(h) != 32 || hex.EncodeToString(h) != m.SHA256 {
		return false
	}
	prefix := "m1-"
	if m.Mode == autotransfer.Mesh {
		prefix = "m4-"
	} else if m.Mode != autotransfer.Native {
		return false
	}
	if len(m.Secret) != 67 || !strings.HasPrefix(m.Secret, prefix) {
		return false
	}
	b, e := hex.DecodeString(m.Secret[3:])
	if e != nil || len(b) != 32 || hex.EncodeToString(b) != m.Secret[3:] {
		return false
	}
	return !m.Probe || (m.Name == "probe.bin" && m.Bytes >= 64*1024 && m.Bytes <= 8*1024*1024)
}
func autoReceive(ctx context.Context, c *cli.Context, code string) error {
	if e := os.MkdirAll(c.String("out"), 0700); e != nil {
		return e
	}
	root, e := receivefs.OpenRoot(c.String("out"))
	if e != nil {
		return e
	}
	defer root.Close()
	p, e := autotransfer.Join(ctx, c.String("relay"), determinePass(c), code, c.Bool("seed"))
	if e != nil {
		return e
	}
	defer p.Close()
	fmt.Fprintln(os.Stdout, "Auto transfer admitted; waiting for measured selection")
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	messages := make(chan autotransfer.Message, 1)
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		defer cancel()
		for {
			deadline, _ := ctx.Deadline()
			m, err := p.Receive(deadline)
			if err != nil {
				return
			}
			select {
			case messages <- m:
			case <-ctx.Done():
				return
			}
		}
	}()
	defer func() { cancel(); p.Close(); <-readerDone }()
	for round := 1; round <= 5; round++ {
		var m autotransfer.Message
		select {
		case m = <-messages:
		case <-ctx.Done():
			return errors.New("auto-transfer authority disconnected")
		}
		if !autoRunValid(m, round) {
			return autotransfer.ErrProtocol
		}
		if !m.Probe {
			fmt.Fprintln(os.Stdout, "Auto receiving via", m.Mode)
		}
		if e = autoReceiveRound(ctx, c, p, m, messages, root); e != nil {
			return e
		}
		if !m.Probe {
			select {
			case finish := <-messages:
				if finish.Kind != "FINISH" || finish.Round != round {
					return autotransfer.ErrProtocol
				}
			case <-ctx.Done():
				return errors.New("auto-transfer authority disconnected")
			}
			if e = p.Send(autotransfer.Message{Kind: "FINISHED", Round: round, Success: true}); e != nil {
				return e
			}
			fmt.Fprintln(os.Stdout, "Auto file verified and published (SHA256 matched)")
			return nil
		}
	}
	return autotransfer.ErrProtocol
}
func autoReceiveRound(ctx context.Context, c *cli.Context, p *autotransfer.Peer, m autotransfer.Message, messages <-chan autotransfer.Message, root *receivefs.Root) error {
	ctx, cancel := context.WithTimeout(ctx, c.Duration("round-timeout"))
	defer cancel()
	if !m.Probe {
		if _, e := root.Lstat(m.Name); !errors.Is(e, os.ErrNotExist) {
			return errors.New("auto-transfer destination exists or cannot be checked")
		}
		if ok, e := root.CanPublishNew("."); e != nil || !ok {
			return errors.New("auto-transfer destination cannot publish without replacement")
		}
	}
	dir, e := os.MkdirTemp("", "croc-auto-receive-")
	if e != nil {
		return e
	}
	defer os.RemoveAll(dir)
	var args []string
	if m.Mode == autotransfer.Mesh {
		rate := c.String("max-upload-rate")
		if !c.IsSet("max-upload-rate") {
			rate = "1MiB/s"
		}
		args = []string{"mesh-transfer", "--scalable", "--out", dir, "--max-peers", strconv.Itoa(m.Receivers), "--duration", c.Duration("round-timeout").String(), "--peer-grace", "0s", "--max-upload-rate", rate, "--request-timeout", c.Duration("request-timeout").String()}
		if c.Bool("seed") {
			args = append(args, "--seed")
		}
	} else {
		args = []string{"--yes", "--ignore-stdin", "--disable-clipboard", "--no-compress", "--out", dir}
	}
	child, e := startAutoChild(ctx, c.String("relay"), determinePass(c), m.Secret, args)
	if e != nil {
		return e
	}
	defer child.stop()
	if m.Mode == autotransfer.Mesh {
		select {
		case <-child.log.admitted:
		case <-child.done:
			return errors.New("auto-transfer mesh admission failed")
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if e = p.Send(autotransfer.Message{Kind: "STARTED", Round: m.Round, Success: true}); e != nil {
		return e
	}
	verified := false
	if m.Mode == autotransfer.Mesh {
		select {
		case <-child.log.verified:
			verified = true
		case <-child.done:
			select {
			case <-child.log.verified:
				verified = true
			default:
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	} else {
		select {
		case <-child.done:
			verified = child.err == nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	sha, size, err := autoHash(ctx, filepath.Join(dir, m.Name))
	verified = verified && err == nil && sha == m.SHA256 && size == m.Bytes
	if verified && !m.Probe {
		err = autoPublish(ctx, root, filepath.Join(dir, m.Name), m.Name, m.SHA256)
		verified = err == nil
	}
	_, stats := child.log.snapshot()
	if e = p.Send(autotransfer.Message{Kind: "DONE", Round: m.Round, Success: verified, PeerBytes: stats.PayloadBytesSent}); e != nil {
		return e
	}
	if !verified {
		return errors.New("auto-transfer file verification or publication failed")
	}
	select {
	case stop := <-messages:
		if stop.Kind != "STOP" || stop.Round != m.Round {
			return autotransfer.ErrProtocol
		}
	case <-ctx.Done():
		return ctx.Err()
	}
	child.stop()
	_, stats = child.log.snapshot()
	if e = p.Send(autotransfer.Message{Kind: "STOPPED", Round: m.Round, Success: true, PeerBytes: stats.PayloadBytesSent}); e != nil {
		return e
	}
	return nil
}
func autoPublish(ctx context.Context, root *receivefs.Root, source, name, expectedHash string) error {
	f, staged, e := root.CreateTemp(".", ".croc-auto-", 0600)
	if e != nil {
		return e
	}
	defer root.Remove(staged)
	input, e := os.Open(source)
	if e != nil {
		f.Close()
		return e
	}
	defer input.Close()
	buf := make([]byte, 64*1024)
	h := sha256.New()
	for {
		if e = ctx.Err(); e != nil {
			break
		}
		n, err := input.Read(buf)
		if n > 0 {
			_, e = f.Write(buf[:n])
			_, _ = h.Write(buf[:n])
			if e != nil {
				break
			}
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			e = err
			break
		}
	}
	if e == nil && hex.EncodeToString(h.Sum(nil)) != expectedHash {
		e = errors.New("auto-transfer staging hash mismatch")
	}
	if e == nil {
		e = f.Sync()
	}
	closeErr := f.Close()
	if e != nil {
		return e
	}
	if closeErr != nil {
		return closeErr
	}
	return root.PublishNew(staged, name)
}

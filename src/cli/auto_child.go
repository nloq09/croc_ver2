package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/schollz/croc/v11/src/meshexchange"
)

var autoPayloadPattern = regexp.MustCompile(`(?:^|\s)payload_bytes=(\d+)`)

type autoLog struct {
	mu                                    sync.Mutex
	partial                               []byte
	ready, verified, admitted             chan struct{}
	readyOnce, verifiedOnce, admittedOnce sync.Once
	payload                               int64
	stats                                 meshexchange.Stats
	admissionStage                        string
}

func (l *autoLog) Write(b []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, v := range b {
		if v == '\n' {
			line := string(l.partial)
			l.partial = l.partial[:0]
			// Export only fixed diagnostic labels, never arbitrary child logs
			// which can contain invitations or other session credentials.
			for _, stage := range []string{"allocation", "control room", "PAKE confirmation", "HELLO", "HELLO (mesh-chunks-v1 upgrade required)", "signed grant", "grant acceptance"} {
				if line == "mesh admission rejected: "+stage {
					l.admissionStage = stage
				}
			}
			if strings.HasPrefix(line, "Multi session ready (") || strings.HasPrefix(line, "Mesh transfer ready: ") {
				l.readyOnce.Do(func() { close(l.ready) })
			}
			if line == "Mesh file verified and published (SHA256 matched)" {
				l.verifiedOnce.Do(func() { close(l.verified) })
			}
			if line == "Mesh transfer admitted; sender-authenticated manifest pinned" {
				l.admittedOnce.Do(func() { close(l.admitted) })
			}
			if strings.HasPrefix(line, "mesh_transfer ") {
				var row struct {
					Stats meshexchange.Stats `json:"stats"`
				}
				if json.Unmarshal([]byte(strings.TrimPrefix(line, "mesh_transfer ")), &row) == nil {
					l.stats = row.Stats
					l.payload = row.Stats.PayloadBytesSent
				}
			}
			if strings.HasPrefix(line, "multi_metrics ") {
				if m := autoPayloadPattern.FindStringSubmatch(line); m != nil {
					l.payload, _ = strconv.ParseInt(m[1], 10, 64)
				}
			}
		} else if len(l.partial) < 64*1024 {
			l.partial = append(l.partial, v)
		}
	}
	return len(b), nil
}
func (l *autoLog) snapshot() (int64, meshexchange.Stats) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.payload, l.stats
}

func (l *autoLog) admissionError() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.admissionStage != "" {
		return errors.New("auto-transfer mesh admission failed: " + l.admissionStage)
	}
	return errors.New("auto-transfer mesh admission failed")
}

type autoChild struct {
	stopOnce sync.Once
	log      *autoLog
	done     chan struct{}
	cancel   context.CancelFunc
	err      error // published by done
	config   string
}

func startAutoChild(ctx context.Context, relay, password, secret string, args []string) (*autoChild, error) {
	exe, e := os.Executable()
	if e != nil {
		return nil, e
	}
	config, e := os.MkdirTemp("", "croc-auto-config-")
	if e != nil {
		return nil, e
	}
	ctx, cancel := context.WithCancel(ctx)
	l := &autoLog{ready: make(chan struct{}), verified: make(chan struct{}), admitted: make(chan struct{})}
	c := &autoChild{log: l, done: make(chan struct{}), cancel: cancel, config: config}
	cmd := exec.CommandContext(ctx, exe, append([]string{"--relay", relay, "--no-update-check"}, args...)...)
	cmd.WaitDelay = 2 * time.Second
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		key = strings.ToUpper(key)
		if strings.HasPrefix(key, "CROC_") || key == "LOGGER" || strings.HasPrefix(key, "UMAMI_") || key == "SITE_URL" {
			continue
		}
		cmd.Env = append(cmd.Env, entry)
	}
	cmd.Env = append(cmd.Env, "CROC_SECRET="+secret, "CROC_PASS="+password, "CROC_NO_UPDATE_CHECK=1", "CROC_CONFIG_DIR="+config)
	cmd.Stdin = bytes.NewReader(nil)
	cmd.Stdout = l
	cmd.Stderr = l
	if e = cmd.Start(); e != nil {
		cancel()
		os.RemoveAll(config)
		return nil, errors.New("auto-transfer engine could not start")
	}
	go func() { c.err = cmd.Wait(); close(c.done) }()
	return c, nil
}
func (c *autoChild) ready(ctx context.Context) error {
	select {
	case <-c.log.ready:
		return nil
	case <-c.done:
		return errors.New("auto-transfer sender engine failed before readiness")
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (c *autoChild) stop() {
	c.stopOnce.Do(func() { c.cancel(); <-c.done; _ = os.RemoveAll(c.config) })
}

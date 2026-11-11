package cli

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"

	"github.com/schollz/croc/v11/internal/cli"
	"github.com/schollz/croc/v11/src/meshexchange"
	"github.com/schollz/croc/v11/src/tcp"
)

type autoLog struct {
	mu                                    sync.Mutex
	partial                               []byte
	ready, verified, admitted             chan struct{}
	readyOnce, verifiedOnce, admittedOnce sync.Once
	stats                                 meshexchange.Stats
}

func (l *autoLog) Write(b []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, v := range b {
		if v == '\n' {
			line := string(l.partial)
			l.partial = l.partial[:0]
			if strings.HasPrefix(line, "Mesh transfer ready: ") {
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
				}
			}
		} else if len(l.partial) < 64*1024 {
			l.partial = append(l.partial, v)
		}
	}
	return len(b), nil
}
func (l *autoLog) snapshot() meshexchange.Stats {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.stats
}

type autoEngine struct {
	log    *autoLog
	done   chan struct{}
	cancel context.CancelFunc
	err    error // published by done
}

// The file engine shares the control process's physical relay connection.
func startAutoEngine(ctx context.Context, group *tcp.Group, secret string, args []string) *autoEngine {
	ctx, cancel := context.WithCancel(ctx)
	l := &autoLog{ready: make(chan struct{}), verified: make(chan struct{}), admitted: make(chan struct{})}
	c := &autoEngine{log: l, done: make(chan struct{}), cancel: cancel}
	command := meshTransferCommand()
	command.Action = func(commandCtx *cli.Context) error {
		return runMeshTransferWithGroup(commandCtx, secret, l, group)
	}
	app := cli.NewApp()
	app.Commands, app.Writer, app.ErrWriter = []*cli.Command{command}, l, l
	go func() {
		defer close(c.done)
		c.err = app.RunContext(ctx, append([]string{"croc"}, args...))
	}()
	return c
}
func (c *autoEngine) wait(ctx context.Context, signal <-chan struct{}) error {
	select {
	case <-signal:
		return nil
	case <-c.done:
		select {
		case <-signal:
			return nil
		default:
		}
		if c.err != nil {
			return c.err
		}
		return errors.New("engine exited before completing the requested step")
	case <-ctx.Done():
		return ctx.Err()
	}
}
func (c *autoEngine) stop() { c.cancel(); <-c.done }

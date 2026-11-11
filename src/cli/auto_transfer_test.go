package cli

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/schollz/croc/v11/src/autotransfer"
	"github.com/schollz/croc/v11/src/codephrase"
	"github.com/schollz/croc/v11/src/comm"
	"github.com/schollz/croc/v11/src/mesh"
	"github.com/schollz/croc/v11/src/meshcontrol"
	"github.com/schollz/croc/v11/src/pakekey"
	"github.com/schollz/croc/v11/src/receivefs"
)

func TestAutoStartsEntireCohortBeforeWaitingForCompletion(t *testing.T) {
	for _, mode := range []string{autotransfer.Native, autotransfer.Mesh} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			started := make(chan struct{}, 2)
			allStarted := make(chan struct{})
			errors := make(chan error, 2)
			go func() {
				for range 2 {
					select {
					case <-started:
					case <-ctx.Done():
						return
					}
				}
				close(allStarted)
			}()
			var peers []*autotransfer.Peer
			for i := range 2 {
				left, right := net.Pipe()
				secret := make([]byte, 32)
				secret[0] = 1
				type result struct {
					s *meshcontrol.Session
					e error
				}
				handshake := make(chan result, 1)
				go func() {
					s, e := meshcontrol.Handshake(ctx, comm.New(left), secret, 0, pakekey.PurposeMeshAdmission, strings.Repeat("a", 64), 2*time.Second)
					handshake <- result{s, e}
				}()
				client, e := meshcontrol.Handshake(ctx, comm.New(right), secret, 1, pakekey.PurposeMeshAdmission, strings.Repeat("a", 64), 2*time.Second)
				server := <-handshake
				if e != nil || server.e != nil {
					t.Fatal(e, server.e)
				}
				defer client.Close()
				defer server.s.Close()
				peers = append(peers, &autotransfer.Peer{Session: server.s, Seed: i == 0})
				go func() {
					p := &autotransfer.Peer{Session: client}
					deadline, _ := ctx.Deadline()
					m, e := p.Receive(deadline)
					if e != nil {
						errors <- e
						return
					}
					wantStart := 0
					if mode == autotransfer.Mesh {
						wantStart = i * 16
					}
					if m.Kind != "RUN" || m.Probe || m.Round != 1 || m.ChunkStart != wantStart {
						errors <- autotransfer.ErrProtocol
						return
					}
					if e = p.Send(autotransfer.Message{Kind: "STARTED", Round: m.Round, Success: true}); e != nil {
						errors <- e
						return
					}
					started <- struct{}{}
					// Neither receiver can finish until BOTH have begun. Waiting for
					// the first seeder's DONE before starting the other deadlocks.
					select {
					case <-allStarted:
					case <-ctx.Done():
						errors <- ctx.Err()
						return
					}
					errors <- p.Send(autotransfer.Message{Kind: "DONE", Round: m.Round, Success: true})
				}()
			}
			if e := autoRunPeers(ctx, peers, autotransfer.Message{Kind: "RUN", Round: 1, Mode: mode, Bytes: 32 * mesh.ChunkSize}); e != nil {
				t.Fatal("receiver startup waited for a completed file", e)
			}
			for range 2 {
				if e := <-errors; e != nil {
					t.Fatal(e)
				}
			}
		})
	}
}

func TestAutoReceiverFailureAbortsOtherAuthenticatedPeers(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	var peers []*autotransfer.Peer
	var clients []*autotransfer.Peer
	for range 2 {
		left, right := net.Pipe()
		secret := make([]byte, 32)
		secret[0] = 7
		type handshake struct {
			s   *meshcontrol.Session
			err error
		}
		ready := make(chan handshake, 1)
		go func() {
			s, err := meshcontrol.Handshake(ctx, comm.New(left), secret, 0, pakekey.PurposeMeshAdmission, strings.Repeat("b", 64), time.Second)
			ready <- handshake{s, err}
		}()
		s, err := meshcontrol.Handshake(ctx, comm.New(right), secret, 1, pakekey.PurposeMeshAdmission, strings.Repeat("b", 64), time.Second)
		server := <-ready
		if err != nil || server.err != nil {
			t.Fatal(err, server.err)
		}
		peers = append(peers, &autotransfer.Peer{Session: server.s})
		clients = append(clients, &autotransfer.Peer{Session: s})
		defer s.Close()
		defer server.s.Close()
	}
	aborted := make(chan error, 2)
	deadline, _ := ctx.Deadline()
	for i, p := range clients {
		go func() {
			if i == 0 {
				if err := p.Send(autotransfer.Message{Kind: "FAILED", Round: 1, Reason: "engine_or_integrity"}); err != nil {
					aborted <- err
					return
				}
			}
			m, err := p.Receive(deadline)
			if err == nil && (m.Kind != "ABORT" || m.Round != 1) {
				err = autotransfer.ErrProtocol
			}
			aborted <- err
		}()
	}
	begin := time.Now()
	if err := autoReplies(ctx, peers, "DONE", 1, nil); err == nil {
		t.Fatal("failed receiver accepted as completion")
	}
	for range 2 {
		if err := <-aborted; err != nil {
			t.Fatal("missing authenticated group abort", err)
		}
	}
	if time.Since(begin) > 4*time.Second {
		t.Fatal("waited for full round deadline")
	}
}

func TestAutoInvitationAndFlagGuards(t *testing.T) {
	t.Setenv("LOGGER", "")
	t.Setenv("CROC_SECRET", "a1-"+strings.Repeat("a", 64))
	if _, e := codephrase.Parse(os.Getenv("CROC_SECRET")); e == nil {
		t.Fatal("auto invitation entered native PAKE")
	}
	for _, args := range [][]string{{"--relay", "127.0.0.1:1"}, {"auto-transfer", "--receivers", "0"}, {"--relay", "127.0.0.1:1", "auto-transfer", "--receivers", "21"}, {"--relay", "127.0.0.1:1", "auto-transfer", "--probe-large-bytes", "99999999"}, {"--relay", "127.0.0.1:1", "auto-transfer", "--duration", "1s"}} {
		if e := newApp().RunContext(t.Context(), append([]string{"croc", "--no-update-check"}, args...)); e == nil {
			t.Fatal("invalid invocation succeeded", args)
		}
	}
}
func TestAutoAuthenticatedPlanBoundsAndReplay(t *testing.T) {
	m := autotransfer.Message{Kind: "RUN", Round: 1, Mode: autotransfer.Native, Secret: "m4-" + strings.Repeat("a", 64), Name: "payload.bin", Bytes: 123, SHA256: strings.Repeat("a", 64), Receivers: 3}
	if !autoRunValid(m, 1) || autoRunValid(m, 2) {
		t.Fatal("round sequence binding")
	}
	for _, change := range []func(*autotransfer.Message){func(m *autotransfer.Message) { m.Name = "../escape" }, func(m *autotransfer.Message) { m.Name = ".croc-resume" }, func(m *autotransfer.Message) { m.SHA256 = "invalid" }, func(m *autotransfer.Message) { m.Bytes = 2<<30 + 1 }, func(m *autotransfer.Message) { m.Mode = "invalid" }, func(m *autotransfer.Message) { m.Secret = "m1-" + strings.Repeat("a", 64) }, func(m *autotransfer.Message) { m.Probe = true; m.Name = "probe.bin"; m.Bytes = 9 << 20 }} {
		bad := m
		change(&bad)
		if autoRunValid(bad, 1) {
			t.Fatal("invalid authenticated plan accepted", bad.Kind)
		}
	}
}

func TestAutoChunkStartPlanBounds(t *testing.T) {
	m := autotransfer.Message{Kind: "RUN", Round: 1, Mode: autotransfer.Mesh, Secret: "m4-" + strings.Repeat("a", 64), Name: "payload.bin", Bytes: 32*mesh.ChunkSize - 1, SHA256: strings.Repeat("a", 64), Receivers: 4, ChunkStart: 31}
	if !autoRunValid(m, 1) {
		t.Fatal("last partial chunk is a valid start")
	}
	for _, start := range []int{-1, 32, 65536} {
		m.ChunkStart = start
		if autoRunValid(m, 1) {
			t.Fatal("out-of-manifest start accepted", start)
		}
	}
	m.Mode, m.Secret, m.ChunkStart = autotransfer.Native, "m4-"+strings.Repeat("a", 64), 1
	if autoRunValid(m, 1) {
		t.Fatal("mesh ordering leaked into native plan")
	}
}

func TestAutoRejectsLegacyProbeAndExtraFileRounds(t *testing.T) {
	m := autotransfer.Message{Kind: "RUN", Round: 1, Mode: autotransfer.Mesh, Secret: "m4-" + strings.Repeat("a", 64), Name: "probe.bin", Bytes: 1 << 20, SHA256: strings.Repeat("a", 64), Receivers: 3}
	if !autoRunValid(m, 1) {
		t.Fatal("a requested user file may be named probe.bin")
	}
	m.Probe = true
	if autoRunValid(m, 1) {
		t.Fatal("legacy synthetic probe plan accepted")
	}
	m.Probe, m.Round = false, 2
	if autoRunValid(m, 2) {
		t.Fatal("extra file round accepted")
	}
}
func TestAutoPublicationHashAndNoReplace(t *testing.T) {
	directory := t.TempDir()
	root, e := receivefs.OpenRoot(directory)
	if e != nil {
		t.Fatal(e)
	}
	defer root.Close()
	source := filepath.Join(t.TempDir(), "source")
	data := []byte{0, 1, 255, 2}
	if e := os.WriteFile(source, data, 0600); e != nil {
		t.Fatal(e)
	}
	h := sha256.Sum256(data)
	hash := hex.EncodeToString(h[:])
	if e := autoPublish(t.Context(), root, source, "file.bin", strings.Repeat("0", 64)); e == nil {
		t.Fatal("bad staging hash published")
	}
	if _, e := os.Stat(filepath.Join(directory, "file.bin")); !os.IsNotExist(e) {
		t.Fatal("unverified destination exists")
	}
	if e := autoPublish(t.Context(), root, source, "file.bin", hash); e != nil {
		t.Fatal(e)
	}
	if e := os.WriteFile(filepath.Join(directory, "file.bin"), []byte("keep"), 0600); e != nil {
		t.Fatal(e)
	}
	if e := autoPublish(t.Context(), root, source, "file.bin", hash); e == nil {
		t.Fatal("destination replaced")
	}
	if got, _ := os.ReadFile(filepath.Join(directory, "file.bin")); string(got) != "keep" {
		t.Fatal("existing data damaged")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if e := autoPublish(ctx, root, source, "cancelled.bin", hash); e == nil {
		t.Fatal("cancelled publication succeeded")
	}
	entries, _ := os.ReadDir(directory)
	if len(entries) != 1 {
		t.Fatal("staging leaked", entries)
	}
}
func TestAutoPublicationUsesPinnedDestinationAfterRename(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows does not permit replacing an open directory in this fixture")
	}
	parent := t.TempDir()
	directory := filepath.Join(parent, "out")
	moved := filepath.Join(parent, "moved")
	outside := t.TempDir()
	if e := os.Mkdir(directory, 0700); e != nil {
		t.Fatal(e)
	}
	root, e := receivefs.OpenRoot(directory)
	if e != nil {
		t.Fatal(e)
	}
	defer root.Close()
	if e = os.Rename(directory, moved); e != nil {
		t.Fatal(e)
	}
	if e = os.Symlink(outside, directory); e != nil {
		t.Fatal(e)
	}
	data := []byte("verified")
	h := sha256.Sum256(data)
	source := filepath.Join(t.TempDir(), "source")
	if e = os.WriteFile(source, data, 0600); e != nil {
		t.Fatal(e)
	}
	if e = autoPublish(t.Context(), root, source, "file.bin", hex.EncodeToString(h[:])); e != nil {
		t.Fatal(e)
	}
	if _, e = os.Stat(filepath.Join(outside, "file.bin")); !os.IsNotExist(e) {
		t.Fatal("file escaped initial receive root")
	}
	if _, e = os.Stat(filepath.Join(moved, "file.bin")); e != nil {
		t.Fatal(e)
	}
}
func TestAutoHashRejectsSymlinkInputs(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "regular")
	link := filepath.Join(dir, "link")
	if e := os.WriteFile(file, []byte("data"), 0600); e != nil {
		t.Fatal(e)
	}
	if e := os.Symlink(file, link); e != nil {
		t.Skip("symlink privilege unavailable")
	}
	if _, _, e := autoHash(t.Context(), link); e == nil {
		t.Fatal("symlink input entered an engine-dependent transfer path")
	}
}

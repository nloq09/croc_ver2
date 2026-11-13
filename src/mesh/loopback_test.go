package mesh

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net"
	"os"
	"testing"
	"time"

	"github.com/schollz/croc/v11/src/comm"
	"github.com/schollz/croc/v11/src/message"
)

const fixtureManifest message.Type = "mesh-manifest-fixture"

type diskStore struct{ files map[FileID]*os.File }

func (s diskStore) WriteChunk(ctx context.Context, id ChunkID, offset int64, data []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	f := s.files[id.File]
	if f == nil {
		return ErrChunk
	}
	n, err := f.WriteAt(data, offset)
	if err == nil && n != len(data) {
		return io.ErrShortWrite
	}
	return err
}

// Equivalent authenticated-channel adapter, independent of croc discovery:
// ephemeral test AES key + separately anchored sender signing key. The CLI E2E
// separately exercises the real multi PAKE channel with two receiver processes.
func TestLoopbackAuthenticatedManifestChunkAssembly(t *testing.T) {
	e, _, payload, _ := fixture(t)
	var channelKey [32]byte
	if _, err := rand.Read(channelKey[:]); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	stop := context.AfterFunc(ctx, func() { l.Close() })
	defer stop()
	done := make(chan error, 1)
	go func() {
		defer close(done)
		conn, err := l.Accept()
		if err != nil {
			done <- err
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(4 * time.Second))
		c := comm.New(conn)
		wire, err := Encode(e)
		if err == nil {
			err = message.Send(c, channelKey[:], message.Message{Type: fixtureManifest, Bytes: wire})
		}
		for _, f := range e.Manifest.Files {
			for i := range f.ChunkCount {
				if err != nil {
					break
				}
				start := i * ChunkSize
				end := min(start+ChunkSize, len(payload))
				err = message.Send(c, channelKey[:], message.Message{Type: "mesh-test-data", Message: string(f.ID), Num: i, Bytes: payload[start:end]})
			}
		}
		if err == nil {
			err = message.Send(c, channelKey[:], message.Message{Type: message.TypeFinished})
		}
		done <- err
	}()
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", l.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	defer func() {
		conn.Close()
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("loopback source did not stop")
		}
	}()
	c := comm.New(conn)
	read := func() (message.Message, error) {
		b, err := c.ReceiveWithDeadlineLimit(time.Now().Add(4*time.Second), 12<<20)
		if err != nil {
			return message.Message{}, err
		}
		return message.DecodeWithLimit(channelKey[:], b, 12<<20)
	}
	first, err := read()
	if err != nil || first.Type != fixtureManifest {
		t.Fatal("authenticated header missing", err)
	}
	received, err := Decode(first.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	trusted, err := Authenticate(received, ed25519.PublicKey(e.PublicKey))
	if err != nil {
		t.Fatal(err)
	}
	verified, _ := NewVerifiedChunkSet(trusted)
	store := diskStore{files: make(map[FileID]*os.File)}
	for _, f := range trusted.Snapshot().Files {
		out, err := os.CreateTemp(t.TempDir(), "assembled-")
		if err != nil {
			t.Fatal(err)
		}
		defer out.Close()
		store.files[f.ID] = out
	}
	for {
		m, err := read()
		if err != nil {
			t.Fatal(err)
		}
		if m.Type == message.TypeFinished {
			break
		}
		if m.Type != "mesh-test-data" {
			t.Fatal("unexpected data frame")
		}
		if err := verified.Accept(ctx, ChunkID{FileID(m.Message), m.Num}, m.Bytes, store); err != nil {
			t.Fatal(err)
		}
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	for id, f := range store.files {
		if err := verified.VerifyFile(ctx, id, f); err != nil {
			t.Fatal(err)
		}
	}
	if !verified.Complete() {
		t.Fatal("assembly incomplete")
	}
	file := trusted.Snapshot().Files[1]
	b, err := os.ReadFile(store.files[file.ID].Name())
	if err != nil || !bytes.Equal(b, payload) {
		t.Fatal("assembled file differs", err)
	}
	h := sha256.Sum256(b)
	t.Log("loopback assembled SHA256", hex.EncodeToString(h[:]))
}

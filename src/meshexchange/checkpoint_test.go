package meshexchange

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/schollz/croc/v11/src/crypt"
	"github.com/schollz/croc/v11/src/mesh"
)

func TestCheckpointRehashesDiskNeverTrustsBitmapAndPublishes(t *testing.T) {
	ctx := t.Context()
	payload := bytes.Repeat([]byte{37}, 3*mesh.ChunkSize+11)
	_, trusted := sourceFixture(t, ctx, payload)
	dir := t.TempDir()
	s, err := newPersistentStore(ctx, trusted, dir, "invitation-material")
	if err != nil {
		t.Fatal(err)
	}
	for _, i := range []int{0, 1} {
		if err = s.Accept(ctx, i, payload[i*mesh.ChunkSize:(i+1)*mesh.ChunkSize]); err != nil {
			t.Fatal(err)
		}
	}
	name, key, staged := s.persistence.name, s.persistence.key, s.staged
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	wire, _ := os.ReadFile(filepath.Join(dir, filepath.FromSlash(name)))
	if bytes.Contains(wire, []byte(staged)) || bytes.Contains(wire, []byte(trusted.Snapshot().Digest)) {
		t.Fatal("plaintext checkpoint")
	}
	plain, err := crypt.Decrypt(wire, key[:])
	if err != nil {
		t.Fatal(err)
	}
	var cp checkpoint
	if err = json.Unmarshal(plain, &cp); err != nil {
		t.Fatal(err)
	}
	cp.Verified[0] = 255 // Even an authenticated dishonest bitmap grants nothing.
	plain, _ = json.Marshal(cp)
	wire, _ = crypt.Encrypt(plain, key[:])
	if err = os.WriteFile(filepath.Join(dir, filepath.FromSlash(name)), wire, 0600); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(filepath.Join(dir, filepath.FromSlash(staged)), os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	f.WriteAt([]byte{99}, 0)
	f.Close()
	r, err := newAutoResumeStore(ctx, trusted, dir, "invitation-material")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if r.recovered != mesh.ChunkSize || r.verified.Count() != 1 || r.Bitmap(true)[0] != 2 || r.staged == staged {
		t.Fatal("unverified cache trusted or mutable stage shared", r.recovered, r.Bitmap(true))
	}
	for _, i := range []int{0, 2, 3} {
		end := min(len(payload), (i+1)*mesh.ChunkSize)
		if err = r.Accept(ctx, i, payload[i*mesh.ChunkSize:end]); err != nil {
			t.Fatal(err)
		}
	}
	if err = r.Finalize(ctx); err != nil {
		t.Fatal(err)
	}
	got, _ := os.ReadFile(filepath.Join(dir, "payload.bin"))
	if !bytes.Equal(got, payload) {
		t.Fatal("resume SHA mismatch")
	}
	if _, err = os.Stat(filepath.Join(dir, filepath.FromSlash(name))); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("checkpoint retained after success", err)
	}
	// Publication is idempotent after a crash between link and checkpoint cleanup.
	again, err := newPersistentStore(ctx, trusted, dir, "invitation-material")
	if err != nil {
		t.Fatal(err)
	}
	defer again.Close()
	if !again.Complete() || again.recovered != int64(len(payload)) {
		t.Fatal("published resume")
	}
}

func TestCheckpointRejectsTamperExpiryIdentityAndTraversal(t *testing.T) {
	for _, mode := range []string{"tamper", "expiry", "identity", "path"} {
		t.Run(mode, func(t *testing.T) {
			_, trusted := sourceFixture(t, t.Context(), []byte{1, 2, 3})
			dir := t.TempDir()
			s, err := newPersistentStore(t.Context(), trusted, dir, "secret")
			if err != nil {
				t.Fatal(err)
			}
			name, key := s.persistence.name, s.persistence.key
			s.Close()
			full := filepath.Join(dir, filepath.FromSlash(name))
			wire, _ := os.ReadFile(full)
			if mode == "tamper" {
				wire[len(wire)-1] ^= 1
			} else {
				plain, _ := crypt.Decrypt(wire, key[:])
				var cp checkpoint
				json.Unmarshal(plain, &cp)
				switch mode {
				case "expiry":
					cp.Created = time.Now().Add(-6 * time.Minute)
				case "identity":
					cp.Digest = "wrong"
				case "path":
					cp.Staged = "../.croc-mesh-part-012345678901234567890123"
				}
				plain, _ = json.Marshal(cp)
				wire, _ = crypt.Encrypt(plain, key[:])
			}
			os.WriteFile(full, wire, 0600)
			if bad, err := newPersistentStore(t.Context(), trusted, dir, "secret"); err != ErrCheckpoint {
				if bad != nil {
					bad.Close()
				}
				t.Fatal("bad checkpoint accepted", err)
			}
		})
	}
}

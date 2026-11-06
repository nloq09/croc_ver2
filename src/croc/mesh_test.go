package croc

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/schollz/croc/v11/src/mesh"
)

func meshClientFixture(t *testing.T) (*Client, []FileInfo, []byte) {
	t.Helper()
	payload := bytes.Repeat([]byte{13, 255, 0, 128}, 20000)
	root := t.TempDir()
	source := filepath.Join(root, "payload.bin")
	if err := os.WriteFile(source, payload, 0600); err != nil {
		t.Fatal(err)
	}
	files := []FileInfo{{Name: "payload.bin", FolderSource: root + string(os.PathSeparator), Size: int64(len(payload)), Mode: 0600}}
	files, wire, err := prepareMeshManifest(t.Context(), files, nil)
	if err != nil {
		t.Fatal(err)
	}
	c := &Client{Options: Options{multiChild: true, multiRecovery: &multiRecoveryClient{ready: true}}, peerMesh: true, peerMultiResume: true, Key: bytes.Repeat([]byte{3}, 32)}
	c.updateLifecycle(func(s *transferLifecycle) { s.ChannelSecured = true })
	if err := c.processMeshManifest(wire); err != nil {
		t.Fatal(err)
	}
	return c, files, payload
}

func TestMeshManifestAuthenticatedOrderingAndMetadataBinding(t *testing.T) {
	c, files, _ := meshClientFixture(t)
	if err := c.validateMeshMetadata(SenderInfo{FilesToTransfer: files}); err != nil {
		t.Fatal(err)
	}
	s := c.meshReceive.Load()
	snapshot := s.trusted.Snapshot()
	if snapshot.Files[0].Size != files[0].Size || s.verified.Count() != 0 {
		t.Fatal("manifest publication marked unreceived data")
	}
	for _, change := range []func(*FileInfo){func(f *FileInfo) { f.Size++ }, func(f *FileInfo) { f.Name = "other" }, func(f *FileInfo) { f.MultiSHA256 = bytes.Repeat([]byte{2}, 32) }, func(f *FileInfo) { f.Symlink = "target" }} {
		bad := cloneMultiManifest(files)
		change(&bad[0])
		if err := c.validateMeshMetadata(SenderInfo{FilesToTransfer: bad}); err == nil {
			t.Fatal("metadata forgery accepted")
		}
	}
	if err := c.validateMeshMetadata(SenderInfo{}); err == nil {
		t.Fatal("missing manifest files accepted")
	}
	_, wire, err := prepareMeshManifest(t.Context(), files, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.processMeshManifest(wire); err == nil {
		t.Fatal("manifest replacement/replay accepted")
	}
	for _, client := range []*Client{
		{Options: c.Options, peerMesh: true, peerMultiResume: true},
		{Options: c.Options, peerMesh: false, Key: c.Key},
		{Options: Options{IsSender: true}, peerMesh: true, Key: c.Key},
	} {
		if err := client.processMeshManifest(wire); err == nil {
			t.Fatal("missing channel/capability authentication accepted")
		}
	}
}

func TestMeshInvalidChunksNeverReachDisk(t *testing.T) {
	c, files, payload := meshClientFixture(t)
	c.FilesToTransfer = files
	out, err := os.Create(filepath.Join(t.TempDir(), "received"))
	if err != nil {
		t.Fatal(err)
	}
	defer out.Close()
	for _, bad := range []struct {
		offset int64
		data   []byte
	}{
		{-1, payload[:mesh.ChunkSize]}, {1, payload[:mesh.ChunkSize]}, {1 << 50, payload[:mesh.ChunkSize]},
		{0, bytes.Repeat([]byte{7}, mesh.ChunkSize)}, {0, payload[:mesh.ChunkSize-1]},
	} {
		if err := c.acceptMeshChunk(0, out, bad.offset, bad.data); err == nil {
			t.Fatal("bad chunk accepted")
		}
	}
	stat, _ := out.Stat()
	if stat.Size() != 0 || c.meshReceive.Load().verified.Count() != 0 {
		t.Fatal("invalid chunk wrote bytes or verified bit")
	}
	if err := c.acceptMeshChunk(0, out, 0, payload[:mesh.ChunkSize]); err != nil {
		t.Fatal(err)
	}
	if c.meshReceive.Load().verified.Count() != 1 {
		t.Fatal("valid write not verified")
	}
	read := make([]byte, mesh.ChunkSize)
	if _, err := out.ReadAt(read, 0); err != nil || sha256.Sum256(read) != sha256.Sum256(payload[:mesh.ChunkSize]) {
		t.Fatal("verified disk bytes differ", err)
	}
}

func TestMeshFeatureOptInAndResumePolicy(t *testing.T) {
	receiver := &Client{Options: Options{multiChild: true}}
	sender := &Client{Options: Options{IsSender: true, multiChild: true}}
	if !supportsFeature(receiver.pakeFeatures(), mesh.Feature) || supportsFeature(sender.pakeFeatures(), mesh.Feature) {
		t.Fatal("mesh enabled on ordinary sender or unavailable on multi receiver")
	}
	code, _ := GenerateMultiCode()
	err := SendMultiSession(context.Background(), Options{RelayAddress: "127.0.0.1:1", SharedSecret: code}, MultiConfig{Mesh: true, MaxReceivers: 2}, nil, nil, 0, nil)
	if err == nil || !strings.Contains(err.Error(), "requires multi lifecycle and resume") {
		t.Fatal("mesh without resume accepted")
	}
	if !isMultiRouteProtocolError(recoveryError{"mesh authentication failed"}) || errors.Is(mesh.ErrChunk, ErrRelayConnection) {
		t.Fatal("mesh integrity failure became route retry")
	}
}

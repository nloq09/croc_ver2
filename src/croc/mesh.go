package croc

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path"

	"github.com/schollz/croc/v11/src/mesh"
	"github.com/schollz/croc/v11/src/message"
	"github.com/schollz/croc/v11/src/receivefs"
)

type meshReceiveState struct {
	trusted  *mesh.TrustedManifest
	verified *mesh.VerifiedChunkSet
	files    map[string]mesh.File // immutable after authenticated publication
}

func meshFilePath(f FileInfo) (string, error) {
	_, name, err := normalizeReceiveFilePath(f.FolderRemote, f.Name)
	return name, err
}

func prepareMeshManifest(ctx context.Context, files, folders []FileInfo) ([]FileInfo, []byte, error) {
	if len(files) == 0 || len(files)+len(folders) > mesh.MaxFiles {
		return nil, nil, mesh.ErrManifest
	}
	sources := make([]mesh.SourceFile, 0, len(files))
	directories := make([]string, 0, len(folders))
	for _, f := range files {
		name, err := meshFilePath(f)
		if err != nil || f.Symlink != "" || !f.Mode.IsRegular() {
			return nil, nil, mesh.ErrManifest
		}
		sources = append(sources, mesh.SourceFile{Path: name, SourcePath: sourceFilePath(f)})
	}
	for _, f := range folders {
		name, err := receivefs.Normalize(f.FolderRemote, false)
		if err != nil {
			return nil, nil, err
		}
		directories = append(directories, name)
	}
	swarm, err := mesh.NewSwarmID()
	if err != nil {
		return nil, nil, err
	}
	m, err := mesh.Build(ctx, swarm, sources, directories)
	if err != nil {
		return nil, nil, err
	}
	_, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, nil, err
	}
	envelope, err := mesh.Sign(m, private)
	clear(private)
	if err != nil {
		return nil, nil, err
	}
	wire, err := mesh.Encode(envelope)
	if err != nil {
		return nil, nil, err
	}
	byPath := make(map[string]mesh.File, len(m.Files))
	for _, f := range m.Files {
		byPath[f.Path] = f
	}
	files = cloneMultiManifest(files)
	for i, f := range files {
		name, err := meshFilePath(f)
		if err != nil {
			return nil, nil, err
		}
		entry := byPath[name]
		if entry.Size != f.Size {
			return nil, nil, errors.New("mesh source size changed")
		}
		files[i].MultiSHA256, _ = hex.DecodeString(entry.SHA256)
	}
	// prepareResumeManifest subsequently rehashes against these exact full-file
	// hashes, binding its 1MiB recovery blocks to the same source snapshot.
	return files, wire, nil
}

func (c *Client) sendMeshManifest() error {
	if len(c.Options.meshManifest) == 0 || c.meshSent {
		return nil
	}
	if !c.peerMesh || !c.peerMultiResume || !c.Options.multiRecovery.ready {
		return recoveryError{"mesh capability/recovery not ready"}
	}
	if err := message.Send(c.connection(0), c.Key, message.Message{Type: message.TypeMeshManifest, Bytes: c.Options.meshManifest}); err != nil {
		return err
	}
	c.meshSent = true
	return nil
}

func (c *Client) processMeshManifest(wire []byte) error {
	if c.Options.IsSender || !c.peerMesh || !c.peerMultiResume || c.Options.multiRecovery == nil || !c.Options.multiRecovery.ready || c.Key == nil || !c.lifecycleSnapshot().ChannelSecured || c.lifecycleSnapshot().FileInfoTransferred || c.meshReceive.Load() != nil {
		return recoveryError{"unexpected mesh manifest or missing authenticated channel"}
	}
	e, err := mesh.Decode(wire)
	if err != nil {
		return recoveryError{"invalid mesh manifest"}
	}
	// The key anchor is the PAKE-confirmed, encrypted sender control message.
	// Future peer discovery must reuse this anchor, never trust a seeder's key.
	trusted, err := mesh.Authenticate(e, ed25519.PublicKey(e.PublicKey))
	if err != nil {
		return recoveryError{"mesh manifest authentication failed"}
	}
	verified, err := mesh.NewVerifiedChunkSet(trusted)
	if err != nil {
		return err
	}
	s := &meshReceiveState{trusted: trusted, verified: verified, files: make(map[string]mesh.File)}
	for _, f := range trusted.Snapshot().Files {
		s.files[f.Path] = f
	}
	c.meshReceive.Store(s)
	fmt.Fprintf(os.Stderr, "Mesh manifest authenticated: files=%d chunks=%d (foundation only; no peer sharing)\n", len(s.files), trusted.TotalChunks())
	return nil
}

func (c *Client) validateMeshMetadata(info SenderInfo) error {
	if !c.peerMesh {
		return nil
	}
	s := c.meshReceive.Load()
	if s == nil || len(info.FilesToTransfer) != len(s.files) {
		return recoveryError{"missing mesh manifest or inconsistent file list"}
	}
	seen := make(map[string]bool)
	for _, f := range info.FilesToTransfer {
		name, err := meshFilePath(f)
		if err != nil {
			return recoveryError{"invalid mesh file path"}
		}
		expected, ok := s.files[name]
		if !ok || seen[name] || f.Symlink != "" || !f.Mode.IsRegular() || f.Size != expected.Size || hex.EncodeToString(f.MultiSHA256) != expected.SHA256 {
			return recoveryError{"file metadata differs from authenticated mesh manifest"}
		}
		seen[name] = true
	}
	dirs := s.trusted.Snapshot().Directories
	if len(dirs) != len(info.EmptyFoldersToTransfer) {
		return recoveryError{"mesh directory list mismatch"}
	}
	allowed := make(map[string]bool)
	for _, p := range dirs {
		allowed[p] = true
	}
	for _, f := range info.EmptyFoldersToTransfer {
		name, err := receivefs.Normalize(f.FolderRemote, false)
		if err != nil || !allowed[name] {
			return recoveryError{"mesh directory list mismatch"}
		}
		delete(allowed, name)
	}
	return nil
}

type meshFileWriter struct{ file *os.File }

func (w meshFileWriter) WriteChunk(ctx context.Context, _ mesh.ChunkID, offset int64, data []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	n, err := w.file.WriteAt(data, offset)
	if err == nil && n != len(data) {
		err = io.ErrShortWrite
	}
	return err
}

func (c *Client) acceptMeshChunk(index int, file *os.File, offset int64, data []byte) error {
	s := c.meshReceive.Load()
	if s == nil || index < 0 || index >= len(c.FilesToTransfer) || offset < 0 || offset%mesh.ChunkSize != 0 {
		return recoveryError{"invalid mesh chunk offset or manifest"}
	}
	name, err := meshFilePath(c.FilesToTransfer[index])
	if err != nil {
		return err
	}
	f, ok := s.files[name]
	if !ok {
		return recoveryError{"unknown mesh file"}
	}
	return s.verified.Accept(c.clientContext(), mesh.ChunkID{File: f.ID, Index: int(offset / mesh.ChunkSize)}, data, meshFileWriter{file})
}

func (c *Client) verifyMeshFiles() error {
	s := c.meshReceive.Load()
	if s == nil {
		return recoveryError{"missing authenticated mesh manifest"}
	}
	root, err := c.receiveFilesystem()
	if err != nil {
		return err
	}
	for _, entry := range c.FilesToTransfer {
		name, err := meshFilePath(entry)
		if err != nil || entry.declined {
			return recoveryError{"incomplete mesh files"}
		}
		file, err := root.Open(path.Clean(name))
		if err != nil {
			return err
		}
		f := s.files[name]
		err = s.verified.VerifyFile(c.clientContext(), f.ID, file)
		closeErr := file.Close()
		if err != nil {
			return err
		}
		if closeErr != nil {
			return closeErr
		}
	}
	if !s.verified.Complete() {
		return recoveryError{"mesh chunks not fully verified"}
	}
	fmt.Fprintf(os.Stderr, "Mesh verified chunks=%d/%d; whole-file SHA256 matched\n", s.verified.Count(), s.trusted.TotalChunks())
	return nil
}

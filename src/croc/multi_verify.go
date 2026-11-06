package croc

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"os"
	"path"
)

const multiVerificationFeature = "multi-sha256-v1"

func hashMultiPayload(ctx context.Context, r io.Reader) ([]byte, error) {
	h := sha256.New()
	buffer := make([]byte, 128<<10)
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		n, err := r.Read(buffer)
		if n > 0 {
			_, _ = h.Write(buffer[:n])
		}
		if err == io.EOF {
			return h.Sum(nil), nil
		}
		if err != nil {
			return nil, err
		}
	}
}
func prepareMultiVerification(ctx context.Context, files []FileInfo) ([]FileInfo, error) {
	files = cloneMultiManifest(files)
	for i, entry := range files {
		if !entry.Mode.IsRegular() || entry.Symlink != "" {
			return nil, errors.New("multi lifecycle verification supports regular files, not symlinks or special files")
		}
		f, err := os.Open(sourceFilePath(entry))
		if err != nil {
			return nil, err
		}
		digest, err := hashMultiPayload(ctx, f)
		_ = f.Close()
		if err != nil {
			return nil, err
		}
		files[i].MultiSHA256 = digest
	}
	return files, nil
}

// A final authenticated receipt is sent only after independently hashing the
// destination files through the existing traversal-safe receive root.
func (c *Client) verifyMultiFiles() (string, error) {
	if c.peerMesh {
		if err := c.verifyMeshFiles(); err != nil {
			return "", err
		}
	}
	required := c.peerMultiVerification
	for _, entry := range c.FilesToTransfer {
		if len(entry.MultiSHA256) > 0 {
			required = true
			break
		}
	}
	if !required {
		return "", nil
	}
	root, err := c.receiveFilesystem()
	if err != nil {
		return "", err
	}
	for _, entry := range c.FilesToTransfer {
		if len(entry.MultiSHA256) != sha256.Size || entry.declined {
			return "", errors.New("multi verification: incomplete or declined manifest")
		}
		f, err := root.Open(path.Join(entry.FolderRemote, entry.Name))
		if err != nil {
			return "", err
		}
		digest, err := hashMultiPayload(c.clientContext(), f)
		_ = f.Close()
		if err != nil {
			return "", err
		}
		if !bytes.Equal(digest, entry.MultiSHA256) {
			return "", errors.New("multi verification: SHA-256 mismatch")
		}
	}
	return multiVerificationFeature, nil
}

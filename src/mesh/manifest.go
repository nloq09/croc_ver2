// Package mesh implements the opt-in manifest/chunk foundation. It does not
// discover peers or transfer data between receivers.
package mesh

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"sort"
	"strings"

	"github.com/schollz/croc/v11/src/receivefs"
)

const (
	Feature          = "mesh-v1"
	Version          = 1
	ChunkSize        = 32 * 1024 // matches native croc requested data frames
	MaxFiles         = 1024
	MaxChunks        = 65536 // 2 GiB at the fixed v1 chunk size
	MaxEnvelopeBytes = 8 * 1024 * 1024
	MaxPathBytes     = 1024
	MaxPeers         = 20
)

var ErrManifest = errors.New("invalid mesh manifest")

type SwarmID string
type FileID string

func NewSwarmID() (SwarmID, error) {
	var b [32]byte
	_, err := rand.Read(b[:])
	return SwarmID(hex.EncodeToString(b[:])), err
}

type File struct {
	ID         FileID   `json:"id"`
	Path       string   `json:"path"`
	Size       int64    `json:"size"`
	ChunkSize  int      `json:"chunk_size"`
	ChunkCount int      `json:"chunk_count"`
	Chunks     []string `json:"chunks"`
	SHA256     string   `json:"sha256"`
}

type Manifest struct {
	Version     int      `json:"version"`
	Swarm       SwarmID  `json:"swarm_id"`
	Files       []File   `json:"files"`
	Directories []string `json:"directories,omitempty"`
	Digest      string   `json:"digest"`
}

// Envelope's public key must be anchored by the sender's authenticated control
// channel. A self-consistent signature or swarm ID alone is never a trust root.
type Envelope struct {
	Manifest  Manifest `json:"manifest"`
	PublicKey []byte   `json:"public_key"`
	Signature []byte   `json:"signature"`
}

type SourceFile struct{ Path, SourcePath string }

func validHex(s string, size int) bool {
	b, err := hex.DecodeString(s)
	return err == nil && len(b) == size && hex.EncodeToString(b) == s
}

func canonicalPath(p string) bool {
	n, err := receivefs.Normalize(p, false)
	if err != nil || n != p || len(p) > MaxPathBytes {
		return false
	}
	for part := range strings.SplitSeq(p, "/") {
		// Reuse multi's private checkpoint namespace policy, including aliases.
		if receivefs.CollisionKey(part) == ".croc-resume" {
			return false
		}
		if stem, tail, alias := strings.Cut(part, "~"); alias && len(stem) <= 6 && tail != "" {
			digits := true
			for _, digit := range tail {
				if digit < '0' || digit > '9' {
					digits = false
				}
			}
			if digits {
				return false
			}
		}
	}
	return true
}

func fileID(swarm SwarmID, f File) FileID {
	b, _ := json.Marshal(struct {
		Swarm  SwarmID
		Path   string
		Size   int64
		SHA256 string
	}{swarm, f.Path, f.Size, f.SHA256})
	h := sha256.Sum256(append([]byte("croc-mesh-file-v1\x00"), b...))
	return FileID(hex.EncodeToString(h[:]))
}

func digest(m Manifest) string {
	m.Digest = ""
	b, _ := json.Marshal(m) // fixed struct field order, sorted canonical entries
	h := sha256.Sum256(append([]byte("croc-mesh-manifest-v1\x00"), b...))
	return hex.EncodeToString(h[:])
}

func validate(m Manifest) error {
	if m.Version != Version || !validHex(string(m.Swarm), 32) || len(m.Files) == 0 || len(m.Files)+len(m.Directories) > MaxFiles {
		return ErrManifest
	}
	entries := make([]receivefs.Entry, 0, len(m.Files)+len(m.Directories))
	chunks := 0
	for i, f := range m.Files {
		if !canonicalPath(f.Path) || (i > 0 && m.Files[i-1].Path >= f.Path) || f.Size < 0 || f.Size > int64(MaxChunks)*ChunkSize || f.ChunkSize != ChunkSize || !validHex(f.SHA256, 32) {
			return ErrManifest
		}
		count := int((f.Size + ChunkSize - 1) / ChunkSize)
		if f.Chunks == nil || f.ChunkCount != count || len(f.Chunks) != count || count > MaxChunks-chunks || f.ID != fileID(m.Swarm, f) {
			return ErrManifest
		}
		chunks += count
		for _, h := range f.Chunks {
			if !validHex(h, 32) {
				return ErrManifest
			}
		}
		if f.Size == 0 {
			h := sha256.Sum256(nil)
			if f.SHA256 != hex.EncodeToString(h[:]) {
				return ErrManifest
			}
		}
		entries = append(entries, receivefs.Entry{Path: f.Path, Kind: receivefs.KindFile})
	}
	for i, p := range m.Directories {
		if !canonicalPath(p) || (i > 0 && m.Directories[i-1] >= p) {
			return ErrManifest
		}
		entries = append(entries, receivefs.Entry{Path: p, Kind: receivefs.KindDirectory})
	}
	if _, err := receivefs.ValidateEntries(entries); err != nil {
		return ErrManifest
	}
	if m.Digest != digest(m) {
		return ErrManifest
	}
	return nil
}

// Build streams regular source files through a single 32KiB buffer. Source
// replacement, size/mtime/mode changes, symlinks and growing inputs are rejected.
// The caller must keep source files immutable for the sharing lifetime.
func Build(ctx context.Context, swarm SwarmID, sources []SourceFile, directories []string) (Manifest, error) {
	return build(ctx, swarm, sources, directories, nil)
}

func build(ctx context.Context, swarm SwarmID, sources []SourceFile, directories []string, afterChunk func()) (Manifest, error) {
	m := Manifest{Version: Version, Swarm: swarm, Directories: append([]string(nil), directories...)}
	if !validHex(string(swarm), 32) || len(sources) == 0 || len(sources)+len(directories) > MaxFiles {
		return m, ErrManifest
	}
	sources = append([]SourceFile(nil), sources...)
	sort.Slice(sources, func(i, j int) bool { return sources[i].Path < sources[j].Path })
	sort.Strings(m.Directories)
	budget := MaxChunks
	for _, source := range sources {
		if err := ctx.Err(); err != nil {
			return Manifest{}, err
		}
		if !canonicalPath(source.Path) {
			return Manifest{}, ErrManifest
		}
		f, err := hashSource(ctx, source, budget, afterChunk)
		if err != nil {
			return Manifest{}, err
		}
		budget -= f.ChunkCount
		f.ID = fileID(swarm, f)
		m.Files = append(m.Files, f)
	}
	m.Digest = digest(m)
	if err := validate(m); err != nil {
		return Manifest{}, err
	}
	return m, nil
}

func hashSource(ctx context.Context, source SourceFile, budget int, afterChunk func()) (File, error) {
	before, err := os.Lstat(source.SourcePath)
	if err != nil {
		return File{}, err
	}
	if !before.Mode().IsRegular() || before.Size() < 0 || before.Size() > int64(budget)*ChunkSize {
		return File{}, ErrManifest
	}
	r, err := os.Open(source.SourcePath)
	if err != nil {
		return File{}, err
	}
	defer r.Close()
	opened, err := r.Stat()
	if err != nil || !os.SameFile(before, opened) {
		return File{}, ErrManifest
	}
	f := File{Path: source.Path, Size: before.Size(), ChunkSize: ChunkSize, Chunks: []string{}}
	h := sha256.New()
	buf := make([]byte, ChunkSize)
	for offset := int64(0); offset < f.Size; {
		if err := ctx.Err(); err != nil {
			return File{}, err
		}
		n := int(min(int64(ChunkSize), f.Size-offset))
		if _, err := io.ReadFull(r, buf[:n]); err != nil {
			return File{}, errors.New("mesh source changed during hashing")
		}
		h.Write(buf[:n])
		sum := sha256.Sum256(buf[:n])
		f.Chunks = append(f.Chunks, hex.EncodeToString(sum[:]))
		offset += int64(n)
		if afterChunk != nil {
			afterChunk()
		}
	}
	var extra [1]byte
	n, readErr := r.Read(extra[:])
	after, statErr := r.Stat()
	current, pathErr := os.Lstat(source.SourcePath)
	if n != 0 || readErr != io.EOF || statErr != nil || pathErr != nil || !current.Mode().IsRegular() || !os.SameFile(before, current) || !os.SameFile(before, after) || before.Size() != after.Size() || !before.ModTime().Equal(after.ModTime()) || before.Mode() != after.Mode() {
		return File{}, errors.New("mesh source changed during hashing")
	}
	f.ChunkCount = len(f.Chunks)
	f.SHA256 = hex.EncodeToString(h.Sum(nil))
	return f, nil
}

func Sign(m Manifest, private ed25519.PrivateKey) (Envelope, error) {
	if len(private) != ed25519.PrivateKeySize || validate(m) != nil {
		return Envelope{}, ErrManifest
	}
	e := Envelope{Manifest: m, PublicKey: append([]byte(nil), private.Public().(ed25519.PublicKey)...), Signature: ed25519.Sign(private, []byte("croc-mesh-signature-v1\x00"+m.Digest))}
	b, err := Encode(e)
	if err != nil {
		return Envelope{}, err
	}
	// Ownership boundary: the signed snapshot never aliases the builder's slices.
	return Decode(b)
}

func Encode(e Envelope) ([]byte, error) {
	if validate(e.Manifest) != nil || len(e.PublicKey) != ed25519.PublicKeySize || len(e.Signature) != ed25519.SignatureSize {
		return nil, ErrManifest
	}
	b, err := json.Marshal(e)
	if err != nil || len(b) > MaxEnvelopeBytes {
		return nil, ErrManifest
	}
	return b, nil
}

func Decode(b []byte) (Envelope, error) {
	if len(b) == 0 || len(b) > MaxEnvelopeBytes {
		return Envelope{}, ErrManifest
	}
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	var e Envelope
	if d.Decode(&e) != nil || d.Decode(new(any)) != io.EOF || validate(e.Manifest) != nil || len(e.PublicKey) != ed25519.PublicKeySize || len(e.Signature) != ed25519.SignatureSize {
		return Envelope{}, ErrManifest
	}
	return e, nil
}

// TrustedManifest can only be constructed by verifying against a public key
// explicitly anchored by the caller, e.g. croc's confirmed PAKE control channel.
type TrustedManifest struct {
	manifest Manifest
	files    map[FileID]int
}

func Authenticate(e Envelope, trustedSender ed25519.PublicKey) (*TrustedManifest, error) {
	b, err := Encode(e)
	if err != nil {
		return nil, err
	}
	e, err = Decode(b)
	if err != nil || !bytes.Equal(e.PublicKey, trustedSender) || !ed25519.Verify(trustedSender, []byte("croc-mesh-signature-v1\x00"+e.Manifest.Digest), e.Signature) {
		return nil, ErrManifest
	}
	t := &TrustedManifest{manifest: e.Manifest, files: make(map[FileID]int)}
	for i, f := range e.Manifest.Files {
		t.files[f.ID] = i
	}
	return t, nil
}

func (t *TrustedManifest) Snapshot() Manifest {
	if t == nil {
		return Manifest{}
	}
	b, _ := json.Marshal(t.manifest)
	var m Manifest
	_ = json.Unmarshal(b, &m)
	return m
}

func (t *TrustedManifest) File(id FileID) (File, bool) {
	if t == nil {
		return File{}, false
	}
	i, ok := t.files[id]
	if !ok {
		return File{}, false
	}
	f := t.manifest.Files[i]
	f.Chunks = append([]string(nil), f.Chunks...)
	return f, true
}

func (t *TrustedManifest) TotalChunks() int {
	n := 0
	if t != nil {
		for _, f := range t.manifest.Files {
			n += f.ChunkCount
		}
	}
	return n
}

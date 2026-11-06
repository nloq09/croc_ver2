package croc

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/schollz/croc/v11/src/models"
	"github.com/schollz/croc/v11/src/receivefs"
	"github.com/schollz/croc/v11/src/redact"
	"github.com/schollz/croc/v11/src/utils"
)

type checkpointFile struct {
	Size     int64
	SHA      []byte
	Verified []byte
	Writable bool
}
type checkpointData struct {
	Consent                             bool
	PreferRelay                         bool
	Version                             int
	Parent, ReceiverID, Token, Manifest string
	Expires, Updated                    time.Time
	Files                               map[string]checkpointFile
}
type resumePlan struct {
	info              FileInfo
	verified          []byte
	coverage, claimed []uint32
	ranges            []int64
	path              string
	checking          []bool
	complete          bool
	remaining         int
}
type resumeCheckpoint struct {
	mu, flushMu       sync.Mutex
	root              *receivefs.Root
	key               []byte
	name              string
	data              checkpointData
	plans             map[int]*resumePlan
	lastFlush         time.Time
	revision, flushed uint64
}

func openResumeCheckpoint(secret string) (result *resumeCheckpoint, resultErr error) {
	parent, err := multiID(secret)
	if err != nil {
		return nil, err
	}
	defer func() { resultErr = redact.Error(resultErr, parent, secret) }()
	root, err := receivefs.OpenRoot(".")
	if err != nil {
		return nil, err
	}
	h := hmac.New(sha256.New, []byte(secret))
	h.Write([]byte("croc-multi-checkpoint-encryption-v1"))
	cp := &resumeCheckpoint{root: root, key: h.Sum(nil), name: path.Join(".croc-resume", parent+".checkpoint"), plans: make(map[int]*resumePlan), data: checkpointData{Version: 1, Parent: parent, Files: make(map[string]checkpointFile)}}
	cp.cleanupStale()
	f, err := root.Open(cp.name)
	if os.IsNotExist(err) {
		return cp, nil
	}
	if err != nil {
		root.Close()
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		root.Close()
		return nil, err
	}
	if info.Size() > (8<<20)+64 {
		return cp, nil
	}
	b, err := io.ReadAll(io.LimitReader(f, (8<<20)+64))
	if err != nil {
		root.Close()
		return nil, err
	}
	block, _ := aes.NewCipher(cp.key)
	aead, _ := cipher.NewGCM(block)
	if len(b) < aead.NonceSize() {
		return cp, nil
	}
	plain, err := aead.Open(nil, b[:aead.NonceSize()], b[aead.NonceSize():], []byte(parent))
	if err != nil {
		return cp, nil
	}
	var data checkpointData
	if json.Unmarshal(plain, &data) != nil || data.Version != 1 || data.Parent != parent || len(data.Files) > 10000 {
		return cp, nil
	}
	if !time.Now().Before(data.Expires) {
		root.Close()
		return nil, recoveryError{"checkpoint expired; use a new invitation"}
	}
	if token, err := hex.DecodeString(data.Token); err != nil || len(token) != 32 {
		return cp, nil
	}
	cp.data = data
	if cp.data.Files == nil {
		cp.data.Files = make(map[string]checkpointFile)
	}
	return cp, nil
}
func (cp *resumeCheckpoint) token() string { cp.mu.Lock(); defer cp.mu.Unlock(); return cp.data.Token }
func (cp *resumeCheckpoint) consented() bool {
	cp.mu.Lock()
	defer cp.mu.Unlock()
	return cp.data.Consent
}

func (cp *resumeCheckpoint) preferRelay() bool {
	cp.mu.Lock()
	defer cp.mu.Unlock()
	return cp.data.PreferRelay
}

func (cp *resumeCheckpoint) fallbackToRelay() error {
	cp.mu.Lock()
	cp.data.PreferRelay = true
	cp.revision++
	cp.mu.Unlock()
	return cp.flush(true)
}
func (cp *resumeCheckpoint) accept() error {
	cp.mu.Lock()
	if cp.data.Consent {
		cp.mu.Unlock()
		return nil
	}
	cp.data.Consent = true
	cp.revision++
	cp.mu.Unlock()
	return cp.flush(true)
}
func (cp *resumeCheckpoint) grant(g recoveryGrant) error {
	token, e1 := hex.DecodeString(g.Token)
	id, e2 := hex.DecodeString(g.ReceiverID)
	manifest, e3 := hex.DecodeString(g.Manifest)
	if e1 != nil || len(token) != 32 || e2 != nil || len(id) != 16 || e3 != nil || len(manifest) != 32 || !time.Now().Before(g.Expires) || g.Expires.After(time.Now().Add(31*time.Minute)) {
		return recoveryError{"invalid grant"}
	}
	cp.mu.Lock()
	if cp.data.Token != "" && (cp.data.ReceiverID != g.ReceiverID || cp.data.Manifest != g.Manifest) {
		cp.mu.Unlock()
		return recoveryError{"checkpoint identity mismatch"}
	}
	cp.data.ReceiverID, cp.data.Token, cp.data.Manifest, cp.data.Expires = g.ReceiverID, g.Token, g.Manifest, g.Expires
	if cp.data.Files == nil {
		cp.data.Files = make(map[string]checkpointFile)
	}
	cp.plans = make(map[int]*resumePlan)
	cp.revision++
	cp.mu.Unlock()
	return cp.flush(true)
}

func (cp *resumeCheckpoint) writeAllowed(index int) bool {
	cp.mu.Lock()
	defer cp.mu.Unlock()
	p := cp.plans[index]
	return p != nil && cp.data.Files[p.path].Writable
}

func (cp *resumeCheckpoint) allowWrite(index int) error {
	cp.mu.Lock()
	p := cp.plans[index]
	if p == nil {
		cp.mu.Unlock()
		return recoveryError{"missing verified chunk plan"}
	}
	entry := cp.data.Files[p.path]
	if entry.Writable {
		cp.mu.Unlock()
		return nil
	}
	entry.Writable = true
	cp.data.Files[p.path] = entry
	cp.revision++
	cp.mu.Unlock()
	return cp.flush(true)
}
func (cp *resumeCheckpoint) flush(force bool) (resultErr error) {
	defer func() { resultErr = redact.Error(resultErr, cp.data.Parent) }()
	cp.flushMu.Lock()
	defer cp.flushMu.Unlock()
	cp.mu.Lock()
	if cp.data.Token == "" || cp.revision == cp.flushed || (!force && time.Since(cp.lastFlush) < 500*time.Millisecond) {
		cp.mu.Unlock()
		return nil
	}
	cp.data.Updated = time.Now()
	plain, err := json.Marshal(cp.data)
	revision := cp.revision
	parent := cp.data.Parent
	cp.mu.Unlock()
	if err != nil {
		return err
	}
	if len(plain) > 8<<20 {
		return errors.New("resume checkpoint too large")
	}
	block, _ := aes.NewCipher(cp.key)
	aead, _ := cipher.NewGCM(block)
	nonce := make([]byte, aead.NonceSize())
	if _, err = rand.Read(nonce); err != nil {
		return err
	}
	encrypted := aead.Seal(nonce, nonce, plain, []byte(parent))
	if err = cp.root.MkdirAll(".croc-resume", 0700); err != nil {
		return err
	}
	var suffix [16]byte
	if _, err = rand.Read(suffix[:]); err != nil {
		return err
	}
	tmp := path.Join(".croc-resume", parent+"."+hex.EncodeToString(suffix[:])+".tmp")
	f, err := cp.root.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	defer cp.root.Remove(tmp)
	_, err = f.Write(encrypted)
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err = cp.root.Rename(tmp, cp.name); err != nil {
		return err
	}
	cp.mu.Lock()
	cp.flushed = revision
	cp.lastFlush = time.Now()
	cp.mu.Unlock()
	return nil
}
func (cp *resumeCheckpoint) close() { _ = cp.flush(true); _ = cp.root.Close() }

// Only app-owned, regular checkpoint/temp names older than twice the maximum
// session lifetime are eligible. Bound directory work and never recurse.
func (cp *resumeCheckpoint) cleanupStale() {
	dir, err := cp.root.Open(".croc-resume")
	if err != nil {
		return
	}
	defer dir.Close()
	for scanned := 0; scanned < 1024; {
		entries, readErr := dir.ReadDir(128)
		for _, entry := range entries {
			scanned++
			parts := strings.Split(entry.Name(), ".")
			valid := len(parts) == 2 && len(parts[0]) == 64 && parts[1] == "checkpoint"
			if len(parts) == 3 && len(parts[0]) == 64 && len(parts[1]) == 32 && parts[2] == "tmp" {
				_, err := hex.DecodeString(parts[1])
				valid = err == nil
			}
			if !valid {
				continue
			}
			if _, err := hex.DecodeString(parts[0]); err != nil {
				continue
			}
			info, err := entry.Info()
			if err != nil || !info.Mode().IsRegular() || time.Since(info.ModTime()) < time.Hour {
				continue
			}
			_ = cp.root.Remove(path.Join(".croc-resume", entry.Name()))
		}
		if readErr != nil || len(entries) == 0 {
			return
		}
	}
}
func (cp *resumeCheckpoint) complete() (resultErr error) {
	defer func() { resultErr = redact.Error(resultErr, cp.data.Parent) }()
	cp.mu.Lock()
	cp.data.Token = ""
	cp.mu.Unlock()
	return cp.root.Remove(cp.name)
}

func bitmapHas(bits []byte, i int) bool { return bits[i/8]&(1<<uint(i%8)) != 0 }
func bitmapSet(bits []byte, i int)      { bits[i/8] |= 1 << uint(i%8) }
func blockLength(size int64, i int) int64 {
	return min(int64(resumeBlockSize), size-int64(i)*resumeBlockSize)
}

func (cp *resumeCheckpoint) plan(ctx context.Context, root *receivefs.Root, index int, info FileInfo) (*resumePlan, bool, error) {
	if info.Size < 0 || info.Size > maxResumeBlocks*int64(resumeBlockSize) || len(info.ResumeChunks) != int((info.Size+resumeBlockSize-1)/resumeBlockSize)*sha256.Size || len(info.MultiSHA256) != sha256.Size {
		return nil, false, recoveryError{"invalid chunk manifest"}
	}
	cp.mu.Lock()
	existing := cp.plans[index]
	cachedComplete := existing != nil && existing.complete
	cp.mu.Unlock()
	if existing != nil {
		return existing, cachedComplete, nil
	}
	blocks := len(info.ResumeChunks) / sha256.Size
	p := &resumePlan{info: info, path: path.Join(info.FolderRemote, info.Name), verified: make([]byte, (blocks+7)/8), coverage: make([]uint32, blocks), claimed: make([]uint32, blocks), checking: make([]bool, blocks)}
	f, err := root.Open(p.path)
	if err != nil && !os.IsNotExist(err) {
		return nil, false, err
	}
	complete := err == nil
	if f != nil {
		defer f.Close()
		buffer := make([]byte, min(int64(resumeBlockSize), max(int64(1), info.Size)))
		for i := range blocks {
			if err = ctx.Err(); err != nil {
				return nil, false, err
			}
			length := blockLength(info.Size, i)
			n, readErr := f.ReadAt(buffer[:length], int64(i)*resumeBlockSize)
			digest := sha256.Sum256(buffer[:n])
			if readErr == nil && int64(n) == length && bytes.Equal(digest[:], info.ResumeChunks[i*32:(i+1)*32]) {
				bitmapSet(p.verified, i)
			} else {
				complete = false
			}
		}
		stat, err := f.Stat()
		if err != nil {
			return nil, false, err
		}
		if stat.Size() != info.Size {
			complete = false
			clear(p.verified)
		}
	}
	step := int64(models.TCP_BUFFER_SIZE / 2)
	p.ranges = []int64{step}
	for i := range blocks {
		if !bitmapHas(p.verified, i) {
			p.remaining++
			start := int64(i) * resumeBlockSize
			count := (blockLength(info.Size, i) + step - 1) / step
			last := len(p.ranges) - 2
			if len(p.ranges) > 1 && p.ranges[last]+p.ranges[last+1]*step == start {
				p.ranges[last+1] += count
			} else {
				p.ranges = append(p.ranges, start, count)
			}
		}
	}
	p.complete = complete
	cp.mu.Lock()
	cp.plans[index] = p
	previous := cp.data.Files[p.path]
	writable := previous.Writable && previous.Size == info.Size && bytes.Equal(previous.SHA, info.MultiSHA256)
	cp.data.Files[p.path] = checkpointFile{Size: info.Size, SHA: append([]byte(nil), info.MultiSHA256...), Verified: append([]byte(nil), p.verified...), Writable: writable}
	cp.revision++
	cp.mu.Unlock()
	if err = cp.flush(false); err != nil {
		return nil, false, err
	}
	return p, complete, nil
}

func (cp *resumeCheckpoint) claimWrite(index int, position int64, length int) error {
	cp.mu.Lock()
	defer cp.mu.Unlock()
	p := cp.plans[index]
	step := int64(models.TCP_BUFFER_SIZE / 2)
	if p == nil || position < 0 || position >= p.info.Size || position%step != 0 || int64(length) != min(step, p.info.Size-position) || !utils.ChunkRangesContain(p.ranges, position) {
		return recoveryError{"unrequested or unaligned chunk"}
	}
	block := int(position / resumeBlockSize)
	bit := uint(position % resumeBlockSize / step)
	if p.claimed[block]&(uint32(1)<<bit) != 0 {
		return recoveryError{"duplicate chunk"}
	}
	p.claimed[block] |= uint32(1) << bit
	return nil
}

func (cp *resumeCheckpoint) onWrite(index int, f *os.File, position int64, length int) error {
	cp.mu.Lock()
	p := cp.plans[index]
	if p == nil {
		cp.mu.Unlock()
		return recoveryError{"missing verified chunk plan"}
	}
	step := int64(models.TCP_BUFFER_SIZE / 2)
	if position < 0 || position%step != 0 || int64(length) != min(step, p.info.Size-position) {
		cp.mu.Unlock()
		return recoveryError{"invalid chunk alignment"}
	}
	block := int(position / resumeBlockSize)
	bit := uint(position % resumeBlockSize / step)
	if block >= len(p.coverage) {
		cp.mu.Unlock()
		return recoveryError{"chunk outside manifest"}
	}
	p.coverage[block] |= uint32(1) << bit
	needed := (blockLength(p.info.Size, block) + step - 1) / step
	mask := uint32((uint64(1) << uint(needed)) - 1)
	if p.checking[block] || bitmapHas(p.verified, block) || p.coverage[block] != mask {
		cp.mu.Unlock()
		return nil
	}
	p.checking[block] = true
	expected := append([]byte(nil), p.info.ResumeChunks[block*32:(block+1)*32]...)
	size := blockLength(p.info.Size, block)
	cp.mu.Unlock()
	buffer := make([]byte, size)
	n, err := f.ReadAt(buffer, int64(block)*resumeBlockSize)
	if err != nil || int64(n) != size {
		return recoveryError{"cannot verify received block"}
	}
	digest := sha256.Sum256(buffer)
	if !bytes.Equal(digest[:], expected) {
		return recoveryError{"received block SHA-256 mismatch"}
	}
	cp.mu.Lock()
	bitmapSet(p.verified, block)
	p.remaining--
	if p.remaining == 0 {
		p.complete = true
	}
	entry := cp.data.Files[p.path]
	entry.Verified = append([]byte(nil), p.verified...)
	cp.data.Files[p.path] = entry
	cp.revision++
	cp.mu.Unlock()
	return cp.flush(false)
}

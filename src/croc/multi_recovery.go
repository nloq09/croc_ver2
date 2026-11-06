package croc

import (
	"bytes"
	"context"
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

	"github.com/schollz/croc/v11/src/message"
	"github.com/schollz/croc/v11/src/models"
	"github.com/schollz/croc/v11/src/receivefs"
)

const multiResumeFeature = "multi-resume-v1"
const resumeBlockSize = 1 << 20
const maxResumeBlocks = 128 * 1024
const recoveryWindow = 2 * time.Minute

type recoveryError struct{ Code string }

func (e recoveryError) Error() string { return "multi recovery: " + e.Code }

type recoveryGrant struct {
	Token, ReceiverID, Manifest string
	Expires                     time.Time
	Attempt                     int
}
type recoveryRecord struct {
	Verifier          [32]byte
	ID                string
	Expires           time.Time
	Leased, Completed bool
	Attempts          int
}
type recoveryRegistry struct {
	mu       sync.Mutex
	records  map[[32]byte]*recoveryRecord
	manifest string
	deadline time.Time
	now      func() time.Time
}

func (r *recoveryRegistry) acquire(token string) (recoveryGrant, *recoveryRecord, error) {
	return r.acquireCredential(token, "")
}
func (r *recoveryRegistry) acquireLookup(lookup string) (recoveryGrant, *recoveryRecord, error) {
	return r.acquireCredential("", lookup)
}
func (r *recoveryRegistry) acquireCredential(token, lookup string) (recoveryGrant, *recoveryRecord, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.now()
	if !now.Before(r.deadline) {
		return recoveryGrant{}, nil, recoveryError{"expired"}
	}
	for key, record := range r.records {
		if !record.Leased && !now.Before(record.Expires) {
			delete(r.records, key)
		}
	}
	var record *recoveryRecord
	if token != "" || lookup != "" {
		var key [32]byte
		if lookup != "" {
			b, err := hex.DecodeString(lookup)
			if err != nil || len(b) != 32 {
				return recoveryGrant{}, nil, recoveryError{"invalid token"}
			}
			copy(key[:], b)
		} else {
			b, err := hex.DecodeString(token)
			if err != nil || len(b) != 32 {
				return recoveryGrant{}, nil, recoveryError{"invalid token"}
			}
			verifier := sha256.Sum256(b)
			key = sha256.Sum256(verifier[:])
		}
		record = r.records[key]
		if record == nil || !now.Before(record.Expires) {
			return recoveryGrant{}, nil, recoveryError{"expired or unknown token"}
		}
		if record.Completed {
			return recoveryGrant{}, nil, recoveryError{"already completed"}
		}
		if record.Leased {
			return recoveryGrant{}, nil, recoveryError{"receiver already active"}
		}
		if record.Attempts >= 5 {
			return recoveryGrant{}, nil, recoveryError{"retry budget exhausted"}
		}
	} else {
		if len(r.records) >= 100 {
			return recoveryGrant{}, nil, recoveryError{"recovery capacity reached"}
		}
		var secret [32]byte
		var id [16]byte
		if _, err := rand.Read(secret[:]); err != nil {
			return recoveryGrant{}, nil, err
		}
		if _, err := rand.Read(id[:]); err != nil {
			return recoveryGrant{}, nil, err
		}
		token = hex.EncodeToString(secret[:])
		verifier := sha256.Sum256(secret[:])
		key := sha256.Sum256(verifier[:])
		record = &recoveryRecord{ID: hex.EncodeToString(id[:]), Expires: r.deadline, Verifier: verifier}
		r.records[key] = record
	}
	record.Leased = true
	record.Attempts++
	record.Expires = r.deadline
	return recoveryGrant{token, record.ID, r.manifest, r.deadline, record.Attempts}, record, nil
}
func (r *recoveryRegistry) lookup(lookup string) ([32]byte, error) {
	var key [32]byte
	b, err := hex.DecodeString(lookup)
	if err != nil || len(b) != 32 {
		return key, recoveryError{"invalid token"}
	}
	copy(key[:], b)
	r.mu.Lock()
	defer r.mu.Unlock()
	record := r.records[key]
	if record == nil || !r.now().Before(record.Expires) || !r.now().Before(r.deadline) {
		return key, recoveryError{"expired or unknown token"}
	}
	return record.Verifier, nil
}

func recoveryCredential(token string) ([32]byte, string, error) {
	var key [32]byte
	b, err := hex.DecodeString(token)
	if err != nil || len(b) != 32 {
		return key, "", recoveryError{"invalid token"}
	}
	key = sha256.Sum256(b)
	lookup := sha256.Sum256(key[:])
	return key, hex.EncodeToString(lookup[:]), nil
}
func recoveryMAC(verifier [32]byte, role string, channel []byte, manifest string, clientNonce, serverNonce []byte) []byte {
	h := hmac.New(sha256.New, verifier[:])
	h.Write([]byte("croc-multi-recovery-" + role + "-v1\x00"))
	binding := sha256.Sum256(channel)
	h.Write(binding[:])
	h.Write([]byte(manifest))
	h.Write(clientNonce)
	h.Write(serverNonce)
	return h.Sum(nil)
}
func (r *recoveryRegistry) release(record *recoveryRecord, attempt int, completed bool) {
	if record == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !record.Leased || record.Attempts != attempt {
		return
	}
	record.Leased = false
	record.Completed = completed
	record.Expires = minTime(r.deadline, r.now().Add(recoveryWindow))
}
func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

type multiRecoveryClient struct {
	lookup                       string
	clientNonce, serverNonce     []byte
	verifier                     [32]byte
	proofTimer                   *time.Timer
	requested, proven            bool
	registry                     *recoveryRegistry
	checkpoint                   *resumeCheckpoint
	bind                         func(context.Context, string, int) error
	sources                      []FileInfo
	lease                        *recoveryRecord
	leaseAttempt                 int
	ready                        bool // owned by the client's control loop; published to data workers before start
	forceRelay, transportStarted bool
}

func (c *Client) sendRecoveryRequest() error {
	r := c.Options.multiRecovery
	token := r.checkpoint.token()
	lookup := ""
	if token != "" {
		key, id, err := recoveryCredential(token)
		if err != nil {
			return err
		}
		r.verifier = key
		lookup = id
		r.clientNonce = make([]byte, 32)
		if _, err = rand.Read(r.clientNonce); err != nil {
			return err
		}
	}
	preferRelay := 0
	if c.peerMultiHybrid && r.checkpoint.preferRelay() {
		preferRelay = 1
	}
	return message.Send(c.connection(0), c.Key, message.Message{Type: message.TypeMultiRecoveryRequest, Message: lookup, Bytes: r.clientNonce, Num: preferRelay})
}

func (c *Client) grantRecovery(grant recoveryGrant, record *recoveryRecord) error {
	r := c.Options.multiRecovery
	r.lease = record
	r.leaseAttempt = grant.Attempt
	if err := verifyResumeSources(c.clientContext(), r.sources); err != nil {
		return c.rejectRecovery(err)
	}
	if r.bind != nil {
		if err := r.bind(c.clientContext(), grant.ReceiverID, grant.Attempt); err != nil {
			return err
		}
	}
	b, _ := json.Marshal(grant)
	if err := message.Send(c.connection(0), c.Key, message.Message{Type: message.TypeMultiRecoveryGrant, Bytes: b}); err != nil {
		return err
	}
	r.ready = true
	return nil
}

func prepareResumeManifest(ctx context.Context, files, folders []FileInfo) ([]FileInfo, string, error) {
	if err := rejectRecoveryNamespace(files, folders); err != nil {
		return nil, "", err
	}
	files = cloneMultiManifest(files)
	if len(files)+len(folders) > 10000 {
		return nil, "", errors.New("resume manifest exceeds 10000 entries")
	}
	blocks := int64(0)
	buffer := make([]byte, resumeBlockSize)
	for i, f := range files {
		if f.Size < 0 || f.Size > maxResumeBlocks*int64(resumeBlockSize) {
			return nil, "", errors.New("resume source outside chunk-hash budget")
		}
		blocks += (f.Size + resumeBlockSize - 1) / resumeBlockSize
		if blocks > maxResumeBlocks {
			return nil, "", errors.New("resume manifest exceeds 128 GiB chunk-hash budget")
		}
		if !f.Mode.IsRegular() || f.Symlink != "" {
			return nil, "", errors.New("resume requires regular files")
		}
		reader, err := os.Open(sourceFilePath(f))
		if err != nil {
			return nil, "", err
		}
		h := sha256.New()
		var readBytes int64
		var chunks []byte
		for {
			if err = ctx.Err(); err != nil {
				break
			}
			var n int
			n, err = io.ReadFull(reader, buffer)
			if n > 0 {
				readBytes += int64(n)
				_, _ = h.Write(buffer[:n])
				digest := sha256.Sum256(buffer[:n])
				chunks = append(chunks, digest[:]...)
			}
			if err != nil {
				if err == io.EOF || err == io.ErrUnexpectedEOF {
					err = nil
				}
				break
			}
		}
		_ = reader.Close()
		if err != nil {
			return nil, "", err
		}
		if readBytes != f.Size {
			return nil, "", recoveryError{"source size changed"}
		}
		if len(f.MultiSHA256) > 0 && !bytes.Equal(h.Sum(nil), f.MultiSHA256) {
			return nil, "", recoveryError{"source changed"}
		}
		files[i].ResumeChunks = chunks
		files[i].MultiSHA256 = h.Sum(nil)
		if int64(len(chunks)/32) != (f.Size+resumeBlockSize-1)/resumeBlockSize {
			return nil, "", recoveryError{"source size changed"}
		}
	}
	return files, resumeManifestID(files, folders), nil
}

// Checkpoint files are receiver-owned. Reject portable spellings and 8.3 path
// aliases in multi mode; internal checkpoint operations still use receivefs.Root.
func rejectRecoveryNamespace(files, folders []FileInfo) error {
	for _, entries := range [][]FileInfo{files, folders} {
		for _, f := range entries {
			name, err := receivefs.Normalize(path.Join(strings.ReplaceAll(f.FolderRemote, "\\", "/"), strings.ReplaceAll(f.Name, "\\", "/")), true)
			if err != nil {
				return err
			}
			for component := range strings.SplitSeq(name, "/") {
				if receivefs.CollisionKey(component) == ".croc-resume" {
					return recoveryError{"checkpoint directory is reserved"}
				}
				stem, tail, alias := strings.Cut(component, "~")
				if alias && len(stem) <= 6 && len(tail) > 0 {
					digits := true
					for _, r := range tail {
						if r < '0' || r > '9' {
							digits = false
							break
						}
					}
					if digits {
						return recoveryError{"short-name aliases are not supported in multi recovery"}
					}
				}
			}
		}
	}
	return nil
}

func validateResumeRanges(ranges []int64, size int64) error {
	if len(ranges) == 0 {
		return nil
	}
	step := int64(models.TCP_BUFFER_SIZE / 2)
	if len(ranges) < 3 || len(ranges)%2 != 1 || len(ranges) > 2*maxResumeBlocks+1 || ranges[0] != step {
		return recoveryError{"invalid requested chunk ranges"}
	}
	end := int64(0)
	for i := 1; i < len(ranges); i += 2 {
		start, count := ranges[i], ranges[i+1]
		if start < end || start < 0 || start >= size || start%step != 0 || count <= 0 || count > (size-start+step-1)/step {
			return recoveryError{"invalid requested chunk ranges"}
		}
		end = min(size, start+count*step)
	}
	return nil
}

func resumeManifestID(files, folders []FileInfo) string {
	type identity struct {
		Path        string
		Size        int64
		SHA, Chunks []byte
	}
	identities := make([]identity, 0, len(files)+len(folders))
	for _, f := range files {
		identities = append(identities, identity{path.Clean(strings.ReplaceAll(f.FolderRemote+"/"+f.Name, "\\", "/")), f.Size, f.MultiSHA256, f.ResumeChunks})
	}
	for _, f := range folders {
		identities = append(identities, identity{Path: path.Clean(strings.ReplaceAll(f.FolderRemote+"/"+f.Name, "\\", "/"))})
	}
	b, _ := json.Marshal(identities)
	digest := sha256.Sum256(append([]byte("croc-multi-manifest-v1/"), b...))
	return hex.EncodeToString(digest[:])
}

func (c *Client) validateResumeManifest(info SenderInfo) error {
	r := c.Options.multiRecovery
	if r == nil || !r.ready || r.checkpoint == nil || !supportsFeature(info.Features, multiResumeFeature) {
		return recoveryError{"missing authenticated recovery grant"}
	}
	if c.Options.Rename || c.Options.Stdout {
		return recoveryError{"resume does not support rename or stdout"}
	}
	if len(info.FilesToTransfer)+len(info.EmptyFoldersToTransfer) > 10000 {
		return recoveryError{"manifest too large"}
	}
	blocks := int64(0)
	for _, f := range info.FilesToTransfer {
		if f.Size < 0 || f.Size > maxResumeBlocks*int64(resumeBlockSize) || len(f.MultiSHA256) != 32 || len(f.ResumeChunks) != int((f.Size+resumeBlockSize-1)/resumeBlockSize)*32 {
			return recoveryError{"invalid chunk manifest"}
		}
		blocks += (f.Size + resumeBlockSize - 1) / resumeBlockSize
	}
	if blocks > maxResumeBlocks {
		return recoveryError{"manifest too large"}
	}
	r.checkpoint.mu.Lock()
	expected := r.checkpoint.data.Manifest
	r.checkpoint.mu.Unlock()
	if resumeManifestID(info.FilesToTransfer, info.EmptyFoldersToTransfer) != expected {
		return recoveryError{"manifest identity mismatch"}
	}
	return nil
}

func verifyResumeSources(ctx context.Context, files []FileInfo) error {
	for _, f := range files {
		reader, err := os.Open(sourceFilePath(f))
		if err != nil {
			return recoveryError{"source unavailable"}
		}
		digest, err := hashMultiPayload(ctx, reader)
		_ = reader.Close()
		if err != nil {
			return err
		}
		if !bytes.Equal(digest, f.MultiSHA256) {
			return recoveryError{"source changed"}
		}
	}
	return nil
}

func (c *Client) processRecovery(m message.Message) error {
	r := c.Options.multiRecovery
	if r == nil || !c.peerMultiResume {
		return recoveryError{"unsupported peer"}
	}
	switch m.Type {
	case message.TypeMultiRecoveryRequest:
		if !c.Options.IsSender || r.registry == nil || r.ready || r.requested {
			return recoveryError{"unexpected request"}
		}
		r.requested = true
		if m.Num < 0 || m.Num > 1 || (m.Num != 0 && !c.peerMultiHybrid) {
			return recoveryError{"invalid recovery route preference"}
		}
		r.forceRelay = m.Num == 1
		if m.Message == "" {
			if len(m.Bytes) != 0 {
				return c.rejectRecovery(recoveryError{"invalid token"})
			}
			grant, record, err := r.registry.acquire("")
			if err != nil {
				return c.rejectRecovery(err)
			}
			return c.grantRecovery(grant, record)
		}
		if len(m.Message) != 64 || len(m.Bytes) != 32 {
			return c.rejectRecovery(recoveryError{"invalid token"})
		}
		verifier, err := r.registry.lookup(m.Message)
		if err != nil {
			return c.rejectRecovery(err)
		}
		r.lookup = m.Message
		r.verifier = verifier
		r.clientNonce = append([]byte(nil), m.Bytes...)
		r.serverNonce = make([]byte, 32)
		if _, err = rand.Read(r.serverNonce); err != nil {
			return err
		}
		tag := recoveryMAC(verifier, "server", c.Key, r.registry.manifest, r.clientNonce, r.serverNonce)
		if err = message.Send(c.connection(0), c.Key, message.Message{Type: message.TypeMultiRecoveryChallenge, Bytes: r.serverNonce, Bytes2: tag}); err != nil {
			return err
		}
		r.proofTimer = time.AfterFunc(5*time.Second, c.closeAttempt)
	case message.TypeMultiRecoveryChallenge:
		if c.Options.IsSender || r.ready || r.proven || r.checkpoint == nil || len(r.clientNonce) != 32 || len(m.Bytes) != 32 || len(m.Bytes2) != 32 {
			return recoveryError{"unexpected recovery challenge"}
		}
		r.checkpoint.mu.Lock()
		manifest := r.checkpoint.data.Manifest
		r.checkpoint.mu.Unlock()
		expected := recoveryMAC(r.verifier, "server", c.Key, manifest, r.clientNonce, m.Bytes)
		if !hmac.Equal(expected, m.Bytes2) {
			return recoveryError{"source recovery proof invalid"}
		}
		r.serverNonce = append([]byte(nil), m.Bytes...)
		r.proven = true
		return message.Send(c.connection(0), c.Key, message.Message{Type: message.TypeMultiRecoveryProof, Bytes: recoveryMAC(r.verifier, "client", c.Key, manifest, r.clientNonce, r.serverNonce)})
	case message.TypeMultiRecoveryProof:
		if !c.Options.IsSender || r.ready || r.proven || r.lookup == "" || r.proofTimer == nil || len(m.Bytes) != 32 {
			return c.rejectRecovery(recoveryError{"invalid recovery proof"})
		}
		if !r.proofTimer.Stop() {
			return c.rejectRecovery(recoveryError{"recovery proof timed out"})
		}
		expected := recoveryMAC(r.verifier, "client", c.Key, r.registry.manifest, r.clientNonce, r.serverNonce)
		if !hmac.Equal(expected, m.Bytes) {
			return c.rejectRecovery(recoveryError{"invalid recovery proof"})
		}
		r.proven = true
		grant, record, err := r.registry.acquireLookup(r.lookup)
		if err != nil {
			return c.rejectRecovery(err)
		}
		return c.grantRecovery(grant, record)
	case message.TypeMultiRecoveryGrant:
		if c.Options.IsSender || r.checkpoint == nil || r.ready || len(m.Bytes) > 2048 {
			return recoveryError{"unexpected grant"}
		}
		var grant recoveryGrant
		if err := json.Unmarshal(m.Bytes, &grant); err != nil {
			return recoveryError{"invalid grant"}
		}
		if token := r.checkpoint.token(); token != "" {
			if !r.proven || grant.Token != "" {
				return recoveryError{"missing source recovery proof"}
			}
			grant.Token = token
		}
		if err := r.checkpoint.grant(grant); err != nil {
			return err
		}
		r.ready = true
	case message.TypeMultiRecoveryReject:
		code := "request rejected"
		for _, allowed := range []string{"expired", "invalid token", "expired or unknown token", "already completed", "receiver already active", "retry budget exhausted", "recovery capacity reached", "source unavailable", "source changed", "invalid recovery proof", "recovery proof timed out"} {
			if m.Message == allowed {
				code = allowed
				break
			}
		}
		return recoveryError{code}
	default:
		return recoveryError{"unexpected recovery message"}
	}
	return nil
}
func (c *Client) rejectRecovery(err error) error {
	code := "request rejected"
	if rejected, ok := errors.AsType[recoveryError](err); ok {
		code = rejected.Code
	}
	_ = message.Send(c.connection(0), c.Key, message.Message{Type: message.TypeMultiRecoveryReject, Message: code})
	return err
}

package croc

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/schollz/croc/v11/src/message"
	"github.com/schollz/croc/v11/src/models"
)

func testRecoveryRegistry(now func() time.Time) *recoveryRegistry {
	return &recoveryRegistry{records: make(map[[32]byte]*recoveryRecord), manifest: strings.Repeat("c", 64), deadline: now().Add(10 * time.Minute), now: now}
}

func TestMultiRecoveryLeaseIsolationReplayExpiry(t *testing.T) {
	now := time.Unix(1000, 0)
	r := testRecoveryRegistry(func() time.Time { return now })
	b, bRecord, err := r.acquire("")
	if err != nil {
		t.Fatal(err)
	}
	c, cRecord, err := r.acquire("")
	if err != nil {
		t.Fatal(err)
	}
	if b.Token == c.Token || b.ReceiverID == c.ReceiverID {
		t.Fatal("identities not independent")
	}
	var wg sync.WaitGroup
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, _, err := r.acquire(c.Token); err == nil {
				t.Error("duplicate active recovery accepted")
			}
		}()
	}
	wg.Wait()
	if cRecord.Attempts != 1 || !bRecord.Leased {
		t.Fatal("duplicate altered another lease")
	}
	r.release(cRecord, c.Attempt, false)
	c2, cRecord2, err := r.acquire(c.Token)
	if err != nil || c2.ReceiverID != c.ReceiverID {
		t.Fatalf("recovery identity: %v", err)
	}
	r.release(cRecord, c.Attempt, false) // stale generation must not revoke c2
	if !cRecord2.Leased {
		t.Fatal("stale release revoked a new generation")
	}
	r.release(cRecord2, c2.Attempt, true)
	if _, _, err := r.acquire(c.Token); err == nil {
		t.Fatal("completed token replay accepted")
	}
	other := testRecoveryRegistry(func() time.Time { return now })
	if _, _, err := other.acquire(b.Token); err == nil {
		t.Fatal("token crossed parent registry")
	}
	r.release(bRecord, b.Attempt, false)
	now = now.Add(recoveryWindow + time.Second)
	if _, _, err := r.acquire(b.Token); err == nil {
		t.Fatal("expired token accepted")
	}
	if _, _, err := r.acquire(strings.Repeat("f", 64)); err == nil {
		t.Fatal("unknown token accepted")
	}
}

func TestMultiRecoveryRetryBudget(t *testing.T) {
	r := testRecoveryRegistry(time.Now)
	g, record, err := r.acquire("")
	if err != nil {
		t.Fatal(err)
	}
	for attempt := 1; attempt <= 5; attempt++ {
		if g.Attempt != attempt {
			t.Fatal("generation mismatch")
		}
		r.release(record, g.Attempt, false)
		if attempt < 5 {
			g, record, err = r.acquire(g.Token)
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	if _, _, err := r.acquire(g.Token); err == nil {
		t.Fatal("retry budget not enforced")
	}
}

func resumeFixture(data []byte, name string) FileInfo {
	digest := sha256.Sum256(data)
	info := FileInfo{Name: name, FolderRemote: ".", Size: int64(len(data)), MultiSHA256: digest[:], Mode: 0600}
	for offset := 0; offset < len(data); offset += resumeBlockSize {
		end := min(len(data), offset+resumeBlockSize)
		chunk := sha256.Sum256(data[offset:end])
		info.ResumeChunks = append(info.ResumeChunks, chunk[:]...)
	}
	return info
}
func grantCheckpoint(t *testing.T, code string, info FileInfo) *resumeCheckpoint {
	t.Helper()
	cp, err := openResumeCheckpoint(code)
	if err != nil {
		t.Fatal(err)
	}
	grant := recoveryGrant{Token: strings.Repeat("a", 64), ReceiverID: strings.Repeat("b", 32), Manifest: resumeManifestID([]FileInfo{info}, nil), Expires: time.Now().Add(10 * time.Minute), Attempt: 1}
	if err = cp.grant(grant); err != nil {
		t.Fatal(err)
	}
	return cp
}

func TestMultiResumeRehashesDiskAndRequestsOnlyMissingRanges(t *testing.T) {
	t.Chdir(t.TempDir())
	data := append(bytes.Repeat([]byte{'A'}, resumeBlockSize), bytes.Repeat([]byte{'B'}, resumeBlockSize)...)
	data = append(data, bytes.Repeat([]byte{'C'}, resumeBlockSize)...)
	info := resumeFixture(data, "payload")
	code, err := GenerateMultiCode()
	if err != nil {
		t.Fatal(err)
	}
	cp := grantCheckpoint(t, code, info)
	defer cp.close()
	f, err := cp.root.OpenFile("payload", os.O_RDWR|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err = f.Truncate(int64(len(data))); err != nil {
		t.Fatal(err)
	}
	if _, err = f.WriteAt(data[:resumeBlockSize], 0); err != nil {
		t.Fatal(err)
	}
	if _, err = f.WriteAt(data[2*resumeBlockSize:], 2*resumeBlockSize); err != nil {
		t.Fatal(err)
	}
	plan, complete, err := cp.plan(t.Context(), cp.root, 0, info)
	if err != nil || complete {
		t.Fatalf("plan: %v", err)
	}
	step := int64(models.TCP_BUFFER_SIZE / 2)
	if !reflect.DeepEqual(plan.ranges, []int64{step, resumeBlockSize, resumeBlockSize / step}) {
		t.Fatalf("missing ranges: %v", plan.ranges)
	}
	if err = cp.claimWrite(0, 0, int(step)); err == nil {
		t.Fatal("verified chunk could be overwritten")
	}
	for position := int64(resumeBlockSize); position < 2*resumeBlockSize; position += step {
		if err = cp.claimWrite(0, position, int(step)); err != nil {
			t.Fatal(err)
		}
		if _, err = f.WriteAt(data[position:position+step], position); err != nil {
			t.Fatal(err)
		}
		if err = cp.onWrite(0, f, position, int(step)); err != nil {
			t.Fatal(err)
		}
	}
	if _, complete, err = cp.plan(t.Context(), cp.root, 0, info); err != nil || !complete {
		t.Fatalf("completed file requested again: %v", err)
	}
	if err = cp.flush(true); err != nil {
		t.Fatal(err)
	}
	if err = cp.claimWrite(0, resumeBlockSize, int(step)); err == nil {
		t.Fatal("duplicate data accepted")
	}
	f.Close()
	cp.close()
	// An encrypted persisted bitmap cannot make changed disk bytes trusted.
	f, err = os.OpenFile("payload", os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.WriteAt([]byte{'X'}, 2*resumeBlockSize)
	f.Close()
	if err != nil {
		t.Fatal(err)
	}
	reloaded, err := openResumeCheckpoint(code)
	if err != nil {
		t.Fatal(err)
	}
	defer reloaded.close()
	if reloaded.token() == "" {
		t.Fatal("checkpoint did not retain recovery identity")
	}
	plan, complete, err = reloaded.plan(t.Context(), reloaded.root, 0, info)
	if err != nil || complete || !reflect.DeepEqual(plan.ranges, []int64{step, 2 * resumeBlockSize, resumeBlockSize / step}) {
		t.Fatalf("tampered disk trusted: %v %v", plan.ranges, err)
	}
}

func TestMultiCheckpointEncryptionAtomicFallbackAndExpiry(t *testing.T) {
	t.Chdir(t.TempDir())
	code, err := GenerateMultiCode()
	if err != nil {
		t.Fatal(err)
	}
	info := resumeFixture([]byte("data"), "payload")
	cp := grantCheckpoint(t, code, info)
	filename := cp.name
	token := cp.token()
	b, err := os.ReadFile(filename)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(b, []byte(token)) || bytes.Contains(b, []byte(code)) || bytes.Contains(b, []byte("Token")) {
		t.Fatal("checkpoint contains plaintext secrets")
	}
	cp.close()
	// A killed writer's temporary file is never selected as a checkpoint.
	if err = os.WriteFile(".croc-resume/interrupted.tmp", []byte("incomplete draft"), 0600); err != nil {
		t.Fatal(err)
	}
	stale := path.Join(".croc-resume", cp.data.Parent+"."+strings.Repeat("d", 32)+".tmp")
	if err = os.WriteFile(stale, []byte("old encrypted draft"), 0600); err != nil {
		t.Fatal(err)
	}
	if err = os.Chtimes(stale, time.Now().Add(-2*time.Hour), time.Now().Add(-2*time.Hour)); err != nil {
		t.Fatal(err)
	}
	cp, err = openResumeCheckpoint(code)
	if err != nil || cp.token() != token {
		t.Fatalf("atomic old checkpoint lost: %v", err)
	}
	if _, err = os.Stat(stale); !os.IsNotExist(err) {
		t.Fatal("stale app-owned temporary file retained")
	}
	if _, err = os.Stat(".croc-resume/interrupted.tmp"); err != nil {
		t.Fatal("cleanup removed an unrelated name")
	}
	cp.close()
	if err = os.WriteFile(filename, b[:len(b)/2], 0600); err != nil {
		t.Fatal(err)
	}
	cp, err = openResumeCheckpoint(code)
	if err != nil || cp.token() != "" {
		t.Fatalf("corrupt checkpoint trusted: %v", err)
	}
	cp.close()
	if err = os.Remove(filename); err != nil {
		t.Fatal(err)
	}
	cp, err = openResumeCheckpoint(code)
	if err != nil || cp.token() != "" {
		t.Fatal("missing checkpoint not fresh")
	}
	cp.close()
	cp = grantCheckpoint(t, code, info)
	cp.mu.Lock()
	cp.data.Expires = time.Now().Add(-time.Second)
	cp.revision++
	cp.mu.Unlock()
	if err = cp.flush(true); err != nil {
		t.Fatal(err)
	}
	cp.close()
	if _, err = openResumeCheckpoint(code); err == nil {
		t.Fatal("expired local checkpoint accepted")
	}
}

func TestMultiResumeSourceChangedWithSameSizeAndTimestamp(t *testing.T) {
	t.Chdir(t.TempDir())
	data := []byte("original source")
	if err := os.WriteFile("source", data, 0600); err != nil {
		t.Fatal(err)
	}
	stat, err := os.Stat("source")
	if err != nil {
		t.Fatal(err)
	}
	info := resumeFixture(data, "source")
	info.FolderSource = "."
	if err = verifyResumeSources(t.Context(), []FileInfo{info}); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile("source", bytes.Repeat([]byte{'X'}, len(data)), 0600); err != nil {
		t.Fatal(err)
	}
	if err = os.Chtimes("source", stat.ModTime(), stat.ModTime()); err != nil {
		t.Fatal(err)
	}
	if err = verifyResumeSources(t.Context(), []FileInfo{info}); err == nil {
		t.Fatal("source identity relied on size/mtime")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err = verifyResumeSources(ctx, []FileInfo{info}); !errors.Is(err, context.Canceled) {
		t.Fatalf("source verification ignored cancellation: %v", err)
	}
}

func TestMultiResumeZeroAndPathBoundaries(t *testing.T) {
	t.Chdir(t.TempDir())
	code, err := GenerateMultiCode()
	if err != nil {
		t.Fatal(err)
	}
	info := resumeFixture(nil, "empty")
	cp := grantCheckpoint(t, code, info)
	defer cp.close()
	if err = os.WriteFile("empty", []byte("not empty"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, complete, err := cp.plan(t.Context(), cp.root, 0, info); err != nil || complete {
		t.Fatalf("nonempty file accepted as empty: %v", err)
	}
	info.Name = "../escape"
	if _, _, err := cp.plan(t.Context(), cp.root, 1, info); err == nil {
		t.Fatal("resume path escaped root")
	}
	if _, err := hex.DecodeString(cp.token()); err != nil {
		t.Fatal("invalid fixture token")
	}
}

func TestMultiResumeSourceChangeAndSenderStop(t *testing.T) {
	baseline := runtime.NumGoroutine()
	t.Chdir(t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	relay := startTestRelayWithContext(t, ctx, 1)
	if err := os.Mkdir("source", 0700); err != nil {
		t.Fatal(err)
	}
	data := bytes.Repeat([]byte("original recovery data\n"), 200000)
	if err := os.WriteFile("source/payload", data, 0600); err != nil {
		t.Fatal(err)
	}
	stat, err := os.Stat("source/payload")
	if err != nil {
		t.Fatal(err)
	}
	files, folders, total, err := GetFilesInfo([]string{"source/payload"}, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	code, err := GenerateMultiCode()
	if err != nil {
		t.Fatal(err)
	}
	o := Options{SharedSecret: code, RelayAddress: relay.address, RelayPassword: "pass123", Curve: "siec", NoPrompt: true, DisableClipboard: true, ThrottleUpload: "1m"}
	events := make(chan MultiEvent, 100)
	ready := make(chan struct{})
	sent := make(chan error, 1)
	senderCtx, stopSender := context.WithCancel(ctx)
	defer stopSender()
	go func() {
		sent <- SendMultiSession(senderCtx, o, MultiConfig{Resume: true, MaxReceivers: 2, OnEvent: func(e MultiEvent) { events <- e }}, files, folders, total, func(string) { close(ready) })
	}()
	select {
	case <-ready:
	case err := <-sent:
		t.Fatalf("startup: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	receiverCtx, stopReceiver := context.WithCancel(ctx)
	received := make(chan error, 1)
	go func() { received <- ReceiveMulti(receiverCtx, o) }()
	for {
		select {
		case e := <-events:
			if e.Receiver.SentBytes > 0 {
				goto transferring
			}
		case <-ctx.Done():
			t.Fatal("no data transferred")
		}
	}
transferring:
	stopReceiver()
	if err := <-received; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel: %v", err)
	}
	for {
		select {
		case e := <-events:
			if e.Kind == "ReceiverDisconnected" {
				goto released
			}
		case <-ctx.Done():
			t.Fatal("lease not released")
		}
	}
released:
	partial, err := os.ReadFile("payload")
	if err != nil {
		t.Fatal(err)
	}
	before := sha256.Sum256(partial)
	data[0] ^= 0xff
	if err = os.WriteFile("source/payload", data, 0600); err != nil {
		t.Fatal(err)
	}
	if err = os.Chtimes("source/payload", stat.ModTime(), stat.ModTime()); err != nil {
		t.Fatal(err)
	}
	if err = ReceiveMulti(ctx, o); err == nil || !strings.Contains(err.Error(), "source changed") {
		t.Fatalf("changed source was not rejected: %v", err)
	}
	after, err := os.ReadFile("payload")
	if err != nil || sha256.Sum256(after) != before {
		t.Fatal("source rejection changed destination")
	}
	stopSender()
	select {
	case err := <-sent:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("sender stop stalled")
	}
	stoppedCtx, stop := context.WithTimeout(ctx, 2*time.Second)
	if err = ReceiveMulti(stoppedCtx, o); err == nil {
		t.Fatal("recovery succeeded after sender stopped")
	}
	stop()
	cancel()
	deadline := time.Now().Add(3 * time.Second)
	for runtime.NumGoroutine() > baseline+4 {
		if time.Now().After(deadline) {
			t.Fatalf("recovery goroutines did not stop: before=%d after=%d", baseline, runtime.NumGoroutine())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestMultiCheckpointHandleLifetime(t *testing.T) {
	t.Chdir(t.TempDir())
	code, err := GenerateMultiCode()
	if err != nil {
		t.Fatal(err)
	}
	for range 30 {
		cp, err := openResumeCheckpoint(code)
		if err != nil {
			t.Fatal(err)
		}
		cp.close()
		if _, err := cp.root.Open("file"); err == nil {
			t.Fatal("checkpoint root descriptor survived close")
		}
	}
}

func TestMultiResumeRejectsReservedPathsAndBadRanges(t *testing.T) {
	for _, name := range []string{".croc-resume/state", ".CROC-RESUME/state", "CROC-R~1/state"} {
		if err := rejectRecoveryNamespace([]FileInfo{{Name: name}}, nil); err == nil {
			t.Fatalf("checkpoint namespace writable: %s", name)
		}
	}
	step := int64(models.TCP_BUFFER_SIZE / 2)
	for _, ranges := range [][]int64{{step}, {1, 0, 1}, {step, 0, 2, step, 1}, {step, 0, 1 << 60}, {step, -step, 1}} {
		if err := validateResumeRanges(ranges, 4*step); err == nil {
			t.Fatalf("invalid ranges accepted: %v", ranges)
		}
	}
	if err := validateResumeRanges([]int64{step, step, 1, 3 * step, 1}, 4*step); err != nil {
		t.Fatal(err)
	}
}

func TestMultiResumeConcurrentSubchunks(t *testing.T) {
	t.Chdir(t.TempDir())
	code, err := GenerateMultiCode()
	if err != nil {
		t.Fatal(err)
	}
	data := append(bytes.Repeat([]byte{0x12}, resumeBlockSize), bytes.Repeat([]byte{0x34}, resumeBlockSize)...)
	info := resumeFixture(data, "payload")
	cp := grantCheckpoint(t, code, info)
	defer cp.close()
	if _, _, err = cp.plan(t.Context(), cp.root, 0, info); err != nil {
		t.Fatal(err)
	}
	f, err := cp.root.OpenFile("payload", os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err = f.Truncate(int64(len(data))); err != nil {
		t.Fatal(err)
	}
	positions := make(chan int64, 64)
	step := int64(models.TCP_BUFFER_SIZE / 2)
	for position := int64(0); position < int64(len(data)); position += step {
		positions <- position
	}
	close(positions)
	errorsFound := make(chan error, 1)
	report := func(err error) {
		select {
		case errorsFound <- err:
		default:
		}
	}
	var workers sync.WaitGroup
	for range 8 {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for position := range positions {
				if err := cp.claimWrite(0, position, int(step)); err != nil {
					report(err)
					return
				}
				if _, err := f.WriteAt(data[position:position+step], position); err != nil {
					report(err)
					return
				}
				if err := cp.onWrite(0, f, position, int(step)); err != nil {
					report(err)
					return
				}
			}
		}()
	}
	workers.Wait()
	select {
	case err := <-errorsFound:
		t.Fatal(err)
	default:
	}
	if _, complete, err := cp.plan(t.Context(), cp.root, 0, info); err != nil || !complete {
		t.Fatalf("parallel block verification: %v", err)
	}
}

func TestMultiRecoveryProofBindsPeerChannelRoleAndManifest(t *testing.T) {
	key, lookup, err := recoveryCredential(strings.Repeat("a", 64))
	if err != nil {
		t.Fatal(err)
	}
	if lookup == strings.Repeat("a", 64) || lookup == hex.EncodeToString(key[:]) {
		t.Fatal("lookup discloses recovery credential")
	}
	clientNonce := bytes.Repeat([]byte{1}, 32)
	serverNonce := bytes.Repeat([]byte{2}, 32)
	channel := bytes.Repeat([]byte{3}, 32)
	manifest := strings.Repeat("c", 64)
	proof := recoveryMAC(key, "server", channel, manifest, clientNonce, serverNonce)
	for _, other := range [][]byte{
		recoveryMAC(key, "client", channel, manifest, clientNonce, serverNonce),
		recoveryMAC(key, "server", bytes.Repeat([]byte{4}, 32), manifest, clientNonce, serverNonce),
		recoveryMAC(key, "server", channel, strings.Repeat("d", 64), clientNonce, serverNonce),
		recoveryMAC(key, "server", channel, manifest, serverNonce, clientNonce),
	} {
		if bytes.Equal(proof, other) {
			t.Fatal("recovery proof can be reflected or relayed across channels")
		}
	}
	t.Chdir(t.TempDir())
	code, err := GenerateMultiCode()
	if err != nil {
		t.Fatal(err)
	}
	cp := grantCheckpoint(t, code, resumeFixture([]byte("data"), "payload"))
	defer cp.close()
	r := &multiRecoveryClient{checkpoint: cp, verifier: key, clientNonce: clientNonce}
	c := &Client{Key: bytes.Repeat([]byte{4}, 32), peerMultiResume: true, Options: Options{multiRecovery: r}}
	if err = c.processRecovery(message.Message{Type: message.TypeMultiRecoveryChallenge, Bytes: serverNonce, Bytes2: proof}); err == nil || r.proven {
		t.Fatal("fake recovery sender authenticated")
	}
	if err = c.processRecovery(message.Message{Type: message.TypeMultiRecoveryGrant, Bytes: []byte(`{"Token":""}`)}); err == nil {
		t.Fatal("grant bypassed recovery proof")
	}
}

func TestMultiResumeRetainsOnlyAcceptedFileOverwriteConsent(t *testing.T) {
	t.Chdir(t.TempDir())
	code, err := GenerateMultiCode()
	if err != nil {
		t.Fatal(err)
	}
	info := resumeFixture([]byte("expected"), "payload")
	if err = os.WriteFile("payload", []byte("keep me!"), 0600); err != nil {
		t.Fatal(err)
	}
	cp := grantCheckpoint(t, code, info)
	if err = cp.accept(); err != nil { // Accepting the manifest is not overwrite consent.
		t.Fatal(err)
	}
	original := receiveOverwriteInput
	t.Cleanup(func() { receiveOverwriteInput = original })
	prompts := 0
	receiveOverwriteInput = func(context.Context, string) (string, error) {
		prompts++
		return "n", nil
	}
	client := func(cp *resumeCheckpoint) *Client {
		c := overwriteTestClient(t, info, Options{multiRecovery: &multiRecoveryClient{checkpoint: cp}})
		c.peerMultiResume = true
		return c
	}
	for range 2 {
		decision, err := client(cp).preflightReceiveFile(0)
		if err == nil || decision.requested {
			t.Fatal("declined overwrite became authorized on restart")
		}
		cp.close()
		cp, err = openResumeCheckpoint(code)
		if err != nil {
			t.Fatal(err)
		}
	}
	if prompts != 2 {
		t.Fatalf("declined overwrite prompts: %d", prompts)
	}
	data, err := os.ReadFile("payload")
	if err != nil || string(data) != "keep me!" {
		t.Fatal("declined destination changed")
	}
	receiveOverwriteInput = func(context.Context, string) (string, error) { return "y", nil }
	if decision, err := client(cp).preflightReceiveFile(0); err != nil || !decision.requested {
		t.Fatalf("accepted overwrite: %+v %v", decision, err)
	}
	cp.close()
	cp, err = openResumeCheckpoint(code)
	if err != nil {
		t.Fatal(err)
	}
	defer cp.close()
	receiveOverwriteInput = func(context.Context, string) (string, error) {
		t.Error("accepted file prompted again on restart")
		return "n", nil
	}
	if decision, err := client(cp).preflightReceiveFile(0); err != nil || !decision.requested {
		t.Fatalf("accepted file recovery: %+v %v", decision, err)
	}
}

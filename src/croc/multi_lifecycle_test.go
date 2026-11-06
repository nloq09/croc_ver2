package croc

import (
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/schollz/croc/v11/src/message"
	"github.com/schollz/croc/v11/src/pakekey"
	"github.com/schollz/croc/v11/src/tcp"
)

func TestMultiStateTransitionsAndTerminalRace(t *testing.T) {
	now := time.Unix(1000, 0)
	r := newReceiverTracker("session", "receiver", 100, func() time.Time { return now })
	if r.transition(ReceiverTransferring, "") {
		t.Fatal("pending skipped authentication")
	}
	now = now.Add(time.Second)
	r.transition(ReceiverAuthenticating, "PAKE")
	now = now.Add(time.Second)
	r.transition(ReceiverWaiting, "authenticated")
	r.sent(25, 30)
	if r.snapshot().SentBytes != 25 || r.snapshot().UploadBytes != 30 {
		t.Fatal("payload counters")
	}
	now = now.Add(time.Second)
	var wg sync.WaitGroup
	for i := range 40 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if i%2 == 0 {
				r.transition(ReceiverCompleted, "done")
			} else {
				r.transition(ReceiverCancelled, "cancel")
			}
		}(i)
	}
	wg.Wait()
	v := r.snapshot()
	if !v.State.Terminal() || len(v.Transitions) != 5 || !v.FinishedAt.Equal(now) {
		t.Fatalf("terminal state: %+v", v)
	}
	r.sent(10, 10)
	if r.snapshot().SentBytes != 25 || r.transition(ReceiverFailed, "late") {
		t.Fatal("terminal state changed")
	}
	v.Transitions[0].Reason = "mutated"
	if r.snapshot().Transitions[0].Reason == "mutated" {
		t.Fatal("snapshot aliases state")
	}
}

func TestMultiPendingTimeoutDoesNotCancelAuthenticatedReceiver(t *testing.T) {
	r := newReceiverTracker("session", "receiver", 1, time.Now)
	r.transition(ReceiverAuthenticating, "")
	if !r.expirePending() || r.expirePending() || r.snapshot().State != ReceiverFailed {
		t.Fatal("timeout not idempotent")
	}
	r = newReceiverTracker("session", "receiver", 1, time.Now)
	r.transition(ReceiverAuthenticating, "")
	r.transition(ReceiverWaiting, "")
	if r.expirePending() {
		t.Fatal("authenticated receiver expired")
	}
}

func TestMultiOutcomeRetainsInflightWriteCounters(t *testing.T) {
	r := newReceiverTracker("session", "receiver", 100, time.Now)
	r.transition(ReceiverAuthenticating, "")
	r.transition(ReceiverWaiting, "")
	r.sent(20, 20)
	r.requestOutcome(ReceiverCancelled, "receiver cancelled")
	r.sent(10, 12) // A write already in progress settles before worker cleanup.
	r.verified()   // A later completion cannot override the reserved cancellation.
	r.transition(ReceiverCompleted, "late completion")
	v := r.snapshot()
	if v.State != ReceiverCancelled || v.SentBytes != 30 || v.UploadBytes != 32 || v.VerifiedBytes != 0 {
		t.Fatalf("final counters: %+v", v)
	}
}

func TestMultiSHA256RejectsTamperedDestination(t *testing.T) {
	t.Chdir(t.TempDir())
	data := []byte("verified payload")
	if err := os.WriteFile("file", data, 0600); err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(data)
	c := &Client{FilesToTransfer: []FileInfo{{Name: "file", FolderRemote: ".", MultiSHA256: digest[:]}}}
	defer c.closeReceiveFilesystem()
	if receipt, err := c.verifyMultiFiles(); err != nil || receipt != multiVerificationFeature {
		t.Fatalf("verification: %s %v", receipt, err)
	}
	if err := os.WriteFile("file", []byte("tampered"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := c.verifyMultiFiles(); err == nil {
		t.Fatal("tampered payload accepted")
	}
}

func TestMultiVerificationRejectsSpecialSources(t *testing.T) {
	for _, mode := range []os.FileMode{os.ModeSymlink, os.ModeNamedPipe, os.ModeDevice} {
		_, err := prepareMultiVerification(t.Context(), []FileInfo{{Name: "not-opened", Mode: mode}})
		if err == nil || !strings.Contains(err.Error(), "regular files") {
			t.Fatalf("special file source: %v", err)
		}
	}
}

func TestMultiLifecyclePendingCancelRejoinAndStop(t *testing.T) {
	t.Chdir(t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	relay := startTestRelayWithContext(t, ctx, 1)
	if err := os.Mkdir("source", 0700); err != nil {
		t.Fatal(err)
	}
	data := []byte(strings.Repeat("life-cycle-data\n", 32768))
	if err := os.WriteFile("source/payload", data, 0600); err != nil {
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
	o := Options{SharedSecret: code, RelayAddress: relay.address, RelayPassword: "pass123", Curve: "siec", NoPrompt: true, DisableLocal: true, DisableClipboard: true, ThrottleUpload: "256k", Overwrite: true}
	ready := make(chan struct{})
	events := make(chan MultiEvent, 100)
	sent := make(chan error, 1)
	senderCtx, stopSender := context.WithCancel(ctx)
	defer stopSender()
	go func() {
		// The timeout must expire the deliberately idle admission, but also allow
		// a real cold PAKE handshake on shared race-instrumented Windows runners.
		sent <- SendMultiSession(senderCtx, o, MultiConfig{MaxReceivers: 2, JoinTimeout: 5 * time.Second, HistoryTTL: 100 * time.Millisecond, OnEvent: func(e MultiEvent) { events <- e }}, files, folders, total, func(string) { close(ready) })
	}()
	select {
	case <-ready:
	case err := <-sent:
		t.Fatalf("startup: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	waitEvent := func(want func(MultiEvent) bool) MultiEvent {
		t.Helper()
		for {
			select {
			case e := <-events:
				if want(e) {
					return e
				}
			case <-ctx.Done():
				t.Fatal("event timeout")
				return MultiEvent{}
			}
		}
	}
	id, _ := multiID(code)
	if _, err := tcp.JoinMulti(ctx, relay.address, "pass123", id); err != nil {
		t.Fatal(err)
	}
	expired := waitEvent(func(e MultiEvent) bool { return e.Kind == "ReceiverFailed" })
	if expired.Receiver.Reason != "authentication timeout" {
		t.Fatalf("pending state: %+v", expired.Receiver)
	}
	nonce, err := tcp.JoinMulti(ctx, relay.address, "pass123", id)
	if err != nil {
		t.Fatal(err)
	}
	bad := o
	bad.SharedSecret = "mc1-" + nonce + "-" + strings.Repeat("0", 64)
	bad.DisableLocal = true
	bad.Transport = TransportAuto
	client, err := NewCtx(ctx, bad)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Receive(); err == nil {
		t.Fatal("wrong PAKE password accepted")
	}
	waitEvent(func(e MultiEvent) bool { return e.Kind == "ReceiverFailed" })
	if _, err := os.Stat("payload"); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("failed authentication accessed file payload")
	}
	// The pending allocation has returned its slot. A real receiver can cancel
	// independently while the owner remains available for a later receiver.
	receiverCtx, cancelReceiver := context.WithCancel(ctx)
	received := make(chan error, 1)
	go func() { received <- ReceiveMulti(receiverCtx, o) }()
	func() {
		for {
			select {
			case e := <-events:
				if e.Receiver.SentBytes > 0 {
					return
				}
			case err := <-received:
				t.Fatalf("receiver ended before payload progress: %v", err)
			case <-ctx.Done():
				t.Fatal("payload progress timeout")
			}
		}
	}()
	cancelReceiver()
	if err := <-received; err == nil {
		t.Fatal("receiver cancellation succeeded unexpectedly")
	}
	cancelEvent := waitEvent(func(e MultiEvent) bool { return e.Kind == "ReceiverDisconnected" })
	if cancelEvent.Receiver.State != ReceiverCancelled {
		t.Fatalf("graceful cancel: %+v", cancelEvent.Receiver)
	}
	if err := ReceiveMulti(ctx, o); err != nil {
		t.Fatalf("replacement receiver: %v", err)
	}
	finished := waitEvent(func(e MultiEvent) bool { return e.Kind == "ReceiverCompleted" })
	if finished.Receiver.VerifiedBytes != int64(len(data)) {
		t.Fatal("verified counter")
	}
	waitEvent(func(e MultiEvent) bool {
		return e.Kind == "ReceiverExpired" && e.Receiver.ReceiverID == finished.Receiver.ReceiverID
	})
	got, err := os.ReadFile("payload")
	if err != nil || sha256.Sum256(got) != sha256.Sum256(data) {
		t.Fatalf("checksum: %v", err)
	}
	select {
	case err := <-sent:
		t.Fatalf("sender exited after one completion: %v", err)
	default:
	}
	stopSender()
	stopSender()
	select {
	case err := <-sent:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("stop: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("sender cleanup stalled")
	}
}

func TestMultiLifecycleRejectsOldPeerBeforeMetadata(t *testing.T) {
	c := &Client{Options: Options{IsSender: true, multiLifecycle: true}}
	if err := c.processMessagePake(message.Message{Version: pakekey.ProtocolVersion}, nil); err == nil || !strings.Contains(err.Error(), "upgrade receiver") {
		t.Fatalf("old receiver: %v", err)
	}
	if c.lifecycleSnapshot().FileInfoTransferred {
		t.Fatal("old peer received metadata")
	}
}

func TestMultiLifecycleDurationWhileWaiting(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	relay := startTestRelayWithContext(t, ctx, 1)
	code, err := GenerateMultiCode()
	if err != nil {
		t.Fatal(err)
	}
	err = SendMultiSession(ctx, Options{SharedSecret: code, RelayAddress: relay.address, RelayPassword: "pass123"}, MultiConfig{MaxReceivers: 2, Duration: 100 * time.Millisecond}, nil, nil, 0, nil)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("session expiry: %v", err)
	}
}

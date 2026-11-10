package croc

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/schollz/croc/v11/src/message"
	"github.com/schollz/croc/v11/src/relayrooms"
	"github.com/schollz/croc/v11/src/tailcattransport"
	"github.com/schollz/croc/v11/src/tcp"
)

// GenerateMultiCode returns a versioned, high-entropy invitation. It must only
// be displayed to the user, never logged or sent verbatim to the relay.
func GenerateMultiCode() (string, error) {
	var b [32]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return "m1-" + hex.EncodeToString(b[:]), nil
}

func IsMultiCode(code string) bool { return strings.HasPrefix(code, "m1-") }

func multiID(code string) (string, error) {
	if !IsMultiCode(code) {
		return "", errors.New("multi mode requires an m1 invitation; omit --code to generate one")
	}
	b, err := hex.DecodeString(strings.TrimPrefix(code, "m1-"))
	if err != nil || len(b) != 32 {
		return "", errors.New("invalid multi-v1 invitation")
	}
	h := sha256.Sum256([]byte("croc-multi-parent-v1/" + code))
	return hex.EncodeToString(h[:]), nil
}

func multiChildCode(code, nonce string) string {
	m := hmac.New(sha256.New, []byte(code))
	m.Write([]byte("croc-multi-child-v1/" + nonce))
	return "mc1-" + nonce + "-" + hex.EncodeToString(m.Sum(nil))
}

func multiOptions(o Options) (Options, error) {
	if o.PublicRelay || o.RelayAddress == "" || o.OnlyLocal || o.IP != "" {
		return o, errors.New("multi-v1 requires an explicit self-hosted --relay (no --local or --ip)")
	}
	if o.Debug || o.Quiet {
		return o, errors.New("multi-v1 does not support --debug or --quiet in this MVP")
	}
	if (o.Transport == TransportDERP && !o.multiHybrid) || o.SendingText || o.ShowQrCode || o.Ask {
		return o, errors.New("multi-v1 supports regular files over relay; no text, qrcode, or derp")
	}
	o.DisableLocal = true
	o.RelayAddress6 = ""
	o.DisableClipboard = true
	o.multiChild = true
	if o.IsSender && !o.multiHybrid {
		o.Transport = TransportRelay
	}
	return o, nil
}

// SendMulti owns at most max independent Clients, each with its own PAKE,
// mutable manifest, open file handles, counters, and cancellation context.
// Policy: max is a lifetime allocation budget (failed joins consume a slot).
// Finish after all allocated transfers settle, cancellation, or the 30m TTL.
func SendMulti(ctx context.Context, o Options, max int, files, folders []FileInfo, total int, ready func(string)) error {
	return sendMultiManaged(ctx, o, MultiConfig{MaxReceivers: max, legacy: true}, files, folders, total, ready)
}

// MultiConfig controls the lifecycle session. Zero CompletionTarget keeps the
// sender available until cancellation or Duration; only verified successes count.
type MultiConfig struct {
	Mesh                                            bool // experimental sender-manifest/chunk foundation; requires Resume
	Resume                                          bool
	ClientRelay                                     bool // client-owned allocation on ordinary relay rooms
	MaxReceivers, CompletionTarget                  int
	Duration, JoinTimeout, ChildTimeout, HistoryTTL time.Duration
	OnEvent                                         func(MultiEvent)
	OnMetrics                                       func(MultiMetrics)
	MaxUploadRate                                   int64 // payload B/s; zero means unlimited
	ReceiverInflight                                int   // chunks per receiver, 1..8; default 2
	WriteTimeout                                    time.Duration
	Transport                                       TransportMode // default relay; auto/derp require authenticated resume and explicit bootstrap
	Tailcat                                         *tailcattransport.Config
	legacy                                          bool
}

func SendMultiSession(ctx context.Context, o Options, config MultiConfig, files, folders []FileInfo, total int, ready func(string)) error {
	return sendMultiManaged(ctx, o, config, files, folders, total, ready)
}

func sendMultiManaged(ctx context.Context, o Options, config MultiConfig, files, folders []FileInfo, total int, ready func(string)) error {
	max := config.MaxReceivers
	if max < 1 || max > 20 || (config.legacy && (max < 2 || max > 5)) {
		return errors.New("--max-receivers must be between 1 and 20 (legacy API: 2..5)")
	}
	if config.ReceiverInflight == 0 {
		config.ReceiverInflight = 2
	}
	if config.WriteTimeout == 0 {
		config.WriteTimeout = 15 * time.Second
	}
	if config.MaxUploadRate < 0 || config.MaxUploadRate > 1<<40 || config.ReceiverInflight < 1 || config.ReceiverInflight > 8 || config.WriteTimeout < 100*time.Millisecond || config.WriteTimeout > time.Minute {
		return errors.New("invalid multi upload limits: rate 0..1TiB/s, receiver-inflight 1..8, write timeout 100ms..1m")
	}
	perReceiverRate, err := ParseMultiUploadRate(o.ThrottleUpload)
	if err != nil {
		return err
	}
	o.IsSender = true
	if config.Transport == "" {
		config.Transport = TransportRelay
	}
	mode, err := ParseTransportMode(string(config.Transport))
	if err != nil {
		return err
	}
	if mode != TransportRelay {
		if config.legacy || !config.Resume || config.Tailcat == nil || config.Tailcat.BootstrapRegion == nil {
			return errors.New("multi hybrid transport requires resume and explicit self-hosted Tailcat region")
		}
		if !tailcattransport.Available() {
			return errors.New("multi hybrid transport is unavailable; use a Tailcat-enabled build or --transport relay")
		}
		if err := config.Tailcat.Validate(); err != nil {
			return err
		}
		if config.Tailcat.StreamCount > 8 {
			return errors.New("multi Tailcat streams must be 1..8")
		}
		o.multiHybrid = true
	}
	o.Transport = mode
	o, err = multiOptions(o)
	if err != nil {
		return err
	}
	id, err := multiID(o.SharedSecret)
	if err != nil {
		return err
	}
	if config.Duration == 0 {
		config.Duration = tcp.MultiTTL
	}
	if config.JoinTimeout == 0 {
		config.JoinTimeout = 20 * time.Second
	}
	if config.ChildTimeout == 0 {
		config.ChildTimeout = 10 * time.Minute
	}
	if config.HistoryTTL == 0 {
		config.HistoryTTL = time.Minute
	}
	if config.Duration <= 0 || config.Duration > tcp.MultiTTL || config.JoinTimeout <= 0 || config.JoinTimeout > 40*time.Second || config.ChildTimeout <= 0 || config.HistoryTTL <= 0 || config.CompletionTarget < 0 || config.CompletionTarget > 20 {
		return errors.New("invalid multi lifecycle policy")
	}
	o.multiLifecycle = !config.legacy
	if config.Mesh {
		if config.legacy || !config.Resume {
			return errors.New("mesh foundation requires multi lifecycle and resume")
		}
		files, o.meshManifest, err = prepareMeshManifest(ctx, files, folders)
		if err != nil {
			return err
		}
	}
	if !config.legacy && !config.Resume {
		files, err = prepareMultiVerification(ctx, files)
		if err != nil {
			return err
		}
	}
	var manifestID string
	if config.Resume {
		if config.legacy {
			return errors.New("resume requires lifecycle mode")
		}
		files, manifestID, err = prepareResumeManifest(ctx, files, folders)
		if err != nil {
			return err
		}
	}
	ctx, cancel := context.WithTimeout(ctx, config.Duration)
	defer cancel()
	var scheduler *uploadScheduler
	if !config.legacy {
		scheduler = newUploadScheduler(ctx, max, config.ReceiverInflight, config.MaxUploadRate, perReceiverRate)
		defer func() { cancel(); <-scheduler.done }()
	}
	var recovery *recoveryRegistry
	if config.Resume {
		deadline, _ := ctx.Deadline()
		recovery = &recoveryRegistry{records: make(map[[32]byte]*recoveryRecord), manifest: manifestID, deadline: deadline, now: time.Now}
	}
	var parent relayrooms.Parent
	if config.ClientRelay {
		parent, err = relayrooms.Listen(ctx, o.RelayAddress, o.RelayPassword, id, max)
	} else if config.legacy {
		parent, err = tcp.CreateMulti(ctx, o.RelayAddress, o.RelayPassword, id, max)
	} else if max == 1 || max > 5 {
		parent, err = tcp.CreateMultiScaled(ctx, o.RelayAddress, o.RelayPassword, id, max)
	} else {
		parent, err = tcp.CreateMultiLifecycle(ctx, o.RelayAddress, o.RelayPassword, id, max)
	}
	if err != nil {
		return err
	}
	defer parent.Close()
	// Zip/stdin sources belong to the parent, and must outlive every child.
	defer func() {
		for _, file := range files {
			if file.TempFile {
				_ = os.Remove(file.Name)
			}
		}
	}()
	if ready != nil {
		ready(o.SharedSecret)
	}
	type childResult struct {
		nonce string
		err   error
	}
	results := make(chan childResult, max)
	type allocation struct {
		nonce string
		err   error
	}
	allocations := make(chan allocation, max)
	readerDone := make(chan struct{})
	var identity [16]byte
	if _, err = rand.Read(identity[:]); err != nil {
		return err
	}
	sessionID := hex.EncodeToString(identity[:])
	go func() {
		defer close(readerDone)
		for {
			nonce, e := parent.Next()
			select {
			case allocations <- allocation{nonce, e}:
			case <-ctx.Done():
				return
			}
			if e != nil {
				return
			}
		}
	}()
	type childSession struct {
		tracker *receiverTracker
		cancel  context.CancelFunc
	}
	active := make(map[string]childSession)
	type recoveryBinding struct {
		nonce, id string
		attempt   int
		done      chan error
	}
	bindings := make(chan recoveryBinding, max)
	history := make(map[string]*receiverTracker)
	last := make(map[string]ReceiverSnapshot)
	lastSample := make(map[string]time.Time)
	var retiredUpload int64
	payloadTotal := int64(0)
	for _, f := range files {
		payloadTotal += f.Size
	}
	emit := func(kind string, t *receiverTracker) {
		v := t.snapshot()
		previous := last[v.ReceiverID]
		now := time.Now()
		if elapsed := now.Sub(lastSample[v.ReceiverID]).Seconds(); !lastSample[v.ReceiverID].IsZero() && elapsed > 0 {
			v.BytesPerSecond = float64(v.UploadBytes-previous.UploadBytes) / elapsed
		}
		lastSample[v.ReceiverID] = now
		last[v.ReceiverID] = v
		upload := retiredUpload
		for _, entry := range history {
			upload += entry.snapshot().UploadBytes
		}
		if config.OnEvent != nil {
			config.OnEvent(MultiEvent{kind, v, upload})
		}
	}
	var wg sync.WaitGroup
	var reconnects, failures int
	lastMetricsAt := time.Now()
	var lastMetricsBytes int64
	publishMetrics := func(final bool) {
		if scheduler == nil || config.OnMetrics == nil {
			return
		}
		m := scheduler.snapshot()
		m.ActiveReceivers = len(active)
		for _, entry := range active {
			if entry.tracker.snapshot().State == ReceiverAuthenticating {
				m.AuthenticatingReceivers++
			}
		}
		if final {
			m.ActiveReceivers, m.AuthenticatingReceivers = 0, 0
		}
		m.Reconnects, m.FailedAttempts = reconnects, failures
		now := time.Now()
		if seconds := now.Sub(lastMetricsAt).Seconds(); seconds > 0 {
			m.PayloadBytesPerSecond = float64(m.PayloadBytes-lastMetricsBytes) / seconds
		}
		lastMetricsAt, lastMetricsBytes = now, m.PayloadBytes
		var mem runtime.MemStats
		runtime.ReadMemStats(&mem)
		m.HeapBytes, m.RuntimeBytes, m.Goroutines = mem.HeapAlloc, mem.Sys, runtime.NumGoroutine()
		config.OnMetrics(m)
	}
	stopReason := "sender stopped"
	defer func() {
		cancel()
		parent.Close()
		<-readerDone
		wg.Wait()
		for _, entry := range active {
			entry.tracker.transition(ReceiverCancelled, stopReason)
			kind := "ReceiverDisconnected"
			if entry.tracker.snapshot().State == ReceiverFailed {
				kind = "ReceiverFailed"
			} else if entry.tracker.snapshot().State == ReceiverCompleted {
				kind = "ReceiverCompleted"
			}
			emit(kind, entry.tracker)
		}
		publishMetrics(true)
	}()
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	settled, failed, completed := 0, 0, 0
	for {
		select {
		case <-ctx.Done():
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				stopReason = "session duration expired"
			}
			return ctx.Err()
		case a := <-allocations:
			if a.err != nil {
				stopReason = "parent disconnected"
				if ctx.Err() != nil {
					return ctx.Err()
				}
				return errors.New("multi parent disconnected")
			}
			if len(active) >= max {
				if !config.legacy {
					_ = parent.Release(a.nonce)
				}
				continue
			}
			if _, err = rand.Read(identity[:]); err != nil {
				return err
			}
			t := newReceiverTracker(sessionID, hex.EncodeToString(identity[:]), payloadTotal, time.Now)
			childCtx, stop := context.WithTimeout(ctx, config.ChildTimeout)
			active[a.nonce] = childSession{t, stop}
			history[t.snapshot().ReceiverID] = t
			emit("ReceiverJoined", t)
			t.transition(ReceiverAuthenticating, "waiting for PAKE")
			child := o
			child.SharedSecret = multiChildCode(o.SharedSecret, a.nonce)
			child.multiProgress = t
			var clientRecovery *multiRecoveryClient
			var upload *uploadLane
			if scheduler != nil {
				upload, err = scheduler.add(config.WriteTimeout)
				if err != nil {
					stop()
					return err
				}
				child.multiUpload = upload
			}
			if recovery != nil {
				nonce := a.nonce
				clientRecovery = &multiRecoveryClient{registry: recovery, sources: files, bind: func(bindCtx context.Context, id string, attempt int) error {
					done := make(chan error, 1)
					select {
					case bindings <- recoveryBinding{nonce, id, attempt, done}:
					case <-bindCtx.Done():
						return bindCtx.Err()
					}
					select {
					case err := <-done:
						return err
					case <-bindCtx.Done():
						return bindCtx.Err()
					}
				}}
				child.multiRecovery = clientRecovery
			}
			wg.Add(1)
			go func(nonce string) {
				defer wg.Done()
				defer stop()
				joinTimer := time.AfterFunc(config.JoinTimeout, func() {
					if t.expirePending() {
						stop()
					}
				})
				defer joinTimer.Stop()
				watchDone := make(chan struct{})
				go func() {
					defer close(watchDone)
					select {
					case <-t.authenticated:
						joinTimer.Stop()
						if !config.legacy {
							_ = parent.Activate(nonce)
						}
					case <-childCtx.Done():
					}
				}()
				client, e := NewCtx(childCtx, child)
				if e == nil {
					if config.Tailcat != nil && child.multiHybrid {
						transportConfig := *config.Tailcat
						transportConfig.BootstrapRegion = transportConfig.BootstrapRegion.Clone()
						client.tailcat.transport = productionTailcatDataTransport{config: transportConfig}
					}
					e = client.Send(cloneMultiManifest(files), cloneMultiManifest(folders), total)
				}
				if clientRecovery != nil {
					if clientRecovery.proofTimer != nil {
						clientRecovery.proofTimer.Stop()
					}
					recovery.release(clientRecovery.lease, clientRecovery.leaseAttempt, t.recoveryCompleted())
				}
				if upload != nil {
					upload.close()
				}
				stop()
				<-watchDone
				results <- childResult{nonce, e}
			}(a.nonce)
			publishMetrics(false)
		case binding := <-bindings:
			entry, ok := active[binding.nonce]
			if !ok {
				binding.done <- recoveryError{"receiver no longer active"}
				continue
			}
			t := entry.tracker
			oldID := t.snapshot().ReceiverID
			emit("ReceiverExpired", t)
			delete(history, oldID)
			delete(last, oldID)
			delete(lastSample, oldID)
			if previous := history[binding.id]; previous != nil {
				retiredUpload += previous.snapshot().UploadBytes
				delete(last, binding.id)
				delete(lastSample, binding.id)
			}
			t.bindRecovery(binding.id, binding.attempt)
			history[binding.id] = t
			kind := "ReceiverAuthenticated"
			if binding.attempt > 1 {
				kind = "ReceiverReconnected"
				reconnects++
			}
			emit(kind, t)
			binding.done <- nil
		case result := <-results:
			entry, ok := active[result.nonce]
			if !ok {
				continue
			}
			entry.cancel()
			delete(active, result.nonce)
			if !config.legacy {
				if e := parent.Release(result.nonce); e != nil && ctx.Err() == nil {
					return errors.New("multi parent release failed")
				}
			}
			t := entry.tracker
			state, reason := ReceiverCompleted, "receiver verified transfer"
			if result.err != nil {
				state, reason = ReceiverFailed, "transfer failed"
				if rejected, ok := errors.AsType[recoveryError](result.err); ok {
					reason = rejected.Code
				}
				if ctx.Err() != nil {
					state, reason = ReceiverCancelled, "sender stopped"
				} else if isTransferDisconnectError(result.err) {
					state, reason = ReceiverDisconnected, "connection lost"
				} else if errors.Is(result.err, context.DeadlineExceeded) {
					reason = "transfer timed out"
				}
			}
			t.transition(state, reason)
			kind := "ReceiverCompleted"
			if t.snapshot().State == ReceiverCompleted {
				completed++
			} else {
				failed++
				failures++
				kind = "ReceiverDisconnected"
				if t.snapshot().State == ReceiverFailed {
					kind = "ReceiverFailed"
				}
			}
			emit(kind, t)
			publishMetrics(false)
			settled++
			if config.legacy && settled == max {
				if failed > 0 {
					return fmt.Errorf("multi transfer: %d of %d receivers failed", failed, max)
				}
				return nil
			}
			if !config.legacy && config.CompletionTarget > 0 && completed >= config.CompletionTarget {
				stopReason = "completion target reached"
				return nil
			}
		case now := <-ticker.C:
			publishMetrics(false)
			for key, t := range history {
				v := t.snapshot()
				if v.State.Terminal() && now.Sub(v.FinishedAt) > config.HistoryTTL {
					emit("ReceiverExpired", t)
					retiredUpload += v.UploadBytes
					delete(history, key)
					delete(last, key)
					delete(lastSample, key)
					continue
				}
				if previous := last[key]; !v.State.Terminal() && (v.State != previous.State || v.Transport != previous.Transport || v.UploadBytes != previous.UploadBytes || v.VerifiedBytes != previous.VerifiedBytes || previous.BytesPerSecond > 0) {
					emit("ReceiverProgress", t)
				}
			}
		}
	}
}

func cloneMultiManifest(files []FileInfo) []FileInfo {
	copyFiles := append([]FileInfo(nil), files...)
	for i := range copyFiles {
		copyFiles[i].Hash = append([]byte(nil), copyFiles[i].Hash...)
		copyFiles[i].MultiSHA256 = append([]byte(nil), copyFiles[i].MultiSHA256...)
		copyFiles[i].ResumeChunks = append([]byte(nil), copyFiles[i].ResumeChunks...)
	}
	return copyFiles
}

func ReceiveMulti(ctx context.Context, o Options) error {
	if _, err := multiOptions(o); err != nil {
		return err
	}
	cp, err := openResumeCheckpoint(o.SharedSecret)
	if err != nil {
		return err
	}
	defer cp.close()
	var retryDeadline time.Time
	for attempt := range 5 {
		attemptCtx := ctx
		cancel := func() {}
		if !retryDeadline.IsZero() {
			attemptCtx, cancel = context.WithDeadline(ctx, retryDeadline)
		}
		err = receiveMultiAttempt(attemptCtx, o, cp)
		cancel()
		if err == nil {
			if cp.token() != "" {
				if e := cp.complete(); e != nil && !os.IsNotExist(e) {
					return e
				}
			}
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if e := cp.flush(true); e != nil {
			return e
		}
		var protocolErr recoveryError
		if isMultiRouteProtocolError(err) {
			return err
		}
		var routeFailure multiRouteDisconnect
		routeRetry := errors.As(err, &routeFailure)
		if routeRetry {
			if err := cp.fallbackToRelay(); err != nil {
				return err
			}
		}
		var netErr net.Error
		if cp.token() == "" || errors.As(err, &protocolErr) || (!routeRetry && !isTransferDisconnectError(err) && !errors.Is(err, io.EOF) && !errors.Is(err, ErrRelayConnection) && !errors.As(err, &netErr)) {
			return err
		}
		if attempt == 4 {
			return errors.New("multi recovery retry budget exhausted")
		}
		if retryDeadline.IsZero() {
			retryDeadline = time.Now().Add(recoveryWindow)
		}
		if !time.Now().Before(retryDeadline) {
			return errors.New("multi recovery window expired")
		}
		var jitter [1]byte
		if _, e := rand.Read(jitter[:]); e != nil {
			return e
		}
		delay := min(reconnectBackoff(attempt+1), 2*time.Second)
		delay += time.Duration(jitter[0]) * delay / 1024
		fmt.Fprintln(os.Stderr, "Transfer interrupted; retrying authenticated recovery...")
		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		}
	}
	return err
}

func receiveMultiAttempt(ctx context.Context, o Options, cp *resumeCheckpoint) error {
	o.IsSender = false
	o, err := multiOptions(o)
	if err != nil {
		return err
	}
	id, err := multiID(o.SharedSecret)
	if err != nil {
		return err
	}
	var nonce string
	if o.ClientRelay {
		nonce, err = relayrooms.Join(ctx, o.RelayAddress, o.RelayPassword, id)
	} else {
		nonce, err = tcp.JoinMulti(ctx, o.RelayAddress, o.RelayPassword, id)
	}
	if err != nil {
		return err
	}
	o.SharedSecret = multiChildCode(o.SharedSecret, nonce)
	o.IsSender = false
	o.Transport = TransportAuto
	o.multiLifecycle = true
	// Keep the transfer alive briefly after an external cancellation so that an
	// authenticated cancel/ack can precede closing data channels. If unreachable,
	// a 100ms bound falls back to local cancellation and normal disconnect cleanup.
	transferCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Minute)
	defer cancel()
	tracker := newReceiverTracker("", "", 0, time.Now)
	tracker.transition(ReceiverAuthenticating, "waiting for PAKE")
	o.multiProgress = tracker
	o.multiRecovery = &multiRecoveryClient{checkpoint: cp}
	client, err := NewCtx(transferCtx, o)
	if err != nil {
		return err
	}
	if o.multiTailcat != nil {
		client.tailcat.transport = o.multiTailcat
	}
	callbackDone := make(chan struct{})
	stopCallback := context.AfterFunc(ctx, func() {
		defer close(callbackDone)
		select {
		case <-tracker.authenticated:
			if control := client.connection(0); control != nil {
				if !tracker.lifecyclePeer.Load() {
					client.SendError()
					cancel()
					return
				}
				_ = control.Connection().SetWriteDeadline(time.Now().Add(100 * time.Millisecond))
				if e := message.Send(control, client.Key, message.Message{Type: message.TypeMultiCancel}); e == nil {
					select {
					case <-tracker.cancelAck:
					case <-time.After(100 * time.Millisecond):
					}
				}
			}
		default:
		}
		cancel()
	})
	defer func() {
		if !stopCallback() {
			<-callbackDone
		}
	}()
	err = client.Receive()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if client.peerMultiHybrid && !client.peerRequiresTailcat() && client.selectedDataTransport.Load() == selectedTransportTailcat && !isMultiRouteProtocolError(err) && (isTransferDisconnectError(err) || errors.Is(err, ErrDERPConnection)) {
		return multiRouteDisconnect{err}
	}
	return err
}

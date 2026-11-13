package meshexchange

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"time"

	"github.com/schollz/croc/v11/src/mesh"
	"github.com/schollz/croc/v11/src/meshcontrol"
)

type Config struct {
	Inflight                  int
	RequestTimeout, PeerGrace time.Duration
	Endgame                   bool
	Scalable                  bool
	SeedConcurrency           int
	// ChunkStart is an optional cohort-assigned cyclic download offset.
	// Nil derives an independent order from the authenticated source channel.
	ChunkStart *int
	// AutoResume reuses partial file bytes across independently authenticated sessions.
	AutoResume bool
	// ResumeSecret is invitation material for opening older encrypted checkpoints.
	ResumeSecret string
	// Upload reuses an external shared budget. finish must run after actual Send.
	Upload        func(context.Context, string, int) (finish func(int64), err error)
	ReleaseUpload func(string)
}

func (c Config) defaults() Config {
	if c.Inflight == 0 {
		c.Inflight = 2
	}
	if c.RequestTimeout == 0 {
		c.RequestTimeout = 2 * time.Second
	}
	if c.SeedConcurrency == 0 {
		c.SeedConcurrency = 2
	}
	return c
}

type Stats struct {
	BytesFromSender                                            int64  `json:"bytes_from_sender"`
	BytesFromPeers                                             int64  `json:"bytes_from_peers"`
	PayloadBytesSent                                           int64  `json:"payload_bytes_sent"`
	DataPayloadReceived                                        int64  `json:"data_payload_received"`
	VerifiedChunks                                             int    `json:"verified_chunks"`
	RecoveredBytes                                             int64  `json:"recovered_bytes"`
	FramedWireBytesSent                                        int64  `json:"framed_wire_bytes_sent"`
	Goroutines                                                 int    `json:"goroutines"`
	HeapBytes                                                  uint64 `json:"heap_bytes"`
	ConnectedLinks                                             int    `json:"connected_links"`
	Requests, ACKs, Cancels, CorruptChunks, LateData, NotFound int
	Scheduler                                                  SchedulerStats `json:"scheduler"`
}
type endpointLink struct {
	id        string
	budgetID  string
	transport meshcontrol.ChunkLink
	ctx       context.Context
	cancel    context.CancelFunc
	out       chan Frame
	jobs      chan Frame
	mu        sync.Mutex
	serving   map[uint64]serveTask
}
type serveTask struct {
	ctx    context.Context
	cancel context.CancelFunc
}

// Endpoint is one source or receiver; mutable clients, stores and schedulers are
// never shared between different receivers. Only immutable manifests are shared.
type Endpoint struct {
	mu            sync.Mutex
	ctx           context.Context
	cancel        context.CancelFunc
	config        Config
	source        bool
	destination   string
	envelope      []byte
	manifest      mesh.Manifest
	store         *Store
	scheduler     *ChunkScheduler
	ready, done   chan struct{}
	wake          chan struct{}
	finishOnce    sync.Once
	err           error
	links         map[string]*endpointLink
	stats         Stats
	wg            sync.WaitGroup
	closed        bool
	sourceOffline time.Time
	linkSequence  uint64
	// Fault injection is private to tests; no production flag can corrupt DATA.
	beforeData func(context.Context, *Frame) error
}

func newEndpoint(ctx context.Context, c Config) *Endpoint {
	ctx, cancel := context.WithCancel(ctx)
	e := &Endpoint{ctx: ctx, cancel: cancel, config: c.defaults(), ready: make(chan struct{}), done: make(chan struct{}), wake: make(chan struct{}, 1), links: map[string]*endpointLink{}}
	e.wg.Add(1)
	go e.loop()
	return e
}
func NewSource(ctx context.Context, envelope mesh.Envelope, file string, c Config) (*Endpoint, error) {
	trusted, err := mesh.Authenticate(envelope, ed25519.PublicKey(envelope.PublicKey))
	if err != nil {
		return nil, err
	}
	if !c.Scalable && trusted.TotalChunks() > LegacyMaxChunks {
		return nil, meshcontrol.ErrCapability
	}
	if c.defaults().SeedConcurrency < 1 || c.defaults().SeedConcurrency > 4 {
		return nil, ErrProtocol
	}
	wire, err := mesh.Encode(envelope)
	if err != nil {
		return nil, err
	}
	store, err := newSourceStore(ctx, trusted, file)
	if err != nil {
		return nil, err
	}
	scheduler, err := NewChunkScheduler(store.entry.ChunkCount, c.defaults().Inflight, c.defaults().RequestTimeout, c.PeerGrace, c.Endgame)
	if err != nil {
		store.Close()
		return nil, err
	}
	e := newEndpoint(ctx, c)
	e.source = true
	e.store = store
	e.manifest = trusted.Snapshot()
	e.envelope = wire
	e.scheduler = scheduler
	close(e.ready)
	e.complete(nil)
	return e, nil
}
func NewReceiver(ctx context.Context, destination string, c Config) (*Endpoint, error) {
	c = c.defaults()
	if c.ChunkStart != nil && (*c.ChunkStart < 0 || *c.ChunkStart >= MaxChunks) {
		return nil, ErrProtocol
	}
	if c.ChunkStart != nil {
		start := *c.ChunkStart
		c.ChunkStart = &start // caller cannot change the live scheduling policy
	}
	if c.SeedConcurrency < 1 || c.SeedConcurrency > 4 {
		return nil, ErrProtocol
	}
	if _, err := NewChunkScheduler(0, c.Inflight, c.RequestTimeout, c.PeerGrace, c.Endgame); err != nil {
		return nil, err
	}
	e := newEndpoint(ctx, c)
	e.destination = destination
	return e, nil
}
func (e *Endpoint) Identity() (mesh.SwarmID, string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.manifest.Swarm, e.manifest.Digest
}
func (e *Endpoint) Capability() string {
	if e.config.Scalable {
		return meshcontrol.ScaleFeature
	}
	return meshcontrol.ChunkFeature
}
func (e *Endpoint) Done() <-chan struct{} { return e.done }
func (e *Endpoint) Err() error            { e.mu.Lock(); defer e.mu.Unlock(); return e.err }
func (e *Endpoint) complete(err error) {
	e.finishOnce.Do(func() { e.mu.Lock(); e.err = err; e.mu.Unlock(); close(e.done) })
}
func (e *Endpoint) Snapshot() Stats {
	e.mu.Lock()
	defer e.mu.Unlock()
	s := e.stats
	s.ConnectedLinks = len(e.links)
	s.Goroutines = runtime.NumGoroutine()
	var mem runtime.MemStats
	runtime.ReadMemStats(&mem)
	s.HeapBytes = mem.HeapAlloc
	for _, l := range e.links {
		if l.transport.WireSent != nil {
			s.FramedWireBytesSent += l.transport.WireSent()
		}
	}
	if e.store != nil {
		s.VerifiedChunks = e.store.verified.Count()
		s.RecoveredBytes = e.store.recovered
	}
	if e.scheduler != nil {
		s.Scheduler = e.scheduler.Snapshot()
	}
	return s
}
func (e *Endpoint) Close() error {
	e.mu.Lock()
	e.closed = true
	e.cancel()
	e.mu.Unlock()
	e.wg.Wait()
	e.mu.Lock()
	store := e.store
	e.mu.Unlock()
	if store != nil {
		return store.Close()
	}
	return nil
}

type bootstrap struct {
	Kind       string `json:"kind"`
	Capability string `json:"capability"`
	Part       int    `json:"part"`
	Total      int    `json:"total"`
	Data       []byte `json:"data,omitempty"`
}

const bootstrapPage = 8 * 1024
const maxBootstrapBytes = 128 * 1024

func (e *Endpoint) Bootstrap(ctx context.Context, s *meshcontrol.Session, authority bool, swarm mesh.SwarmID, hash string) error {
	deadline := time.Now().Add(10 * time.Second)
	limit := maxBootstrapBytes
	if e.config.Scalable {
		limit = mesh.MaxEnvelopeBytes
		deadline = time.Now().Add(time.Minute)
	}
	if authority {
		if !e.source || len(e.envelope) > limit {
			return ErrProtocol
		}
		total := (len(e.envelope) + bootstrapPage - 1) / bootstrapPage
		for part := range total {
			start := part * bootstrapPage
			end := min(start+bootstrapPage, len(e.envelope))
			if err := s.Send(bootstrap{"MANIFEST", e.Capability(), part, total, e.envelope[start:end]}); err != nil {
				return err
			}
		}
		return nil
	}
	e.mu.Lock()
	already := e.store != nil || e.closed
	e.mu.Unlock()
	if already {
		return ErrProtocol
	}
	var wire []byte
	total := -1
	for part := 0; total < 0 || part < total; part++ {
		var page bootstrap
		if err := s.Receive(&page, deadline); err != nil {
			return err
		}
		if page.Kind != "MANIFEST" || page.Capability != e.Capability() || page.Part != part || page.Total < 1 || page.Total > limit/bootstrapPage || len(page.Data) == 0 || len(page.Data) > bootstrapPage || total >= 0 && page.Total != total {
			return ErrProtocol
		}
		total = page.Total
		if len(wire)+len(page.Data) > limit {
			return ErrProtocol
		}
		wire = append(wire, page.Data...)
	}
	envelope, err := mesh.Decode(wire)
	if err != nil || envelope.Manifest.Swarm != swarm || envelope.Manifest.Digest != hash {
		return ErrProtocol
	}
	// This signing key is anchored by the confirmed original sender channel,
	// never by a peer-supplied self-signed envelope or HAVE claim.
	trusted, err := mesh.Authenticate(envelope, ed25519.PublicKey(envelope.PublicKey))
	if err != nil {
		return err
	}
	if !e.config.Scalable && trusted.TotalChunks() > LegacyMaxChunks {
		return meshcontrol.ErrCapability
	}
	if e.config.AutoResume {
		channelID := s.ChannelID()
		e.mu.Lock()
		if e.closed {
			e.mu.Unlock()
			return context.Canceled
		}
		e.manifest = trusted.Snapshot()
		e.wg.Go(func() {
			// Let the control channel start heartbeating while a large partial
			// is rehashed. Data workers wait for ready before requesting chunks.
			if err := e.prepareReceiver(e.ctx, trusted, channelID); err != nil {
				e.complete(err)
				e.cancel()
			}
		})
		e.mu.Unlock()
		return nil
	}
	return e.prepareReceiver(ctx, trusted, s.ChannelID())
}

func (e *Endpoint) prepareReceiver(ctx context.Context, trusted *mesh.TrustedManifest, channelID string) error {
	var store *Store
	var err error
	if e.config.AutoResume {
		store, err = newAutoResumeStore(ctx, trusted, e.destination, e.config.ResumeSecret)
	} else if e.config.ResumeSecret != "" {
		store, err = newPersistentStore(ctx, trusted, e.destination, e.config.ResumeSecret)
	} else {
		store, err = newReceiveStore(trusted, e.destination)
	}
	if err != nil {
		return err
	}
	scheduler, err := NewChunkScheduler(store.entry.ChunkCount, e.config.Inflight, e.config.RequestTimeout, e.config.PeerGrace, e.config.Endgame)
	if err != nil {
		store.Close()
		return err
	}
	order := sha256.Sum256([]byte("croc/mesh/chunk-order/v1/" + channelID))
	start := int(binary.BigEndian.Uint64(order[:8]) % uint64(max(1, store.entry.ChunkCount)))
	if e.config.ChunkStart != nil {
		start = *e.config.ChunkStart
	}
	if err = scheduler.setStart(start); err != nil {
		store.Close()
		return err
	}
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		store.Close()
		return context.Canceled
	}
	if err = scheduler.Restore(store.verified, store.entry.ID); err != nil {
		e.mu.Unlock()
		store.Close()
		return err
	}
	e.store = store
	e.manifest = trusted.Snapshot()
	e.scheduler = scheduler
	close(e.ready)
	e.mu.Unlock()
	return nil
}
func (e *Endpoint) frame(kind string, index int, request uint64) Frame {
	m := Frame{Kind: kind, Version: Version, Swarm: e.manifest.Swarm, Digest: e.manifest.Digest}
	if kind != "PING" {
		m.File = e.store.entry.ID
	}
	if kind != "PING" && kind != "BITFIELD" {
		m.Index = index
		m.Offset, m.Size, _ = bounds(e.store.entry, index)
		m.Request = request
	}
	return m
}
func (e *Endpoint) queue(l *endpointLink, m Frame) bool {
	select {
	case l.out <- m:
		return true
	case <-l.ctx.Done():
		return false
	default:
		l.cancel()
		return false
	}
}
func (e *Endpoint) lookup(id string) *endpointLink {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.links[id]
}
func (e *Endpoint) announce(index int) {
	if e.config.Scalable {
		return
	} // coalesce large-swarm HAVE into bounded bitfields
	e.mu.Lock()
	links := make([]*endpointLink, 0, len(e.links))
	for _, l := range e.links {
		links = append(links, l)
	}
	e.mu.Unlock()
	for _, l := range links {
		if l.transport.CanSeed() {
			e.queue(l, e.frame("HAVE", index, 0))
		}
	}
}
func (e *Endpoint) loop() {
	defer e.wg.Done()
	select {
	case <-e.ctx.Done():
		e.complete(e.ctx.Err())
		return
	case <-e.ready:
	}
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		now := time.Now()
		select {
		case <-e.ctx.Done():
			e.complete(e.ctx.Err())
			return
		case <-e.wake:
		case now = <-ticker.C:
		}
		if e.source {
			continue
		}
		if e.scheduler.Complete() && e.store.Complete() {
			if err := e.store.Finalize(e.ctx); err != nil {
				e.complete(err)
				e.cancel()
				return
			}
			e.complete(nil)
			continue
		}
		e.mu.Lock()
		offline := e.sourceOffline
		e.mu.Unlock()
		if !offline.IsZero() && now.Sub(offline) >= 2*time.Second && !e.scheduler.Available(now) {
			e.complete(ErrInsufficientAvailability)
			e.cancel()
			return
		}
		for _, r := range e.scheduler.Expire(now) {
			if l := e.lookup(r.Peer); l != nil {
				e.queue(l, e.frame("CANCEL", r.Index, r.ID))
				e.mu.Lock()
				e.stats.Cancels++
				e.mu.Unlock()
			}
		}
		requests, err := e.scheduler.Pick(now)
		if err != nil {
			e.complete(err)
			e.cancel()
			return
		}
		for _, r := range requests {
			if l := e.lookup(r.Peer); l != nil && e.queue(l, e.frame("REQUEST", r.Index, r.ID)) {
				e.mu.Lock()
				e.stats.Requests++
				e.mu.Unlock()
			} else {
				e.scheduler.Reject(r.Peer, r.ID, r.Index)
			}
		}
	}
}
func (e *Endpoint) Run(parent context.Context, transport meshcontrol.ChunkLink) error {
	// The remote may send availability and heartbeat frames before local
	// recovery is done. Drain them so its bounded mailbox stays live. The
	// peer repeats its full bitfield; no requests are issued before ready.
waiting:
	for {
		select {
		case <-e.ready:
			break waiting
		default:
		}
		select {
		case <-e.ready:
			break waiting
		case <-transport.Receive:
		case <-e.ctx.Done():
			return e.ctx.Err()
		case <-parent.Done():
			return parent.Err()
		}
	}
	ctx, cancel := context.WithCancel(parent)
	stop := context.AfterFunc(e.ctx, cancel)
	defer stop()
	defer cancel()
	l := &endpointLink{id: transport.Remote.ID, transport: transport, ctx: ctx, cancel: cancel, out: make(chan Frame, 8), jobs: make(chan Frame, 4), serving: map[uint64]serveTask{}}
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return context.Canceled
	}
	e.wg.Add(1)
	e.linkSequence++
	l.budgetID = fmt.Sprintf("%s/%d", l.id, e.linkSequence)
	if old := e.links[l.id]; old != nil {
		old.cancel()
		e.scheduler.RemovePeer(l.id)
	}
	if err := e.scheduler.AddPeer(l.id, transport.Origin); err != nil {
		e.mu.Unlock()
		e.wg.Done()
		return err
	}
	e.links[l.id] = l
	e.mu.Unlock()
	defer e.wg.Done()
	defer func() {
		e.mu.Lock()
		if l.transport.WireSent != nil {
			e.stats.FramedWireBytesSent += l.transport.WireSent()
		}
		if e.links[l.id] == l {
			delete(e.links, l.id)
			e.scheduler.RemovePeer(l.id)
		}
		e.mu.Unlock()
	}()
	var workers sync.WaitGroup
	if e.config.ReleaseUpload != nil {
		defer e.config.ReleaseUpload(l.budgetID)
	}
	workers.Go(func() { e.writer(l) })
	for range e.config.SeedConcurrency {
		workers.Go(func() { e.serve(l) })
	}
	defer func() { cancel(); workers.Wait() }()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case raw := <-transport.Receive:
			if ctx.Err() != nil {
				return ctx.Err()
			}
			m, err := decodeFrame(raw, e.manifest)
			if err != nil {
				e.scheduler.Ban(l.id)
				return err
			}
			if err = e.handle(l, m); err != nil {
				e.scheduler.Ban(l.id)
				return err
			}
			if e.config.Scalable {
				select {
				case e.wake <- struct{}{}:
				default:
				}
			}
		}
	}
}
func (e *Endpoint) writer(l *endpointLink) {
	defer l.cancel()
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	var last []byte
	lastPing := time.Now()
	for {
		select {
		case <-l.ctx.Done():
			return
		case m := <-l.out:
			if m.Kind == "DATA" {
				l.mu.Lock()
				task, ok := l.serving[m.Request]
				l.mu.Unlock()
				if !ok || task.ctx.Err() != nil {
					continue
				}
			}
			if e.send(l, m) != nil {
				return
			}
		case <-ticker.C:
			l.mu.Lock()
			for id, task := range l.serving {
				if task.ctx.Err() != nil {
					task.cancel()
					delete(l.serving, id)
				}
			}
			l.mu.Unlock()
			bitmap := e.store.Bitmap(l.transport.CanSeed())
			if !bytes.Equal(bitmap, last) || time.Since(lastPing) >= time.Second {
				m := e.frame("BITFIELD", 0, 0)
				m.Bitmap = bitmap
				if e.send(l, m) != nil {
					return
				}
				last = bitmap
			}
			if time.Since(lastPing) >= time.Second {
				if e.send(l, e.frame("PING", 0, 0)) != nil {
					return
				}
				lastPing = time.Now()
			}
		}
	}
}
func (e *Endpoint) send(l *endpointLink, m Frame) error {
	raw, err := encodeFrame(m)
	if err != nil {
		return err
	}
	var finish func(int64)
	if m.Kind == "DATA" && e.config.Upload != nil {
		finish, err = e.config.Upload(l.ctx, l.budgetID, len(m.Data))
		if err != nil {
			return err
		}
	}
	err = l.transport.Send(raw)
	if finish != nil {
		if err == nil {
			finish(int64(len(m.Data)))
		} else {
			finish(0)
		}
	}
	if err != nil {
		return err
	}
	if m.Kind == "DATA" {
		e.mu.Lock()
		e.stats.PayloadBytesSent += int64(len(m.Data))
		e.mu.Unlock()
	}
	return nil
}
func (e *Endpoint) serve(l *endpointLink) {
	for {
		select {
		case <-l.ctx.Done():
			return
		case request := <-l.jobs:
			l.mu.Lock()
			task, exists := l.serving[request.Request]
			l.mu.Unlock()
			if !exists {
				continue
			}
			// Read rehashes actual stored bytes after checking verified availability.
			data, err := e.store.Read(task.ctx, request.Index)
			if err != nil || !l.transport.CanSeed() {
				e.queue(l, e.frame("NOT_FOUND", request.Index, request.Request))
				task.cancel()
				l.mu.Lock()
				delete(l.serving, request.Request)
				l.mu.Unlock()
			} else {
				m := e.frame("DATA", request.Index, request.Request)
				m.Data = data
				e.mu.Lock()
				hook := e.beforeData
				e.mu.Unlock()
				if hook != nil {
					err = hook(task.ctx, &m)
				}
				if err == nil && task.ctx.Err() == nil {
					e.queue(l, m)
				}
			}
		}
	}
}
func (e *Endpoint) handle(l *endpointLink, m Frame) error {
	switch m.Kind {
	case "PING":
		return nil
	case "BITFIELD":
		if !l.transport.Origin && !l.transport.Remote.Seed {
			for _, b := range m.Bitmap {
				if b != 0 {
					return ErrProtocol
				}
			}
		}
		return e.scheduler.Have(l.id, m.Bitmap)
	case "HAVE":
		if !l.transport.Origin && !l.transport.Remote.Seed {
			return ErrProtocol
		}
		return e.scheduler.HaveChunk(l.id, m.Index)
	case "REQUEST":
		if !l.transport.CanSeed() {
			e.queue(l, e.frame("REJECT", m.Index, m.Request))
			return nil
		}
		l.mu.Lock()
		if _, exists := l.serving[m.Request]; exists || len(l.serving) >= 4 {
			l.mu.Unlock()
			e.queue(l, e.frame("REJECT", m.Index, m.Request))
			return nil
		}
		requestCtx, cancel := context.WithTimeout(l.ctx, e.config.RequestTimeout)
		l.serving[m.Request] = serveTask{requestCtx, cancel}
		l.mu.Unlock()
		select {
		case l.jobs <- m:
		default:
			l.mu.Lock()
			l.serving[m.Request].cancel()
			delete(l.serving, m.Request)
			l.mu.Unlock()
			e.queue(l, e.frame("REJECT", m.Index, m.Request))
		}
		return nil
	case "CANCEL":
		l.mu.Lock()
		if task, ok := l.serving[m.Request]; ok {
			task.cancel()
			delete(l.serving, m.Request)
		}
		l.mu.Unlock()
		return nil
	case "ACK":
		l.mu.Lock()
		if task, ok := l.serving[m.Request]; ok {
			task.cancel()
			delete(l.serving, m.Request)
		}
		l.mu.Unlock()
		e.mu.Lock()
		e.stats.ACKs++
		e.mu.Unlock()
		return nil
	case "REJECT", "NOT_FOUND":
		e.scheduler.Reject(l.id, m.Request, m.Index, m.Kind == "NOT_FOUND")
		e.mu.Lock()
		e.stats.NotFound++
		e.mu.Unlock()
		return nil
	case "DATA":
		e.mu.Lock()
		e.stats.DataPayloadReceived += int64(len(m.Data))
		e.mu.Unlock()
		if !e.scheduler.beginData(l.id, m.Request, m.Index, len(m.Data), time.Now()) {
			if !e.scheduler.Known(l.id, m.Request, m.Index) {
				return ErrProtocol
			}
			e.mu.Lock()
			e.stats.LateData++
			e.mu.Unlock()
			return nil
		}
		err := e.store.Accept(l.ctx, m.Index, m.Data)
		good := err == nil || errors.Is(err, mesh.ErrDuplicate)
		// Queue ACK before freeing this peer's request window. Otherwise a new
		// REQUEST can overtake the ACK and hit the seeder's still-occupied slots.
		if good {
			if err == nil {
				e.mu.Lock()
				if l.transport.Origin {
					e.stats.BytesFromSender += int64(len(m.Data))
				} else {
					e.stats.BytesFromPeers += int64(len(m.Data))
				}
				e.mu.Unlock()
			}
			e.queue(l, e.frame("ACK", m.Index, m.Request))
		}
		requests := e.scheduler.Finish(m.Index, good)
		for _, r := range requests {
			if r.ID != m.Request {
				if other := e.lookup(r.Peer); other != nil {
					e.queue(other, e.frame("CANCEL", r.Index, r.ID))
					e.mu.Lock()
					e.stats.Cancels++
					e.mu.Unlock()
				}
			}
		}
		if !good {
			if !errors.Is(err, mesh.ErrChunk) {
				if l.ctx.Err() != nil {
					return err
				}
				e.complete(err)
				e.cancel()
				return err
			}
			e.mu.Lock()
			e.stats.CorruptChunks++
			e.mu.Unlock()
			e.queue(l, e.frame("REJECT", m.Index, m.Request))
			e.scheduler.Ban(l.id)
			return mesh.ErrChunk
		}
		if err == nil {
			e.announce(m.Index)
		}
		return nil
	}
	return ErrProtocol
}

var _ meshcontrol.ChunkHandler = (*Endpoint)(nil)

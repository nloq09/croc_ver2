package croc

import (
	"context"
	"errors"
	"math"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/schollz/croc/v11/src/models"
)

const uploadQuantum = models.TCP_BUFFER_SIZE / 2
const uploadBurst = 2 * uploadQuantum

// ParseMultiUploadRate accepts integer B/s, decimal kB/s/MB/s/GB/s and binary
// KiB/s/MiB/s/GiB/s. Zero is unlimited. Legacy k/m/g mean KiB/MiB/GiB per second.
func ParseMultiUploadRate(value string) (int64, error) {
	value = strings.TrimSpace(value)
	if value == "" || value == "0" {
		return 0, nil
	}
	units := []struct {
		suffix string
		scale  int64
	}{{"GiB/s", 1 << 30}, {"MiB/s", 1 << 20}, {"KiB/s", 1 << 10},
		{"GB/s", 1000000000}, {"MB/s", 1000000}, {"kB/s", 1000}, {"B/s", 1},
		{"g", 1 << 30}, {"G", 1 << 30}, {"m", 1 << 20}, {"M", 1 << 20}, {"k", 1 << 10}, {"K", 1 << 10}}
	scale := int64(1)
	for _, unit := range units {
		if before, ok := strings.CutSuffix(value, unit.suffix); ok {
			value = before
			scale = unit.scale
			break
		}
	}
	n, err := strconv.ParseUint(value, 10, 64)
	if err != nil || n == 0 || n > uint64((1<<40)/scale) {
		return 0, errors.New("upload rate must be 0 or a positive integer up to 1 TiB/s (B/s, kB/s, MB/s, GB/s, KiB/s, MiB/s, GiB/s)")
	}
	return int64(n) * scale, nil
}

// MultiMetrics contains fixed aggregate fields, never peer addresses or secrets.
// DataFrameBytes measures writes of framed ciphertext, not TCP/IP/retransmissions.
type MultiMetrics struct {
	ActiveReceivers, AuthenticatingReceivers, Reconnects, FailedAttempts int
	QueueChunks, InflightChunks                                          int
	QueuedBytes, InflightBytes, PayloadBytes, DataFrameBytes             int64
	PayloadBytesPerSecond                                                float64
	HeapBytes, RuntimeBytes                                              uint64
	Goroutines                                                           int
}

type uploadScheduler struct {
	mu                           sync.Mutex
	ctx                          context.Context
	wake, done                   chan struct{}
	lanes                        []*uploadLane
	next, window                 int
	rate, perRate, tokens        float64
	updated                      time.Time
	queueChunks, inflightChunks  int
	queuedBytes, inflightBytes   int64
	payloadBytes, dataFrameBytes int64
}

type uploadLane struct {
	scheduler    *uploadScheduler
	queue        []*uploadRequest
	inflight     int
	tokens       float64
	closed       bool
	writeTimeout time.Duration
}

type uploadRequest struct {
	ctx    context.Context
	bytes  int
	permit *uploadPermit
	ready  chan struct{}
}

type uploadPermit struct {
	once  sync.Once
	lane  *uploadLane
	bytes int
}

func newUploadScheduler(ctx context.Context, max, window int, rate, perRate int64) *uploadScheduler {
	s := &uploadScheduler{ctx: ctx, lanes: make([]*uploadLane, max), window: window, rate: float64(rate), perRate: float64(perRate),
		tokens: uploadBurst, updated: time.Now(), wake: make(chan struct{}, 1), done: make(chan struct{})}
	go s.run()
	return s
}

func (s *uploadScheduler) notify() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *uploadScheduler) add(timeout time.Duration) (*uploadLane, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i, lane := range s.lanes {
		if lane == nil {
			lane = &uploadLane{scheduler: s, tokens: uploadBurst, writeTimeout: timeout}
			s.lanes[i] = lane
			return lane, nil
		}
	}
	return nil, errors.New("multi upload scheduler capacity reached")
}

func (l *uploadLane) close() {
	s := l.scheduler
	s.mu.Lock()
	l.closed = true
	for i, lane := range s.lanes {
		if lane == l {
			s.lanes[i] = nil
		}
	}
	// Client.Send joins native workers before releasing its lane.
	s.mu.Unlock()
	s.notify()
}

func (l *uploadLane) acquire(ctx context.Context, n int) (*uploadPermit, error) {
	if n <= 0 || n > uploadQuantum {
		return nil, errors.New("multi upload chunk exceeds quantum")
	}
	s := l.scheduler
	r := &uploadRequest{ctx: ctx, bytes: n, ready: make(chan struct{})}
	s.mu.Lock()
	if l.closed || s.ctx.Err() != nil || ctx.Err() != nil {
		s.mu.Unlock()
		return nil, context.Canceled
	}
	// Native data streams are bounded to eight. Reject unexpected callers
	// rather than allocating an unbounded payload/request backlog.
	if len(l.queue)+l.inflight >= 8 {
		s.mu.Unlock()
		return nil, errors.New("multi upload receiver worker limit reached")
	}
	l.queue = append(l.queue, r)
	s.queueChunks++
	s.queuedBytes += int64(n)
	s.mu.Unlock()
	s.notify()
	select {
	case <-r.ready:
		if ctx.Err() == nil && s.ctx.Err() == nil {
			return r.permit, nil
		}
	case <-ctx.Done():
	case <-s.ctx.Done():
	}
	s.mu.Lock()
	permit := r.permit
	if permit == nil {
		for i, candidate := range l.queue {
			if candidate == r {
				l.queue = append(l.queue[:i], l.queue[i+1:]...)
				s.queueChunks--
				s.queuedBytes -= int64(n)
				break
			}
		}
	}
	s.mu.Unlock()
	if permit != nil {
		permit.finish(0, 0)
	}
	s.notify()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return nil, s.ctx.Err()
}

// finish must run after the actual write, without any scheduler lock held over
// disk/encryption/network I/O. Failed unused permits refund their tokens.
func (p *uploadPermit) finish(payload, framed int64) {
	p.finishWrite(payload, framed, framed != 0)
}

// finishWrite also supports adapters whose encrypted transport does not expose
// a framed byte count. A successful payload still spends the native rate tokens.
func (p *uploadPermit) finishWrite(payload, framed int64, wrote bool) {
	if p == nil {
		return
	}
	p.once.Do(func() {
		l := p.lane
		s := l.scheduler
		s.mu.Lock()
		l.inflight--
		s.inflightChunks--
		s.inflightBytes -= int64(p.bytes)
		s.payloadBytes += max(int64(0), payload)
		s.dataFrameBytes += max(int64(0), framed)
		if !wrote {
			s.tokens = min(float64(uploadBurst), s.tokens+float64(p.bytes))
			l.tokens = min(float64(uploadBurst), l.tokens+float64(p.bytes))
		}
		s.mu.Unlock()
		s.notify()
	})
}

// grant performs one round-robin quantum. A blocked receiver holds at most
// window permits; its queued requests do not hold up ready receivers.
func (s *uploadScheduler) grant(now time.Time) (bool, time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	elapsed := now.Sub(s.updated).Seconds()
	s.updated = now
	s.tokens = min(float64(uploadBurst), s.tokens+elapsed*s.rate)
	for _, lane := range s.lanes {
		if lane != nil {
			lane.tokens = min(float64(uploadBurst), lane.tokens+elapsed*s.perRate)
		}
	}
	wait := time.Second
	for scanned := 0; scanned < len(s.lanes); scanned++ {
		i := (s.next + scanned) % len(s.lanes)
		l := s.lanes[i]
		if l == nil || l.closed || l.inflight >= s.window || len(l.queue) == 0 {
			continue
		}
		r := l.queue[0]
		if r.ctx.Err() != nil {
			// Its waiting worker removes it and wakes the dispatcher.
			continue
		}
		if s.perRate > 0 && l.tokens < float64(r.bytes) {
			delay := (float64(r.bytes) - l.tokens) / s.perRate
			wait = min(wait, time.Duration(math.Ceil(delay*float64(time.Second))))
			continue
		}
		if s.rate > 0 && s.tokens < float64(r.bytes) {
			// Preserve this ready receiver's turn while a full quantum accrues.
			// Letting later tiny frames spend each new token can starve a large
			// chunk forever. Backpressured/per-lane-throttled peers were skipped
			// above, so this wait is solely for the common bandwidth budget.
			s.next = i
			delay := (float64(r.bytes) - s.tokens) / s.rate
			return false, min(wait, time.Duration(math.Ceil(delay*float64(time.Second))))
		}
		if s.rate > 0 {
			s.tokens -= float64(r.bytes)
		}
		if s.perRate > 0 {
			l.tokens -= float64(r.bytes)
		}
		l.queue = l.queue[1:]
		l.inflight++
		s.inflightChunks++
		s.queueChunks--
		s.inflightBytes += int64(r.bytes)
		s.queuedBytes -= int64(r.bytes)
		r.permit = &uploadPermit{lane: l, bytes: r.bytes}
		s.next = (i + 1) % len(s.lanes)
		close(r.ready)
		return true, 0
	}
	return false, wait
}

func (s *uploadScheduler) run() {
	defer close(s.done)
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	for {
		if s.ctx.Err() != nil {
			return
		}
		granted, delay := s.grant(time.Now())
		if granted {
			continue
		}
		timer.Reset(delay)
		select {
		case <-s.ctx.Done():
			return
		case <-s.wake:
		case <-timer.C:
		}
		timer.Stop()
	}
}

func (s *uploadScheduler) snapshot() MultiMetrics {
	s.mu.Lock()
	defer s.mu.Unlock()
	return MultiMetrics{QueueChunks: s.queueChunks, InflightChunks: s.inflightChunks,
		QueuedBytes: s.queuedBytes, InflightBytes: s.inflightBytes, PayloadBytes: s.payloadBytes, DataFrameBytes: s.dataFrameBytes}
}

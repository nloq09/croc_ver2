package croc

import (
	"context"
	"errors"
	"sync"
	"time"
)

// MeshUploadBudget adapts the native multi round-robin payload scheduler; it
// shares one aggregate ceiling and per-link quotas across all mesh seed writes.
// Close joins the dispatcher after Endpoint.Close has joined all link writers.
type MeshUploadBudget struct {
	mu        sync.Mutex
	scheduler *uploadScheduler
	cancel    context.CancelFunc
	lanes     map[string]*uploadLane
}

func NewMeshUploadBudget(ctx context.Context, maxPeers, window int, total, perLink int64) (*MeshUploadBudget, error) {
	if maxPeers < 1 || maxPeers > 10 || window < 1 || window > 4 || total < 0 || perLink < 0 {
		return nil, errors.New("invalid mesh upload budget")
	}
	ctx, cancel := context.WithCancel(ctx)
	return &MeshUploadBudget{scheduler: newUploadScheduler(ctx, 2*maxPeers, window, total, perLink), cancel: cancel, lanes: map[string]*uploadLane{}}, nil
}

func (b *MeshUploadBudget) Acquire(ctx context.Context, peer string, n int) (func(int64), error) {
	// Mesh chunks and native uploadQuantum are both 32768 bytes.
	b.mu.Lock()
	l := b.lanes[peer]
	if l == nil {
		var err error
		l, err = b.scheduler.add(10 * time.Second)
		if err != nil {
			b.mu.Unlock()
			return nil, err
		}
		b.lanes[peer] = l
	}
	b.mu.Unlock()
	p, err := l.acquire(ctx, n)
	if err != nil {
		return nil, err
	}
	return func(payload int64) { p.finishWrite(payload, 0, payload > 0) }, nil
}

// ReleaseLink is invoked only after that link's writer has joined.
func (b *MeshUploadBudget) ReleaseLink(peer string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if l := b.lanes[peer]; l != nil {
		l.close()
		delete(b.lanes, peer)
	}
}
func (b *MeshUploadBudget) Snapshot() MultiMetrics { return b.scheduler.snapshot() }
func (b *MeshUploadBudget) Close()                 { b.cancel(); <-b.scheduler.done }

package croc

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestMeshUploadBudgetSharesNativeCeilingAndReleasesLanes(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	b, err := NewMeshUploadBudget(ctx, 3, 2, 256*1024, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	start := time.Now()
	var wg sync.WaitGroup
	for _, peer := range []string{"b", "c", "d"} {
		wg.Go(func() {
			defer b.ReleaseLink(peer)
			for range 4 {
				finish, err := b.Acquire(ctx, peer, 32768)
				if err != nil {
					t.Error(err)
					return
				}
				finish(32768)
			}
		})
	}
	wg.Wait()
	elapsed := time.Since(start)
	// 384KiB actual permits minus the common64KiB burst, at256KiB/s.
	if elapsed < 1100*time.Millisecond {
		t.Fatal("mesh bypassed common native rate", elapsed)
	}
	s := b.Snapshot()
	if s.PayloadBytes != 12*32768 || s.DataFrameBytes != 0 || s.InflightChunks != 0 || s.QueueChunks != 0 {
		t.Fatal("budget accounting/cleanup", s)
	}
	if len(b.lanes) != 0 {
		t.Fatal("peer lanes leaked")
	}
	for range 25 {
		finish, err := b.Acquire(ctx, "renewed", 1)
		if err != nil {
			t.Fatal(err)
		}
		finish(1)
		b.ReleaseLink("renewed")
	}
}

func TestMeshUploadBudgetCancellationJoinsBlockedAcquire(t *testing.T) {
	b, err := NewMeshUploadBudget(t.Context(), 1, 1, 1, 0)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		f, err := b.Acquire(t.Context(), "peer", 32768)
		if err != nil {
			t.Fatal(err)
		}
		f(32768)
	}
	done := make(chan error, 1)
	go func() { _, err := b.Acquire(t.Context(), "peer", 32768); done <- err }()
	b.Close()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("canceled acquire succeeded")
		}
	case <-time.After(time.Second):
		t.Fatal("budget worker leak")
	}
}

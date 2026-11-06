package croc

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"net"
	"os"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/schollz/croc/v11/src/comm"
	"github.com/schollz/croc/v11/src/crypt"
)

func TestMultiUploadRateUnitsAndBounds(t *testing.T) {
	for value, want := range map[string]int64{"": 0, "0": 0, "1": 1, "1B/s": 1, "2MB/s": 2000000, "2MiB/s": 2 << 20, "500k": 500 << 10, "1GiB/s": 1 << 30} {
		got, err := ParseMultiUploadRate(value)
		if err != nil || got != want {
			t.Fatalf("%s: got %d %v, want %d", value, got, err, want)
		}
	}
	for _, value := range []string{"-1", "0MiB/s", "2.5MB/s", "NaN", "20mbps", "18446744073709551615GiB/s"} {
		if _, err := ParseMultiUploadRate(value); err == nil {
			t.Fatalf("invalid rate accepted: %s", value)
		}
	}
}

func TestMultiSchedulerRoundRobinBoundedSkipsBlocked(t *testing.T) {
	// Drive the real dispatcher with a fixed clock: all twenty lanes are ready
	// before a round, so thread scheduling cannot disguise starvation.
	now := time.Unix(100, 0)
	s := &uploadScheduler{ctx: t.Context(), lanes: make([]*uploadLane, 20), window: 1, tokens: uploadBurst, updated: now, wake: make(chan struct{}, 1)}
	lanes := make([]*uploadLane, 20)
	requests := make([][]*uploadRequest, 20)
	for i := range lanes {
		lane, err := s.add(time.Second)
		if err != nil {
			t.Fatal(err)
		}
		lanes[i] = lane
		for range 8 {
			r := &uploadRequest{ctx: t.Context(), bytes: uploadQuantum, ready: make(chan struct{})}
			lane.queue = append(lane.queue, r)
			requests[i] = append(requests[i], r)
			s.queueChunks++
			s.queuedBytes += uploadQuantum
		}
	}
	var blocked *uploadPermit
	for round := range 8 {
		for i := range 20 {
			if i == 0 && round > 0 {
				continue
			}
			if granted, _ := s.grant(now); !granted {
				t.Fatal("ready receiver starved")
			}
			select {
			case <-requests[i][round].ready:
			default:
				t.Fatalf("round %d: receiver %d was skipped", round, i)
			}
			p := requests[i][round].permit
			if i == 0 {
				blocked = p
			} else {
				p.finish(uploadQuantum, uploadQuantum+44)
			}
		}
	}
	if stats := s.snapshot(); stats.QueueChunks != 7 || stats.InflightChunks != 1 || stats.InflightBytes != uploadQuantum {
		t.Fatalf("unbounded/stalled accounting: %+v", stats)
	}
	blocked.finish(0, 0)
	for _, r := range requests[0][1:] {
		if granted, _ := s.grant(now); !granted {
			t.Fatal("formerly blocked receiver did not recover")
		}
		r.permit.finish(uploadQuantum, uploadQuantum+44)
	}
	if stats := s.snapshot(); stats.QueueChunks != 0 || stats.InflightChunks != 0 {
		t.Fatal(stats)
	}
}

func TestMultiSchedulerSmallFramesCannotStarveLargeQuantum(t *testing.T) {
	now := time.Unix(100, 0)
	s := &uploadScheduler{ctx: t.Context(), lanes: make([]*uploadLane, 2), window: 1, rate: 1, updated: now, wake: make(chan struct{}, 1)}
	requests := make([]*uploadRequest, 2)
	for i, size := range []int{uploadQuantum, 1} {
		lane, err := s.add(time.Second)
		if err != nil {
			t.Fatal(err)
		}
		r := &uploadRequest{ctx: t.Context(), bytes: size, ready: make(chan struct{})}
		lane.queue = append(lane.queue, r)
		requests[i] = r
		s.queueChunks++
		s.queuedBytes += int64(size)
	}
	if granted, _ := s.grant(now.Add(time.Second)); granted {
		t.Fatal("small frame consumed the large receiver's pending turn")
	}
	if granted, _ := s.grant(now.Add(uploadQuantum * time.Second)); !granted || requests[0].permit == nil {
		t.Fatal("large receiver starved despite enough accrued budget")
	}
	requests[0].permit.finish(uploadQuantum, uploadQuantum+44)
	if granted, _ := s.grant(now.Add((uploadQuantum + 1) * time.Second)); !granted || requests[1].permit == nil {
		t.Fatal("small receiver starved after the large quantum")
	}
	requests[1].permit.finish(1, 45)
}

func TestMultiSchedulerGlobalAndPerReceiverBudget(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	const global, per = 2 << 20, 256 << 10
	s := newUploadScheduler(ctx, 3, 2, global, per)
	defer func() { cancel(); <-s.done }()
	start := time.Now()
	errc := make(chan error, 3)
	for range 3 {
		lane, err := s.add(time.Second)
		if err != nil {
			t.Fatal(err)
		}
		go func() {
			defer lane.close()
			var sent int64
			for range 16 {
				p, err := lane.acquire(ctx, uploadQuantum)
				if err != nil {
					errc <- err
					return
				}
				sent += uploadQuantum
				p.finish(uploadQuantum, uploadQuantum+44)
				elapsed := time.Since(start).Seconds()
				if float64(sent) > float64(uploadBurst)+per*elapsed+1 {
					errc <- errors.New("per-receiver bucket exceeded")
					return
				}
				if float64(s.snapshot().PayloadBytes) > float64(uploadBurst)+global*elapsed+uploadQuantum {
					errc <- errors.New("global bucket exceeded")
					return
				}
			}
			errc <- nil
		}()
	}
	for range 3 {
		if err := <-errc; err != nil {
			t.Fatal(err)
		}
	}
	if elapsed := time.Since(start); elapsed < 1700*time.Millisecond {
		t.Fatalf("per-receiver throttle bypassed: %s", elapsed)
	}
	if got := s.snapshot().PayloadBytes; got != 3*16*uploadQuantum {
		t.Fatalf("payload accounting %d", got)
	}
	t.Logf("three receivers, payload=%d, elapsed=%s, global=%d B/s, per-receiver=%d B/s, burst=%d B", s.snapshot().PayloadBytes, time.Since(start), global, per, uploadBurst)
}

func TestMultiSchedulerGlobalBudgetAcrossFiveReceivers(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	const budget = 4 << 20
	s := newUploadScheduler(ctx, 5, 2, budget, 0)
	defer func() { cancel(); <-s.done }()
	start := time.Now()
	done := make(chan error, 5)
	for range 5 {
		lane, err := s.add(time.Second)
		if err != nil {
			t.Fatal(err)
		}
		go func() {
			defer lane.close()
			for range 32 {
				p, err := lane.acquire(ctx, uploadQuantum)
				if err != nil {
					done <- err
					return
				}
				p.finish(uploadQuantum, uploadQuantum+44)
			}
			done <- nil
		}()
	}
	for range 5 {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	elapsed := time.Since(start)
	stats := s.snapshot()
	if stats.PayloadBytes != 5*32*uploadQuantum || float64(stats.PayloadBytes) > uploadBurst+budget*elapsed.Seconds()+1 {
		t.Fatalf("shared global budget exceeded: bytes=%d elapsed=%s", stats.PayloadBytes, elapsed)
	}
	t.Logf("five receivers, payload=%d, elapsed=%s, global=%d B/s, burst=%d B", stats.PayloadBytes, elapsed, budget, uploadBurst)
}

func BenchmarkMultiSchedulerAcquire(b *testing.B) {
	ctx, cancel := context.WithCancel(b.Context())
	s := newUploadScheduler(ctx, 1, 2, 0, 0)
	defer func() { cancel(); <-s.done }()
	lane, err := s.add(time.Second)
	if err != nil {
		b.Fatal(err)
	}
	defer lane.close()
	b.ReportAllocs()
	b.SetBytes(uploadQuantum)
	b.ResetTimer()
	for range b.N {
		p, err := lane.acquire(ctx, uploadQuantum)
		if err != nil {
			b.Fatal(err)
		}
		p.finish(uploadQuantum, uploadQuantum+44)
	}
}

func TestMultiSchedulerCancelWaitingRefundAndCleanup(t *testing.T) {
	baseline := runtime.NumGoroutine()
	ctx, cancel := context.WithCancel(t.Context())
	s := newUploadScheduler(ctx, 1, 1, 1, 0)
	lane, err := s.add(time.Second)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 { // Exhaust the initial 64 KiB; next quantum would wait hours.
		p, err := lane.acquire(ctx, uploadQuantum)
		if err != nil {
			t.Fatal(err)
		}
		p.finish(uploadQuantum, uploadQuantum+44)
	}
	waitCtx, stop := context.WithTimeout(ctx, 30*time.Millisecond)
	start := time.Now()
	if _, err = lane.acquire(waitCtx, uploadQuantum); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waiting cancellation: %v", err)
	}
	stop()
	if time.Since(start) > time.Second || s.snapshot().QueueChunks != 0 {
		t.Fatal("cancelled token waiter leaked")
	}
	lane.close()
	cancel()
	<-s.done
	// Repeated cancellation racing a grant must return the in-flight slot and
	// refund unused budget, so later sessions can still acquire a whole quantum.
	ctx, cancel = context.WithCancel(t.Context())
	s = newUploadScheduler(ctx, 1, 1, 1, 0)
	lane, _ = s.add(time.Second)
	for range 100 {
		child, stop := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer close(done)
			p, _ := lane.acquire(child, uploadQuantum)
			p.finish(0, 0)
		}()
		stop()
		<-done
	}
	p, err := lane.acquire(ctx, uploadQuantum)
	if err != nil {
		t.Fatal(err)
	}
	p.finish(0, 0)
	p.finish(0, 0) // late double completion must not create more quota
	lane.close()
	cancel()
	<-s.done
	if stats := s.snapshot(); stats.QueueChunks != 0 || stats.InflightChunks != 0 || stats.QueuedBytes != 0 || stats.InflightBytes != 0 {
		t.Fatal(stats)
	}
	deadline := time.Now().Add(time.Second)
	for runtime.NumGoroutine() > baseline+2 {
		if time.Now().After(deadline) {
			t.Fatal("scheduler goroutines survived cleanup")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestMultiSchedulerNativeSlowPeerDoesNotBlockThreeFastPeers(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	s := newUploadScheduler(ctx, 4, 2, 4<<20, 0)
	defer func() { cancel(); <-s.done }()
	data := bytes.Repeat([]byte("independent-scheduled-payload\n"), 40000)
	filename := t.TempDir() + "/payload"
	if err := os.WriteFile(filename, data, 0600); err != nil {
		t.Fatal(err)
	}
	fastResults := make(chan error, 3)
	var workers sync.WaitGroup
	slowCtx, stopSlow := context.WithCancel(ctx)
	for receiver := range 4 {
		lane, err := s.add(5 * time.Second)
		if err != nil {
			t.Fatal(err)
		}
		attemptCtx := ctx
		streams := 1
		if receiver == 0 {
			attemptCtx, streams = slowCtx, 8
		}
		attempt := &transferAttemptState{ctx: attemptCtx, errc: make(chan error, 1)}
		f, err := os.Open(filename)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { f.Close() })
		aead, err := crypt.NewAESGCM(bytes.Repeat([]byte{byte(receiver + 1)}, 32))
		if err != nil {
			t.Fatal(err)
		}
		client := &Client{Options: Options{multiUpload: lane}, stop: newStop(attemptCtx), mutex: new(sync.Mutex), dataAEAD: aead}
		queue := newRequestedChunkQueue(nil, int64(len(data)), uploadQuantum, nil)
		queue.progress = func(int64, int) {}
		for stream := range streams {
			left, right := net.Pipe()
			t.Cleanup(func() { left.Close(); right.Close() })
			context.AfterFunc(attemptCtx, func() { left.Close(); right.Close() })
			if receiver > 0 {
				go func() {
					defer right.Close()
					reader := comm.New(right)
					got := make([]byte, len(data))
					var received int
					for {
						frame, err := reader.Receive()
						if err != nil {
							if received == len(data) && sha256.Sum256(got) == sha256.Sum256(data) {
								fastResults <- nil
							} else {
								fastResults <- errors.New("fast peer did not receive a verified payload")
							}
							return
						}
						plain, err := crypt.DecryptAEAD(frame, aead)
						if err != nil || len(plain) < 8 {
							fastResults <- errors.New("invalid native encrypted frame")
							return
						}
						offset := int(binary.LittleEndian.Uint64(plain[:8]))
						received += copy(got[offset:], plain[8:])
					}
				}()
			}
			workers.Add(1)
			go func() {
				defer workers.Done()
				defer left.Close()
				client.sendData(stream, comm.New(left), f, queue, attempt)
			}()
		}
	}
	for range 3 {
		select {
		case err := <-fastResults:
			if err != nil {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatal("fast peers stalled behind slow receiver")
		}
	}
	stats := s.snapshot()
	if stats.InflightChunks != 2 || stats.QueueChunks != 6 {
		t.Fatalf("slow peer's bounded backlog: %+v", stats)
	}
	stopSlow()
	workers.Wait()
	if stats = s.snapshot(); stats.QueueChunks != 0 || stats.InflightChunks != 0 {
		t.Fatalf("cancel under load leaked permits: %+v", stats)
	}
	t.Logf("three fast receivers SHA256 verified while slow peer held 2 permits + 6 queued chunks; cancellation drained all workers")
}

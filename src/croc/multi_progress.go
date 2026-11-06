package croc

import (
	"sync"
	"sync/atomic"
	"time"
)

type ReceiverState string

const (
	ReceiverPending        ReceiverState = "pending"
	ReceiverAuthenticating ReceiverState = "authenticating"
	ReceiverWaiting        ReceiverState = "waiting"
	ReceiverTransferring   ReceiverState = "transferring"
	ReceiverCompleted      ReceiverState = "completed"
	ReceiverFailed         ReceiverState = "failed"
	ReceiverDisconnected   ReceiverState = "disconnected"
	ReceiverCancelled      ReceiverState = "cancelled"
)

func (s ReceiverState) Terminal() bool {
	return s == ReceiverCompleted || s == ReceiverFailed || s == ReceiverDisconnected || s == ReceiverCancelled
}

type ReceiverTransition struct {
	State  ReceiverState
	At     time.Time
	Reason string
}
type ReceiverSnapshot struct {
	SessionID, ReceiverID                             string
	State                                             ReceiverState
	TotalBytes, SentBytes, VerifiedBytes, UploadBytes int64
	BytesPerSecond                                    float64
	JoinedAt, UpdatedAt, FinishedAt                   time.Time
	Reason                                            string
	Transitions                                       []ReceiverTransition
}
type MultiEvent struct {
	Kind             string
	Receiver         ReceiverSnapshot
	TotalUploadBytes int64
}

// receiverTracker contains no networking or renderer. Updates are bounded and
// terminal transitions are first-writer-wins, including completion/cancel races.
type receiverTracker struct {
	mu            sync.Mutex
	value         ReceiverSnapshot
	now           func() time.Time
	authenticated chan struct{}
	authOnce      sync.Once
	cancelAck     chan struct{}
	cancelAckOnce sync.Once
	lifecyclePeer atomic.Bool
	outcome       ReceiverState
	outcomeReason string
}

func newReceiverTracker(session, id string, total int64, now func() time.Time) *receiverTracker {
	t := &receiverTracker{now: now, authenticated: make(chan struct{}), cancelAck: make(chan struct{})}
	t.value = ReceiverSnapshot{SessionID: session, ReceiverID: id, State: ReceiverPending, TotalBytes: total, JoinedAt: now(), UpdatedAt: now()}
	t.value.Transitions = []ReceiverTransition{{ReceiverPending, t.value.JoinedAt, "allocated"}}
	return t
}
func (t *receiverTracker) transition(state ReceiverState, reason string) bool {
	if t == nil {
		return false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	old := t.value.State
	if old.Terminal() || old == state {
		return false
	}
	if state.Terminal() && t.outcome != "" {
		state, reason = t.outcome, t.outcomeReason
	}
	rank := map[ReceiverState]int{ReceiverPending: 0, ReceiverAuthenticating: 1, ReceiverWaiting: 2, ReceiverTransferring: 3}
	if !state.Terminal() {
		next, ok := rank[state]
		if !ok || next != rank[old]+1 {
			return false
		}
	}
	now := t.now()
	t.value.State, t.value.Reason, t.value.UpdatedAt = state, reason, now
	t.value.Transitions = append(t.value.Transitions, ReceiverTransition{state, now, reason})
	if state.Terminal() {
		t.value.FinishedAt = now
	}
	if state == ReceiverWaiting {
		t.authOnce.Do(func() { close(t.authenticated) })
	}
	return true
}
func (t *receiverTracker) sent(payload, upload int64) {
	if t == nil {
		return
	}
	t.transition(ReceiverTransferring, "payload sending")
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.value.State.Terminal() {
		return
	}
	t.value.SentBytes += max(int64(0), payload)
	t.value.UploadBytes += max(int64(0), upload)
	t.value.UpdatedAt = t.now()
}
func (t *receiverTracker) verified() {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.value.State.Terminal() {
		if t.outcome != "" {
			return
		}
		t.value.VerifiedBytes = t.value.TotalBytes
		t.value.UpdatedAt = t.now()
		t.outcome, t.outcomeReason = ReceiverCompleted, "receiver verified transfer"
	}
}

// Reserve the first authenticated outcome, but keep counting in-flight writes
// until the transfer workers have joined and the manager publishes the result.
func (t *receiverTracker) requestOutcome(state ReceiverState, reason string) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if !t.value.State.Terminal() && t.outcome == "" {
		t.outcome, t.outcomeReason = state, reason
	}
}
func (t *receiverTracker) snapshot() ReceiverSnapshot {
	t.mu.Lock()
	defer t.mu.Unlock()
	v := t.value
	v.Transitions = append([]ReceiverTransition(nil), v.Transitions...)
	return v
}

func (t *receiverTracker) expirePending() bool {
	t.mu.Lock()
	state := t.value.State
	if t.outcome != "" {
		t.mu.Unlock()
		return false
	}
	if state != ReceiverPending && state != ReceiverAuthenticating {
		t.mu.Unlock()
		return false
	}
	now := t.now()
	t.value.State = ReceiverFailed
	t.value.Reason = "authentication timeout"
	t.value.UpdatedAt = now
	t.value.FinishedAt = now
	t.value.Transitions = append(t.value.Transitions, ReceiverTransition{ReceiverFailed, now, "authentication timeout"})
	t.mu.Unlock()
	return true
}

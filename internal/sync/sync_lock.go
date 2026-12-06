package sync

import (
	"runtime"
	"strings"
	gosync "sync"
	"sync/atomic"
	"time"
)

// engineSyncLock is the engine's exclusive sync mutex. Live waiters precede
// ordinary waiters, with FIFO order within each group. Unlock transfers
// ownership directly, so a background pass can yield at a safe boundary
// without racing to retake the lock.
//
// The zero value is an unlocked lock.
type engineSyncLock struct {
	state  gosync.Mutex
	locked bool
	// queue holds one channel per blocked Lock call, oldest first. Unlock
	// transfers ownership by closing the head channel.
	queue   []syncLockWaiter
	arrival chan struct{}
	// owner identifies the current holder for waiting syncs to report. Every
	// successful acquisition registers it and every handover clears it.
	owner atomic.Pointer[syncLockOwner]
}

// syncLockOwner identifies one engine-lock acquisition: the operation that
// holds it, what kind of work that is, and when it was acquired. Instrumented
// syncs replace the automatic identity with their operation ID and kind.
type syncLockOwner struct {
	operation uint64
	kind      syncOperationKind
	acquired  time.Time
}

type syncLockWaiter struct {
	turn chan struct{}
	live bool
}

func (l *engineSyncLock) Lock() { l.lock(false) }

func (l *engineSyncLock) LockLive() { l.lock(true) }

func (l *engineSyncLock) lock(live bool) {
	l.state.Lock()
	if !l.locked {
		l.locked = true
		l.registerOwner()
		l.state.Unlock()
		return
	}
	turn := make(chan struct{})
	waiter := syncLockWaiter{turn: turn, live: live}
	if live {
		index := len(l.queue)
		for i, queued := range l.queue {
			if !queued.live {
				index = i
				break
			}
		}
		l.queue = append(l.queue, syncLockWaiter{})
		copy(l.queue[index+1:], l.queue[index:])
		l.queue[index] = waiter
	} else {
		l.queue = append(l.queue, waiter)
	}
	if live && l.arrival != nil {
		select {
		case l.arrival <- struct{}{}:
		default:
		}
	}
	l.state.Unlock()
	<-turn
	// Unlock cleared the previous owner before handing the lock over, so a
	// waiting sync can briefly observe no owner until this registration.
	l.registerOwner()
}

// TryLock takes the lock only when it is free and nobody is queued for it, so
// it never jumps ahead of a blocked caller.
func (l *engineSyncLock) TryLock() bool {
	l.state.Lock()
	defer l.state.Unlock()
	if l.locked {
		return false
	}
	l.locked = true
	l.registerOwner()
	return true
}

func (l *engineSyncLock) Unlock() {
	l.state.Lock()
	defer l.state.Unlock()
	if !l.locked {
		panic("sync: unlock of unlocked engineSyncLock")
	}
	// Clear before handing over so this release cannot erase the next
	// owner's registration.
	l.owner.Store(nil)
	if len(l.queue) == 0 {
		l.locked = false
		return
	}
	next := l.queue[0]
	l.queue[0] = syncLockWaiter{}
	l.queue = l.queue[1:]
	// Ownership passes to next; locked stays true.
	close(next.turn)
}

// waiting reports how many callers are blocked in Lock.
func (l *engineSyncLock) waiting() int {
	l.state.Lock()
	defer l.state.Unlock()
	return len(l.queue)
}

func (l *engineSyncLock) liveWaiting() bool {
	l.state.Lock()
	defer l.state.Unlock()
	return len(l.queue) > 0 && l.queue[0].live
}

// yield lets every caller already blocked in Lock run before the caller, which
// must hold the lock, continues. It returns false without releasing the lock
// when nobody is waiting. Otherwise it hands the lock to the oldest waiter and
// queues behind everyone waiting at that moment, so it resumes only after each
// of them has held and released the lock. beforeRelease, when set, runs while
// the lock is still held and only when the lock is about to change hands.
func (l *engineSyncLock) yield(beforeRelease func()) bool {
	if l.waiting() == 0 {
		return false
	}
	if beforeRelease != nil {
		beforeRelease()
	}
	l.Unlock()
	l.Lock()
	return true
}

// liveArrivals reports that a live caller joined the queue. The receiver must
// still check yieldLive because the signal can outlive its waiter.
func (l *engineSyncLock) liveArrivals() <-chan struct{} {
	l.state.Lock()
	defer l.state.Unlock()
	if l.arrival == nil {
		l.arrival = make(chan struct{}, 1)
	}
	for _, waiter := range l.queue {
		if waiter.live {
			select {
			case l.arrival <- struct{}{}:
			default:
			}
			break
		}
	}
	return l.arrival
}

// signalLive wakes a pass waiting for live arrivals without queueing a caller.
func (l *engineSyncLock) signalLive() {
	l.state.Lock()
	defer l.state.Unlock()
	if l.arrival == nil {
		l.arrival = make(chan struct{}, 1)
	}
	select {
	case l.arrival <- struct{}{}:
	default:
	}
}

// yieldLive runs the leading live waiters, then resumes the suspended pass
// before any maintenance waiter. Nested live work queues ahead of suspended passes.
func (l *engineSyncLock) yieldLive(beforeRelease func()) bool {
	l.state.Lock()
	if len(l.queue) == 0 {
		l.state.Unlock()
		return false
	}
	if !l.queue[0].live {
		l.state.Unlock()
		return false
	}
	boundary := 0
	for boundary < len(l.queue) && l.queue[boundary].live {
		boundary++
	}
	if beforeRelease != nil {
		beforeRelease()
	}
	turn := make(chan struct{})
	l.queue = append(l.queue, syncLockWaiter{})
	copy(l.queue[boundary+1:], l.queue[boundary:])
	l.queue[boundary] = syncLockWaiter{turn: turn}
	next := l.queue[0]
	l.queue[0] = syncLockWaiter{}
	l.queue = l.queue[1:]
	l.owner.Store(nil)
	close(next.turn)
	l.state.Unlock()
	<-turn
	l.registerOwner()
	return true
}

// lockOwnerHelpers lists the functions that call the lock on behalf of their
// own caller. registerOwner skips them so the registered kind names the work
// that took the lock. lockctx takes the lock from a helper goroutine, whose
// stack cannot name the waiting caller.
var lockOwnerHelpers = []string{
	".(*engineSyncLock).Lock",
	".(*engineSyncLock).LockLive",
	".(*engineSyncLock).lock",
	".(*engineSyncLock).TryLock",
	".(*engineSyncLock).yield",
	".(*engineSyncLock).yieldLive",
	".(*Engine).lockSync",
	".(*Engine).lockLiveSync",
	".(*Engine).lockSyncWithProgress",
}

func isLockOwnerHelper(function string) bool {
	function = strings.TrimSuffix(function, "-fm")
	if strings.Contains(function, "/lockctx.") || strings.HasPrefix(function, "runtime.") {
		return true
	}
	for _, suffix := range lockOwnerHelpers {
		if strings.HasSuffix(function, suffix) {
			return true
		}
	}
	return false
}

// registerOwner records the goroutine that now holds the lock, naming it by
// the first function on its stack that is not a lock helper. A caller that
// cannot be named gets the kind engine_lock. Failed try-locks never reach this,
// so they leave the current owner intact.
func (l *engineSyncLock) registerOwner() {
	acquired := time.Now()
	var pcs [16]uintptr
	n := runtime.Callers(2, pcs[:])
	frames := runtime.CallersFrames(pcs[:n])
	kind := syncOperationKind("engine_lock")
	for {
		frame, more := frames.Next()
		if frame.Function != "" && !isLockOwnerHelper(frame.Function) {
			name := frame.Function
			if slash := strings.LastIndexByte(name, '/'); slash >= 0 {
				name = name[slash+1:]
			}
			kind = syncOperationKind(name)
			break
		}
		if !more {
			break
		}
	}
	l.owner.Store(&syncLockOwner{
		operation: syncOperationSequence.Add(1), kind: kind, acquired: acquired,
	})
}

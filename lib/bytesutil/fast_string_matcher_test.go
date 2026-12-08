package bytesutil

import (
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestFastStringMatcher(t *testing.T) {
	fsm := NewFastStringMatcher(func(s string) bool {
		return strings.HasPrefix(s, "foo")
	})
	f := func(s string, resultExpected bool) {
		t.Helper()
		for i := range 10 {
			result := fsm.Match(s)
			if result != resultExpected {
				t.Fatalf("unexpected result for Match(%q) at iteration %d; got %v; want %v", s, i, result, resultExpected)
			}
		}
	}
	f("", false)
	f("foo", true)
	f("a_b-C", false)
	f("foobar", true)
}

func TestFastStringMatcherWithBudget_Limit(t *testing.T) {
	f := func(maxSizeBytes uint64, callsExpected int) {
		t.Helper()
		calls := 0
		mb := newTestMatchBudget(maxSizeBytes)
		fsm := NewFastStringMatcherWithBudget(func(s string) bool {
			calls++
			return s == "bar"
		}, mb)
		for range 3 {
			for _, s := range []string{"foo", "bar"} {
				if result := fsm.Match(s); result != (s == "bar") {
					t.Fatalf("unexpected result for Match(%q) at maxSizeBytes=%d; got %v", s, maxSizeBytes, result)
				}
			}
		}
		if calls != callsExpected {
			t.Fatalf("unexpected number of matchFunc calls at maxSizeBytes=%d; got %d; want %d", maxSizeBytes, calls, callsExpected)
		}
	}

	const entrySize = fsmEntrySize + 3

	// nothing is cached
	f(0, 6)
	// only foo is cached
	f(1, 4)
	f(entrySize, 4)
	// both foo and bar are cached
	f(entrySize+1, 2)
	f(2*entrySize, 2)
}

func TestFastStringMatcherWithBudget_Shared(t *testing.T) {
	mb := newTestMatchBudget(1)
	newMatcher := func(calls *int) *FastStringMatcher {
		return NewFastStringMatcherWithBudget(func(_ string) bool {
			*calls++
			return true
		}, mb)
	}

	var calls1, calls2 int
	fsm1 := newMatcher(&calls1)
	fsm2 := newMatcher(&calls2)
	for range 3 {
		fsm1.Match("foo")
		fsm2.Match("foo")
	}
	if calls1 != 1 {
		t.Fatalf("unexpected number of calls for the matcher, which took the budget; got %d; want 1", calls1)
	}
	if calls2 != 3 {
		t.Fatalf("unexpected number of calls for the matcher without budget; got %d; want 3", calls2)
	}
	runtime.KeepAlive(fsm1)
}

func TestFastStringMatcherWithBudget_Concurrent(t *testing.T) {
	const entriesCount = 1000
	mb := newTestMatchBudget(1 << 30)
	fsm := NewFastStringMatcherWithBudget(func(_ string) bool { return true }, mb)

	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for i := range entriesCount {
				fsm.Match(fmt.Sprintf("%04d", i))
			}
		})
	}
	wg.Wait()

	sizeExpected := int64(entriesCount * (fsmEntrySize + 4))
	if n := mb.sizeBytes.Load(); n != sizeExpected {
		t.Fatalf("unexpected budget size; got %d; want %d", n, sizeExpected)
	}
	runtime.KeepAlive(fsm)
}

func TestFastStringMatcherWithBudget_CleanupWhenExhausted(t *testing.T) {
	mb := newTestMatchBudget(1)
	fsm := NewFastStringMatcherWithBudget(func(_ string) bool { return true }, mb)
	fsm.Match("expired")

	// Pretend the entry was accessed long ago.
	v, ok := fsm.m.Load("expired")
	if !ok {
		t.Fatalf("missing entry in the cache")
	}
	v.(*fsmEntry).lastAccessTime.Store(0)
	fsm.lastCleanupTime.Store(0)

	fsm.Match("new")
	if _, ok := fsm.m.Load("expired"); ok {
		t.Fatalf("the expired entry must be removed when the budget is exhausted")
	}
	if _, ok := fsm.m.Load("new"); !ok {
		t.Fatalf("the new entry must be cached in the freed up budget")
	}
	sizeExpected := int64(fsmEntrySize + len("new"))
	if n := mb.sizeBytes.Load(); n != sizeExpected {
		t.Fatalf("unexpected budget size; got %d; want %d", n, sizeExpected)
	}
	runtime.KeepAlive(fsm)
}

func TestFastStringMatcherWithBudget_ReleaseOnGC(t *testing.T) {
	mb := newTestMatchBudget(1 << 20)
	func() {
		fsm := NewFastStringMatcherWithBudget(func(_ string) bool { return true }, mb)
		fsm.Match("foo")
		if mb.sizeBytes.Load() == 0 {
			t.Fatalf("the budget must be taken by the cached entry")
		}
		runtime.KeepAlive(fsm)
	}()

	// Cleanups run in a separate goroutine some time after GC, so wait for them.
	deadline := time.Now().Add(10 * time.Second)
	for mb.sizeBytes.Load() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("the budget wasn't returned after GC; size: %d", mb.sizeBytes.Load())
		}
		runtime.GC()
		time.Sleep(time.Millisecond)
	}
}

func TestMatchBudget_OnExhausted(t *testing.T) {
	f := func(maxSizeBytes uint64, callsExpected int) {
		t.Helper()
		calls := 0
		mb := NewMatchBudget(func() uint64 { return maxSizeBytes }, func() { calls++ })
		fsm := NewFastStringMatcherWithBudget(func(_ string) bool { return true }, mb)
		fsm.Match("foo")
		if calls != callsExpected {
			t.Fatalf("unexpected number of onExhausted calls at maxSizeBytes=%d; got %d; want %d", maxSizeBytes, calls, callsExpected)
		}
	}

	// the limit isn't reached
	f(1, 0)
	// the limit is reached
	f(0, 1)

	// onExhausted is called once per second
	calls := 0
	mb := NewMatchBudget(func() uint64 { return 0 }, func() { calls++ })
	mb.notifyExhausted(123)
	mb.notifyExhausted(123)
	if calls != 1 {
		t.Fatalf("unexpected number of onExhausted calls during the same second; got %d; want 1", calls)
	}
	mb.notifyExhausted(124)
	if calls != 2 {
		t.Fatalf("unexpected number of onExhausted calls at the next second; got %d; want 2", calls)
	}
}

func TestMatchBudget_Size(t *testing.T) {
	mb := newTestMatchBudget(1234)
	fsm := NewFastStringMatcherWithBudget(func(_ string) bool { return true }, mb)
	fsm.Match("foo")
	if n := mb.SizeBytes(); n != fsmEntrySize+3 {
		t.Fatalf("unexpected SizeBytes(); got %d; want %d", n, fsmEntrySize+3)
	}
	if n := mb.SizeMaxBytes(); n != 1234 {
		t.Fatalf("unexpected SizeMaxBytes(); got %d; want 1234", n)
	}
	runtime.KeepAlive(fsm)
}

func newTestMatchBudget(maxSizeBytes uint64) *MatchBudget {
	return NewMatchBudget(func() uint64 { return maxSizeBytes }, func() {})
}

func TestNeedCleanup(t *testing.T) {
	f := func(lastCleanupTime, currentTime uint64, resultExpected bool) {
		t.Helper()
		var lct atomic.Uint64
		lct.Store(lastCleanupTime)
		result := needCleanup(&lct, currentTime)
		if result != resultExpected {
			t.Fatalf("unexpected result for needCleanup(%d, %d); got %v; want %v", lastCleanupTime, currentTime, result, resultExpected)
		}
		if result {
			if n := lct.Load(); n != currentTime {
				t.Fatalf("unexpected value for lct; got %d; want currentTime=%d", n, currentTime)
			}
		} else {
			if n := lct.Load(); n != lastCleanupTime {
				t.Fatalf("unexpected value for lct; got %d; want lastCleanupTime=%d", n, lastCleanupTime)
			}
		}
	}
	f(0, 0, false)
	f(0, 61, false)
	f(0, 62, true)
	f(10, 100, true)
}

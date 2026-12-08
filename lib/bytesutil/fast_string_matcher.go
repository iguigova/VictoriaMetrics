package bytesutil

import (
	"runtime"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/fasttime"
)

// FastStringMatcher implements fast matcher for strings.
//
// It caches string match results and returns them back on the next calls
// without calling the matchFunc, which may be expensive.
type FastStringMatcher struct {
	lastCleanupTime atomic.Uint64

	m sync.Map

	// budget limits the memory occupied by m. Nil means no limit.
	budget *MatchBudget

	// sizeBytes is the part of the budget taken by m.
	//
	// It is allocated separately from FastStringMatcher, so it can be returned to the budget
	// after FastStringMatcher is garbage collected.
	sizeBytes *atomic.Int64

	matchFunc func(s string) bool
}

// fsmEntrySize is the approximate memory needed for an entry at FastStringMatcher.m, excluding the string itself.
const fsmEntrySize = 140

// MatchBudget limits the memory occupied by the results cached in all the FastStringMatcher instances sharing it.
//
// Results aren't cached when the limit is reached.
type MatchBudget struct {
	sizeBytes atomic.Int64

	// lastExhaustedTime is the timestamp in seconds for the last call to onExhausted.
	lastExhaustedTime atomic.Uint64

	getMaxSizeBytes func() uint64
	onExhausted     func()
}

// NewMatchBudget returns MatchBudget limited by the value returned from getMaxSizeBytes.
//
// onExhausted is called at most once per second when a result cannot be cached because the limit is reached.
// It may drop references to unneeded FastStringMatcher instances, so their memory is returned to the budget.
func NewMatchBudget(getMaxSizeBytes func() uint64, onExhausted func()) *MatchBudget {
	return &MatchBudget{
		getMaxSizeBytes: getMaxSizeBytes,
		onExhausted:     onExhausted,
	}
}

// SizeBytes returns the approximate memory occupied by the cached results.
func (mb *MatchBudget) SizeBytes() uint64 {
	return uint64(mb.sizeBytes.Load())
}

// SizeMaxBytes returns the limit for the memory occupied by the cached results.
func (mb *MatchBudget) SizeMaxBytes() uint64 {
	return mb.getMaxSizeBytes()
}

func (mb *MatchBudget) isExhausted() bool {
	return mb.SizeBytes() >= mb.SizeMaxBytes()
}

func (mb *MatchBudget) notifyExhausted(currentTime uint64) {
	t := mb.lastExhaustedTime.Load()
	if t != currentTime && mb.lastExhaustedTime.CompareAndSwap(t, currentTime) {
		mb.onExhausted()
	}
}

type fsmEntry struct {
	lastAccessTime atomic.Uint64
	ok             bool
}

// NewFastStringMatcher creates new matcher, which applies matchFunc to strings passed to Match()
//
// matchFunc must return the same result for the same input.
func NewFastStringMatcher(matchFunc func(s string) bool) *FastStringMatcher {
	fsm := &FastStringMatcher{
		matchFunc: matchFunc,
	}
	fsm.lastCleanupTime.Store(fasttime.UnixTimestamp())
	return fsm
}

// NewFastStringMatcherWithBudget is like NewFastStringMatcher, but stops caching new results when mb is exhausted.
func NewFastStringMatcherWithBudget(matchFunc func(s string) bool, mb *MatchBudget) *FastStringMatcher {
	fsm := NewFastStringMatcher(matchFunc)
	fsm.budget = mb
	fsm.sizeBytes = &atomic.Int64{}
	runtime.AddCleanup(fsm, func(sizeBytes *atomic.Int64) {
		mb.sizeBytes.Add(-sizeBytes.Load())
	}, fsm.sizeBytes)
	return fsm
}

func (fsm *FastStringMatcher) updateBudget(n int) {
	if fsm.budget == nil {
		return
	}
	fsm.sizeBytes.Add(int64(n))
	fsm.budget.sizeBytes.Add(int64(n))
}

// Match applies matchFunc to s and returns the result.
func (fsm *FastStringMatcher) Match(s string) bool {
	if isSkipCache(s) {
		return fsm.matchFunc(s)
	}

	ct := fasttime.UnixTimestamp()
	v, ok := fsm.m.Load(s)
	if ok {
		// Fast path - s match result is found in the cache.
		e := v.(*fsmEntry)
		if e.lastAccessTime.Load()+10 < ct {
			// Reduce the frequency of e.lastAccessTime update to once per 10 seconds
			// in order to improve the fast path speed on systems with many CPU cores.
			e.lastAccessTime.Store(ct)
		}
		return e.ok
	}
	// Slow path - run matchFunc for s and store the result in the cache.
	b := fsm.matchFunc(s)
	if needCleanup(&fsm.lastCleanupTime, ct) {
		// Clean up before checking the budget, since this may free up space in it.
		fsm.cleanup(ct)
	}
	if fsm.budget != nil && fsm.budget.isExhausted() {
		fsm.budget.notifyExhausted(ct)
		return b
	}
	e := &fsmEntry{
		ok: b,
	}
	e.lastAccessTime.Store(ct)
	// Make a copy of s in order to limit memory usage to the s length,
	// since the s may point to bigger string.
	// This also protects from the case when s contains unsafe string, which points to a temporary byte slice.
	// See https://github.com/VictoriaMetrics/VictoriaMetrics/issues/3227
	s = strings.Clone(s)
	if _, loaded := fsm.m.LoadOrStore(s, e); !loaded {
		fsm.updateBudget(fsmEntrySize + len(s))
	}

	return b
}

// cleanup removes items from fsm.m, which weren't accessed during the last cacheExpireDuration.
func (fsm *FastStringMatcher) cleanup(currentTime uint64) {
	m := &fsm.m
	deadline := currentTime - uint64(cacheExpireDuration.Seconds())
	m.Range(func(k, v any) bool {
		e := v.(*fsmEntry)
		if e.lastAccessTime.Load() < deadline {
			if _, deleted := m.LoadAndDelete(k); deleted {
				fsm.updateBudget(-(fsmEntrySize + len(k.(string))))
			}
		}
		return true
	})
}

func needCleanup(lastCleanupTime *atomic.Uint64, currentTime uint64) bool {
	lct := lastCleanupTime.Load()
	if lct+61 >= currentTime {
		return false
	}
	// Atomically compare and swap the current time with the lastCleanupTime
	// in order to guarantee that only a single goroutine out of multiple
	// concurrently executing goroutines gets true from the call.
	return lastCleanupTime.CompareAndSwap(lct, currentTime)
}

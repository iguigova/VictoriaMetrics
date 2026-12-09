//go:build churnmeasure

package workingsetcache

import (
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"os"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/VictoriaMetrics/fastcache"
)

// The measurement compares how well each cache mode keeps a reusable hot set
// while one-off keys churn through it, at the same maxBytes. Time is virtual,
// so a 30-minute expire period runs in seconds.

const (
	measureMaxBytes = 256 * 1024 * 1024
	measureKeyLen   = 64
	measureValueLen = 24
	measureEntryLen = 4 + measureKeyLen + measureValueLen
	measureExpire   = 30 * time.Minute
	measureStep     = time.Second
	stepsPerPeriod  = int(measureExpire / measureStep)
	warmupPeriods   = 1
	measuredPeriods = 3
)

// scenario is one workload: a hot set read repeatedly and a stream of new keys.
type scenario struct {
	mode  string
	hot   float64 // hot set size as a fraction of maxBytes
	churn float64 // bytes of new keys per expire period as a fraction of maxBytes
	reads int     // reads of each hot key per expire period
	seed  uint64
}

// periodResult is what one expire period measured.
type periodResult struct {
	hotGets   int
	hotMisses int
	mode      uint64
	bytesSize uint64
	heapInuse uint64
	rss       uint64
}

func TestChurnMeasure(t *testing.T) {
	for _, sc := range scenariosFromEnv(t) {
		t.Run(sc.name(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				reportScenario(sc, runScenario(sc))
			})
		})
	}
}

func scenariosFromEnv(t *testing.T) []scenario {
	t.Helper()
	modes := []string{"whole", "split", "auto"}
	churns := []float64{0, 0.25, 0.5, 1, 2, 4}
	reads := []int{2, 30}
	seeds := envInt(t, "CHURN_SEEDS", 1)
	hot := envFloat(t, "CHURN_HOT", 0.25)
	var scs []scenario
	for seed := range seeds {
		for _, r := range reads {
			for _, k := range churns {
				for _, m := range modes {
					scs = append(scs, scenario{mode: m, hot: hot, churn: k, reads: r, seed: uint64(seed + 1)})
				}
			}
		}
	}
	return scs
}

func envInt(t *testing.T, name string, def int) int {
	t.Helper()
	s := os.Getenv(name)
	if s == "" {
		return def
	}
	n, err := strconv.Atoi(s)
	if err != nil {
		t.Fatalf("cannot parse %s=%q: %s", name, s, err)
	}
	return n
}

func envFloat(t *testing.T, name string, def float64) float64 {
	t.Helper()
	s := os.Getenv(name)
	if s == "" {
		return def
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		t.Fatalf("cannot parse %s=%q: %s", name, s, err)
	}
	return f
}

func (sc scenario) name() string {
	return fmt.Sprintf("%s/hot=%.2f/churn=%.2f/reads=%d/seed=%d", sc.mode, sc.hot, sc.churn, sc.reads, sc.seed)
}

// newMeasuredCache builds the cache under test.
//
// whole starts where a cache stands after a spike moved it to modeWhole.
// split is modeSplit with the switch to modeWhole disabled.
// auto is the cache as New builds it, free to switch.
func newMeasuredCache(mode string) *Cache {
	switch mode {
	case "whole":
		return newCacheInternal(newWithAutoCleanup(measureMaxBytes), newWithAutoCleanup(1024), modeWhole, measureMaxBytes, measureExpire)
	case "split":
		return newSplitPinned(measureMaxBytes, measureExpire)
	case "auto":
		return newWithExpire(measureMaxBytes, measureExpire)
	}
	panic(fmt.Sprintf("unknown mode %q", mode))
}

// newSplitPinned runs every watcher but cacheSizeWatcher, so the cache never leaves modeSplit.
func newSplitPinned(maxBytes int, expire time.Duration) *Cache {
	var c Cache
	c.maxBytes = maxBytes
	c.curr.Store(newWithAutoCleanup(maxBytes / 2))
	c.prev.Store(newWithAutoCleanup(maxBytes / 2))
	c.stopCh = make(chan struct{})
	c.mode.Store(modeSplit)
	c.wg.Go(func() { c.expirationWatcher(expire) })
	c.wg.Go(c.prevCacheWatcher)
	return &c
}

// workload drives one scenario against one cache.
type workload struct {
	c          *Cache
	rng        *rand.Rand
	hotKeys    uint64
	hotPerStep int
	newPerStep int
	nextNew    uint64
	key        []byte
	value      []byte
	buf        []byte
}

func newWorkload(sc scenario, c *Cache) *workload {
	hotKeys := uint64(sc.hot * measureMaxBytes / measureEntryLen)
	w := &workload{
		c:          c,
		rng:        rand.New(rand.NewPCG(sc.seed, 0)),
		hotKeys:    hotKeys,
		hotPerStep: int(hotKeys) * sc.reads / stepsPerPeriod,
		key:        make([]byte, measureKeyLen),
		value:      make([]byte, measureValueLen),
	}
	w.setChurn(sc.churn)
	return w
}

func runScenario(sc scenario) []periodResult {
	c := newMeasuredCache(sc.mode)
	defer c.Stop()
	w := newWorkload(sc, c)
	w.loadHotSet()
	results := make([]periodResult, 0, warmupPeriods+measuredPeriods)
	for range warmupPeriods + measuredPeriods {
		results = append(results, w.runPeriod())
	}
	return results[warmupPeriods:]
}

func (w *workload) loadHotSet() {
	for i := range w.hotKeys {
		w.c.Set(w.keyFor('h', i), w.value)
	}
}

func (w *workload) runPeriod() periodResult {
	var pr periodResult
	for range stepsPerPeriod {
		pr.hotMisses += w.readHot()
		w.writeNew()
		time.Sleep(measureStep)
	}
	pr.hotGets = w.hotPerStep * stepsPerPeriod
	pr.mode = w.c.Mode()
	pr.bytesSize = cacheBytes(w.c)
	pr.heapInuse = heapInuse()
	pr.rss = processRSS()
	return pr
}

// readHot reads hotPerStep random hot keys and, like a caller filling the
// cache from the index, sets each one it misses.
func (w *workload) readHot() int {
	misses := 0
	for range w.hotPerStep {
		k := w.keyFor('h', w.rng.Uint64N(w.hotKeys))
		w.buf = w.c.Get(w.buf[:0], k)
		if len(w.buf) == 0 {
			misses++
			w.c.Set(k, w.value)
		}
	}
	return misses
}

func (w *workload) writeNew() {
	for range w.newPerStep {
		w.c.Set(w.keyFor('n', w.nextNew), w.value)
		w.nextNew++
	}
}

func (w *workload) setChurn(churn float64) {
	w.newPerStep = int(churn*measureMaxBytes/measureEntryLen) / stepsPerPeriod
}

func (w *workload) keyFor(kind byte, i uint64) []byte {
	w.key[0] = kind
	binary.BigEndian.PutUint64(w.key[1:], i)
	return w.key
}

func cacheBytes(c *Cache) uint64 {
	var cs fastcache.Stats
	c.UpdateStats(&cs)
	return cs.BytesSize
}

// heapInuse is the Go heap in use after a collection; fastcache chunks live
// outside it, in mmapped memory.
func heapInuse() uint64 {
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return ms.HeapInuse
}

// processRSS is the process's resident memory, read from /proc/self/status.
func processRSS() uint64 {
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		panic(fmt.Sprintf("cannot read /proc/self/status: %s", err))
	}
	for line := range strings.Lines(string(data)) {
		kb, ok := strings.CutPrefix(line, "VmRSS:")
		if !ok {
			continue
		}
		n, err := strconv.ParseUint(strings.TrimSuffix(strings.TrimSpace(kb), " kB"), 10, 64)
		if err != nil {
			panic(fmt.Sprintf("cannot parse VmRSS line %q: %s", line, err))
		}
		return n * 1024
	}
	panic("no VmRSS line in /proc/self/status")
}

func reportScenario(sc scenario, results []periodResult) {
	for i, pr := range results {
		missRate := float64(pr.hotMisses) / float64(pr.hotGets)
		fmt.Printf("RESULT,%s,%.2f,%.2f,%d,%d,%d,%d,%d,%.6f,%d,%d\n",
			sc.mode, sc.hot, sc.churn, sc.reads, sc.seed, i+1,
			pr.hotGets, pr.hotMisses, missRate, pr.mode, pr.bytesSize>>20)
	}
}

// The spike measurement follows the issue's scenario: a quiet period, one
// period of churn, then quiet periods, reporting memory beside the miss rate.

// spikeSchedule is the churn of each period for a spike of the given size.
func spikeSchedule(spike float64) []float64 {
	return []float64{0, spike, 0, 0, 0, 0}
}

func TestSpikeMeasure(t *testing.T) {
	for _, sc := range spikeScenarios() {
		t.Run(sc.name(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				reportSpike(sc, runSpike(sc))
			})
		})
	}
}

func spikeScenarios() []scenario {
	var scs []scenario
	for seed := uint64(1); seed <= 3; seed++ {
		for _, r := range []int{2, 30} {
			for _, k := range []float64{1, 4} {
				for _, m := range []string{"whole", "split", "auto"} {
					scs = append(scs, scenario{mode: m, hot: 0.25, churn: k, reads: r, seed: seed})
				}
			}
		}
	}
	return scs
}

func runSpike(sc scenario) []periodResult {
	c := newMeasuredCache(sc.mode)
	defer c.Stop()
	w := newWorkload(sc, c)
	w.loadHotSet()
	schedule := spikeSchedule(sc.churn)
	results := make([]periodResult, 0, len(schedule))
	for _, churn := range schedule {
		w.setChurn(churn)
		results = append(results, w.runPeriod())
	}
	return results
}

func reportSpike(sc scenario, results []periodResult) {
	schedule := spikeSchedule(sc.churn)
	for i, pr := range results {
		missRate := float64(pr.hotMisses) / float64(pr.hotGets)
		fmt.Printf("SPIKE,%s,%.2f,%.2f,%d,%d,%d,%.2f,%d,%d,%.6f,%d,%d,%d,%d\n",
			sc.mode, sc.hot, sc.churn, sc.reads, sc.seed, i+1, schedule[i],
			pr.hotGets, pr.hotMisses, missRate, pr.mode,
			pr.bytesSize>>20, pr.heapInuse>>20, pr.rss>>20)
	}
}

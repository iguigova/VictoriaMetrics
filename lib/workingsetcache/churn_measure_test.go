//go:build churnmeasure

package workingsetcache

import (
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"os"
	"runtime"
	"runtime/pprof"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/VictoriaMetrics/fastcache"
)

// TestMeasure runs the one scenario MEASURE_SCENARIO names against one cache
// arm, at maxBytes measureMaxBytes, and prints one PERIOD line per expire
// period: hot misses, mode and memory. A hot set is read repeatedly while new
// keys churn through the cache. Time is virtual, so a 30-minute period runs in
// seconds, and timing is not measured.
//
//	MEASURE_SCENARIO="<schedule> <arm> <hot> <churn> <reads> <seed>"
//	MEASURE_HEAP_PROFILE=<file>  optional: a heap profile after the last period
//
// schedule is one of halfPeriodChurn's and arm one of newMeasuredCache's. hot
// is the hot set's size and churn the bytes of new keys per period, both as a
// fraction of maxBytes; reads is the reads of each hot key per period.
func TestMeasure(t *testing.T) {
	sc, err := parseScenario(os.Getenv("MEASURE_SCENARIO"))
	if err != nil {
		t.Fatalf("MEASURE_SCENARIO: %s", err)
	}
	profile := os.Getenv("MEASURE_HEAP_PROFILE")
	synctest.Test(t, func(t *testing.T) {
		report(sc, runScenario(t, sc, profile))
	})
}

const (
	measureMaxBytes = 256 * 1024 * 1024
	measureKeyLen   = 64
	measureValueLen = 24
	measureEntryLen = 4 + measureKeyLen + measureValueLen
	measureExpire   = 30 * time.Minute
	measureStep     = time.Second
	stepsPerPeriod  = int(measureExpire / measureStep)
	stepsPerHalf    = stepsPerPeriod / 2
)

// measuredArms are the cache arms newMeasuredCache builds.
var measuredArms = []string{"whole", "split", "auto", "return", "fill", "return+release", "fill+release"}

// scenario is one run: a schedule of churn against one cache arm.
type scenario struct {
	schedule string
	arm      string
	hot      float64
	churn    float64
	reads    int
	seed     uint64
	halves   []float64 // churn of each half period, from halfPeriodChurn
}

func parseScenario(s string) (scenario, error) {
	f := strings.Fields(s)
	if len(f) != 6 {
		return scenario{}, fmt.Errorf("want <schedule> <arm> <hot> <churn> <reads> <seed>; got %q", s)
	}
	sc := scenario{schedule: f[0], arm: f[1]}
	var err error
	if sc.hot, err = strconv.ParseFloat(f[2], 64); err != nil || sc.hot <= 0 || sc.hot >= 1 {
		return scenario{}, fmt.Errorf("hot %q: want a fraction in (0, 1)", f[2])
	}
	if sc.churn, err = strconv.ParseFloat(f[3], 64); err != nil || sc.churn < 0 {
		return scenario{}, fmt.Errorf("churn %q: want a number >= 0", f[3])
	}
	if sc.reads, err = strconv.Atoi(f[4]); err != nil || sc.reads <= 0 {
		return scenario{}, fmt.Errorf("reads %q: want an integer > 0", f[4])
	}
	if sc.seed, err = strconv.ParseUint(f[5], 10, 64); err != nil {
		return scenario{}, fmt.Errorf("seed %q: want an unsigned integer", f[5])
	}
	if !slices.Contains(measuredArms, sc.arm) {
		return scenario{}, fmt.Errorf("arm %q: want one of %s", sc.arm, strings.Join(measuredArms, ", "))
	}
	if sc.halves, err = halfPeriodChurn(sc.schedule, sc.churn); err != nil {
		return scenario{}, err
	}
	return sc, nil
}

// halfPeriodChurn is the churn of each half period of a schedule, in periods
// of the cache's expire duration:
//
//	churn     4 periods of steady churn; the first is warm-up
//	spike     a quiet period, one period of churn, then 4 quiet periods
//	spikemid  as spike, with the churn starting half a period later
//
// The expiry ticker's period is measureExpire plus a jitter below 10s, drawn
// once (see expirationWatcher), so the k-th rotation falls up to 10k seconds
// after the k-th period boundary: spike churns between two rotations and
// spikemid churns across one.
func halfPeriodChurn(schedule string, churn float64) ([]float64, error) {
	switch schedule {
	case "churn":
		return slices.Repeat([]float64{churn}, 8), nil
	case "spike":
		return []float64{0, 0, churn, churn, 0, 0, 0, 0, 0, 0, 0, 0}, nil
	case "spikemid":
		return []float64{0, 0, 0, churn, churn, 0, 0, 0, 0, 0, 0, 0}, nil
	}
	return nil, fmt.Errorf("schedule %q: want churn, spike or spikemid", schedule)
}

// newMeasuredCache builds the cache under test.
//
// whole starts where a cache stands after a spike moved it to modeWhole.
// split is modeSplit with the switch to modeWhole disabled.
// auto is the cache as New builds it, free to switch.
// return and fill are auto with -cacheReturnToSplit or -cacheRotateOnFill,
// and a +release suffix adds -cacheReleaseFreeChunks. The flags hold for the
// whole process, which runs one scenario.
func newMeasuredCache(arm string) *Cache {
	arm, *cacheReleaseFreeChunks = strings.CutSuffix(arm, "+release")
	switch arm {
	case "whole":
		return newCacheInternal(newWithAutoCleanup(measureMaxBytes), newWithAutoCleanup(1024), modeWhole, measureMaxBytes, measureExpire)
	case "split":
		return newSplitPinned(measureMaxBytes, measureExpire)
	case "auto":
		return newWithExpire(measureMaxBytes, measureExpire)
	case "return":
		*cacheReturnToSplit = true
		return newWithExpire(measureMaxBytes, measureExpire)
	case "fill":
		*cacheRotateOnFill = true
		return newWithExpire(measureMaxBytes, measureExpire)
	}
	panic(fmt.Sprintf("unknown arm %q", arm))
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

// periodResult is what one expire period measured. Memory is read at the end
// of the period, after a collection; rssAnonPeak is the largest RssAnon seen
// at any step of the period.
type periodResult struct {
	churn       float64 // bytes of new keys this period, as a fraction of maxBytes
	hotGets     int
	hotMisses   int
	mode        uint64
	switches    int // mode changes seen between steps
	bytesSize   uint64
	entries     uint64
	heapInuse   uint64
	rssAnon     uint64
	rssAnonPeak uint64
	minFaults   int64
}

// runScenario runs every period of the schedule and, when profile names a
// file, writes a heap profile there while the cache is still live.
func runScenario(t *testing.T, sc scenario, profile string) []periodResult {
	c := newMeasuredCache(sc.arm)
	defer c.Stop()
	w := newWorkload(sc, c)
	w.loadHotSet()
	results := make([]periodResult, 0, len(sc.halves)/2)
	for i := 0; i < len(sc.halves); i += 2 {
		results = append(results, w.runPeriod(sc.halves[i], sc.halves[i+1]))
	}
	if profile != "" {
		writeHeapProfile(t, profile)
	}
	return results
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
	return &workload{
		c:          c,
		rng:        rand.New(rand.NewPCG(sc.seed, 0)),
		hotKeys:    hotKeys,
		hotPerStep: int(hotKeys) * sc.reads / stepsPerPeriod,
		key:        make([]byte, measureKeyLen),
		value:      make([]byte, measureValueLen),
	}
}

func (w *workload) loadHotSet() {
	for i := range w.hotKeys {
		w.c.Set(w.keyFor('h', i), w.value)
	}
}

// runPeriod runs one expire period, each half at its own churn.
func (w *workload) runPeriod(firstHalf, secondHalf float64) periodResult {
	pr := periodResult{churn: (firstHalf + secondHalf) / 2}
	faults := minorFaults()
	mode := w.c.Mode()
	for _, churn := range []float64{firstHalf, secondHalf} {
		w.setChurn(churn)
		for range stepsPerHalf {
			pr.hotMisses += w.readHot()
			w.writeNew()
			time.Sleep(measureStep)
			if m := w.c.Mode(); m != mode {
				pr.switches++
				mode = m
			}
			pr.rssAnonPeak = max(pr.rssAnonPeak, rssAnon())
		}
	}
	pr.hotGets = w.hotPerStep * stepsPerPeriod
	pr.mode = mode
	var cs fastcache.Stats
	w.c.UpdateStats(&cs)
	pr.bytesSize = cs.BytesSize
	pr.entries = cs.EntriesCount
	pr.heapInuse = heapInuse()
	pr.rssAnon = rssAnon()
	pr.minFaults = minorFaults() - faults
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

// setChurn sets the new keys per step for churn bytes per period, as a fraction of maxBytes.
func (w *workload) setChurn(churn float64) {
	w.newPerStep = int(churn*measureMaxBytes/measureEntryLen) / stepsPerPeriod
}

func (w *workload) keyFor(kind byte, i uint64) []byte {
	w.key[0] = kind
	binary.BigEndian.PutUint64(w.key[1:], i)
	return w.key
}

// heapInuse is the Go heap in use after a collection; fastcache chunks live
// outside it, in mmapped memory.
func heapInuse() uint64 {
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return ms.HeapInuse
}

// rssAnon is the process's resident anonymous memory, read from
// /proc/self/status: the Go heap and fastcache's chunks, without file pages.
func rssAnon() uint64 {
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		panic(fmt.Sprintf("cannot read /proc/self/status: %s", err))
	}
	for line := range strings.Lines(string(data)) {
		kb, ok := strings.CutPrefix(line, "RssAnon:")
		if !ok {
			continue
		}
		n, err := strconv.ParseUint(strings.TrimSuffix(strings.TrimSpace(kb), " kB"), 10, 64)
		if err != nil {
			panic(fmt.Sprintf("cannot parse RssAnon line %q: %s", line, err))
		}
		return n * 1024
	}
	panic("no RssAnon line in /proc/self/status")
}

// minorFaults is the process's minor page faults so far: each is a page
// touched for the first time, or again after its memory was returned.
func minorFaults() int64 {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		panic(fmt.Sprintf("cannot read rusage: %s", err))
	}
	return ru.Minflt
}

func writeHeapProfile(t *testing.T, path string) {
	runtime.GC()
	f, err := os.Create(path)
	if err != nil {
		t.Fatalf("cannot create the heap profile: %s", err)
	}
	if err := pprof.WriteHeapProfile(f); err != nil {
		t.Fatalf("cannot write the heap profile: %s", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("cannot close the heap profile: %s", err)
	}
}

// report prints a header naming the columns, then one line per period.
func report(sc scenario, results []periodResult) {
	fmt.Println("COLUMNS,schedule,arm,hot,churn,reads,seed,period,period_churn,hot_gets,hot_misses,mode,switches,bytes_size,entries,heap_inuse,rss_anon,rss_anon_peak,min_faults")
	for i, pr := range results {
		fmt.Printf("PERIOD,%s,%s,%.2f,%.2f,%d,%d,%d,%.2f,%d,%d,%d,%d,%d,%d,%d,%d,%d,%d\n",
			sc.schedule, sc.arm, sc.hot, sc.churn, sc.reads, sc.seed, i+1, pr.churn,
			pr.hotGets, pr.hotMisses, pr.mode, pr.switches, pr.bytesSize, pr.entries,
			pr.heapInuse, pr.rssAnon, pr.rssAnonPeak, pr.minFaults)
	}
}

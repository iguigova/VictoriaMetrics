//go:build synctest

package workingsetcache

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"github.com/VictoriaMetrics/fastcache"
	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"

	"github.com/VictoriaMetrics/VictoriaMetrics/lib/fs"
)

func TestCacheModeTransition(t *testing.T) {
	var cs fastcache.Stats
	assertCachesMaxSize := func(t *testing.T, c *Cache, maxPrevSize, maxCurrSize uint64) {
		t.Helper()

		c.mu.Lock()
		defer c.mu.Unlock()

		prev := c.prev.Load()
		cs.Reset()
		prev.UpdateStats(&cs)
		if cs.MaxBytesSize != maxPrevSize {
			t.Fatalf("unexpected prev cache maxSizeBytes: got %d, want %d", cs.MaxBytesSize, maxPrevSize)
		}

		curr := c.curr.Load()
		cs.Reset()
		curr.UpdateStats(&cs)
		if cs.MaxBytesSize != maxCurrSize {
			t.Fatalf("unexpected curr cache maxSizeBytes: got %d, want %d", cs.MaxBytesSize, maxCurrSize)
		}
	}
	const (
		cacheSize = 256 * 1024 * 1024
		// fastcache.chunkSize * fastcache.bucketsCount
		minCacheSize = 64 * 1024 * 512
		// check interval is ~1500ms with 10% jitter
		cacheSizeCheckInterval = time.Millisecond * 2000
	)

	baseKey := make([]byte, 8096)
	value := make([]byte, 12096)

	fillCacheToFull := func(t *testing.T, c *Cache) {
		t.Helper()
		for i := range 12096 {
			key := append(baseKey[:len(baseKey):len(baseKey)], fmt.Sprintf("idx_%d", i)...)
			c.Set(key, value)
		}
	}
	synctest.Test(t, func(t *testing.T) {
		fs.MustRemoveDir(t.Name())
		c := Load(t.Name(), cacheSize)
		defer c.Stop()

		assertMode(t, c, modeSplit)
		assertStats(t, c, fastcache.Stats{})

		synctest.Wait()
		assertCachesMaxSize(t, c, cacheSize/2, cacheSize/2)

		// fill curr cache up to 100% in order to transit it into modeSwitching
		fillCacheToFull(t, c)
		time.Sleep(cacheSizeCheckInterval)
		synctest.Wait()

		assertMode(t, c, modeSwitching)

		// curr cache must use 100% of cache size during modeSwitching
		assertCachesMaxSize(t, c, cacheSize/2, cacheSize)

		// reset cache concurrently, switching into modeWhole must not happen
		c.Reset()
		assertCachesMaxSize(t, c, cacheSize/2, cacheSize/2)
		assertMode(t, c, modeSplit)

		time.Sleep(cacheSizeCheckInterval)
		synctest.Wait()
		assertMode(t, c, modeSplit)

		// fill curr cache up to 100% in order to transit it into modeSwitching
		// instead it should return back to modeSwitching
		fillCacheToFull(t, c)

		time.Sleep(cacheSizeCheckInterval)
		synctest.Wait()
		assertMode(t, c, modeSwitching)

		// curr cache must use 100% of cache size during modeSwitching
		assertCachesMaxSize(t, c, cacheSize/2, cacheSize)

		// fill cache up to 100% in order to transit into modeWhole
		fillCacheToFull(t, c)

		time.Sleep(cacheSizeCheckInterval)
		synctest.Wait()
		assertMode(t, c, modeWhole)

		// curr cache must use 100% of cache size modeWhole
		// prev cache must use minimal amount of memory
		assertCachesMaxSize(t, c, minCacheSize, cacheSize)

		// reset cache, it must return into modeSplit
		c.Reset()
		assertCachesMaxSize(t, c, cacheSize/2, cacheSize/2)
		assertMode(t, c, modeSplit)

		// check if expiration worker operates correctly
		// it must rotate prev and curr

		// add item to curr and check it at prev after rotation
		key, value := []byte(`key1`), []byte(`value1`)
		c.Set(key, value)

		time.Sleep(35 * time.Minute)
		synctest.Wait()
		assertMode(t, c, modeSplit)
		assertCachesMaxSize(t, c, cacheSize/2, cacheSize/2)

		prev := c.prev.Load()
		result := prev.Get(nil, key)
		if string(result) != string(value) {
			t.Fatalf("key=%q must exist at prev cache", string(key))
		}
		curr := c.curr.Load()
		result = curr.Get(result[:0], key)
		if len(result) != 0 {
			t.Fatalf("key=%q must not exist at curr cache after rotation", string(key))
		}

		// check if size watcher operates correctly after Reset
		// fill it and check transition modes
		fillCacheToFull(t, c)
		time.Sleep(cacheSizeCheckInterval)
		assertMode(t, c, modeSwitching)
		fillCacheToFull(t, c)
		time.Sleep(cacheSizeCheckInterval)
		assertMode(t, c, modeWhole)

		assertCachesMaxSize(t, c, minCacheSize, cacheSize)
	})
}

func TestSetGetStatsInSplitMode_newInmemoryCache(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := New(1024)
		defer c.Stop()
		testSetGetStatsInSplitMode(t, c)
	})
}

func TestSetGetStatsInSplitMode_cacheLoadedFromEmptyFile(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := Load(t.Name(), 1024)
		defer c.Stop()
		testSetGetStatsInSplitMode(t, c)
	})
}

func TestMustSaveSelectsCacheInSplitMode(t *testing.T) {
	t.Run("prefers prev cache if curr is rarely visited", func(t *testing.T) {
		cachePath := filepath.Join(t.TempDir(), "cache")
		synctest.Test(t, func(t *testing.T) {
			var (
				k   = []byte("k")
				v   = []byte("v")
				dst []byte
			)

			c := Load(cachePath, 1024)
			c.Set(k, v)
			for range 10 {
				dst = c.Get(dst[:0], k)
			}

			// prev and curr were rotated, k is now in prev, curr is empty.
			time.Sleep(*cacheExpireDuration + time.Minute)
			synctest.Wait()
			assertMode(t, c, modeSplit)

			c.MustSave(cachePath)
			c.Stop()

			c = Load(cachePath, 1024)
			defer c.Stop()
			if got := c.Get(dst[:0], k); string(got) != string(v) {
				t.Fatalf("unexpected value loaded from saved cache; got %q; want %q", got, v)
			}
		})
	})

	t.Run("prefers prev cache when prev is still useful", func(t *testing.T) {
		cachePath := filepath.Join(t.TempDir(), "cache")
		synctest.Test(t, func(t *testing.T) {
			const keysCount = 10
			var (
				v   = []byte("v")
				dst []byte
			)

			c := Load(cachePath, 1024)
			for i := range keysCount {
				c.Set([]byte(fmt.Sprintf("prev_%d", i)), v)
			}

			// prev and curr were rotated, prev_0-prev_9 are now in prev, curr is empty.
			time.Sleep(*cacheExpireDuration + time.Minute)
			synctest.Wait()
			assertMode(t, c, modeSplit)

			// all get calls are missed in curr cache, but can be served by prev cache.
			for i := range keysCount {
				dst = c.Get(dst[:0], []byte(fmt.Sprintf("prev_%d", i)))
				if string(dst) != string(v) {
					t.Fatalf("unexpected value loaded from prev cache for key %q; got %q; want %q", fmt.Sprintf("prev_%d", i), dst, v)
				}
			}

			c.MustSave(cachePath)
			c.Stop()

			c = Load(cachePath, 1024)
			defer c.Stop()
			for i := range keysCount {
				key := []byte(fmt.Sprintf("prev_%d", i))
				if got := c.Get(dst[:0], key); string(got) != string(v) {
					t.Fatalf("unexpected value loaded from saved cache for key %q; got %q; want %q", key, got, v)
				}
			}
		})
	})

	t.Run("prefers curr cache when prev is cold", func(t *testing.T) {
		cachePath := filepath.Join(t.TempDir(), "cache")
		synctest.Test(t, func(t *testing.T) {
			const keysCount = 10
			var (
				v   = []byte("v")
				dst []byte
			)

			c := Load(cachePath, 1024)
			for i := range keysCount {
				c.Set([]byte(fmt.Sprintf("prev_%d", i)), v)
			}

			// prev and curr were rotated, prev_0-prev_9 are now in prev, curr is empty.
			time.Sleep(*cacheExpireDuration + time.Minute)
			synctest.Wait()
			assertMode(t, c, modeSplit)

			// all get calls are missed in both curr and prev cache.
			for i := range keysCount {
				newKey := []byte(fmt.Sprintf("new_%d", i))
				dst = c.Get(dst[:0], newKey)
			}

			c.MustSave(cachePath)
			c.Stop()

			c = Load(cachePath, 1024)
			defer c.Stop()
			for i := range keysCount {
				prevKey := []byte(fmt.Sprintf("prev_%d", i))
				if got := c.Get(dst[:0], prevKey); len(got) != 0 {
					t.Fatalf("unexpected prev value loaded from saved cache for key %q; got %q; want an empty value", prevKey, got)
				}
			}
		})
	})

	t.Run("prefers curr cache when prev hits rate is low after rotation", func(t *testing.T) {
		cachePath := filepath.Join(t.TempDir(), "cache")
		synctest.Test(t, func(t *testing.T) {
			const keysCount = 10
			var (
				prevKey = []byte("prev")
				currKey = []byte("curr")
				v       = []byte("v")
				dst     []byte
			)

			c := Load(cachePath, 1024)
			c.Set(prevKey, v)
			// the curr cache hit all the requests.
			for range keysCount {
				dst = c.Get(dst[:0], prevKey)
			}

			// prev and curr were rotated, prevKey is now in prev, whose cache hit ratio is 100%.
			time.Sleep(*cacheExpireDuration + time.Minute)
			synctest.Wait()
			assertMode(t, c, modeSplit)

			c.Set(currKey, v)
			// the prev cache miss all the requests after the rotation
			for i := range keysCount {
				newKey := []byte(fmt.Sprintf("new_%d", i))
				dst = c.Get(dst[:0], newKey)
			}

			c.MustSave(cachePath)
			c.Stop()

			c = Load(cachePath, 1024)
			defer c.Stop()
			if got := c.Get(dst[:0], currKey); string(got) != string(v) {
				t.Fatalf("unexpected value loaded from saved cache for key %q; got %q; want %q", currKey, got, v)
			}
			if got := c.Get(dst[:0], prevKey); len(got) != 0 {
				t.Fatalf("unexpected prev value loaded from saved cache for key %q; got %q; want an empty value", prevKey, got)
			}
		})
	})
}

func testSetGetStatsInSplitMode(t *testing.T, c *Cache) {
	var (
		k1, v1  = []byte("k1"), []byte("v1")
		k2, v2  = []byte("k2"), []byte("v2")
		kAbsent = []byte("absent")
		dst     []byte
	)

	assertMode(t, c, modeSplit)
	assertStats(t, c, fastcache.Stats{})

	c.Set(k1, v1)
	assertStats(t, c, fastcache.Stats{
		EntriesCount: 1,
		SetCalls:     1,
	})
	c.Set(k2, v2)
	assertStats(t, c, fastcache.Stats{
		EntriesCount: 2,
		SetCalls:     2,
	})

	c.Get(dst[:0], k1)
	assertStats(t, c, fastcache.Stats{
		EntriesCount: 2,
		SetCalls:     2,
		GetCalls:     1,
	})

	c.Get(dst[:0], kAbsent)
	assertStats(t, c, fastcache.Stats{
		EntriesCount: 2,
		SetCalls:     2,
		GetCalls:     2,
		Misses:       1,
	})

	// Wait until prev and curr cache are rotated.
	// k1 and k2 are now in prev, curr is empty.
	time.Sleep(*cacheExpireDuration + time.Minute)
	synctest.Wait()

	c.Get(dst[:0], k1)
	assertStats(t, c, fastcache.Stats{
		EntriesCount: 3,
		SetCalls:     3,
		GetCalls:     3,
		Misses:       1,
	})

	c.Get(dst[:0], k1)
	assertStats(t, c, fastcache.Stats{
		EntriesCount: 3,
		SetCalls:     3,
		GetCalls:     4,
		Misses:       1,
	})

	// Wait until prev and curr caches are rotated. k1 is now in prev, k2 is
	// gone, curr is empty
	time.Sleep(*cacheExpireDuration + time.Minute)
	synctest.Wait()

	c.Get(dst[:0], k2)
	assertStats(t, c, fastcache.Stats{
		EntriesCount: 1,
		SetCalls:     3,
		GetCalls:     5,
		Misses:       2,
	})

	// Wait until prev and curr caches are rotated. The both caches should
	// become empty.
	time.Sleep(*cacheExpireDuration + time.Minute)
	synctest.Wait()

	c.Get(dst[:0], k1)
	assertStats(t, c, fastcache.Stats{
		EntriesCount: 0,
		SetCalls:     3,
		GetCalls:     6,
		Misses:       3,
	})
}

func TestSetBigGetBigStatsInSplitMode_newInmemoryCache(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := New(1024 * 1024)
		defer c.Stop()
		testSetBigGetBigStatsInSplitMode(t, c)
	})
}

func TestSetBigGetBigStatsInSplitMode_cacheLoadedFromEmptyFile(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := Load(t.Name(), 1024*1024)
		defer c.Stop()
		testSetBigGetBigStatsInSplitMode(t, c)
	})
}

func testSetBigGetBigStatsInSplitMode(t *testing.T, c *Cache) {
	const maxSubvalueLen = 64*1024 - 16 - 4 - 1

	v := func(seed, size int) []byte {
		var buf []byte
		for i := range size {
			buf = append(buf, byte(i+seed))
		}
		return buf
	}

	var (
		k1, v1  = []byte("k1"), v(1, maxSubvalueLen-1)
		k2, v2  = []byte("k2"), v(2, maxSubvalueLen)
		k3, v3  = []byte("k3"), v(3, maxSubvalueLen+1)
		k4, v4  = []byte("k4"), v(4, 2*maxSubvalueLen)
		k5, v5  = []byte("k5"), v(5, 2*maxSubvalueLen+1)
		kAbsent = []byte("absent")
		dst     []byte
	)

	assertMode(t, c, modeSplit)
	assertStats(t, c, fastcache.Stats{})

	c.SetBig(k1, v1)
	assertStats(t, c, fastcache.Stats{
		EntriesCount: 2, // SetBig creates at least 2 entries per call.
		SetCalls:     2,
	})
	c.SetBig(k2, v2)
	assertStats(t, c, fastcache.Stats{
		EntriesCount: 4,
		SetCalls:     4,
	})
	c.SetBig(k3, v3)
	assertStats(t, c, fastcache.Stats{
		EntriesCount: 7,
		SetCalls:     7,
	})
	c.SetBig(k4, v4)
	assertStats(t, c, fastcache.Stats{
		EntriesCount: 10,
		SetCalls:     10,
	})
	c.SetBig(k5, v5)
	assertStats(t, c, fastcache.Stats{
		EntriesCount: 14,
		SetCalls:     14,
	})
	c.Get(dst[:0], k1)
	assertStats(t, c, fastcache.Stats{
		EntriesCount: 14,
		SetCalls:     14,
		GetCalls:     1,
	})
	c.Get(dst[:0], k3)
	assertStats(t, c, fastcache.Stats{
		EntriesCount: 14,
		SetCalls:     14,
		GetCalls:     2,
	})
	c.Get(dst[:0], kAbsent)
	assertStats(t, c, fastcache.Stats{
		EntriesCount: 14,
		SetCalls:     14,
		GetCalls:     3,
		Misses:       1,
	})

	// Wait until prev and curr cache are rotated.
	// k1-5 are now in prev, curr is empty.
	time.Sleep(*cacheExpireDuration + time.Minute)
	synctest.Wait()
	assertStats(t, c, fastcache.Stats{
		EntriesCount: 14,
		SetCalls:     14,
		GetCalls:     3,
		Misses:       1,
	})

	c.GetBig(dst[:0], k1)
	assertStats(t, c, fastcache.Stats{
		EntriesCount: 16,
		SetCalls:     16,
		GetCalls:     4,
		Misses:       1,
	})

	c.GetBig(dst[:0], k3)
	assertStats(t, c, fastcache.Stats{
		EntriesCount: 19,
		SetCalls:     19,
		GetCalls:     5,
		Misses:       1,
	})

	c.GetBig(dst[:0], k5)
	assertStats(t, c, fastcache.Stats{
		EntriesCount: 23,
		SetCalls:     23,
		GetCalls:     6,
		Misses:       1,
	})

	// Wait until prev and curr caches are rotated.
	// k1,3,5 are now in prev, k2,4 are gone, curr is empty.
	time.Sleep(*cacheExpireDuration + time.Minute)
	synctest.Wait()
	assertStats(t, c, fastcache.Stats{
		EntriesCount: 9, // 14-2-3
		SetCalls:     23,
		GetCalls:     6,
		Misses:       1,
	})

	c.GetBig(dst[:0], k2)
	assertStats(t, c, fastcache.Stats{
		EntriesCount: 9,
		SetCalls:     23,
		GetCalls:     7,
		Misses:       2,
	})

	c.GetBig(dst[:0], k4)
	assertStats(t, c, fastcache.Stats{
		EntriesCount: 9,
		SetCalls:     23,
		GetCalls:     8,
		Misses:       3,
	})

	// Wait until prev and curr caches are rotated.
	// The both caches should become empty.
	time.Sleep(*cacheExpireDuration + time.Minute)
	synctest.Wait()
	assertStats(t, c, fastcache.Stats{
		EntriesCount: 0,
		SetCalls:     23,
		GetCalls:     8,
		Misses:       3,
	})

	c.GetBig(dst[:0], k1)
	assertStats(t, c, fastcache.Stats{
		EntriesCount: 0,
		SetCalls:     23,
		GetCalls:     9,
		Misses:       4,
	})
}

func TestSetGetStatsInWholeMode_cacheLoadedFromNonEmptyFile(t *testing.T) {
	defer removeAll(t)
	synctest.Test(t, func(t *testing.T) {
		var (
			k1, v1 = []byte("k1"), []byte("v1")
			k2, v2 = []byte("k2"), []byte("v2")
			k3     = []byte("k3")
			dst    []byte
		)

		// Cache loaded from file operates in modeWhole only if the file was
		// not empty.
		c := Load(t.Name(), 1024)
		c.Set(k1, v1)
		c.MustSave(t.Name())
		c.Stop()
		c = Load(t.Name(), 1024)
		defer c.Stop()
		assertMode(t, c, modeWhole)
		assertStats(t, c, fastcache.Stats{
			EntriesCount: 1,
		})

		c.Set(k2, v2)
		assertStats(t, c, fastcache.Stats{
			EntriesCount: 2,
			SetCalls:     1,
		})

		c.Get(dst[:0], k1)
		assertStats(t, c, fastcache.Stats{
			EntriesCount: 2,
			SetCalls:     1,
			GetCalls:     1,
		})
		c.Get(dst[:0], k2)
		assertStats(t, c, fastcache.Stats{
			EntriesCount: 2,
			SetCalls:     1,
			GetCalls:     2,
		})

		c.Get(dst[:0], k3)
		assertStats(t, c, fastcache.Stats{
			EntriesCount: 2,
			SetCalls:     1,
			GetCalls:     3,
			Misses:       1,
		})

		// In modeWhole cache does not expire. Wait for expiration duration
		// anyway to confirm that data is still there.
		time.Sleep(*cacheExpireDuration + time.Minute)
		synctest.Wait()

		c.Get(dst[:0], k1)
		assertStats(t, c, fastcache.Stats{
			EntriesCount: 2,
			SetCalls:     1,
			GetCalls:     4,
			Misses:       1,
		})

		c.Get(dst[:0], k1)
		assertStats(t, c, fastcache.Stats{
			EntriesCount: 2,
			SetCalls:     1,
			GetCalls:     5,
			Misses:       1,
		})

		// In modeWhole cache does not expire. Wait for expiration duration
		// anyway to confirm that data is still there.
		time.Sleep(*cacheExpireDuration + time.Minute)
		synctest.Wait()

		c.Get(dst[:0], k2)
		assertStats(t, c, fastcache.Stats{
			EntriesCount: 2,
			SetCalls:     1,
			GetCalls:     6,
			Misses:       1,
		})

		// In modeWhole cache does not expire. Wait for expiration duration
		// anyway to confirm that data is still there.
		time.Sleep(*cacheExpireDuration + time.Minute)
		synctest.Wait()

		c.Get(dst[:0], k1)
		assertStats(t, c, fastcache.Stats{
			EntriesCount: 2,
			SetCalls:     1,
			GetCalls:     7,
			Misses:       1,
		})

	})
}

func TestSetBigGetBigStatsInWholeMode_cacheLoadedFromNonEmptyFile(t *testing.T) {
	// maxSubvalueLen is used for calculating how many big entries have been copied
	// from previous to current fastcache instance.
	//
	// This value is implementation detail of fastcache (see fastcache/bigcache.go).
	// However it needs to be known here in order to accurately calculate the number
	// of copied entries.
	const maxSubvalueLen = 64*1024 - 16 - 4 - 1

	defer removeAll(t)
	synctest.Test(t, func(t *testing.T) {
		v := func(seed, size int) []byte {
			var buf []byte
			for i := range size {
				buf = append(buf, byte(i+seed))
			}
			return buf
		}

		var (
			k1, v1  = []byte("k1"), v(1, maxSubvalueLen-1)
			k2, v2  = []byte("k2"), v(2, maxSubvalueLen)
			k3, v3  = []byte("k3"), v(3, maxSubvalueLen+1)
			k4, v4  = []byte("k4"), v(4, 2*maxSubvalueLen)
			k5, v5  = []byte("k5"), v(5, 2*maxSubvalueLen+1)
			kAbsent = []byte("absent")
			dst     []byte
		)

		// Cache loaded from file operates in modeWhole only if the file was not empty.
		c := Load(t.Name(), 1024*1024)
		assertMode(t, c, modeSplit)
		c.SetBig(k1, v1)
		assertStats(t, c, fastcache.Stats{
			EntriesCount: 2,
			SetCalls:     2,
		})
		c.MustSave(t.Name())
		c.Stop()
		c = Load(t.Name(), 1024*1024)
		defer c.Stop()
		assertMode(t, c, modeWhole)
		assertStats(t, c, fastcache.Stats{
			EntriesCount: 2,
		})

		c.SetBig(k2, v2)
		assertStats(t, c, fastcache.Stats{
			EntriesCount: 4,
			SetCalls:     2,
		})
		c.SetBig(k3, v3)
		assertStats(t, c, fastcache.Stats{
			EntriesCount: 7,
			SetCalls:     5,
		})
		c.SetBig(k4, v4)
		assertStats(t, c, fastcache.Stats{
			EntriesCount: 10,
			SetCalls:     8,
		})
		c.SetBig(k5, v5)
		assertStats(t, c, fastcache.Stats{
			EntriesCount: 14,
			SetCalls:     12,
		})
		c.GetBig(dst[:0], k1)
		assertStats(t, c, fastcache.Stats{
			EntriesCount: 14,
			SetCalls:     12,
			GetCalls:     2,
		})
		c.GetBig(dst[:0], k3)
		assertStats(t, c, fastcache.Stats{
			EntriesCount: 14,
			SetCalls:     12,
			GetCalls:     5,
		})
		c.GetBig(dst[:0], kAbsent)
		assertStats(t, c, fastcache.Stats{
			EntriesCount: 14,
			SetCalls:     12,
			GetCalls:     6,
			Misses:       1,
		})

		// In modeWhole cache does not expire. Wait for expiration duration
		// anyway to confirm that data is still there.
		time.Sleep(*cacheExpireDuration + time.Minute)
		synctest.Wait()
		assertStats(t, c, fastcache.Stats{
			EntriesCount: 14,
			SetCalls:     12,
			GetCalls:     6,
			Misses:       1,
		})
		c.GetBig(dst[:0], k1)
		assertStats(t, c, fastcache.Stats{
			EntriesCount: 14,
			SetCalls:     12,
			GetCalls:     8,
			Misses:       1,
		})

		c.GetBig(dst[:0], k3)
		assertStats(t, c, fastcache.Stats{
			EntriesCount: 14,
			SetCalls:     12,
			GetCalls:     11,
			Misses:       1,
		})

		c.GetBig(dst[:0], k5)
		assertStats(t, c, fastcache.Stats{
			EntriesCount: 14,
			SetCalls:     12,
			GetCalls:     15,
			Misses:       1,
		})

		// In modeWhole cache does not expire. Wait for expiration duration
		// anyway to confirm that data is still there.
		time.Sleep(*cacheExpireDuration + time.Minute)
		synctest.Wait()
		assertStats(t, c, fastcache.Stats{
			EntriesCount: 14,
			SetCalls:     12,
			GetCalls:     15,
			Misses:       1,
		})

		c.GetBig(dst[:0], k2)
		assertStats(t, c, fastcache.Stats{
			EntriesCount: 14,
			SetCalls:     12,
			GetCalls:     17,
			Misses:       1,
		})

		c.GetBig(dst[:0], k4)
		assertStats(t, c, fastcache.Stats{
			EntriesCount: 14,
			SetCalls:     12,
			GetCalls:     20,
			Misses:       1,
		})

		// In modeWhole cache does not expire. Wait for expiration duration
		// anyway to confirm that data is still there.
		time.Sleep(*cacheExpireDuration + time.Minute)
		synctest.Wait()

		c.GetBig(dst[:0], k1)
		assertStats(t, c, fastcache.Stats{
			EntriesCount: 14,
			SetCalls:     12,
			GetCalls:     22,
			Misses:       1,
		})

	})
}

// assertMode checks that the cache mode matches the expected one.
func assertMode(t *testing.T, c *Cache, want uint32) {
	t.Helper()
	if got := c.mode.Load(); got != want {
		t.Fatalf("unexpected cache mode: got %d, want %d", got, want)
	}
}

// assertMode checks that the cache stats matches the expected one.
func assertStats(t *testing.T, c *Cache, want fastcache.Stats) {
	t.Helper()
	var got fastcache.Stats
	c.UpdateStats(&got)
	ignoreFields := cmpopts.IgnoreFields(fastcache.Stats{}, "BytesSize", "MaxBytesSize")
	if diff := cmp.Diff(want, got, ignoreFields); diff != "" {
		t.Fatalf("unexpected stats (-want, +got):\n%s", diff)
	}
}

// removeAll removes the contents of t.Name() directory if the test succeeded.
// For this to work, a test is expected to store its data in t.Name() dir.
// In case of test failure the directory is not removed to allow for manual
// inspection of the directory.
func removeAll(t *testing.T) {
	if !t.Failed() {
		_ = os.RemoveAll(t.Name())
	}
}

func TestCacheReturnToSplit(t *testing.T) {
	f := func(t *testing.T, returnToSplit bool, wantMode uint32) {
		t.Helper()
		setFlag(t, cacheReturnToSplit, returnToSplit)
		synctest.Test(t, func(t *testing.T) {
			c := newWithExpire(testCacheSize, testExpire)
			defer c.Stop()
			switchToWholeMode(t, c)

			// Each sleep passes exactly one expiry tick, since the ticker's
			// period is testExpire plus a jitter below testJitter.
			//
			// The first tick in modeWhole records SetCalls, and a tick after a
			// period that set more than 90% of a split half keeps modeWhole.
			time.Sleep(testExpire + testJitter)
			synctest.Wait()
			assertMode(t, c, modeWhole)
			fillTestCache(c)
			key, value := []byte("key1"), []byte("value1")
			c.Set(key, value)
			time.Sleep(testExpire + testJitter)
			synctest.Wait()
			assertMode(t, c, modeWhole)

			// A tick after a quiet period returns to modeSplit, if enabled.
			var before fastcache.Stats
			c.UpdateStats(&before)
			time.Sleep(testExpire + testJitter)
			synctest.Wait()
			assertMode(t, c, wantMode)
			if wantMode == modeWhole {
				return
			}
			assertStats(t, c, before)
			assertHalvesMaxSize(t, c, testCacheSize, testCacheSize/2)

			// An entry of the whole cache is copied to curr when read.
			if got := c.Get(nil, key); string(got) != string(value) {
				t.Fatalf("Get(%q) after the return to modeSplit = %q; want %q", key, got, value)
			}
			if got := c.curr.Load().Get(nil, key); string(got) != string(value) {
				t.Fatalf("curr.Get(%q) after Get = %q; want %q", key, got, value)
			}

			// The next rotation drops the whole cache instead of reusing it as curr.
			time.Sleep(testExpire + testJitter)
			synctest.Wait()
			assertMode(t, c, modeSplit)
			assertHalvesMaxSize(t, c, testCacheSize/2, testCacheSize/2)
		})
	}

	t.Run("enabled", func(t *testing.T) { f(t, true, modeSplit) })
	t.Run("disabled", func(t *testing.T) { f(t, false, modeWhole) })
}

func TestCacheRotateOnFill(t *testing.T) {
	f := func(t *testing.T, rotateOnFill bool, wantMode uint32) {
		t.Helper()
		setFlag(t, cacheRotateOnFill, rotateOnFill)
		synctest.Test(t, func(t *testing.T) {
			c := newWithExpire(testCacheSize, testExpire)
			defer c.Stop()

			// Less than 90% of curr keeps it as curr.
			key, value := []byte("key1"), []byte("value1")
			c.Set(key, value)
			time.Sleep(testSizeCheckInterval)
			synctest.Wait()
			assertMode(t, c, modeSplit)
			if got := c.curr.Load().Get(nil, key); string(got) != string(value) {
				t.Fatalf("curr.Get(%q) before curr fills = %q; want %q", key, got, value)
			}

			// A full curr rotates, if enabled, instead of switching to modeWhole.
			fillTestCache(c)
			time.Sleep(testSizeCheckInterval)
			synctest.Wait()
			assertMode(t, c, wantMode)
			if wantMode != modeSplit {
				return
			}
			assertHalvesMaxSize(t, c, testCacheSize/2, testCacheSize/2)
			var cs fastcache.Stats
			c.curr.Load().UpdateStats(&cs)
			if cs.EntriesCount != 0 {
				t.Fatalf("curr holds %d entries after the rotation; want 0", cs.EntriesCount)
			}
		})
	}

	t.Run("enabled", func(t *testing.T) { f(t, true, modeSplit) })
	t.Run("disabled", func(t *testing.T) { f(t, false, modeSwitching) })
}

func TestLoadSplit(t *testing.T) {
	f := func(t *testing.T, loadSplit bool, wantMode uint32, wantPrevMaxSize, wantCurrMaxSize uint64) {
		t.Helper()
		setFlag(t, cacheLoadSplit, loadSplit)
		defer removeAll(t)
		synctest.Test(t, func(t *testing.T) {
			fs.MustRemoveDir(t.Name())
			key, value := []byte("key1"), []byte("value1")
			saved := newCacheInternal(newWithAutoCleanup(testCacheSize), newWithAutoCleanup(1024), modeWhole, testCacheSize, testExpire)
			saved.Set(key, value)
			saved.MustSave(t.Name())
			saved.Stop()

			c := loadWithExpire(t.Name(), testCacheSize, testExpire)
			defer c.Stop()
			assertMode(t, c, wantMode)
			assertHalvesMaxSize(t, c, wantPrevMaxSize, wantCurrMaxSize)
			if got := c.Get(nil, key); string(got) != string(value) {
				t.Fatalf("Get(%q) after Load = %q; want %q", key, got, value)
			}
		})
	}

	t.Run("enabled", func(t *testing.T) {
		f(t, true, modeSplit, testCacheSize, testCacheSize/2)
	})
	t.Run("disabled", func(t *testing.T) {
		f(t, false, modeWhole, testMinCacheSize, testCacheSize)
	})
}

const (
	testCacheSize = 256 * 1024 * 1024
	// fastcache.chunkSize * fastcache.bucketsCount
	testMinCacheSize = 64 * 1024 * 512
	testExpire       = 30 * time.Minute
	// the expiry ticker's jitter is at most 10s
	testJitter = 10 * time.Second
	// the size check interval is ~1500ms with 10% jitter
	testSizeCheckInterval = 2 * time.Second
)

// setFlag sets a boolean flag for the test and restores it after.
func setFlag(t *testing.T, flag *bool, value bool) {
	t.Helper()
	old := *flag
	*flag = value
	t.Cleanup(func() { *flag = old })
}

// fillTestCache sets more entries than a cache of testCacheSize holds.
func fillTestCache(c *Cache) {
	key := make([]byte, 8096)
	value := make([]byte, 12096)
	for i := range 12096 {
		k := append(key[:len(key):len(key)], fmt.Sprintf("idx_%d", i)...)
		c.Set(k, value)
	}
}

func switchToWholeMode(t *testing.T, c *Cache) {
	t.Helper()
	fillTestCache(c)
	time.Sleep(testSizeCheckInterval)
	synctest.Wait()
	assertMode(t, c, modeSwitching)
	fillTestCache(c)
	time.Sleep(testSizeCheckInterval)
	synctest.Wait()
	assertMode(t, c, modeWhole)
}

func assertHalvesMaxSize(t *testing.T, c *Cache, wantPrev, wantCurr uint64) {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	if got := maxBytesSize(c.prev.Load()); got != wantPrev {
		t.Fatalf("prev MaxBytesSize = %d; want %d", got, wantPrev)
	}
	if got := maxBytesSize(c.curr.Load()); got != wantCurr {
		t.Fatalf("curr MaxBytesSize = %d; want %d", got, wantCurr)
	}
}

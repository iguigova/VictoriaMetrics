package fastcache

import "sync/atomic"

var releaseFreeChunks atomic.Bool

// SetReleaseFreeChunks sets whether a chunk freed by Reset, or by loading a
// bucket from a file, returns its pages to the OS. It is off by default.
//
// Freed chunks stay on a free list shared by every Cache in the process, and
// their address space stays mapped, so a later Set reuses them. Without
// release their pages stay resident as well, so the process keeps the memory
// of the largest total size its caches reached. With release, each freed
// chunk costs a madvise call, and its next use faults its pages back in.
//
// It has no effect on builds that allocate chunks on the Go heap.
func SetReleaseFreeChunks(release bool) {
	releaseFreeChunks.Store(release)
}

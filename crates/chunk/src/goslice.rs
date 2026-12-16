//! Go slice semantics for the column buffers (N5a 3.2; mapping rules `M-ALIAS`, `M-MEM`).
//!
//! A Go `[]byte` / `[]int64` has a length and a capacity, and `append` grows the capacity
//! with the runtime's `growslice` rule (doubling, then 1.25x, rounded up to an allocator size
//! class). The chunk code depends on both in ways that are observable:
//!
//! - `Column.resize` reslices in place when the capacity suffices (exposing the bytes that
//!   were there, e.g. for `ResizeInt64(n, true)`) and allocates a zeroed buffer otherwise;
//!   the bytes under NULL cells end up in `Codec.Encode`'s output.
//! - `Chunk.MemoryUsage` sums the capacities.
//!
//! [`GoSlice`] therefore keeps Go's length and capacity, computes the capacity of every
//! growth with [`growslice_cap`], and backs a capacity of `n` elements with an allocation of
//! exactly `n * E` bytes, initialised to zero as Go's allocator does (so the bytes accounted
//! by `TrackedAlloc` are Go's capacity). Bytes written and then cut off by a reslice stay in
//! the buffer and reappear on a reslice up, as in Go.
//!
//! Go's slice expressions `s[a:b]` may reach past the length up to the capacity; the chunk
//! code relies on it (e.g. `Int64s` returns `c.length` elements whatever `len(c.data)` is).
//! [`GoSlice::capb`] gives the whole capacity for those reads; index expressions `s[i]` check
//! the length ([`GoSlice::bytes`]).
//!
//! A buffer is either owned or a zero-copy slice of a shared response buffer (Go: a
//! sub-slice of the gRPC message, `SharedBytes`). Go writes into such a slice in place; here
//! the first write copies its elements into an owned buffer of the same capacity (copy on
//! write; the bytes past the length are zeroed rather than copied). Go
//! limits the capacity of these slices to their length (three-index slices), so an append
//! reallocates in both languages.
//!
//! Owned buffers of at least [`LARGE_ALIGN_THRESHOLD`] (4 KiB) are aligned to
//! [`LARGE_ALIGN`] (64 bytes, cache-line / AVX-512 width) via the internal [`GoSliceAlloc`]
//! wrapper so vectorized column scans and expression loops operate on aligned buffers while
//! keeping small buffers (e.g. 1-row point-get columns), [`ColAlloc`] callers outside
//! [`GoSlice`], and zero-copy `Shared` views unaffected.

use std::alloc::Layout;
use std::fmt;
use std::ptr::NonNull;

use allocator_api2::alloc::AllocError;
use allocator_api2::alloc::Allocator;
use allocator_api2::alloc::Global;
use allocator_api2::vec::Vec as AVec;
use bytes::Bytes;
use tidb_base::gostd::runtime::growslice_cap;
use tidb_memory::TrackedAlloc;

/// The allocator of owned column buffers: the global allocator, or a [`TrackedAlloc`] that
/// accounts the real bytes in an operator's tracker (A1 3.3, N5a 3.7).
#[derive(Clone, Default, Debug)]
pub enum ColAlloc {
    /// Not accounted (tests, constant folding, metadata).
    #[default]
    Global,
    /// Accounted in a memory tracker.
    Tracked(TrackedAlloc),
}

// SAFETY: every method forwards to `Global` or to `TrackedAlloc` (itself a forwarder to
// `Global`) with the same arguments. Both variants allocate from the global allocator, and a
// buffer keeps the `ColAlloc` it was allocated with (allocator_api2 vectors own their
// allocator), so `deallocate` / `grow` / `shrink` always reach the allocator that produced
// the block.
#[allow(unsafe_code)]
unsafe impl Allocator for ColAlloc {
    // glue: allocator forwarding (A1 TrackedAlloc or the global allocator)
    #[inline]
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        match self {
            ColAlloc::Global => Global.allocate(layout),
            ColAlloc::Tracked(a) => a.allocate(layout),
        }
    }

    // glue: allocator forwarding (A1 TrackedAlloc or the global allocator)
    #[inline]
    fn allocate_zeroed(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        match self {
            ColAlloc::Global => Global.allocate_zeroed(layout),
            ColAlloc::Tracked(a) => a.allocate_zeroed(layout),
        }
    }

    // glue: allocator forwarding (A1 TrackedAlloc or the global allocator)
    #[inline]
    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        // SAFETY: the caller's contract is forwarded unchanged.
        unsafe {
            match self {
                ColAlloc::Global => Global.deallocate(ptr, layout),
                ColAlloc::Tracked(a) => a.deallocate(ptr, layout),
            }
        }
    }

    // glue: allocator forwarding (A1 TrackedAlloc or the global allocator)
    #[inline]
    unsafe fn grow(
        &self,
        ptr: NonNull<u8>,
        old_layout: Layout,
        new_layout: Layout,
    ) -> Result<NonNull<[u8]>, AllocError> {
        // SAFETY: the caller's contract is forwarded unchanged.
        unsafe {
            match self {
                ColAlloc::Global => Global.grow(ptr, old_layout, new_layout),
                ColAlloc::Tracked(a) => a.grow(ptr, old_layout, new_layout),
            }
        }
    }

    // glue: allocator forwarding (A1 TrackedAlloc or the global allocator)
    #[inline]
    unsafe fn shrink(
        &self,
        ptr: NonNull<u8>,
        old_layout: Layout,
        new_layout: Layout,
    ) -> Result<NonNull<[u8]>, AllocError> {
        // SAFETY: the caller's contract is forwarded unchanged.
        unsafe {
            match self {
                ColAlloc::Global => Global.shrink(ptr, old_layout, new_layout),
                ColAlloc::Tracked(a) => a.shrink(ptr, old_layout, new_layout),
            }
        }
    }
}

/// Minimum owned [`GoSlice`] buffer size (in bytes) that receives 64-byte alignment.
///
/// Typical 1024-row fixed-length numeric columns are 8 KiB or larger and hit this path;
/// small allocations (e.g. 1-row point-get columns and small null bitmaps) keep default
/// alignment so small-buffer RSS and allocation overhead are unchanged.
const LARGE_ALIGN_THRESHOLD: usize = 4096;

/// Alignment (in bytes) for owned [`GoSlice`] buffers at or above [`LARGE_ALIGN_THRESHOLD`].
const LARGE_ALIGN: usize = 64;

/// Internal allocator wrapper for [`GoSlice`]'s owned buffers.
///
/// Raises alignment to [`LARGE_ALIGN`] (64 bytes) only for requests of at least
/// [`LARGE_ALIGN_THRESHOLD`] (4 KiB), keeping [`ColAlloc`] itself unchanged for external
/// callers (such as `HashAgg` small allocations) and preserving exact [`TrackedAlloc`] byte
/// accounting (`Layout::size()` is untouched).
#[derive(Clone, Default, Debug)]
struct GoSliceAlloc(ColAlloc);

impl GoSliceAlloc {
    // glue: B3 64-byte alignment for owned GoSlice buffers >= 4 KiB
    #[inline]
    fn adjusted_layout(layout: Layout) -> Result<Layout, AllocError> {
        if layout.size() >= LARGE_ALIGN_THRESHOLD && layout.align() < LARGE_ALIGN {
            Layout::from_size_align(layout.size(), LARGE_ALIGN).map_err(|_| AllocError)
        } else {
            Ok(layout)
        }
    }
}

// SAFETY: Every method deterministically maps its `Layout` through `adjusted_layout` (which
// preserves `size()` and only raises `align()` to `LARGE_ALIGN` when `size() >= 4096`) and
// forwards to `self.0` (`ColAlloc` -> `Global` or `TrackedAlloc`). Because `adjusted_layout`
// is pure, `deallocate` / `grow` / `grow_zeroed` / `shrink` always pass the exact layout
// with which the block was allocated, and both `Global` and `TrackedAlloc` handle alignment
// transitions across the 4 KiB threshold safely by allocating, copying, and deallocating.
#[allow(unsafe_code)]
unsafe impl Allocator for GoSliceAlloc {
    // glue: allocator forwarding with 64-byte alignment for buffers >= 4 KiB
    #[inline]
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        let layout = Self::adjusted_layout(layout)?;
        self.0.allocate(layout)
    }

    // glue: allocator forwarding with 64-byte alignment for buffers >= 4 KiB
    #[inline]
    fn allocate_zeroed(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        let layout = Self::adjusted_layout(layout)?;
        self.0.allocate_zeroed(layout)
    }

    // glue: allocator forwarding with 64-byte alignment for buffers >= 4 KiB
    #[inline]
    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        // SAFETY: `ptr` was allocated by `GoSliceAlloc` with `layout`, so `adjusted_layout`
        // succeeded at allocation time and reproduces the exact layout passed to `self.0`.
        let layout = Self::adjusted_layout(layout).unwrap_or(layout);
        unsafe { self.0.deallocate(ptr, layout) }
    }

    // glue: allocator forwarding with 64-byte alignment for buffers >= 4 KiB
    #[inline]
    unsafe fn grow(
        &self,
        ptr: NonNull<u8>,
        old_layout: Layout,
        new_layout: Layout,
    ) -> Result<NonNull<[u8]>, AllocError> {
        let old_layout = Self::adjusted_layout(old_layout)?;
        let new_layout = Self::adjusted_layout(new_layout)?;
        // SAFETY: `old_layout` matches the allocation layout and `size()` ordering is
        // unchanged; `Global::grow` / `TrackedAlloc::grow` handle differing alignments.
        unsafe { self.0.grow(ptr, old_layout, new_layout) }
    }

    // glue: allocator forwarding with 64-byte alignment for buffers >= 4 KiB
    #[inline]
    unsafe fn grow_zeroed(
        &self,
        ptr: NonNull<u8>,
        old_layout: Layout,
        new_layout: Layout,
    ) -> Result<NonNull<[u8]>, AllocError> {
        let old_layout = Self::adjusted_layout(old_layout)?;
        let new_layout = Self::adjusted_layout(new_layout)?;
        // SAFETY: same as `grow`; `Global::grow_zeroed` / `TrackedAlloc::grow_zeroed`
        // handle differing alignments and zero the grown tail.
        unsafe {
            match &self.0 {
                ColAlloc::Global => Global.grow_zeroed(ptr, old_layout, new_layout),
                ColAlloc::Tracked(a) => a.grow_zeroed(ptr, old_layout, new_layout),
            }
        }
    }

    // glue: allocator forwarding with 64-byte alignment for buffers >= 4 KiB
    #[inline]
    unsafe fn shrink(
        &self,
        ptr: NonNull<u8>,
        old_layout: Layout,
        new_layout: Layout,
    ) -> Result<NonNull<[u8]>, AllocError> {
        let old_layout = Self::adjusted_layout(old_layout)?;
        let new_layout = Self::adjusted_layout(new_layout)?;
        // SAFETY: `old_layout` matches the allocation layout and `size()` ordering is
        // unchanged; `Global::shrink` / `TrackedAlloc::shrink` handle differing alignments.
        unsafe { self.0.shrink(ptr, old_layout, new_layout) }
    }
}

/// Allocates an owned `GoSlice` buffer of `total_bytes`, copying `prefix` into `[..prefix.len()]`
/// with `memcpy` and zeroing `[prefix.len()..total_bytes]` (or using `Allocator::allocate_zeroed`
/// when `prefix` is empty).
///
/// Replaces `allocator_api2::Vec::extend_from_slice` + `resize(..., 0)`, which lack `Copy`
/// specialization on stable Rust and otherwise run a per-byte `<u8 as Clone>::clone` + `set_len`
/// loop.
// glue: fast zeroed/prefix-copied buffer allocation for GoSlice make/grow/unshare/clone
#[inline]
fn alloc_bytes_zeroed_tail(
    total_bytes: usize,
    prefix: &[u8],
    alloc: GoSliceAlloc,
) -> AVec<u8, GoSliceAlloc> {
    debug_assert!(prefix.len() <= total_bytes);
    if total_bytes == 0 {
        return AVec::new_in(alloc);
    }
    if prefix.is_empty() {
        let layout = Layout::array::<u8>(total_bytes).expect("capacity overflow");
        let raw = match alloc.allocate_zeroed(layout) {
            Ok(p) => p,
            Err(_) => std::alloc::handle_alloc_error(layout),
        };
        // SAFETY: `raw` was allocated from `alloc` with `Layout::array::<u8>(total_bytes)` and is
        // zero-initialised; `AVec::drop` passes the exact same layout back to `alloc.deallocate`.
        #[allow(unsafe_code)]
        return unsafe {
            AVec::from_raw_parts_in(raw.as_ptr().cast::<u8>(), total_bytes, total_bytes, alloc)
        };
    }
    let mut v = AVec::with_capacity_in(total_bytes, alloc);
    let dst = v.as_mut_ptr();
    // SAFETY: `v` has capacity `total_bytes >= prefix.len()`, `prefix` is a valid disjoint slice,
    // and writing `[..prefix.len()]` + zeroing `[prefix.len()..total_bytes]` initialises all
    // `total_bytes` bytes before `set_len(total_bytes)`.
    #[allow(unsafe_code)]
    unsafe {
        std::ptr::copy_nonoverlapping(prefix.as_ptr(), dst, prefix.len());
        let tail = total_bytes - prefix.len();
        if tail > 0 {
            std::ptr::write_bytes(dst.add(prefix.len()), 0, tail);
        }
        v.set_len(total_bytes);
    }
    v
}

enum Store {
    /// `v.len()` is `start + cap * E`: the whole capacity, initialised.
    Owned(AVec<u8, GoSliceAlloc>),
    /// `cap * E` bytes of a shared buffer, starting at element 0.
    Shared(Bytes),
}

impl Clone for Store {
    // glue: bulk memcpy clone instead of allocator_api2::Vec's per-byte Clone loop
    fn clone(&self) -> Self {
        match self {
            Store::Owned(v) => {
                let alloc = v.allocator().clone();
                Store::Owned(alloc_bytes_zeroed_tail(v.len(), v.as_slice(), alloc))
            }
            Store::Shared(b) => Store::Shared(b.clone()),
        }
    }
}

/// A Go slice of `E`-byte elements (`[]byte` for `E = 1`, `[]int64` stored little-endian
/// for `E = 8`).
/// A Go slice of `E`-byte elements (`[]byte` for `E = 1`, `[]int64` stored little-endian
/// for `E = 8`).
///
/// `ptr` caches the address of element 0 (`store` plus `start`), so reads and writes within
/// the capacity do not match on `store` (N5a §5: the accessors are on the per-cell path).
/// Invariant: `ptr` is valid for `cap * E` initialised bytes; it is recomputed by
/// [`GoSlice::sync`] whenever `store` or `start` changes. The bytes of an owned buffer are
/// only reached through `ptr` (never by indexing the vector), so the pointer stays valid
/// under the aliasing rules until the vector is replaced.
pub(crate) struct GoSlice<const E: usize> {
    store: Store,
    ptr: NonNull<u8>,
    /// Byte offset of element 0 in an owned buffer (Go: a slice that does not start at the
    /// beginning of its array, after `s = s[k:]`).
    start: usize,
    len: usize,
    cap: usize,
}

// SAFETY: `ptr` only points into `store` (an owned vector or a `Bytes`, both Send + Sync),
// and it is written or read only through `&mut self` / `&self` like the store itself.
#[allow(unsafe_code)]
unsafe impl<const E: usize> Send for GoSlice<E> {}
// SAFETY: see `Send`: `&GoSlice` only reads through `ptr`.
#[allow(unsafe_code)]
unsafe impl<const E: usize> Sync for GoSlice<E> {}

impl<const E: usize> Clone for GoSlice<E> {
    // glue: Clone (the cached pointer must point into the clone's own buffer)
    fn clone(&self) -> Self {
        GoSlice::from_store(self.store.clone(), self.start, self.len, self.cap)
    }
}

impl<const E: usize> fmt::Debug for GoSlice<E> {
    // glue: Debug
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GoSlice")
            .field("len", &self.len)
            .field("cap", &self.cap)
            .field("shared", &matches!(self.store, Store::Shared(_)))
            .finish()
    }
}

impl<const E: usize> GoSlice<E> {
    /// A slice over `store` with element 0 at byte `start` (`ptr` computed).
    // glue: constructor maintaining the cached pointer
    #[inline]
    fn from_store(mut store: Store, start: usize, len: usize, cap: usize) -> Self {
        let ptr = Self::elem0(&mut store, start);
        GoSlice {
            store,
            ptr,
            start,
            len,
            cap,
        }
    }

    /// Recomputes `ptr` after `store` or `start` changed.
    // glue: cached element pointer
    #[inline]
    fn sync(&mut self) {
        self.ptr = Self::elem0(&mut self.store, self.start);
    }

    /// The address of element 0 of `store` with element 0 at byte `start`.
    // glue: cached element pointer
    #[inline]
    fn elem0(store: &mut Store, start: usize) -> NonNull<u8> {
        match store {
            // `as_mut_ptr` does not materialise a reference to the elements, and
            // `start <= v.len()`, so the pointer is in bounds (or one past the end when the
            // capacity is 0). A vector's pointer is never null.
            Store::Owned(v) => {
                NonNull::new(v.as_mut_ptr().wrapping_add(start)).unwrap_or(NonNull::dangling())
            }
            Store::Shared(b) => NonNull::from(b.as_ref()).cast::<u8>(),
        }
    }

    /// A nil slice.
    // glue: Go nil slice
    pub(crate) fn nil(alloc: ColAlloc) -> Self {
        Self::from_store(Store::Owned(AVec::new_in(GoSliceAlloc(alloc))), 0, 0, 0)
    }

    /// `make([]T, len, cap)`: zeroed, capacity exactly `cap`.
    // glue: Go make
    pub(crate) fn make(len: usize, cap: usize, alloc: ColAlloc) -> Self {
        debug_assert!(len <= cap);
        let v = alloc_bytes_zeroed_tail(cap * E, &[], GoSliceAlloc(alloc));
        Self::from_store(Store::Owned(v), 0, len, cap)
    }

    /// A slice of a shared buffer, with capacity equal to its length (Go's three-index
    /// slice `buf[:n:n]`). `b.len()` must be a multiple of `E`.
    // glue: Go three-index slice of a shared buffer (SharedBytes, N5a 3.4)
    pub(crate) fn shared(b: Bytes) -> Self {
        let n = b.len() / E;
        // Computed before the struct is built (no store-then-reload of the new slice).
        let ptr = NonNull::from(b.as_ref()).cast::<u8>();
        GoSlice {
            store: Store::Shared(b),
            ptr,
            start: 0,
            len: n,
            cap: n,
        }
    }

    /// `s = buf[from:to:to]` in place: the same as `*self = GoSlice::shared(buf.slice(..))`,
    /// written field by field (the decode path; no temporary slice moved into place).
    // glue: Go three-index slice of a shared buffer (SharedBytes, N5a 3.4)
    #[inline]
    pub(crate) fn set_shared(&mut self, buf: &Bytes, from: usize, to: usize) {
        let b = buf.slice(from..to);
        let n = b.len() / E;
        self.ptr = NonNull::from(b.as_ref()).cast::<u8>();
        self.start = 0;
        self.len = n;
        self.cap = n;
        self.store = Store::Shared(b);
    }

    /// `len(s)`.
    // glue: Go len
    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.len
    }

    /// `cap(s)`.
    // glue: Go cap
    #[inline]
    pub(crate) fn cap(&self) -> usize {
        self.cap
    }

    /// Whether the slice references a shared buffer.
    // glue: N5a ColBuf::Shared
    #[inline]
    pub(crate) fn is_shared(&self) -> bool {
        matches!(self.store, Store::Shared(_))
    }

    /// The allocator of an owned buffer (`Global` for a shared one).
    // glue: N5a 3.2
    pub(crate) fn alloc(&self) -> ColAlloc {
        match &self.store {
            Store::Owned(v) => v.allocator().0.clone(),
            Store::Shared(_) => ColAlloc::Global,
        }
    }

    /// The elements as bytes.
    // glue: Go slice read access
    #[inline]
    pub(crate) fn bytes(&self) -> &[u8] {
        &self.capb()[..self.len * E]
    }

    /// The elements as mutable bytes (copies a shared buffer first).
    // glue: Go slice write access (copy on write of a shared buffer, N5a 3.2)
    #[inline]
    pub(crate) fn bytes_mut(&mut self) -> &mut [u8] {
        let n = self.len * E;
        &mut self.capb_mut()[..n]
    }

    /// Byte range `[from, to)` of the capacity, writable.
    // glue: Go in-place write within the capacity
    #[inline]
    fn owned_range(&mut self, from: usize, to: usize) -> &mut [u8] {
        &mut self.capb_mut()[from..to]
    }

    /// The whole capacity as mutable bytes (copies a shared buffer first).
    // glue: Go slice expression s[a:b] with b <= cap(s), written
    #[inline]
    pub(crate) fn capb_mut(&mut self) -> &mut [u8] {
        self.make_owned();
        // SAFETY: `ptr` is valid for `cap * E` initialised bytes of the owned vector (struct
        // invariant), which `&mut self` borrows exclusively.
        #[allow(unsafe_code)]
        unsafe {
            std::slice::from_raw_parts_mut(self.ptr.as_ptr(), self.cap * E)
        }
    }

    /// The whole capacity as bytes (Go's slice expressions may reach up to the capacity).
    // glue: Go slice expression s[a:b] with b <= cap(s)
    #[inline]
    pub(crate) fn capb(&self) -> &[u8] {
        // SAFETY: `ptr` is valid for `cap * E` initialised bytes (struct invariant), borrowed
        // with `&self`.
        #[allow(unsafe_code)]
        unsafe {
            std::slice::from_raw_parts(self.ptr.as_ptr(), self.cap * E)
        }
    }

    /// Makes the buffer owned, copying a shared buffer (its elements) first.
    // glue: copy on write of a shared buffer (N5a 3.2)
    #[inline(always)]
    fn make_owned(&mut self) {
        if !matches!(self.store, Store::Owned(_)) {
            self.unshare();
        }
    }

    /// Copies the elements of a shared buffer into an owned buffer of the same capacity, the
    /// rest of it zeroed. A column swapped in from a response (`Decoder.ReuseIntermChk`) and
    /// then reset keeps the response's capacity with no elements: only those are copied, not
    /// the whole old response part (Go writes into the response buffer in place, so its bytes
    /// past the length are the response's, here zeros (reason: past the length they are
    /// stale; the copy is the port's)). The one place those bytes can surface is
    /// `Column::resize(n, is_null = true)` reslicing in place: the values under the NULL rows
    /// it exposes (and that `Codec.Encode` writes out) are zeros here, response bytes in Go.
    // glue: copy on write of a shared buffer (N5a 3.2)
    #[cold]
    #[inline(never)]
    fn unshare(&mut self) {
        if let Store::Shared(b) = &self.store {
            let v = alloc_bytes_zeroed_tail(
                self.cap * E,
                &b[..self.len * E],
                GoSliceAlloc(ColAlloc::Global),
            );
            self.store = Store::Owned(v);
            self.start = 0;
            self.sync();
        }
    }

    /// `s = s[:n]` (`n <= cap(s)`).
    // glue: Go reslice
    #[inline]
    pub(crate) fn reslice(&mut self, n: usize) {
        assert!(
            n <= self.cap,
            "slice bounds out of range [:{n}] with capacity {}",
            self.cap
        );
        self.len = n;
    }

    /// `s = s[k:]`.
    // glue: Go reslice from the front
    pub(crate) fn advance(&mut self, k: usize) {
        assert!(
            k <= self.len,
            "slice bounds out of range [{k}:{}]",
            self.len
        );
        match &mut self.store {
            Store::Owned(_) => self.start += k * E,
            Store::Shared(b) => *b = b.slice(k * E..),
        }
        self.len -= k;
        self.cap -= k;
        self.sync();
    }

    /// Reallocates for at least `new_len` elements with Go's growth rule, keeping the
    /// elements (`growslice`: the old bytes beyond the length are not copied).
    // glue: Go growslice (copy part)
    #[inline(never)]
    fn grow(&mut self, new_len: usize) {
        let newcap = growslice_cap(new_len, self.cap, E);
        let alloc = self.alloc();
        let v = alloc_bytes_zeroed_tail(newcap * E, self.bytes(), GoSliceAlloc(alloc));
        self.store = Store::Owned(v);
        self.start = 0;
        self.cap = newcap;
        self.sync();
    }

    /// `s = append(s, src...)` (`src.len()` a multiple of `E`).
    // glue: Go append
    #[inline(always)]
    pub(crate) fn append(&mut self, src: &[u8]) {
        let n = src.len() / E;
        if n <= self.cap - self.len && matches!(self.store, Store::Owned(_)) {
            let at = self.len * E;
            // SAFETY: `len + n <= cap`, so `[at, at + src.len())` lies within the `cap * E`
            // initialised bytes of the owned vector behind `ptr` (struct invariant), which
            // `&mut self` borrows exclusively; `src` cannot overlap it (it is a shared borrow
            // that is live at the same time as `&mut self`).
            #[allow(unsafe_code)]
            unsafe {
                let dst = self.ptr.as_ptr().add(at);
                // Small fixed sizes (one element of a fixed-length column) without a memcpy
                // call.
                match src.len() {
                    8 => dst
                        .cast::<[u8; 8]>()
                        .write_unaligned(*src.as_ptr().cast::<[u8; 8]>()),
                    4 => dst
                        .cast::<[u8; 4]>()
                        .write_unaligned(*src.as_ptr().cast::<[u8; 4]>()),
                    1 => *dst = src[0],
                    n => std::ptr::copy_nonoverlapping(src.as_ptr(), dst, n),
                }
            }
            self.len += n;
            return;
        }
        self.append_slow(src);
    }

    // glue: Go append (growth or copy on write)
    #[cold]
    #[inline(never)]
    fn append_slow(&mut self, src: &[u8]) {
        let n = src.len() / E;
        if self.len + n > self.cap {
            self.grow(self.len + n);
        }
        let at = self.len * E;
        self.owned_range(at, at + src.len()).copy_from_slice(src);
        self.len += n;
    }

    /// `s = append(s, make([]T, n)...)`-like: appends `n` elements of byte value `b`.
    // glue: Go append of a repeated value
    pub(crate) fn append_fill(&mut self, n: usize, b: u8) {
        if self.len + n > self.cap {
            self.grow(self.len + n);
        }
        let at = self.len * E;
        self.owned_range(at, at + n * E).fill(b);
        self.len += n;
    }

    /// Byte `i` (`E = 1`).
    // glue: Go index
    #[inline(always)]
    pub(crate) fn at(&self, i: usize) -> u8 {
        assert!(
            i < self.len,
            "index out of range [{i}] with length {}",
            self.len
        );
        self.capb()[i]
    }

    /// `s[i] |= bit` (`E = 1`), Go's index check included.
    // glue: Go index (read-modify-write)
    #[inline(always)]
    pub(crate) fn or_at(&mut self, i: usize, bit: u8) {
        assert!(
            i < self.len,
            "index out of range [{i}] with length {}",
            self.len
        );
        self.make_owned();
        // SAFETY: `i < len <= cap`, so the byte lies within the `cap * E` initialised bytes
        // of the owned vector behind `ptr` (struct invariant), borrowed by `&mut self`.
        #[allow(unsafe_code)]
        unsafe {
            *self.ptr.as_ptr().add(i) |= bit;
        }
    }

    /// `&mut s[i]` (`E = 1`).
    // glue: Go index (write)
    #[inline(always)]
    pub(crate) fn at_mut(&mut self, i: usize) -> &mut u8 {
        assert!(
            i < self.len,
            "index out of range [{i}] with length {}",
            self.len
        );
        &mut self.capb_mut()[i]
    }
}

impl GoSlice<8> {
    /// `s[i]` of a `[]int64`.
    // glue: Go index of []int64 (little-endian storage)
    #[inline]
    pub(crate) fn i64_at(&self, i: usize) -> i64 {
        assert!(
            i < self.len,
            "index out of range [{i}] with length {}",
            self.len
        );
        let b = self.capb();
        i64::from_le_bytes(b[i * 8..i * 8 + 8].try_into().unwrap())
    }

    /// `s[i] = v` of a `[]int64`.
    // glue: Go index of []int64 (little-endian storage)
    #[inline]
    pub(crate) fn set_i64(&mut self, i: usize, v: i64) {
        self.bytes_mut()[i * 8..i * 8 + 8].copy_from_slice(&v.to_le_bytes());
    }

    /// `s = append(s, v)` of a `[]int64`.
    // glue: Go append to []int64
    #[inline]
    pub(crate) fn push_i64(&mut self, v: i64) {
        self.append(&v.to_le_bytes());
    }

    /// The last element.
    // glue: Go s[len(s)-1]
    #[inline]
    pub(crate) fn last_i64(&self) -> i64 {
        self.i64_at(self.len - 1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn growth_matches_go() {
        // append([]byte(nil), make([]byte, n)...) caps, from Go 1.25.
        assert_eq!(growslice_cap(1, 0, 1), 8);
        assert_eq!(growslice_cap(40, 0, 1), 48);
        assert_eq!(growslice_cap(1, 0, 8), 1);
        assert_eq!(growslice_cap(9, 8, 1), 16);
        assert_eq!(growslice_cap(257, 256, 8), 512);
        assert_eq!(growslice_cap(513, 512, 8), 848);
        assert_eq!(growslice_cap(33000, 32768, 1), 49152);
    }

    #[test]
    fn reslice_exposes_written_bytes() {
        let mut s: GoSlice<1> = GoSlice::make(0, 16, ColAlloc::Global);
        s.append(&[1, 2, 3, 4]);
        s.reslice(0);
        s.reslice(6);
        assert_eq!(s.bytes(), &[1, 2, 3, 4, 0, 0]);
        let mut sh = GoSlice::<1>::shared(Bytes::from_static(&[9, 8, 7]));
        sh.advance(1);
        assert_eq!((sh.len(), sh.cap()), (2, 2));
        sh.append(&[6]);
        assert_eq!(sh.bytes(), &[8, 7, 6]);
        assert_eq!(sh.cap(), 8);
    }

    #[test]
    fn adjusted_layout_threshold_and_preserves_size() {
        for size in [0, 1, 16, 1024, LARGE_ALIGN_THRESHOLD - 1] {
            let l = Layout::from_size_align(size, 1).unwrap();
            let adj = GoSliceAlloc::adjusted_layout(l).unwrap();
            assert_eq!(adj, l, "size {size} below 4 KiB must keep original layout");
        }
        for size in [
            LARGE_ALIGN_THRESHOLD,
            LARGE_ALIGN_THRESHOLD + 1,
            8192,
            65536,
        ] {
            let l = Layout::from_size_align(size, 1).unwrap();
            let adj = GoSliceAlloc::adjusted_layout(l).unwrap();
            assert_eq!(adj.size(), size, "size must not be rounded up");
            assert_eq!(adj.align(), LARGE_ALIGN);

            // Alignment already >= 64 is preserved.
            let l128 = Layout::from_size_align(size, 128).unwrap();
            let adj128 = GoSliceAlloc::adjusted_layout(l128).unwrap();
            assert_eq!(adj128, l128);
        }
    }

    #[test]
    fn owned_large_buffers_are_64b_aligned() {
        use std::sync::Arc;
        use tidb_memory::tracker::new_tracker;

        let tracker = new_tracker(1, -1);
        let tracked = TrackedAlloc::new(Arc::clone(&tracker));

        for alloc in [ColAlloc::Global, ColAlloc::Tracked(tracked.clone())] {
            for cap in [
                LARGE_ALIGN_THRESHOLD,
                LARGE_ALIGN_THRESHOLD + 1,
                8192,
                65536,
            ] {
                let s: GoSlice<1> = GoSlice::make(cap, cap, alloc.clone());
                assert_eq!(
                    s.capb().as_ptr() as usize % LARGE_ALIGN,
                    0,
                    "GoSlice<1> cap={cap} must be 64-byte aligned"
                );
                let cloned = s.clone();
                assert_eq!(
                    cloned.capb().as_ptr() as usize % LARGE_ALIGN,
                    0,
                    "cloned GoSlice<1> cap={cap} must be 64-byte aligned"
                );
            }
            for cap in [512, 1024, 2048] {
                let s: GoSlice<8> = GoSlice::make(cap, cap, alloc.clone());
                assert_eq!(
                    s.capb().as_ptr() as usize % LARGE_ALIGN,
                    0,
                    "GoSlice<8> cap={cap} ({} bytes) must be 64-byte aligned",
                    cap * 8
                );
            }
        }
        tracked.flush();
        assert_eq!(tracker.bytes_consumed(), 0);

        // Growing from below 4 KiB to >= 4 KiB promotes to a 64-byte aligned buffer and preserves data.
        let mut s: GoSlice<1> = GoSlice::make(0, 64, ColAlloc::Tracked(tracked.clone()));
        let prefix: Vec<u8> = (0..64).map(|i| i as u8).collect();
        s.append(&prefix);
        let tail = vec![0xABu8; LARGE_ALIGN_THRESHOLD];
        s.append(&tail);
        assert!(s.cap() >= LARGE_ALIGN_THRESHOLD);
        assert_eq!(s.capb().as_ptr() as usize % LARGE_ALIGN, 0);
        assert_eq!(&s.bytes()[..64], prefix.as_slice());
        assert_eq!(&s.bytes()[64..], tail.as_slice());
        let expected = s.cap() as i64;
        assert_eq!(tracker.bytes_consumed() + tracked.pending(), expected);
        drop(s);
        tracked.flush();
        assert_eq!(tracker.bytes_consumed(), 0);
    }

    #[test]
    fn shared_view_stays_zero_copy_until_unshare() {
        let backing = Bytes::from(vec![0x5Au8; LARGE_ALIGN_THRESHOLD + 128]);
        // Pick an unaligned sub-slice (offset 1 from whatever base address Bytes uses;
        // if base % 64 == 63 then offset 2 is guaranteed not 64-byte aligned).
        let base = backing.as_ptr() as usize;
        let off = if (base + 1).is_multiple_of(LARGE_ALIGN) {
            2
        } else {
            1
        };
        let sub = backing.slice(off..off + LARGE_ALIGN_THRESHOLD);
        assert_ne!(sub.as_ptr() as usize % LARGE_ALIGN, 0);

        let mut s: GoSlice<1> = GoSlice::shared(sub.clone());
        assert!(s.is_shared());
        assert_eq!(s.capb().as_ptr(), sub.as_ptr());

        // First write triggers copy-on-write into an owned, 64-byte aligned buffer.
        *s.at_mut(0) = 0xFF;
        assert!(!s.is_shared());
        assert_eq!(s.capb().as_ptr() as usize % LARGE_ALIGN, 0);
        assert_eq!(s.at(0), 0xFF);
        assert!(s.bytes()[1..].iter().all(|&b| b == 0x5A));
        // Original shared backing is untouched.
        assert_eq!(sub[0], 0x5A);
    }

    /// A shared buffer resliced down (a reset column swapped in from a response) copies only
    /// its elements on the first write, keeping its capacity.
    #[test]
    fn unshare_copies_the_elements_and_keeps_the_capacity() {
        let backing = Bytes::from((1..=8i64).flat_map(i64::to_le_bytes).collect::<Vec<u8>>());
        let mut reset: GoSlice<8> = GoSlice::shared(backing.clone());
        reset.reslice(0);
        reset.push_i64(42);
        assert!(!reset.is_shared());
        assert_eq!((reset.len(), reset.cap()), (1, 8));
        assert_eq!(reset.i64_at(0), 42);
        assert!(reset.capb()[8..].iter().all(|&b| b == 0));

        let mut part: GoSlice<8> = GoSlice::shared(backing.clone());
        part.reslice(3);
        part.set_i64(2, -1);
        assert!(!part.is_shared());
        assert_eq!((part.len(), part.cap()), (3, 8));
        assert_eq!([part.i64_at(0), part.i64_at(1), part.i64_at(2)], [1, 2, -1]);
        assert!(part.capb()[24..].iter().all(|&b| b == 0));
        // The response buffer is untouched.
        assert_eq!(backing[..8], 1i64.to_le_bytes());
    }

    #[test]
    #[allow(unsafe_code)]
    fn goslice_alloc_grow_shrink_across_threshold() {
        use std::sync::Arc;
        use tidb_memory::tracker::new_tracker;

        let tracker = new_tracker(1, -1);
        let tracked = TrackedAlloc::new(Arc::clone(&tracker));

        for (is_tracked, inner) in [
            (false, ColAlloc::Global),
            (true, ColAlloc::Tracked(tracked.clone())),
        ] {
            let alloc = GoSliceAlloc(inner);

            // 1) allocate (< 4 KiB) -> grow (>= 4 KiB) -> grow (>= 4 KiB) -> shrink (< 4 KiB) -> deallocate.
            let l_small = Layout::from_size_align(1024, 1).unwrap();
            let l_mid = Layout::from_size_align(4096, 1).unwrap();
            let l_large = Layout::from_size_align(8192, 1).unwrap();
            let l_shrunk = Layout::from_size_align(2048, 1).unwrap();

            let p = alloc.allocate(l_small).unwrap();
            unsafe {
                std::slice::from_raw_parts_mut(p.as_ptr().cast::<u8>(), 1024).fill(0x33);
            }
            if is_tracked {
                assert_eq!(tracker.bytes_consumed() + tracked.pending(), 1024);
            }

            let p = unsafe { alloc.grow(p.cast(), l_small, l_mid).unwrap() };
            assert_eq!(p.as_ptr().cast::<u8>() as usize % LARGE_ALIGN, 0);
            unsafe {
                let s = std::slice::from_raw_parts_mut(p.as_ptr().cast::<u8>(), 4096);
                assert!(s[..1024].iter().all(|&b| b == 0x33));
                s[1024..].fill(0x44);
            }
            if is_tracked {
                assert_eq!(tracker.bytes_consumed() + tracked.pending(), 4096);
            }

            let p = unsafe { alloc.grow(p.cast(), l_mid, l_large).unwrap() };
            assert_eq!(p.as_ptr().cast::<u8>() as usize % LARGE_ALIGN, 0);
            unsafe {
                let s = std::slice::from_raw_parts(p.as_ptr().cast::<u8>(), 4096);
                assert!(s[..1024].iter().all(|&b| b == 0x33));
                assert!(s[1024..4096].iter().all(|&b| b == 0x44));
            }
            if is_tracked {
                assert_eq!(tracker.bytes_consumed() + tracked.pending(), 8192);
            }

            let p = unsafe { alloc.shrink(p.cast(), l_large, l_shrunk).unwrap() };
            unsafe {
                let s = std::slice::from_raw_parts(p.as_ptr().cast::<u8>(), 2048);
                assert!(s[..1024].iter().all(|&b| b == 0x33));
                assert!(s[1024..2048].iter().all(|&b| b == 0x44));
            }
            if is_tracked {
                assert_eq!(tracker.bytes_consumed() + tracked.pending(), 2048);
            }

            unsafe { alloc.deallocate(p.cast(), l_shrunk) };
            if is_tracked {
                tracked.flush();
                assert_eq!(tracker.bytes_consumed(), 0);
            }

            // 2) allocate_zeroed (< 4 KiB) -> grow_zeroed (>= 4 KiB) -> grow_zeroed (8 KiB) -> deallocate.
            let p = alloc.allocate_zeroed(l_small).unwrap();
            unsafe {
                let s = std::slice::from_raw_parts_mut(p.as_ptr().cast::<u8>(), 1024);
                assert!(s.iter().all(|&b| b == 0));
                s.fill(0x77);
            }
            let p = unsafe { alloc.grow_zeroed(p.cast(), l_small, l_mid).unwrap() };
            assert_eq!(p.as_ptr().cast::<u8>() as usize % LARGE_ALIGN, 0);
            unsafe {
                let s = std::slice::from_raw_parts(p.as_ptr().cast::<u8>(), 4096);
                assert!(s[..1024].iter().all(|&b| b == 0x77));
                assert!(s[1024..].iter().all(|&b| b == 0));
            }
            let p = unsafe { alloc.grow_zeroed(p.cast(), l_mid, l_large).unwrap() };
            assert_eq!(p.as_ptr().cast::<u8>() as usize % LARGE_ALIGN, 0);
            unsafe {
                let s = std::slice::from_raw_parts(p.as_ptr().cast::<u8>(), 8192);
                assert!(s[..1024].iter().all(|&b| b == 0x77));
                assert!(s[1024..].iter().all(|&b| b == 0));
            }
            if is_tracked {
                assert_eq!(tracker.bytes_consumed() + tracked.pending(), 8192);
            }
            unsafe { alloc.deallocate(p.cast(), l_large) };
            if is_tracked {
                tracked.flush();
                assert_eq!(tracker.bytes_consumed(), 0);
            }
        }
    }

    #[test]
    fn grow_and_make_from_zero_capacity_edge_cases() {
        use std::sync::Arc;
        use tidb_memory::tracker::new_tracker;

        let tracker = new_tracker(1, -1);
        let tracked = TrackedAlloc::new(Arc::clone(&tracker));

        // 1) make(0, 0) allocates nothing and grows cleanly from cap=0 to < 4 KiB then >= 4 KiB.
        let mut s: GoSlice<1> = GoSlice::make(0, 0, ColAlloc::Tracked(tracked.clone()));
        assert_eq!((s.len(), s.cap()), (0, 0));
        assert_eq!(tracker.bytes_consumed() + tracked.pending(), 0);

        // Appending an empty slice to a cap=0 slice stays at cap=0 without allocating.
        s.append(&[]);
        assert_eq!((s.len(), s.cap()), (0, 0));
        assert_eq!(tracker.bytes_consumed() + tracked.pending(), 0);

        // First non-empty append grows from cap=0 (empty prefix -> allocate_zeroed path).
        s.append(b"hello");
        assert_eq!(s.bytes(), b"hello");
        assert!(s.cap() >= 5);
        assert!(s.capb()[5..].iter().all(|&b| b == 0));
        assert_eq!(tracker.bytes_consumed() + tracked.pending(), s.cap() as i64);

        // Subsequent grow across the 4 KiB alignment threshold copies prefix, zeros tail, and aligns to 64 B.
        let payload: Vec<u8> = (0..LARGE_ALIGN_THRESHOLD + 37)
            .map(|i| ((i * 31) & 0xff) as u8)
            .collect();
        s.append(&payload);
        assert!(s.cap() >= LARGE_ALIGN_THRESHOLD + 42);
        assert_eq!(s.capb().as_ptr() as usize % LARGE_ALIGN, 0);
        assert_eq!(&s.bytes()[..5], b"hello");
        assert_eq!(&s.bytes()[5..], payload.as_slice());
        assert!(s.capb()[s.len()..].iter().all(|&b| b == 0));
        assert_eq!(tracker.bytes_consumed() + tracked.pending(), s.cap() as i64);

        // Clone preserves bytes, alignment, and doubles tracked memory.
        let cloned = s.clone();
        assert_eq!(cloned.bytes(), s.bytes());
        assert_eq!(cloned.capb().as_ptr() as usize % LARGE_ALIGN, 0);
        assert_eq!(
            tracker.bytes_consumed() + tracked.pending(),
            (s.cap() + cloned.cap()) as i64
        );
        drop(cloned);
        drop(s);
        tracked.flush();
        assert_eq!(tracker.bytes_consumed(), 0);

        // 2) GoSlice::nil growing directly to >= 4 KiB (empty prefix, aligned immediately).
        let mut nil_big: GoSlice<1> = GoSlice::nil(ColAlloc::Tracked(tracked.clone()));
        nil_big.append(&payload);
        assert!(nil_big.cap() >= payload.len());
        assert_eq!(nil_big.capb().as_ptr() as usize % LARGE_ALIGN, 0);
        assert_eq!(nil_big.bytes(), payload.as_slice());
        assert!(nil_big.capb()[nil_big.len()..].iter().all(|&b| b == 0));
        drop(nil_big);
        tracked.flush();
        assert_eq!(tracker.bytes_consumed(), 0);

        // 3) Grow after advance() (non-zero start offset) copies only the live slice and resets start.
        let mut adv: GoSlice<8> = GoSlice::make(0, 4, ColAlloc::Tracked(tracked.clone()));
        for i in 1..=4i64 {
            adv.push_i64(i * 10);
        }
        adv.advance(2); // live elements: [30, 40], cap: 2, start: 16 bytes
        assert_eq!((adv.len(), adv.cap()), (2, 2));
        adv.push_i64(50);
        assert_eq!(adv.len(), 3);
        assert!(adv.cap() >= 3);
        assert_eq!([adv.i64_at(0), adv.i64_at(1), adv.i64_at(2)], [30, 40, 50]);
        assert!(adv.capb()[24..].iter().all(|&b| b == 0));
        assert_eq!(
            tracker.bytes_consumed() + tracked.pending(),
            (adv.cap() * 8) as i64
        );
        drop(adv);
        tracked.flush();
        assert_eq!(tracker.bytes_consumed(), 0);
    }

    #[test]
    fn unshare_and_grow_shared_boundary_cases() {
        // 1) Empty shared slice (cap == 0, len == 0): unshare and grow both work cleanly.
        let mut empty_shared: GoSlice<1> = GoSlice::shared(Bytes::new());
        assert!(empty_shared.is_shared());
        assert_eq!((empty_shared.len(), empty_shared.cap()), (0, 0));
        assert!(empty_shared.capb_mut().is_empty());
        assert!(!empty_shared.is_shared());
        assert_eq!((empty_shared.len(), empty_shared.cap()), (0, 0));

        let mut empty_shared_grow: GoSlice<1> = GoSlice::shared(Bytes::new());
        empty_shared_grow.append(b"abc");
        assert!(!empty_shared_grow.is_shared());
        assert_eq!(empty_shared_grow.bytes(), b"abc");
        assert!(empty_shared_grow.capb()[3..].iter().all(|&b| b == 0));

        // 2) Large shared slice (>= 4 KiB) resliced to len == 0 -> unshare takes allocate_zeroed path,
        //    produces 64-byte aligned all-zero buffer of the same capacity.
        let backing = Bytes::from(vec![0xCCu8; LARGE_ALIGN_THRESHOLD + 64]);
        let mut zeroed_shared: GoSlice<1> = GoSlice::shared(backing.clone());
        zeroed_shared.reslice(0);
        assert!(zeroed_shared.is_shared());
        let cap_before = zeroed_shared.cap();
        let buf = zeroed_shared.capb_mut();
        assert_eq!(buf.len(), cap_before);
        assert_eq!(buf.as_ptr() as usize % LARGE_ALIGN, 0);
        assert!(buf.iter().all(|&b| b == 0));
        assert!(!zeroed_shared.is_shared());
        assert!(backing.iter().all(|&b| b == 0xCC));

        // 3) Large shared slice partially resliced -> unshare copies live prefix, zeros tail, aligns 64 B.
        let mut partial_shared: GoSlice<1> = GoSlice::shared(backing.clone());
        partial_shared.reslice(123);
        *partial_shared.at_mut(0) = 0x11;
        assert!(!partial_shared.is_shared());
        assert_eq!(partial_shared.cap(), backing.len());
        assert_eq!(partial_shared.capb().as_ptr() as usize % LARGE_ALIGN, 0);
        assert_eq!(partial_shared.at(0), 0x11);
        assert!(partial_shared.bytes()[1..123].iter().all(|&b| b == 0xCC));
        assert!(partial_shared.capb()[123..].iter().all(|&b| b == 0));
        assert_eq!(backing[0], 0xCC);

        // 4) Growing a full shared slice (len == cap) copies all existing bytes and appends new data
        //    into a 64-byte aligned buffer without modifying the original Bytes.
        let mut full_shared: GoSlice<1> = GoSlice::shared(backing.clone());
        full_shared.append(b"tail");
        assert!(!full_shared.is_shared());
        assert_eq!(full_shared.len(), backing.len() + 4);
        assert_eq!(full_shared.capb().as_ptr() as usize % LARGE_ALIGN, 0);
        assert!(
            full_shared.bytes()[..backing.len()]
                .iter()
                .all(|&b| b == 0xCC)
        );
        assert_eq!(&full_shared.bytes()[backing.len()..], b"tail");
        assert!(
            full_shared.capb()[full_shared.len()..]
                .iter()
                .all(|&b| b == 0)
        );
        assert_eq!(backing[0], 0xCC);
    }
}

//! Simplified slot pool implementation providing free/ready index rings.

use crate::layout::{IndexRingLayout, Region, SlotPoolLayout};
use crate::ALIGN;
use core::mem::size_of;
use core::sync::atomic::{AtomicU32, Ordering};

#[repr(C, align(8))]
struct IndexRingHeader {
    capacity: u32,
    head: AtomicU32,
    tail: AtomicU32,
    reserved: u32,
    magic: u64,
    padding: u64,
}

impl IndexRingHeader {
    fn new(capacity: u32, magic: u64) -> Self {
        Self {
            capacity,
            head: AtomicU32::new(0),
            tail: AtomicU32::new(0),
            reserved: 0,
            magic,
            padding: 0,
        }
    }
}

#[derive(Clone, Copy)]
pub struct IndexRingView {
    header_ptr: *mut IndexRingHeader,
    entries_ptr: *mut u32,
    capacity: u32,
}

impl IndexRingView {
    pub unsafe fn from_layout(layout: IndexRingLayout) -> Self {
        let header_ptr = layout.header.offset as usize as *mut IndexRingHeader;
        let entries_ptr = layout.entries.offset as usize as *mut u32;
        Self {
            header_ptr,
            entries_ptr,
            capacity: layout.capacity,
        }
    }

    pub fn layout(&self) -> IndexRingLayout {
        IndexRingLayout {
            header: Region {
                offset: self.header_ptr as u32,
                length: size_of::<IndexRingHeader>() as u32,
            },
            entries: Region {
                offset: self.entries_ptr as u32,
                length: (self.capacity as usize * size_of::<u32>()) as u32,
            },
            capacity: self.capacity,
        }
    }

    #[allow(dead_code)]
    pub fn capacity(&self) -> u32 {
        self.capacity
    }

    #[allow(dead_code)]
    pub fn len(&self) -> u32 {
        // SAFETY: The header belongs to the same allocation as the view and is
        // immutable for the lifetime of `&self` reads.
        let header = unsafe { &*self.header_ptr };
        let head = header.head.load(Ordering::Acquire);
        let tail = header.tail.load(Ordering::Acquire);
        head.wrapping_sub(tail)
    }

    pub fn push(&self, value: u32) -> bool {
        // SAFETY: The index ring header is allocated with the ring and lives at
        // least as long as the view; taking an immutable reference is sound.
        let header = unsafe { &*self.header_ptr };
        let capacity = header.capacity;
        let head = header.head.load(Ordering::Relaxed);
        let tail = header.tail.load(Ordering::Acquire);

        if head.wrapping_sub(tail) >= capacity {
            return false;
        }

        // SAFETY: The computed slot index is always within bounds because it is
        // modulo the capacity, and `entries_ptr` addresses the ring's entries.
        unsafe {
            let index = (head % capacity) as usize;
            *self.entries_ptr.add(index) = value;
        }

        header.head.store(head.wrapping_add(1), Ordering::Release);
        true
    }

    pub fn pop(&self) -> Option<u32> {
        // SAFETY: The header pointer remains valid for the lifetime of the view.
        let header = unsafe { &*self.header_ptr };
        let capacity = header.capacity;
        let head = header.head.load(Ordering::Acquire);
        let tail = header.tail.load(Ordering::Relaxed);

        if tail == head {
            return None;
        }

        // SAFETY: `tail % capacity` is guaranteed to be within the entries slice.
        let value = unsafe { *self.entries_ptr.add((tail % capacity) as usize) };
        header.tail.store(tail.wrapping_add(1), Ordering::Release);
        Some(value)
    }

    pub fn fill_sequential(&self) {
        let capacity = self.capacity;
        for idx in 0..capacity {
            // SAFETY: We iterate over the full ring length, so every write is in range.
            unsafe { *self.entries_ptr.add(idx as usize) = idx };
        }
        // SAFETY: Header pointer remains valid for the lifetime of the view.
        let header = unsafe { &*self.header_ptr };
        header.tail.store(0, Ordering::Relaxed);
        header.head.store(capacity, Ordering::Release);
    }
}

#[derive(Clone, Copy)]
pub struct SlotPoolView {
    slots_ptr: *mut u8,
    slot_size: u32,
    slot_count: u32,
    free_ring: IndexRingView,
    ready_ring: IndexRingView,
}

impl SlotPoolView {
    /// # Safety
    ///
    /// The caller must ensure that `layout` describes a valid pool allocation and
    /// that the underlying memory remains alive for the resulting view.
    pub unsafe fn from_layout(layout: SlotPoolLayout) -> Self {
        let free_ring = IndexRingView::from_layout(layout.free);
        let ready_ring = IndexRingView::from_layout(layout.ready);
        Self {
            slots_ptr: layout.slots.offset as usize as *mut u8,
            slot_size: layout.slot_size,
            slot_count: layout.slot_count,
            free_ring,
            ready_ring,
        }
    }

    pub fn layout(&self) -> SlotPoolLayout {
        SlotPoolLayout {
            slots: Region {
                offset: self.slots_ptr as u32,
                length: self.slot_bytes() as u32,
            },
            slot_size: self.slot_size,
            slot_count: self.slot_count,
            free: self.free_ring.layout(),
            ready: self.ready_ring.layout(),
        }
    }

    pub fn slot_size(&self) -> u32 {
        self.slot_size
    }

    pub fn slot_count(&self) -> u32 {
        self.slot_count
    }

    fn slot_bytes(&self) -> usize {
        self.slot_size as usize * self.slot_count as usize
    }

    pub fn slot_ptr(&self, slot_idx: u32) -> *mut u8 {
        assert!(slot_idx < self.slot_count);
        // SAFETY: The slot index has been bounds-checked above, so the pointer
        // arithmetic stays inside the slots region.
        unsafe {
            self.slots_ptr
                .add(slot_idx as usize * self.slot_size as usize)
        }
    }

    /// # Safety
    ///
    /// The caller must ensure the requested slot is not mutably borrowed elsewhere
    /// and that the underlying allocation stays alive for the slice lifetime.
    pub unsafe fn slot_slice(&self, slot_idx: u32) -> &[u8] {
        // SAFETY: The caller promises the slot is valid for shared reads; the pointer
        // and length describe the allocated slot payload.
        std::slice::from_raw_parts(self.slot_ptr(slot_idx), self.slot_size as usize)
    }

    /// # Safety
    ///
    /// Callers must honour the single-writer invariant for slots and avoid holding
    /// other references to the same payload while the mutable slice is live.
    pub unsafe fn slot_slice_mut(&mut self, slot_idx: u32) -> &mut [u8] {
        // SAFETY: Exclusive `&mut self` ensures no other references to this slot are
        // active while we hand out the mutable slice.
        std::slice::from_raw_parts_mut(self.slot_ptr(slot_idx), self.slot_size as usize)
    }

    pub fn try_acquire_free(&self) -> Option<u32> {
        self.free_ring.pop()
    }

    pub fn release_free(&self, slot_idx: u32) -> bool {
        self.free_ring.push(slot_idx)
    }

    pub fn push_ready(&self, slot_idx: u32) -> bool {
        self.ready_ring.push(slot_idx)
    }

    pub fn pop_ready(&self) -> Option<u32> {
        self.ready_ring.pop()
    }

    pub fn initialize_free(&self) {
        self.free_ring.fill_sequential();
    }
}

const FREE_MAGIC: u64 = 0x4652455250494E47; // "FRE RPNG"
const READY_MAGIC: u64 = 0x524541445952494E; // "READYRIN"

pub struct SlotPoolAllocation {
    pub view: SlotPoolView,
}

impl SlotPoolAllocation {
    /// # Safety
    ///
    /// Callers must ensure the returned allocation remains alive while any
    /// `SlotPoolView` derived from it is in use and that they uphold the SPSC
    /// contracts around the index rings.
    pub unsafe fn allocate(slot_size: u32, slot_count: u32) -> Self {
        assert!(
            slot_size % ALIGN == 0,
            "slot size must be aligned to 8 bytes"
        );
        let slot_bytes = slot_size as usize * slot_count as usize;

        let slots_ptr = alloc_zeroed_aligned(slot_bytes, ALIGN as usize);
        let free_view = alloc_index_ring(slot_count, FREE_MAGIC);
        let ready_view = alloc_index_ring(slot_count, READY_MAGIC);

        let view = SlotPoolView {
            slots_ptr,
            slot_size,
            slot_count,
            free_ring: free_view,
            ready_ring: ready_view,
        };
        view.initialize_free();
        Self { view }
    }
}

unsafe fn alloc_index_ring(capacity: u32, magic: u64) -> IndexRingView {
    let header_size = size_of::<IndexRingHeader>();
    let entries_size = capacity as usize * size_of::<u32>();
    let total = header_size + entries_size;
    let ptr = alloc_zeroed_aligned(total, size_of::<IndexRingHeader>());
    let header_ptr = ptr as *mut IndexRingHeader;
    header_ptr.write(IndexRingHeader::new(capacity, magic));
    let entries_ptr = ptr.add(header_size) as *mut u32;
    IndexRingView {
        header_ptr,
        entries_ptr,
        capacity,
    }
}

unsafe fn alloc_zeroed_aligned(size: usize, align: usize) -> *mut u8 {
    use std::alloc::{alloc_zeroed, Layout};
    let layout = Layout::from_size_align(size.max(1), align.max(8)).unwrap();
    let ptr = alloc_zeroed(layout);
    if ptr.is_null() {
        std::alloc::handle_alloc_error(layout);
    }
    ptr
}

//! Native adapter for the ring buffer using std::sync::atomic.
//!
//! This module provides a native runtime that works the same way as the WASM version
//! but uses standard library atomics instead of SharedArrayBuffer.

#![allow(dead_code)]
#![allow(unexpected_cfgs)]

use crate::core::{Bytes, Control, RingCore, BUFFER_SIZE};
use atomic_wait::{wait, wake_one};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

/// Control block containing atomic head and tail pointers for the ring buffer.
#[repr(C, align(8))]
pub struct ControlBlock {
    /// Atomic head pointer (consumer position).
    pub head: AtomicU32,
    /// Atomic tail pointer (producer position).
    pub tail: AtomicU32,
}

impl Default for ControlBlock {
    fn default() -> Self {
        Self::new()
    }
}

impl ControlBlock {
    /// Creates a new control block with head and tail initialized to 0.
    pub fn new() -> Self {
        Self {
            head: AtomicU32::new(0),
            tail: AtomicU32::new(0),
        }
    }
}

/// Control adapter for native atomics.
pub struct StdControl<'a> {
    cb: &'a ControlBlock,
}

impl<'a> Control for StdControl<'a> {
    #[inline]
    fn load_head(&self) -> u32 {
        self.cb.head.load(Ordering::SeqCst)
    }
    #[inline]
    fn load_tail(&self) -> u32 {
        self.cb.tail.load(Ordering::SeqCst)
    }
    #[inline]
    fn store_head(&self, v: u32) {
        self.cb.head.store(v, Ordering::SeqCst);
    }
    #[inline]
    fn store_tail(&self, v: u32) {
        self.cb.tail.store(v, Ordering::SeqCst);
    }

    // Use atomic-wait crate for futex-based waiting (cross-platform).
    // This uses native futex syscalls on Linux, WaitOnAddress on Windows, etc.
    #[inline]
    fn wait_tail_eq_timeout(&self, expected: u32, timeout_ms: u64) -> bool {
        let deadline = Instant::now() + Duration::from_millis(timeout_ms);

        // Wait with short intervals to support timeout
        while self.cb.tail.load(Ordering::SeqCst) == expected {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return false;
            }

            // Wait for the value to change (futex-based, efficient blocking)
            wait(&self.cb.tail, expected);

            // Check if we've passed the deadline after wake
            if Instant::now() >= deadline {
                return self.cb.tail.load(Ordering::SeqCst) != expected;
            }
        }
        true
    }

    #[inline]
    fn notify_tail(&self) {
        wake_one(&self.cb.tail);
    }

    #[inline]
    fn notify_head(&self) {
        wake_one(&self.cb.head);
    }
}

/// Bytes adapter for native slice access.
pub struct SliceBytes<'a> {
    buf: &'a mut [u8], // data region only (no control block)
}

impl<'a> Bytes for SliceBytes<'a> {
    #[inline]
    fn get(&self, idx: u32) -> u8 {
        self.buf[idx as usize]
    }

    #[inline]
    fn set(&self, idx: u32, val: u8) {
        // Safety: We use interior mutability pattern here.
        // The algorithm ensures no concurrent writes to the same location.
        unsafe {
            let ptr = self.buf.as_ptr() as *mut u8;
            *ptr.add(idx as usize) = val;
        }
    }

    #[inline]
    fn get_slice(&self, idx: u32, len: u32) -> &[u8] {
        // Native implementation provides true zero-copy slices!
        &self.buf[idx as usize..idx as usize + len as usize]
    }

    #[inline]
    fn get_slice_mut(&mut self, idx: u32, len: u32) -> &mut [u8] {
        // Native implementation provides true zero-copy mutable slices!
        // Safety: Same interior mutability pattern as set()
        unsafe {
            let ptr = self.buf.as_ptr() as *mut u8;
            std::slice::from_raw_parts_mut(ptr.add(idx as usize), len as usize)
        }
    }
}

/// Native ring buffer implementation using standard library atomics.
///
/// This provides the same lock-free ring buffer algorithm as the WASM version,
/// but uses `std::sync::atomic` instead of SharedArrayBuffer.
pub struct NativeRing {
    cb: ControlBlock,
    data: Vec<u8>,
}

impl Default for NativeRing {
    fn default() -> Self {
        Self::new()
    }
}

impl NativeRing {
    /// Creates a new native ring buffer with the default buffer size.
    pub fn new() -> Self {
        Self {
            cb: ControlBlock::new(),
            data: vec![0u8; BUFFER_SIZE as usize],
        }
    }

    /// Get access to the underlying RingCore for zero-copy operations.
    ///
    /// Use `try_read_slice()` and `try_write_with()` for true zero-copy
    /// serialization/deserialization with rkyv.
    pub fn core(&mut self) -> RingCore<StdControl<'_>, SliceBytes<'_>> {
        RingCore::new(
            StdControl { cb: &self.cb },
            SliceBytes {
                buf: &mut self.data[..],
            },
        )
    }
}

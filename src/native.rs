//! Native adapter for the ring buffer using std::sync::atomic.
//!
//! This module provides a native runtime that works the same way as the WASM version
//! but uses standard library atomics instead of SharedArrayBuffer.

#![allow(dead_code)]
#![allow(unexpected_cfgs)]

use crate::core::{Bytes, Control, RingCore, ALIGN};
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
        // Safety: the ring enforces single-writer semantics for each slot.
        unsafe {
            let ptr = self.buf.as_ptr() as *mut u8;
            *ptr.add(idx as usize) = val;
        }
    }

    #[inline]
    fn get_slice(&self, idx: u32, len: u32) -> &[u8] {
        &self.buf[idx as usize..idx as usize + len as usize]
    }

    #[inline]
    fn get_slice_mut(&mut self, idx: u32, len: u32) -> &mut [u8] {
        &mut self.buf[idx as usize..idx as usize + len as usize]
    }
}

/// Native ring buffer implementation using standard library atomics.
///
/// This provides the same lock-free ring buffer algorithm as the WASM version,
/// but uses `std::sync::atomic` instead of SharedArrayBuffer.
pub struct NativeRing {
    cb: ControlBlock,
    data: Vec<u8>,
    capacity: u32,
}

impl Default for NativeRing {
    fn default() -> Self {
        Self::with_capacity(64 * 1024)
    }
}

impl NativeRing {
    /// Creates a new native ring buffer with the specified capacity (bytes).
    pub fn with_capacity(capacity_bytes: u32) -> Self {
        let aligned = align_capacity(capacity_bytes);
        Self {
            cb: ControlBlock::new(),
            data: vec![0u8; aligned as usize],
            capacity: aligned,
        }
    }

    /// Convenience constructor that uses the default 64 KiB capacity.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the configured payload capacity in bytes.
    pub fn capacity(&self) -> u32 {
        self.capacity
    }

    /// Get access to the underlying RingCore for zero-copy operations.
    pub fn core(&mut self) -> RingCore<StdControl<'_>, SliceBytes<'_>> {
        RingCore::new(
            StdControl { cb: &self.cb },
            SliceBytes {
                buf: &mut self.data[..],
            },
            self.capacity,
        )
    }
}

fn align_capacity(capacity: u32) -> u32 {
    let min = ALIGN.max(64);
    let mut value = capacity.max(min);
    if value % ALIGN != 0 {
        value += ALIGN - (value % ALIGN);
    }
    value
}

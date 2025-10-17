//! Platform-agnostic ring buffer core implementation.
//!
//! This module contains the single, universal ring buffer algorithm that works
//! across both WASM (with SharedArrayBuffer) and native (with std::sync::atomic).
//! The implementation is parameterized over two traits:
//! - `Control`: abstracts atomic operations on head/tail pointers
//! - `Bytes`: abstracts byte access to the data region

#![allow(dead_code)]

/// Byte offset of the head pointer in the control block.
pub const HEAD_OFFSET: u32 = 0;
/// Byte offset of the tail pointer in the control block.
pub const TAIL_OFFSET: u32 = 4;
/// Byte offset of the producer sleep token in the control block.
pub const SLEEP_OFFSET: u32 = 8;
/// Total size of the control block in bytes (head + tail pointers + sleep token).
pub const CONTROL_BLOCK_SIZE: u32 = 12;
/// Size of the ring buffer data region in bytes. Must be a power of 2.
pub const BUFFER_SIZE: u32 = 1024 * 16;
const MASK: u32 = BUFFER_SIZE - 1;

/// What the ring needs from "control-plane atomics".
/// Keep only exactly what the algorithm uses.
pub trait Control {
    fn load_head(&self) -> u32;
    fn load_tail(&self) -> u32;
    fn store_head(&self, v: u32);
    fn store_tail(&self, v: u32);

    /// Wait until tail != expected or timeout (ms). Return true if changed.
    fn wait_tail_eq_timeout(&self, expected: u32, timeout_ms: u64) -> bool;

    /// Wake a waiter on TAIL or HEAD after we updated it.
    fn notify_tail(&self);
    fn notify_head(&self);
}

/// Minimal indexed byte access over the data region.
pub trait Bytes {
    /// Get a single byte at the given index.
    fn get(&self, idx: u32) -> u8;

    /// Set a single byte at the given index.
    fn set(&self, idx: u32, val: u8);

    /// Get an immutable slice view into the buffer.
    /// This is the ONLY way to read data - true zero-copy.
    fn get_slice(&self, idx: u32, len: u32) -> &[u8];

    /// Get a mutable slice view into the buffer.
    /// This is the ONLY way to write data - true zero-copy.
    fn get_slice_mut(&mut self, idx: u32, len: u32) -> &mut [u8];
}

/// The one true ring implementation, parameterized over Control and Bytes.
pub struct RingCore<C: Control, B: Bytes> {
    ctrl: C,
    buf: B,
}

impl<C: Control, B: Bytes> RingCore<C, B> {
    pub fn new(ctrl: C, buf: B) -> Self {
        Self { ctrl, buf }
    }

    /// Check if data is available without modifying the ring.
    pub fn has_data(&self) -> bool {
        let head = self.ctrl.load_head();
        let tail = self.ctrl.load_tail();
        head != tail
    }

    /// Zero-copy read that returns a direct slice view.
    /// Returns (slice, advance_fn) where advance_fn must be called to update head pointer.
    ///
    /// This is truly zero-copy for rkyv: you can call rkyv::access_unchecked directly on the slice.
    /// Returns None if buffer is empty or data wraps around ring boundary.
    pub fn try_read_slice(&mut self) -> Option<(&[u8], impl FnOnce(&mut Self))> {
        let head = self.ctrl.load_head();
        let tail = self.ctrl.load_tail();
        if head == tail {
            return None;
        }

        let b0 = self.buf.get(head);
        let b1 = self.buf.get((head + 1) & MASK);
        let len = ((b0 as u16) << 8 | (b1 as u16)) as u32;

        let start_pos = (head + 2) & MASK;

        // Only works if no wrap-around
        if start_pos + len <= BUFFER_SIZE {
            let slice = self.buf.get_slice(start_pos, len);
            let new_head = (head + 2 + len) & MASK;
            let advance = move |core: &mut Self| {
                core.ctrl.store_head(new_head);
                core.ctrl.notify_head();
            };
            return Some((slice, advance));
        }

        None
    }

    /// Blocking-ish helper: wait up to timeout_ms for data.
    pub fn wait_for_data(&self, timeout_ms: u64) -> bool {
        let head = self.ctrl.load_head();
        let tail = self.ctrl.load_tail();
        if head != tail {
            return true;
        }
        self.ctrl.wait_tail_eq_timeout(tail, timeout_ms)
    }

    /// Check available space in the buffer without modifying state.
    pub fn available_space(&self) -> u32 {
        let head = self.ctrl.load_head();
        let tail = self.ctrl.load_tail();
        ((head as i32 - tail as i32 - 1 + BUFFER_SIZE as i32) as u32) & MASK
    }

    /// Zero-copy write using a callback that serializes directly into the ring buffer.
    /// Returns true if there was enough space and serialization succeeded.
    ///
    /// # Arguments
    /// * `max_size` - Maximum size the serialized data could be
    /// * `serialize_fn` - Callback that writes data into the provided slice, returns actual bytes written
    ///
    /// This is truly zero-copy for rkyv: serialize directly into the ring buffer's memory.
    /// Returns false if not enough space or data would wrap around ring boundary.
    pub fn try_write_with<F>(&mut self, max_size: u32, serialize_fn: F) -> bool
    where
        F: FnOnce(&mut [u8]) -> Option<usize>,
    {
        let head = self.ctrl.load_head();
        let tail = self.ctrl.load_tail();

        // available = (head - tail - 1) & MASK
        let available = ((head as i32 - tail as i32 - 1 + BUFFER_SIZE as i32) as u32) & MASK;
        let need = 2 + max_size;
        if need > available {
            return false;
        }

        let start_pos = (tail + 2) & MASK;

        // Only works if no wrap-around
        if start_pos + max_size <= BUFFER_SIZE {
            let slice = self.buf.get_slice_mut(start_pos, max_size);
            // Serialize directly into the ring buffer!
            if let Some(actual_len) = serialize_fn(slice) {
                // Write length prefix
                let len = actual_len as u16;
                self.buf.set(tail & MASK, (len >> 8) as u8);
                self.buf.set((tail + 1) & MASK, (len & 0xFF) as u8);

                let new_tail = (tail + 2 + actual_len as u32) & MASK;
                self.ctrl.store_tail(new_tail);
                self.ctrl.notify_tail();
                return true;
            }
        }

        false
    }
}

//! Platform-agnostic single-producer/single-consumer ring core.
//!
//! This module mirrors the production transport ring layout used in gbx2 while
//! retaining the lightweight `Control` and `Bytes` traits that let us target
//! both native atomics and WebAssembly SharedArrayBuffer views.

#![allow(dead_code)]

use core::convert::TryInto;
use core::marker::PhantomData;
use core::mem::size_of;

/// Logical alignment applied to every record stored in the ring.
pub const ALIGN: u32 = 8;
/// Number of bytes occupied by the length prefix + envelope metadata.
pub const ENVELOPE_LEN: u32 = 8;
/// Sentinel value used to signal wrap-around to the consumer.
pub const SENTINEL: u32 = u32::MAX;
const SENTINEL_BYTES: u32 = 4;

#[cfg(debug_assertions)]
const MSG_RING_MAGIC: u64 = 0x4D53_4752_494E_4755; // "MSGRINGU"
#[cfg(not(debug_assertions))]
const MSG_RING_MAGIC: u64 = 0;

/// Header describing the shared ring layout. Lives in shared memory.
#[repr(C, align(8))]
pub struct MsgRingHeader {
    pub capacity_bytes: u32,
    pub head_bytes: core::sync::atomic::AtomicU32,
    pub tail_bytes: core::sync::atomic::AtomicU32,
    pub sleep_seq: core::sync::atomic::AtomicU32,
    pub magic: u64,
    pub reserved: u64,
}

impl MsgRingHeader {
    /// Initialises a header with the given capacity in bytes.
    pub fn new(capacity_bytes: u32) -> Self {
        Self {
            capacity_bytes,
            head_bytes: core::sync::atomic::AtomicU32::new(0),
            tail_bytes: core::sync::atomic::AtomicU32::new(0),
            sleep_seq: core::sync::atomic::AtomicU32::new(0),
            magic: MSG_RING_MAGIC,
            reserved: 0,
        }
    }
}

/// Size of the control header in bytes.
pub const CONTROL_BLOCK_SIZE: u32 = size_of::<MsgRingHeader>() as u32;
/// Byte offset of the consumer head pointer inside the header.
pub const HEAD_OFFSET: u32 = 4;
/// Byte offset of the producer tail pointer inside the header.
pub const TAIL_OFFSET: u32 = 8;
/// Placeholder offset retained for compatibility with older JS shims.
pub const SLEEP_OFFSET: u32 = 12;

/// Minimal control-plane abstraction that surfaces the two atomic cursors.
pub trait Control {
    fn load_head(&self) -> u32;
    fn load_tail(&self) -> u32;
    fn store_head(&self, v: u32);
    fn store_tail(&self, v: u32);

    /// Wait until `tail != expected` or timeout (ms). Return true if changed.
    fn wait_tail_eq_timeout(&self, expected: u32, timeout_ms: u64) -> bool;

    /// Wake a waiter on TAIL or HEAD after we updated it.
    fn notify_tail(&self);
    fn notify_head(&self);
}

/// Byte access abstraction over the data region of the ring.
pub trait Bytes {
    fn get(&self, idx: u32) -> u8;
    fn set(&self, idx: u32, val: u8);
    fn get_slice(&self, idx: u32, len: u32) -> &[u8];
    fn get_slice_mut(&mut self, idx: u32, len: u32) -> &mut [u8];
}

/// Envelope describing the payload stored inside the ring.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Envelope {
    pub tag: u8,
    pub ver: u8,
    pub flags: u16,
}

impl Envelope {
    pub const fn new(tag: u8, ver: u8) -> Self {
        Self { tag, ver, flags: 0 }
    }

    pub const fn with_flags(tag: u8, ver: u8, flags: u16) -> Self {
        Self { tag, ver, flags }
    }
}

/// Reservation object handed to producers.
pub struct ProducerGrant<'a, C: Control, B: Bytes> {
    core: *mut RingCore<C, B>,
    offset: u32,
    payload_capacity: u32,
    record_len: u32,
    new_tail: u32,
    sentinel_offset: Option<u32>,
    envelope: Envelope,
    committed: bool,
    _phantom: PhantomData<&'a mut RingCore<C, B>>,
}

impl<'a, C: Control, B: Bytes> ProducerGrant<'a, C, B> {
    /// Returns the writable slice reserved for this payload.
    pub fn payload(&mut self) -> &mut [u8] {
        let start = self.offset + ENVELOPE_LEN;
        // SAFETY: The grant guarantees exclusive access to the record region while the
        // producer holds it, so creating a mutable slice for direct payload writes is
        // sound.
        unsafe {
            (&mut *self.core)
                .buf
                .get_slice_mut(start, self.payload_capacity)
        }
    }

    /// Maximum number of bytes that can be written into this grant.
    pub fn capacity(&self) -> u32 {
        self.payload_capacity
    }

    /// Overrides the envelope that will be committed alongside the payload.
    pub fn set_envelope(&mut self, envelope: Envelope) {
        self.envelope = envelope;
    }

    /// Finalise the reservation, advance the producer tail, and return bytes written.
    pub fn commit(mut self, written: u32) -> u32 {
        assert!(
            written <= self.payload_capacity,
            "commit length {written} exceeds reserved capacity {}",
            self.payload_capacity
        );
        // SAFETY: `self.core` points back to the originating ring and the grant is still
        // live, so handing ownership back to `finish_producer` is well defined.
        unsafe {
            (*self.core).finish_producer(
                self.offset,
                self.envelope,
                written,
                self.record_len,
                self.new_tail,
                self.sentinel_offset,
            );
        }
        self.committed = true;
        written
    }

    /// Cancels the reservation without advancing the producer tail.
    pub fn abort(mut self) {
        self.committed = true;
    }
}

impl<C: Control, B: Bytes> Drop for ProducerGrant<'_, C, B> {
    fn drop(&mut self) {
        debug_assert!(
            self.committed,
            "ProducerGrant dropped without commit; call abort() to discard"
        );
    }
}

/// The single producer/consumer ring implementation.
pub struct RingCore<C: Control, B: Bytes> {
    ctrl: C,
    buf: B,
    capacity: u32,
}

impl<C: Control, B: Bytes> RingCore<C, B> {
    pub fn new(ctrl: C, buf: B, capacity: u32) -> Self {
        assert!(capacity >= ALIGN, "ring capacity must be >= ALIGN");
        assert!(
            capacity % ALIGN == 0,
            "ring capacity {capacity} must be 8-byte aligned"
        );
        Self {
            ctrl,
            buf,
            capacity,
        }
    }

    /// Returns the total payload capacity in bytes.
    pub fn capacity(&self) -> u32 {
        self.capacity
    }

    /// Attempts to reserve `need` bytes of payload storage.
    pub fn try_reserve(&mut self, need: u32) -> Option<ProducerGrant<'_, C, B>> {
        self.try_reserve_with_envelope(Envelope::new(0, 0), need)
    }

    /// Variant of `try_reserve` allowing the caller to provide the envelope eagerly.
    pub fn try_reserve_with_envelope(
        &mut self,
        envelope: Envelope,
        need: u32,
    ) -> Option<ProducerGrant<'_, C, B>> {
        let total_len = ENVELOPE_LEN.saturating_add(need);
        if total_len >= self.capacity {
            return None;
        }
        let record_len = align_up(total_len, ALIGN);
        if record_len >= self.capacity {
            return None;
        }

        let head = self.ctrl.load_head();
        let tail = self.ctrl.load_tail();

        let (offset, new_tail, sentinel) =
            self.reserve_offset(tail, head, record_len, self.capacity)?;

        Some(ProducerGrant {
            core: self as *mut _,
            offset,
            payload_capacity: need,
            record_len,
            new_tail,
            sentinel_offset: sentinel,
            envelope,
            committed: false,
            _phantom: PhantomData,
        })
    }

    /// Convenience wrapper that serialises directly into the reserved slice.
    pub fn try_write_with<F>(&mut self, max_size: u32, serialize_fn: F) -> bool
    where
        F: FnOnce(&mut [u8]) -> Option<usize>,
    {
        if let Some(mut grant) = self.try_reserve(max_size) {
            let payload = grant.payload();
            if let Some(actual) = serialize_fn(payload) {
                grant.commit(actual as u32);
                return true;
            }
            grant.abort();
        }
        false
    }

    /// Zero-copy read returning the envelope, payload slice, and an advance fn.
    pub fn try_read_slice(&mut self) -> Option<(Envelope, &[u8], impl FnOnce(&mut Self))> {
        let capacity = self.capacity;
        let mut head = self.ctrl.load_head();

        loop {
            let tail = self.ctrl.load_tail();
            if head == tail {
                return None;
            }

            let total_len = match self.read_u32_at(head) {
                Some(len) => len,
                None => {
                    #[cfg(target_arch = "wasm32")]
                    {
                        self.ctrl.store_head(tail);
                        return None;
                    }
                    #[cfg(not(target_arch = "wasm32"))]
                    panic!("corrupt total_len at {head} (capacity {capacity})");
                }
            };

            if total_len == SENTINEL {
                self.ctrl.store_head(0);
                head = 0;
                continue;
            }

            if total_len < ENVELOPE_LEN {
                #[cfg(target_arch = "wasm32")]
                {
                    self.ctrl.store_head(tail);
                    return None;
                }
                #[cfg(not(target_arch = "wasm32"))]
                panic!("invalid record length {total_len} (< envelope)");
            }

            let payload_len = total_len - ENVELOPE_LEN;
            let end = head
                .checked_add(total_len)
                .expect("record length overflow during read");
            if end > capacity {
                #[cfg(target_arch = "wasm32")]
                {
                    self.ctrl.store_head(tail);
                    return None;
                }
                #[cfg(not(target_arch = "wasm32"))]
                panic!(
                    "record overruns buffer: head={head} total_len={total_len} capacity={capacity}"
                );
            }

            let envelope_bytes = self.buf.get_slice(head + 4, 4);
            let envelope = Envelope {
                tag: envelope_bytes[0],
                ver: envelope_bytes[1],
                flags: u16::from_le_bytes([envelope_bytes[2], envelope_bytes[3]]),
            };

            let payload = if payload_len == 0 {
                &[][..]
            } else {
                self.buf.get_slice(head + ENVELOPE_LEN, payload_len)
            };

            let advance_len = align_up(total_len, ALIGN);
            let mut new_head = head + advance_len;
            if new_head >= capacity {
                new_head -= capacity;
            }

            let advance = move |core: &mut Self| {
                core.ctrl.store_head(new_head);
                core.ctrl.notify_head();
            };
            return Some((envelope, payload, advance));
        }
    }

    /// Blocking-ish helper: wait up to timeout_ms for producer tail to move.
    pub fn wait_for_data(&self, timeout_ms: u64) -> bool {
        let head = self.ctrl.load_head();
        let tail = self.ctrl.load_tail();
        if head != tail {
            return true;
        }
        self.ctrl.wait_tail_eq_timeout(tail, timeout_ms)
    }

    fn finish_producer(
        &mut self,
        offset: u32,
        envelope: Envelope,
        payload_len: u32,
        record_len: u32,
        new_tail: u32,
        sentinel: Option<u32>,
    ) {
        if let Some(sentinel_offset) = sentinel {
            self.emit_sentinel(sentinel_offset);
        }
        self.write_record(offset, envelope, payload_len, record_len);
        self.ctrl.store_tail(new_tail);
        self.ctrl.notify_tail();
    }

    fn write_record(&mut self, offset: u32, envelope: Envelope, payload_len: u32, record_len: u32) {
        let total_len = ENVELOPE_LEN + payload_len;
        let mut cursor = offset;

        self.write_u32(cursor, total_len);
        cursor += 4;

        self.buf.set(cursor, envelope.tag);
        self.buf.set(cursor + 1, envelope.ver);
        let flags = envelope.flags.to_le_bytes();
        self.buf.set(cursor + 2, flags[0]);
        self.buf.set(cursor + 3, flags[1]);
        cursor += 4;

        let payload_end = cursor + payload_len;
        let record_end = offset + record_len;
        if payload_end < record_end {
            let pad = record_end - payload_end;
            if pad > 0 {
                self.buf.get_slice_mut(payload_end, pad).fill(0);
            }
        }
    }

    fn write_u32(&mut self, offset: u32, value: u32) {
        let bytes = value.to_le_bytes();
        for (i, b) in bytes.iter().enumerate() {
            self.buf.set(offset + i as u32, *b);
        }
    }

    fn read_u32_at(&self, offset: u32) -> Option<u32> {
        let bytes = self.buf.get_slice(offset, 4);
        Some(u32::from_le_bytes(bytes.try_into().ok()?))
    }

    fn emit_sentinel(&mut self, offset: u32) {
        let bytes = SENTINEL.to_le_bytes();
        for (i, b) in bytes.iter().enumerate() {
            self.buf.set(offset + i as u32, *b);
        }
        let pad_end = offset + ENVELOPE_LEN;
        let sentinel_end = offset + SENTINEL_BYTES;
        if pad_end > sentinel_end {
            for idx in sentinel_end..pad_end {
                self.buf.set(idx, 0);
            }
        }
    }

    fn reserve_offset(
        &self,
        tail: u32,
        head: u32,
        record_len: u32,
        capacity: u32,
    ) -> Option<(u32, u32, Option<u32>)> {
        if tail >= capacity || head >= capacity {
            return None;
        }

        if tail >= head {
            let space_at_end = capacity - tail;
            if space_at_end >= record_len {
                let mut new_tail = tail + record_len;
                if new_tail == capacity {
                    new_tail = 0;
                }
                if new_tail == head {
                    return None;
                }
                Some((tail, new_tail, None))
            } else {
                let space_at_start = head;
                if space_at_start <= record_len {
                    return None;
                }
                if space_at_end < SENTINEL_BYTES {
                    return None;
                }
                let new_tail = record_len;
                if new_tail == head {
                    return None;
                }
                Some((0, new_tail, Some(tail)))
            }
        } else {
            if record_len >= (head - tail) {
                return None;
            }
            let new_tail = tail + record_len;
            Some((tail, new_tail, None))
        }
    }
}

fn align_up(value: u32, align: u32) -> u32 {
    assert!(align.is_power_of_two());
    (value + (align - 1)) & !(align - 1)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::native::NativeRing;
    use crate::{Command, CommandPacket, FrameEvent, COMMAND_TAG, COMMAND_VERSION};
    use bytemuck::bytes_of;
    use rand::{prelude::*, SeedableRng};
    use std::collections::VecDeque;

    #[test]
    fn wrap_sentinel_allows_continued_reads() {
        let mut ring = NativeRing::with_capacity(128);

        // Write five small records to move tail near the end.
        let payload_len = 16u32;
        let mut queue = VecDeque::new();
        for i in 0..5u8 {
            let mut core = ring.core();
            let payload = vec![i; payload_len as usize];
            let mut grant = core
                .try_reserve_with_envelope(Envelope::new(0x1, 1), payload_len)
                .expect("reserve small record");
            grant.payload()[..payload_len as usize].copy_from_slice(&payload);
            grant.commit(payload_len);
            queue.push_back(payload);
        }

        // Consume three records to advance the head pointer into the buffer.
        for _ in 0..3 {
            let mut core = ring.core();
            let (env, slice, advance) =
                core.try_read_slice().expect("record available before wrap");
            assert_eq!(env.tag, 0x1);
            let expected = queue.pop_front().unwrap();
            assert_eq!(slice, expected.as_slice());
            advance(&mut core);
        }

        // Write a record that cannot fit at the end so the sentinel path must wrap.
        {
            let mut core = ring.core();
            let payload_len = 32u32;
            let payload: Vec<u8> = (0..payload_len as usize)
                .map(|idx| (idx & 0xFF) as u8)
                .collect();
            let mut grant = core
                .try_reserve_with_envelope(Envelope::new(0x2, 1), payload_len)
                .expect("reserve wrap record");
            grant.payload()[..payload_len as usize].copy_from_slice(&payload);
            grant.commit(payload_len);
            queue.push_back(payload);
        }

        // Remaining records should be readable in order and the wrapped record must survive.
        while let Some(expected_payload) = queue.pop_front() {
            let mut core = ring.core();
            let (env, slice, advance) = core.try_read_slice().expect("expected record after wrap");
            if env.tag == 0x2 {
                assert_eq!(slice.len(), expected_payload.len());
            } else {
                assert_eq!(env.tag, 0x1);
            }
            let actual = slice.to_vec();
            advance(&mut core);
            assert_eq!(actual.as_slice(), expected_payload.as_slice());
        }

        // Ring should now be empty.
        let mut core = ring.core();
        assert!(core.try_read_slice().is_none());
    }

    #[test]
    fn payload_alignment_is_eight_bytes() {
        let mut ring = NativeRing::with_capacity(256);
        {
            let mut core = ring.core();
            let payload_len = 13u32;
            let mut grant = core
                .try_reserve_with_envelope(Envelope::new(0x7, 1), payload_len)
                .expect("reserve aligned record");
            grant.payload()[..payload_len as usize].fill(0xAA);
            grant.commit(payload_len);
        }

        let mut core = ring.core();
        let (_env, slice, advance) = core.try_read_slice().expect("read aligned payload");
        assert_eq!(slice.len(), 13);
        let addr = slice.as_ptr() as usize;
        assert_eq!(
            addr % ALIGN as usize,
            0,
            "payload pointer should be 8-byte aligned"
        );
        advance(&mut core);
    }

    #[test]
    fn randomized_var_len_stress() {
        let mut ring = NativeRing::with_capacity(4096);
        let mut rng = StdRng::seed_from_u64(0xC0FFEE);
        let mut expected = VecDeque::<Vec<u8>>::new();

        for _ in 0..5_000 {
            let len = rng.gen_range(1..=1500);
            let mut payload = vec![0u8; len];
            rng.fill_bytes(&mut payload);

            loop {
                let mut wrote = false;
                {
                    let mut core = ring.core();
                    let reserved = core.try_reserve(len as u32);
                    if let Some(mut grant) = reserved {
                        grant.payload()[..len].copy_from_slice(&payload);
                        grant.commit(len as u32);
                        expected.push_back(payload.clone());
                        wrote = true;
                    }
                }

                if wrote {
                    break;
                }

                {
                    let mut core = ring.core();
                    if let Some((_env, slice, advance)) = core.try_read_slice() {
                        let expected_payload = expected.pop_front().expect("expected payload");
                        assert_eq!(slice, expected_payload.as_slice());
                        advance(&mut core);
                    }
                }
            }
        }

        while let Some(expected_payload) = expected.pop_front() {
            let mut core = ring.core();
            let (_env, slice, advance) = core.try_read_slice().expect("drain payload");
            assert_eq!(slice, expected_payload.as_slice());
            advance(&mut core);
        }

        let mut core = ring.core();
        assert!(core.try_read_slice().is_none());
    }

    #[test]
    fn frame_event_serializes_within_buffer() {
        let event = FrameEvent {
            slot_idx: 5,
            frame_id: 42,
        };
        let bytes = bytes_of(&event);
        assert_eq!(bytes.len(), core::mem::size_of::<FrameEvent>());
        assert!(bytes.iter().any(|&b| b != 0));
    }

    #[test]
    fn command_packet_roundtrips() {
        let start = Command::Start {
            frame_interval_ms: 24_000,
        };
        let stop = Command::Stop;

        let start_packet = start.to_packet();
        assert_eq!(Command::from_packet(&start_packet), Some(start));
        assert_eq!(start_packet.tag, Command::TAG_START);

        let stop_packet = stop.to_packet();
        assert_eq!(Command::from_packet(&stop_packet), Some(stop));
        assert_eq!(stop_packet.tag, Command::TAG_STOP);

        let mut invalid = CommandPacket {
            tag: 99,
            arg0: 0,
            arg1: 0,
        };
        assert!(Command::from_packet(&invalid).is_none());
        invalid.tag = Command::TAG_START;
        assert_eq!(
            Command::from_packet(&invalid),
            Some(Command::Start {
                frame_interval_ms: 0
            })
        );
    }

    #[test]
    fn command_record_can_be_read_exactly_once() {
        use bytemuck::bytes_of;

        let mut ring = NativeRing::with_capacity(128);
        {
            let mut core = ring.core();
            let packet = Command::Start {
                frame_interval_ms: 16_000,
            }
            .to_packet();
            let mut grant = core
                .try_reserve_with_envelope(
                    Envelope::new(COMMAND_TAG, COMMAND_VERSION),
                    core::mem::size_of::<CommandPacket>() as u32,
                )
                .expect("reserve command slot");
            let bytes = bytes_of(&packet);
            let payload = grant.payload();
            payload[..bytes.len()].copy_from_slice(bytes);
            grant.commit(bytes.len() as u32);
        }

        {
            let mut core = ring.core();
            let (_env, slice, advance) = core.try_read_slice().expect("first record present");
            assert_eq!(slice.len(), core::mem::size_of::<CommandPacket>());
            advance(&mut core);
            assert!(core.try_read_slice().is_none());
        }
    }
}

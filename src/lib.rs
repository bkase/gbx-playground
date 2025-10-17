//! Zero-copy ring buffer for SharedArrayBuffer.
//!
//! This module provides WebAssembly-based producer and consumer for a lock-free ring buffer
//! that uses SharedArrayBuffer for high-performance data transfer between
//! JavaScript and WebAssembly with atomic operations.

mod core;
pub use core::{BUFFER_SIZE, CONTROL_BLOCK_SIZE, HEAD_OFFSET, TAIL_OFFSET};

#[cfg(target_arch = "wasm32")]
mod bootstrap;
#[cfg(target_arch = "wasm32")]
pub use bootstrap::{initialize, run_consumer_worker, run_producer_worker};

use rkyv::{Archive, Deserialize, Serialize};

// ---- Shared model stays unchanged ----
/// A simple message struct with two integers.
#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
#[rkyv(compare(PartialEq), derive(Debug))]
pub struct Message {
    /// First integer field
    pub x: i32,
    /// Second integer field
    pub y: i32,
}

// ===== WASM bindings kept, but isolated behind cfg =====
#[cfg(target_arch = "wasm32")]
mod wasm_adapters {
    use super::*;
    use crate::core::{Bytes, Control, RingCore};
    use wasm_bindgen::prelude::*;

    // Static ring buffer in WASM linear memory
    // This allows true zero-copy slice access!
    #[repr(C, align(8))]
    struct WasmRingBuffer {
        control: [std::sync::atomic::AtomicU32; 2], // head, tail
        data: [u8; BUFFER_SIZE as usize],
    }

    // Global static ring buffer - lives in WASM linear memory
    static mut WASM_RING_BUFFER: Option<*mut WasmRingBuffer> = None;

    /// Initialize the ring buffer in WASM linear memory.
    /// This must be called once before creating any producers/consumers.
    /// Returns the address of the allocated buffer so it can be shared with workers.
    #[wasm_bindgen]
    pub fn init_wasm_ring_buffer() -> u32 {
        unsafe {
            // Check if already initialized using addr_of!
            if let Some(ptr) = WASM_RING_BUFFER {
                if !ptr.is_null() {
                    // Already initialized, return existing address
                    return ptr as u32;
                }
            }

            // Allocate ring buffer in WASM heap (which is in linear memory)
            let layout = std::alloc::Layout::new::<WasmRingBuffer>();
            let ptr = std::alloc::alloc_zeroed(layout) as *mut WasmRingBuffer;
            if ptr.is_null() {
                panic!("Failed to allocate ring buffer");
            }
            WASM_RING_BUFFER = Some(ptr);
            web_sys::console::log_1(
                &format!("Ring buffer allocated at address: 0x{:x}", ptr as u32).into(),
            );
            ptr as u32
        }
    }

    /// Set the ring buffer pointer to an existing address.
    /// This is used by workers to point to the buffer allocated by the main thread.
    #[wasm_bindgen]
    pub fn set_wasm_ring_buffer_ptr(addr: u32) {
        unsafe {
            WASM_RING_BUFFER = Some(addr as *mut WasmRingBuffer);
            web_sys::console::log_1(&format!("Ring buffer pointer set to: 0x{:x}", addr).into());
        }
    }

    struct JsControl;

    impl Control for JsControl {
        #[inline]
        fn load_head(&self) -> u32 {
            unsafe {
                let rb = WASM_RING_BUFFER.unwrap();
                (*rb).control[0].load(std::sync::atomic::Ordering::SeqCst)
            }
        }
        #[inline]
        fn load_tail(&self) -> u32 {
            unsafe {
                let rb = WASM_RING_BUFFER.unwrap();
                (*rb).control[1].load(std::sync::atomic::Ordering::SeqCst)
            }
        }
        #[inline]
        fn store_head(&self, v: u32) {
            unsafe {
                let rb = WASM_RING_BUFFER.unwrap();
                (*rb).control[0].store(v, std::sync::atomic::Ordering::SeqCst);
            }
        }
        #[inline]
        fn store_tail(&self, v: u32) {
            unsafe {
                let rb = WASM_RING_BUFFER.unwrap();
                (*rb).control[1].store(v, std::sync::atomic::Ordering::SeqCst);
            }
        }
        #[inline]
        fn wait_tail_eq_timeout(&self, expected: u32, timeout_ms: u64) -> bool {
            // Use atomic-wait on WASM atomics
            unsafe {
                let rb = WASM_RING_BUFFER.unwrap();
                let _tail_ptr =
                    &(*rb).control[1] as *const std::sync::atomic::AtomicU32 as *const u32;

                // JS Atomics.wait on WASM memory
                let start = js_sys::Date::now();
                while self.load_tail() == expected {
                    let elapsed = (js_sys::Date::now() - start) as u64;
                    if elapsed >= timeout_ms {
                        return self.load_tail() != expected;
                    }
                    // Brief spin
                    for _ in 0..100 {
                        std::hint::spin_loop();
                    }
                }
                true
            }
        }
        #[inline]
        fn notify_tail(&self) {
            // In WASM, we don't have native futex, so this is a no-op
            // Workers will poll via spin loop in wait_tail_eq_timeout
        }
        #[inline]
        fn notify_head(&self) {
            // No-op for WASM
        }
    }

    struct JsBytes;

    impl Bytes for JsBytes {
        #[inline]
        fn get(&self, idx: u32) -> u8 {
            unsafe {
                let rb = WASM_RING_BUFFER.unwrap();
                let rb_ref = &*rb;
                rb_ref.data[idx as usize]
            }
        }

        #[inline]
        fn set(&self, idx: u32, val: u8) {
            unsafe {
                let rb = WASM_RING_BUFFER.unwrap();
                let rb_ref = &mut *rb;
                rb_ref.data[idx as usize] = val;
            }
        }

        #[inline]
        fn get_slice(&self, idx: u32, len: u32) -> &[u8] {
            // TRUE zero-copy! Data is in WASM linear memory, so we can return a slice
            unsafe {
                let rb = WASM_RING_BUFFER.unwrap();
                let rb_ref = &*rb;
                &rb_ref.data[idx as usize..idx as usize + len as usize]
            }
        }

        #[inline]
        fn get_slice_mut(&mut self, idx: u32, len: u32) -> &mut [u8] {
            // TRUE zero-copy! Data is in WASM linear memory, so we can return a mutable slice
            unsafe {
                let rb = WASM_RING_BUFFER.unwrap();
                let rb_ref = &mut *rb;
                &mut rb_ref.data[idx as usize..idx as usize + len as usize]
            }
        }
    }

    /// A zero-copy ring buffer consumer that reads from WASM linear memory.
    ///
    /// This struct provides efficient, lock-free access to data written by a producer
    /// using atomic operations for synchronization.
    ///
    /// The ring buffer lives in WASM linear memory, enabling TRUE zero-copy slice access!
    #[wasm_bindgen]
    pub struct RingBufferConsumer {
        core: RingCore<JsControl, JsBytes>,
    }

    #[wasm_bindgen]
    impl RingBufferConsumer {
        /// Creates a new RingBufferConsumer.
        /// Requires init_wasm_ring_buffer() to be called first.
        ///
        /// # Returns
        /// A new RingBufferConsumer instance
        #[wasm_bindgen(constructor)]
        pub fn new() -> Result<RingBufferConsumer, JsValue> {
            #[cfg(feature = "console_error_panic_hook")]
            console_error_panic_hook::set_once();

            unsafe {
                if let Some(ptr) = WASM_RING_BUFFER {
                    if ptr.is_null() {
                        return Err(JsValue::from_str(
                            "init_wasm_ring_buffer() must be called first",
                        ));
                    }
                } else {
                    return Err(JsValue::from_str(
                        "init_wasm_ring_buffer() must be called first",
                    ));
                }
            }

            let core = RingCore::new(JsControl, JsBytes);

            Ok(Self { core })
        }

        /// Reads data as a UTF-8 string if available using zero-copy deserialization.
        ///
        /// # Returns
        /// - `Ok(Some(String))` if data was successfully read and decoded
        /// - `Ok(None)` if the buffer is empty or data wraps around ring boundary
        /// - `Err(JsValue)` if an error occurred
        pub fn read_string(&mut self) -> Result<Option<String>, JsValue> {
            if let Some((slice, advance)) = self.core.try_read_slice() {
                // Zero-copy: decode directly from ring buffer memory
                let s = std::str::from_utf8(slice)
                    .map_err(|e| JsValue::from_str(&format!("UTF-8: {}", e)))?
                    .to_string();
                advance(&mut self.core);
                Ok(Some(s))
            } else {
                Ok(None)
            }
        }

        /// Waits for data to become available in the buffer.
        ///
        /// # Arguments
        /// * `timeout_ms` - Timeout in milliseconds (use f64::INFINITY for no timeout)
        ///
        /// # Returns
        /// - `Ok(true)` if data became available
        /// - `Ok(false)` if timeout occurred
        /// - `Err(JsValue)` if an error occurred
        pub fn wait_for_data(&self, timeout_ms: f64) -> Result<bool, JsValue> {
            Ok(self.core.wait_for_data(timeout_ms as u64))
        }

        /// Infinite consume loop that runs entirely in WASM.
        ///
        /// This function will continuously wait for and process messages with a 5 second timeout
        /// on each wait. The callback is invoked for each message received.
        ///
        /// # Arguments
        /// * `callback` - JavaScript function to call with each message (takes a string)
        ///
        /// # Returns
        /// This function never returns normally - it runs forever or until an error occurs
        pub fn consume(&mut self, callback: &js_sys::Function) -> Result<(), JsValue> {
            loop {
                if self.core.wait_for_data(5000) {
                    while let Some(s) = self.read_string()? {
                        let _ = callback.call1(&JsValue::NULL, &JsValue::from_str(&s))?;
                    }
                }
            }
        }

        /// Infinite consume loop for Message structs that runs entirely in WASM.
        ///
        /// This function will continuously wait for and process Message structs with a 5 second timeout.
        /// The callback is invoked with x and y values for each message received.
        /// Uses TRUE ZERO-COPY deserialization directly from ring buffer memory.
        ///
        /// # Arguments
        /// * `callback` - JavaScript function to call with each message (takes two i32 arguments: x, y)
        ///
        /// # Returns
        /// This function never returns normally - it runs forever or until an error occurs
        pub fn consume_messages(&mut self, callback: &js_sys::Function) -> Result<(), JsValue> {
            loop {
                if self.core.wait_for_data(5000) {
                    // Zero-copy: access archived data directly in ring buffer memory
                    while let Some((slice, advance)) = self.core.try_read_slice() {
                        let archived =
                            unsafe { rkyv::access_unchecked::<super::ArchivedMessage>(slice) };
                        let m: super::Message =
                            rkyv::deserialize::<super::Message, rkyv::rancor::Error>(archived)
                                .map_err(|e| JsValue::from_str(&format!("rkyv: {}", e)))?;

                        // Advance head pointer after successful deserialization
                        advance(&mut self.core);

                        let _ = callback.call2(
                            &JsValue::NULL,
                            &JsValue::from(m.x),
                            &JsValue::from(m.y),
                        )?;
                    }
                }
            }
        }
    }

    /// A zero-copy ring buffer producer that writes to WASM linear memory.
    ///
    /// This struct provides efficient, lock-free write access to a ring buffer
    /// using atomic operations for synchronization.
    #[wasm_bindgen]
    pub struct RingBufferProducer {
        core: RingCore<JsControl, JsBytes>,
    }

    #[wasm_bindgen]
    impl RingBufferProducer {
        /// Creates a new RingBufferProducer.
        /// Requires init_wasm_ring_buffer() to be called first.
        ///
        /// # Returns
        /// A new RingBufferProducer instance
        #[wasm_bindgen(constructor)]
        pub fn new() -> Result<RingBufferProducer, JsValue> {
            unsafe {
                if let Some(ptr) = WASM_RING_BUFFER {
                    if ptr.is_null() {
                        return Err(JsValue::from_str(
                            "init_wasm_ring_buffer() must be called first",
                        ));
                    }
                } else {
                    return Err(JsValue::from_str(
                        "init_wasm_ring_buffer() must be called first",
                    ));
                }
            }

            let core = RingCore::new(JsControl, JsBytes);
            Ok(Self { core })
        }

        /// Writes a string to the ring buffer using zero-copy serialization.
        ///
        /// # Arguments
        /// * `s` - The string to write
        ///
        /// # Returns
        /// - `Ok(true)` if message was written successfully
        /// - `Ok(false)` if buffer is full or data would wrap around ring boundary
        /// - `Err(JsValue)` if an error occurred
        pub fn write_string(&mut self, s: &str) -> Result<bool, JsValue> {
            let bytes = s.as_bytes();
            let len = bytes.len() as u32;

            // Zero-copy: write directly into ring buffer memory
            let result = self.core.try_write_with(len, |dest| {
                dest[..bytes.len()].copy_from_slice(bytes);
                Some(bytes.len())
            });

            Ok(result)
        }

        /// Writes a Message to the ring buffer using TRUE zero-copy rkyv serialization.
        ///
        /// # Arguments
        /// * `x` - First field of the message
        /// * `y` - Second field of the message
        ///
        /// # Returns
        /// - `Ok(true)` if message was written successfully
        /// - `Ok(false)` if buffer is full or data would wrap around ring boundary
        /// - `Err(JsValue)` if an error occurred
        fn write_message_internal(&mut self, x: i32, y: i32) -> Result<bool, JsValue> {
            let m = super::Message { x, y };

            let max_size = ::core::mem::size_of::<super::ArchivedMessage>() as u32;
            let mut serialization_error: Option<rkyv::rancor::Error> = None;

            let result = self.core.try_write_with(max_size, |dest| {
                match rkyv::api::high::to_bytes_in::<_, rkyv::rancor::Error>(
                    &m,
                    rkyv::ser::writer::Buffer::from(dest),
                ) {
                    Ok(buffer) => {
                        let len = buffer.len();
                        Some(len)
                    }
                    Err(err) => {
                        serialization_error = Some(err);
                        None
                    }
                }
            });

            if let Some(err) = serialization_error {
                return Err(JsValue::from_str(&format!("rkyv: {}", err)));
            }

            Ok(result)
        }

        /// Infinite produce loop that runs entirely in WASM.
        ///
        /// This function will continuously generate and write messages.
        ///
        /// # Arguments
        /// * `generator` - JavaScript function that returns the next message to send (takes message count)
        /// * `interval_ms` - Time to wait between messages in milliseconds
        ///
        /// # Returns
        /// This function never returns normally - it runs forever or until an error occurs
        pub fn produce(
            &mut self,
            generator: &js_sys::Function,
            interval_ms: f64,
        ) -> Result<(), JsValue> {
            let mut n = 0u32;
            loop {
                let v = generator.call1(&JsValue::NULL, &JsValue::from(n))?;
                let s = v
                    .as_string()
                    .ok_or_else(|| JsValue::from_str("generator must return a string"))?;
                if self.write_string(&s)? {
                    n += 1;
                }
                let start = js_sys::Date::now();
                while js_sys::Date::now() - start < interval_ms {}
            }
        }

        /// Infinite produce loop for Message structs that runs entirely in WASM.
        ///
        /// This function will continuously generate and write Message structs.
        ///
        /// # Arguments
        /// * `generator` - JavaScript function that returns x and y values (takes message count, returns {x, y})
        /// * `interval_ms` - Time to wait between messages in milliseconds
        ///
        /// # Returns
        /// This function never returns normally - it runs forever or until an error occurs
        pub fn produce_messages(
            &mut self,
            generator: &js_sys::Function,
            interval_ms: f64,
        ) -> Result<(), JsValue> {
            let mut n = 0u32;
            loop {
                let v = generator.call1(&JsValue::NULL, &JsValue::from(n))?;
                let x = js_sys::Reflect::get(&v, &JsValue::from_str("x"))?
                    .as_f64()
                    .ok_or("x must be number")? as i32;
                let y = js_sys::Reflect::get(&v, &JsValue::from_str("y"))?
                    .as_f64()
                    .ok_or("y must be number")? as i32;
                if self.write_message_internal(x, y)? {
                    n += 1;
                }
                let start = js_sys::Date::now();
                while js_sys::Date::now() - start < interval_ms {}
            }
        }
    }
}

// Re-export the same JS types when compiling for wasm so your JS imports don't change.
#[cfg(target_arch = "wasm32")]
pub use wasm_adapters::{RingBufferConsumer, RingBufferProducer};

// When building native, there is no wasm_bindgen. That's fine; you'll use the native adapter below.
#[cfg(not(target_arch = "wasm32"))]
pub mod native;

//! Bootstrap module for initializing shared WASM memory and spawning workers from Rust.
//!
//! This module allows Rust/WASM to handle the entire initialization process,
//! minimizing JavaScript code to just loading the WASM module with shared memory.

use js_sys::{Object, Reflect};
use wasm_bindgen::prelude::*;
use web_sys::{Worker, WorkerOptions, WorkerType};

use crate::wasm_adapters::init_wasm_ring_buffer;

/// Initialize the shared WASM memory ring buffer and spawn workers.
///
/// This function initializes the ring buffer in WASM linear memory and spawns
/// both producer and consumer workers that share the same WASM memory.
///
/// # Returns
/// - `Ok(())` if initialization succeeded
/// - `Err(JsValue)` if any step failed
#[wasm_bindgen]
pub fn initialize() -> Result<(), JsValue> {
    #[cfg(feature = "console_error_panic_hook")]
    console_error_panic_hook::set_once();

    // Initialize the ring buffer in WASM linear memory
    init_wasm_ring_buffer();

    web_sys::console::log_1(&"Ring buffer initialized in WASM linear memory".into());

    // Create worker options with module type
    let opts = WorkerOptions::new();
    opts.set_type(WorkerType::Module);

    // Spawn workers (both use the same worker.js file)
    let producer_worker = Worker::new_with_options("worker.js", &opts)?;
    let consumer_worker = Worker::new_with_options("worker.js", &opts)?;

    // Create message object for producer with mode
    // Workers will init their own WASM instances with shared memory
    let producer_message = Object::new();
    Reflect::set(&producer_message, &"mode".into(), &"producer".into())?;

    // Create message object for consumer with mode
    let consumer_message = Object::new();
    Reflect::set(&consumer_message, &"mode".into(), &"consumer".into())?;

    // Post messages to both workers
    producer_worker.post_message(&producer_message)?;
    consumer_worker.post_message(&consumer_message)?;

    web_sys::console::log_1(&"Workers started with shared WASM memory".into());

    Ok(())
}

/// Producer worker entrypoint.
///
/// This function is called from a Web Worker and uses the shared WASM linear memory.
///
/// # Returns
/// This function never returns normally - it runs forever or until an error occurs
#[wasm_bindgen]
pub fn run_producer_worker() -> Result<(), JsValue> {
    #[cfg(feature = "console_error_panic_hook")]
    console_error_panic_hook::set_once();

    web_sys::console::log_1(&"Producer worker starting (Rust)...".into());

    // The buffer address was already set by set_wasm_ring_buffer_ptr() in JavaScript
    // Now we can safely create the producer
    let mut producer = crate::RingBufferProducer::new()?;

    web_sys::console::log_1(&"Producer worker initialized".into());

    // Define generator function for Message structs
    let generator = Closure::wrap(Box::new(|count: u32| -> JsValue {
        let x = count as i32;
        let y = (count * 2) as i32;
        web_sys::console::log_1(&format!("Produced: Message {{ x: {}, y: {} }}", x, y).into());

        let obj = Object::new();
        js_sys::Reflect::set(&obj, &"x".into(), &JsValue::from(x)).unwrap();
        js_sys::Reflect::set(&obj, &"y".into(), &JsValue::from(y)).unwrap();
        obj.into()
    }) as Box<dyn Fn(u32) -> JsValue>);

    // Run the infinite produce loop (500ms interval)
    producer.produce_messages(generator.as_ref().unchecked_ref(), 500.0)?;

    // Keep the closure alive
    generator.forget();

    Ok(())
}

/// Consumer worker entrypoint.
///
/// This function is called from a Web Worker and uses the shared WASM linear memory.
///
/// # Returns
/// This function never returns normally - it runs forever or until an error occurs
#[wasm_bindgen]
pub fn run_consumer_worker() -> Result<(), JsValue> {
    #[cfg(feature = "console_error_panic_hook")]
    console_error_panic_hook::set_once();

    web_sys::console::log_1(&"Consumer worker starting (Rust)...".into());

    // The buffer address was already set by set_wasm_ring_buffer_ptr() in JavaScript
    // Now we can safely create the consumer
    let mut consumer = crate::RingBufferConsumer::new()?;

    web_sys::console::log_1(&"Consumer worker initialized".into());

    // Define callback for Message structs
    let callback = Closure::wrap(Box::new(|x: i32, y: i32| {
        web_sys::console::log_1(
            &format!("Consumed by Rust: Message {{ x: {}, y: {} }}", x, y).into(),
        );
    }) as Box<dyn Fn(i32, i32)>);

    // Run the infinite consume loop
    consumer.consume_messages(callback.as_ref().unchecked_ref())?;

    // Keep the closure alive
    callback.forget();

    Ok(())
}

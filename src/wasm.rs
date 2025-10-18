//! WASM adapters exposing ring views and constructors to JavaScript.

#![cfg(target_arch = "wasm32")]

use crate::core::{
    Bytes, Control, Envelope, MsgRingHeader, RingCore, ALIGN, CONTROL_BLOCK_SIZE, HEAD_OFFSET,
    TAIL_OFFSET,
};
use crate::layout::{IndexRingLayout, MsgRingLayout, Region, SlotPoolLayout};
use crate::slot_pool::{SlotPoolAllocation, SlotPoolView};
use crate::{
    Command, CommandPacket, FrameEvent, COMMAND_TAG, COMMAND_VERSION, FRAME_EVENT_TAG,
    FRAME_EVENT_VERSION,
};
use bytemuck::{bytes_of, try_from_bytes};
use gloo_timers::callback::Interval;
use js_sys::{Object, Reflect};
use wasm_bindgen::prelude::*;

use core::arch::wasm32::{memory_atomic_notify, memory_atomic_wait32};
use core::convert::TryInto;
use core::sync::atomic::Ordering;
use std::cell::RefCell;
use std::rc::Rc;
use web_sys::{Worker, WorkerOptions, WorkerType};

/// Lightweight view over a ring living in shared WASM memory.
#[derive(Clone, Copy)]
pub struct WasmRingView {
    header_ptr: *mut MsgRingHeader,
    data_ptr: *mut u8,
    capacity: u32,
}

impl WasmRingView {
    /// Constructs a view from a layout descriptor.
    pub unsafe fn from_layout(layout: MsgRingLayout) -> Result<Self, JsValue> {
        let header_ptr = layout.header.offset as usize as *mut MsgRingHeader;
        let data_ptr = layout.data.offset as usize as *mut u8;
        if layout.header.length != CONTROL_BLOCK_SIZE {
            return Err(JsValue::from_str("invalid header length for ring layout"));
        }
        if layout.data.length != layout.capacity_bytes {
            return Err(JsValue::from_str("data length must match capacity"));
        }
        if layout.capacity_bytes == 0 || layout.capacity_bytes % ALIGN != 0 {
            return Err(JsValue::from_str("ring capacity must be 8-byte aligned"));
        }
        Ok(Self {
            header_ptr,
            data_ptr,
            capacity: layout.capacity_bytes,
        })
    }

    /// Returns the backing layout so the host can ship descriptors to workers.
    pub fn layout(&self) -> MsgRingLayout {
        MsgRingLayout {
            header: Region {
                offset: self.header_ptr as u32,
                length: CONTROL_BLOCK_SIZE,
            },
            data: Region {
                offset: self.data_ptr as u32,
                length: self.capacity,
            },
            capacity_bytes: self.capacity,
        }
    }

    #[inline]
    fn capacity(&self) -> u32 {
        self.capacity
    }

    #[inline]
    unsafe fn head(&self) -> &core::sync::atomic::AtomicU32 {
        &(*self.header_ptr).head_bytes
    }

    #[inline]
    unsafe fn tail(&self) -> &core::sync::atomic::AtomicU32 {
        &(*self.header_ptr).tail_bytes
    }

    #[inline]
    fn head_ptr(&self) -> *mut u32 {
        (self.header_ptr as usize + HEAD_OFFSET as usize) as *mut u32
    }

    #[inline]
    fn tail_ptr(&self) -> *mut u32 {
        (self.header_ptr as usize + TAIL_OFFSET as usize) as *mut u32
    }

    #[inline]
    fn data_ptr(&self) -> *mut u8 {
        self.data_ptr
    }
}

#[inline]
fn timeout_ns_from_ms(timeout_ms: u64) -> i64 {
    if timeout_ms == u64::MAX {
        -1
    } else {
        let ns = timeout_ms.saturating_mul(1_000_000);
        if ns > i64::MAX as u64 {
            i64::MAX
        } else {
            ns as i64
        }
    }
}

#[inline]
unsafe fn notify_one(ptr: *mut u32) {
    let _ = memory_atomic_notify(ptr.cast::<i32>(), 1);
}

const FRAME_EVENT_MAX_BYTES: u32 = 64;
const COMMAND_MAX_BYTES: u32 = 64;
const DEFAULT_FRAME_INTERVAL_MS: f32 = 16.0;

fn unpack_frame_event(slice: &[u8]) -> Option<FrameEvent> {
    const EXPECTED: usize = core::mem::size_of::<FrameEvent>();
    if slice.len() != EXPECTED {
        log_error(&format!(
            "frame event payload wrong size: have {}, expected {}",
            slice.len(),
            EXPECTED
        ));
        return None;
    }
    match try_from_bytes::<FrameEvent>(slice) {
        Ok(event) => {
            log_str(&format!(
                "worker: decoding frame event bytes {} -> slot {} frame {}",
                format_bytes(slice, 16),
                event.slot_idx,
                event.frame_id
            ));
            Some(*event)
        }
        Err(_) => {
            log_error("frame event payload failed alignment check");
            None
        }
    }
}

struct JsControl {
    view: WasmRingView,
}

impl JsControl {
    fn new(view: WasmRingView) -> Self {
        Self { view }
    }
}

impl Control for JsControl {
    #[inline]
    fn load_head(&self) -> u32 {
        unsafe { self.view.head().load(Ordering::SeqCst) }
    }

    #[inline]
    fn load_tail(&self) -> u32 {
        unsafe { self.view.tail().load(Ordering::SeqCst) }
    }

    #[inline]
    fn store_head(&self, v: u32) {
        unsafe {
            self.view.head().store(v, Ordering::SeqCst);
        }
    }

    #[inline]
    fn store_tail(&self, v: u32) {
        unsafe {
            self.view.tail().store(v, Ordering::SeqCst);
        }
    }

    #[inline]
    fn wait_tail_eq_timeout(&self, expected: u32, timeout_ms: u64) -> bool {
        let timeout_ns = timeout_ns_from_ms(timeout_ms);
        let result = unsafe {
            memory_atomic_wait32(
                self.view.tail_ptr().cast::<i32>(),
                expected as i32,
                timeout_ns,
            )
        };
        if result == 2 {
            false
        } else {
            self.load_tail() != expected
        }
    }

    #[inline]
    fn notify_tail(&self) {
        unsafe {
            notify_one(self.view.tail_ptr());
        }
    }

    #[inline]
    fn notify_head(&self) {
        unsafe {
            notify_one(self.view.head_ptr());
        }
    }
}

struct JsBytes {
    view: WasmRingView,
}

impl JsBytes {
    fn new(view: WasmRingView) -> Self {
        Self { view }
    }
}

impl Bytes for JsBytes {
    #[inline]
    fn get(&self, idx: u32) -> u8 {
        unsafe { *self.view.data_ptr().add(idx as usize) }
    }

    #[inline]
    fn set(&self, idx: u32, val: u8) {
        unsafe { *self.view.data_ptr().add(idx as usize) = val }
    }

    #[inline]
    fn get_slice(&self, idx: u32, len: u32) -> &[u8] {
        unsafe { core::slice::from_raw_parts(self.view.data_ptr().add(idx as usize), len as usize) }
    }

    #[inline]
    fn get_slice_mut(&mut self, idx: u32, len: u32) -> &mut [u8] {
        unsafe {
            core::slice::from_raw_parts_mut(self.view.data_ptr().add(idx as usize), len as usize)
        }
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

unsafe fn allocate_ring(capacity: u32) -> Result<WasmRingView, JsValue> {
    use std::alloc::{alloc_zeroed, Layout};

    let aligned = align_capacity(capacity);
    let total = CONTROL_BLOCK_SIZE
        .checked_add(aligned)
        .ok_or_else(|| JsValue::from_str("capacity overflow"))?;

    let layout = Layout::from_size_align(total as usize, ALIGN as usize)
        .map_err(|_| JsValue::from_str("invalid ring layout"))?;

    let ptr = alloc_zeroed(layout);
    if ptr.is_null() {
        return Err(JsValue::from_str("ring allocation failed"));
    }

    let header_ptr = ptr as *mut MsgRingHeader;
    header_ptr.write(MsgRingHeader::new(aligned));
    let data_ptr = ptr.add(CONTROL_BLOCK_SIZE as usize);

    Ok(WasmRingView {
        header_ptr,
        data_ptr,
        capacity: aligned,
    })
}

fn msg_ring_layout_to_js(layout: MsgRingLayout) -> Result<JsValue, JsValue> {
    let obj = Object::new();
    let header = Object::new();
    let data = Object::new();

    Reflect::set(
        &header,
        &"offset".into(),
        &JsValue::from(layout.header.offset),
    )?;
    Reflect::set(
        &header,
        &"length".into(),
        &JsValue::from(layout.header.length),
    )?;
    Reflect::set(&data, &"offset".into(), &JsValue::from(layout.data.offset))?;
    Reflect::set(&data, &"length".into(), &JsValue::from(layout.data.length))?;

    Reflect::set(&obj, &"header".into(), &header)?;
    Reflect::set(&obj, &"data".into(), &data)?;
    Reflect::set(
        &obj,
        &"capacityBytes".into(),
        &JsValue::from(layout.capacity_bytes),
    )?;

    Ok(obj.into())
}

fn msg_ring_layout_from_js(value: &JsValue) -> Result<MsgRingLayout, JsValue> {
    fn get_region(value: &JsValue, field: &str) -> Result<Region, JsValue> {
        let region = Reflect::get(value, &JsValue::from_str(field))?;
        let offset = Reflect::get(&region, &JsValue::from_str("offset"))?
            .as_f64()
            .ok_or_else(|| JsValue::from_str("region.offset must be a number"))?
            as u32;
        let length = Reflect::get(&region, &JsValue::from_str("length"))?
            .as_f64()
            .ok_or_else(|| JsValue::from_str("region.length must be a number"))?
            as u32;
        Ok(Region { offset, length })
    }

    let header = get_region(value, "header")?;
    let data = get_region(value, "data")?;
    let capacity = Reflect::get(value, &JsValue::from_str("capacityBytes"))?
        .as_f64()
        .ok_or_else(|| JsValue::from_str("capacityBytes must be a number"))?
        as u32;

    Ok(MsgRingLayout {
        header,
        data,
        capacity_bytes: capacity,
    })
}

fn index_ring_layout_to_js(layout: IndexRingLayout) -> Result<JsValue, JsValue> {
    let obj = Object::new();
    let header = Object::new();
    let entries = Object::new();

    Reflect::set(
        &header,
        &"offset".into(),
        &JsValue::from(layout.header.offset),
    )?;
    Reflect::set(
        &header,
        &"length".into(),
        &JsValue::from(layout.header.length),
    )?;
    Reflect::set(
        &entries,
        &"offset".into(),
        &JsValue::from(layout.entries.offset),
    )?;
    Reflect::set(
        &entries,
        &"length".into(),
        &JsValue::from(layout.entries.length),
    )?;

    Reflect::set(&obj, &"header".into(), &header)?;
    Reflect::set(&obj, &"entries".into(), &entries)?;
    Reflect::set(&obj, &"capacity".into(), &JsValue::from(layout.capacity))?;
    Ok(obj.into())
}

fn index_ring_layout_from_js(value: &JsValue) -> Result<IndexRingLayout, JsValue> {
    fn region(value: &JsValue, field: &str) -> Result<Region, JsValue> {
        let region = Reflect::get(value, &JsValue::from_str(field))?;
        let offset = Reflect::get(&region, &JsValue::from_str("offset"))?
            .as_f64()
            .ok_or_else(|| JsValue::from_str("region.offset must be a number"))?
            as u32;
        let length = Reflect::get(&region, &JsValue::from_str("length"))?
            .as_f64()
            .ok_or_else(|| JsValue::from_str("region.length must be a number"))?
            as u32;
        Ok(Region { offset, length })
    }

    let header = region(value, "header")?;
    let entries = region(value, "entries")?;
    let capacity = Reflect::get(value, &JsValue::from_str("capacity"))?
        .as_f64()
        .ok_or_else(|| JsValue::from_str("capacity must be a number"))? as u32;

    Ok(IndexRingLayout {
        header,
        entries,
        capacity,
    })
}

fn slot_pool_layout_to_js(layout: SlotPoolLayout) -> Result<JsValue, JsValue> {
    let obj = Object::new();
    let slots = Object::new();

    Reflect::set(
        &slots,
        &"offset".into(),
        &JsValue::from(layout.slots.offset),
    )?;
    Reflect::set(
        &slots,
        &"length".into(),
        &JsValue::from(layout.slots.length),
    )?;

    Reflect::set(&obj, &"slots".into(), &slots)?;
    Reflect::set(&obj, &"slotSize".into(), &JsValue::from(layout.slot_size))?;
    Reflect::set(&obj, &"slotCount".into(), &JsValue::from(layout.slot_count))?;
    Reflect::set(&obj, &"free".into(), &index_ring_layout_to_js(layout.free)?)?;
    Reflect::set(
        &obj,
        &"ready".into(),
        &index_ring_layout_to_js(layout.ready)?,
    )?;
    Ok(obj.into())
}

fn slot_pool_layout_from_js(value: &JsValue) -> Result<SlotPoolLayout, JsValue> {
    let slots = Reflect::get(value, &JsValue::from_str("slots"))?;
    let slot_offset = Reflect::get(&slots, &JsValue::from_str("offset"))?
        .as_f64()
        .ok_or_else(|| JsValue::from_str("slots.offset must be a number"))?
        as u32;
    let slot_length = Reflect::get(&slots, &JsValue::from_str("length"))?
        .as_f64()
        .ok_or_else(|| JsValue::from_str("slots.length must be a number"))?
        as u32;
    let slot_size = Reflect::get(value, &JsValue::from_str("slotSize"))?
        .as_f64()
        .ok_or_else(|| JsValue::from_str("slotSize must be a number"))? as u32;
    let slot_count = Reflect::get(value, &JsValue::from_str("slotCount"))?
        .as_f64()
        .ok_or_else(|| JsValue::from_str("slotCount must be a number"))?
        as u32;
    let free = index_ring_layout_from_js(&Reflect::get(value, &JsValue::from_str("free"))?)?;
    let ready = index_ring_layout_from_js(&Reflect::get(value, &JsValue::from_str("ready"))?)?;

    Ok(SlotPoolLayout {
        slots: Region {
            offset: slot_offset,
            length: slot_length,
        },
        slot_size,
        slot_count,
        free,
        ready,
    })
}

/// Opaque handle that wraps a ring view.
#[wasm_bindgen]
pub struct RingHandle {
    view: WasmRingView,
}

#[wasm_bindgen]
impl RingHandle {
    /// Allocates a new ring in shared linear memory and returns its handle.
    #[wasm_bindgen(constructor)]
    pub fn new(capacity_bytes: u32) -> Result<RingHandle, JsValue> {
        unsafe { allocate_ring(capacity_bytes).map(|view| RingHandle { view }) }
    }

    /// Rebuilds a ring handle from a JS layout descriptor.
    #[wasm_bindgen(js_name = "fromLayout")]
    pub fn from_layout(layout: &JsValue) -> Result<RingHandle, JsValue> {
        let layout = msg_ring_layout_from_js(layout)?;
        unsafe { WasmRingView::from_layout(layout).map(|view| RingHandle { view }) }
    }

    /// Returns the ring layout as a JS object `{header:{offset,length}, data:{...}, capacityBytes}`.
    pub fn layout(&self) -> Result<JsValue, JsValue> {
        msg_ring_layout_to_js(self.view.layout())
    }

    /// Returns the byte offset of the header within the shared memory.
    #[wasm_bindgen(getter, js_name = "headerOffset")]
    pub fn header_offset(&self) -> u32 {
        self.view.layout().header.offset
    }

    /// Returns the byte offset of the data region within the shared memory.
    #[wasm_bindgen(getter, js_name = "dataOffset")]
    pub fn data_offset(&self) -> u32 {
        self.view.layout().data.offset
    }

    /// Returns the payload capacity (bytes).
    #[wasm_bindgen(getter)]
    pub fn capacity(&self) -> u32 {
        self.view.capacity()
    }

    pub(crate) fn view(&self) -> WasmRingView {
        self.view
    }
}

fn make_core(view: WasmRingView) -> RingCore<JsControl, JsBytes> {
    RingCore::new(JsControl::new(view), JsBytes::new(view), view.capacity())
}

#[wasm_bindgen]
pub struct SlotPoolHandle {
    view: SlotPoolView,
}

#[wasm_bindgen]
impl SlotPoolHandle {
    #[wasm_bindgen(constructor)]
    pub fn new(slot_size: u32, slot_count: u32) -> SlotPoolHandle {
        let alloc = unsafe { SlotPoolAllocation::allocate(slot_size, slot_count) };
        SlotPoolHandle { view: alloc.view }
    }

    #[wasm_bindgen(js_name = "fromLayout")]
    pub fn from_layout(layout: &JsValue) -> Result<SlotPoolHandle, JsValue> {
        let layout = slot_pool_layout_from_js(layout)?;
        let view = unsafe { SlotPoolView::from_layout(layout) };
        Ok(SlotPoolHandle { view })
    }

    pub fn layout(&self) -> Result<JsValue, JsValue> {
        slot_pool_layout_to_js(self.view.layout())
    }

    #[wasm_bindgen(getter, js_name = "slotSize")]
    pub fn slot_size(&self) -> u32 {
        self.view.slot_size()
    }

    #[wasm_bindgen(getter, js_name = "slotCount")]
    pub fn slot_count(&self) -> u32 {
        self.view.slot_count()
    }

    pub fn acquire_free(&self) -> Option<u32> {
        self.view.try_acquire_free()
    }

    pub fn release_free(&self, slot_idx: u32) -> bool {
        self.view.release_free(slot_idx)
    }

    pub fn push_ready(&self, slot_idx: u32) -> bool {
        self.view.push_ready(slot_idx)
    }

    pub fn pop_ready(&self) -> Option<u32> {
        self.view.pop_ready()
    }

    pub fn slot_offset(&self, slot_idx: u32) -> Result<u32, JsValue> {
        if slot_idx >= self.view.slot_count() {
            return Err(JsValue::from_str("slot index out of range"));
        }
        Ok(self.view.slot_ptr(slot_idx) as u32)
    }

    #[allow(dead_code)]
    pub(crate) fn view(&self) -> SlotPoolView {
        self.view
    }
}

impl SlotPoolHandle {
    /// # Safety
    ///
    /// The caller must ensure that no mutable aliases to the slot exist while
    /// the returned slice is alive.
    pub(crate) unsafe fn slot_slice_bytes(&self, slot_idx: u32) -> &[u8] {
        self.view.slot_slice(slot_idx)
    }

    /// # Safety
    ///
    /// Callers must guarantee exclusive access to the slot payload for the
    /// lifetime of the returned slice.
    pub(crate) unsafe fn slot_slice_bytes_mut(&mut self, slot_idx: u32) -> &mut [u8] {
        self.view.slot_slice_mut(slot_idx)
    }
}

/// WASM producer backed by a ring view.
#[wasm_bindgen]
pub struct RingBufferProducer {
    core: RingCore<JsControl, JsBytes>,
}

#[wasm_bindgen]
impl RingBufferProducer {
    #[wasm_bindgen(constructor)]
    pub fn new(handle: &RingHandle) -> RingBufferProducer {
        let view = handle.view();
        RingBufferProducer {
            core: make_core(view),
        }
    }

    /// Reconstructs a producer from a JS layout descriptor.
    #[wasm_bindgen(js_name = "fromLayout")]
    pub fn from_layout(layout: &JsValue) -> Result<RingBufferProducer, JsValue> {
        let view = unsafe { WasmRingView::from_layout(msg_ring_layout_from_js(layout)?)? };
        Ok(RingBufferProducer {
            core: make_core(view),
        })
    }

    pub fn write_string(&mut self, value: &str) -> Result<bool, JsValue> {
        let bytes = value.as_bytes();
        let max_len = bytes.len() as u32;
        Ok(self.core.try_write_with(max_len, |dest| {
            if bytes.len() > dest.len() {
                return None;
            }
            dest[..bytes.len()].copy_from_slice(bytes);
            Some(bytes.len())
        }))
    }

    pub fn write_message(&mut self, tag: u8, ver: u8, payload: &[u8]) -> Result<bool, JsValue> {
        let need = payload.len() as u32;
        if let Some(mut grant) = self
            .core
            .try_reserve_with_envelope(Envelope::new(tag, ver), need)
        {
            grant.payload()[..payload.len()].copy_from_slice(payload);
            grant.commit(need);
            Ok(true)
        } else {
            Ok(false)
        }
    }

    pub(crate) fn try_emit_frame_event(&mut self, event: &FrameEvent) -> bool {
        if let Some(mut grant) = self.core.try_reserve_with_envelope(
            Envelope::new(FRAME_EVENT_TAG, FRAME_EVENT_VERSION),
            FRAME_EVENT_MAX_BYTES,
        ) {
            let payload = grant.payload();
            let bytes = bytes_of(event);
            if payload.len() < bytes.len() {
                grant.abort();
                return false;
            }
            payload[..bytes.len()].copy_from_slice(bytes);
            grant.commit(bytes.len() as u32);
            true
        } else {
            false
        }
    }

    pub(crate) fn try_emit_command(&mut self, command: &Command) -> bool {
        if let Some(mut grant) = self.core.try_reserve_with_envelope(
            Envelope::new(COMMAND_TAG, COMMAND_VERSION),
            COMMAND_MAX_BYTES,
        ) {
            let payload = grant.payload();
            let packet = command.to_packet();
            let bytes = bytes_of(&packet);
            if payload.len() < bytes.len() {
                grant.abort();
                return false;
            }
            payload[..bytes.len()].copy_from_slice(bytes);
            grant.commit(bytes.len() as u32);
            true
        } else {
            false
        }
    }
}

/// WASM consumer backed by a ring view.
#[wasm_bindgen]
pub struct RingBufferConsumer {
    core: RingCore<JsControl, JsBytes>,
}

#[wasm_bindgen]
impl RingBufferConsumer {
    #[wasm_bindgen(constructor)]
    pub fn new(handle: &RingHandle) -> RingBufferConsumer {
        let view = handle.view();
        RingBufferConsumer {
            core: make_core(view),
        }
    }

    #[wasm_bindgen(js_name = "fromLayout")]
    pub fn from_layout(layout: &JsValue) -> Result<RingBufferConsumer, JsValue> {
        let view = unsafe { WasmRingView::from_layout(msg_ring_layout_from_js(layout)?)? };
        Ok(RingBufferConsumer {
            core: make_core(view),
        })
    }

    pub fn read_string(&mut self) -> Result<Option<String>, JsValue> {
        if let Some((_env, slice, advance)) = self.core.try_read_slice() {
            let result = String::from_utf8(slice.to_vec())
                .map_err(|e| JsValue::from_str(&format!("utf8 error: {e}")))?;
            advance(&mut self.core);
            Ok(Some(result))
        } else {
            Ok(None)
        }
    }
}

struct MainContext {
    cmd: RingBufferProducer,
    evt: RingBufferConsumer,
    frame_pool: SlotPoolHandle,
    _worker: Worker,
    event_interval: Option<Interval>,
}

struct WorkerContext {
    cmd: RingBufferConsumer,
    evt: RingBufferProducer,
    frame_pool: SlotPoolHandle,
    running: bool,
    frame_id: u32,
    command_interval: Option<Interval>,
    frame_interval: Option<Interval>,
    frame_interval_ms: f32,
}

thread_local! {
    static MAIN_CONTEXT: RefCell<Option<Rc<RefCell<MainContext>>>> = RefCell::new(None);
}

thread_local! {
    static WORKER_CONTEXT: RefCell<Option<Rc<RefCell<WorkerContext>>>> = RefCell::new(None);
}

#[wasm_bindgen]
pub fn start_demo() -> Result<(), JsValue> {
    #[cfg(feature = "console_error_panic_hook")]
    console_error_panic_hook::set_once();

    let cmd_handle = RingHandle::new(32 * 1024)?;
    let evt_handle = RingHandle::new(512 * 1024)?;
    let frame_pool = SlotPoolHandle::new(128 * 1024, 8);

    let descriptor = build_worker_descriptor(
        cmd_handle.layout()?,
        evt_handle.layout()?,
        frame_pool.layout()?,
    )?;
    let message = build_worker_message(descriptor)?;
    let worker = spawn_worker(&message)?;

    log_str("Worker spawned, descriptor shared");

    let context = Rc::new(RefCell::new(MainContext {
        cmd: RingBufferProducer::new(&cmd_handle),
        evt: RingBufferConsumer::new(&evt_handle),
        frame_pool,
        _worker: worker,
        event_interval: None,
    }));

    MAIN_CONTEXT.with(|slot| {
        slot.borrow_mut().replace(context.clone());
    });

    start_event_loop(context.clone());
    let start_cmd = Command::Start {
        frame_interval_ms: (DEFAULT_FRAME_INTERVAL_MS * 1000.0) as u32,
    };
    send_command(&context, &start_cmd);
    log_str("Sent start command to worker");

    Ok(())
}

#[wasm_bindgen]
pub fn worker_main(descriptor: JsValue) -> Result<(), JsValue> {
    #[cfg(feature = "console_error_panic_hook")]
    console_error_panic_hook::set_once();

    let (cmd_layout, evt_layout, frame_layout, frame_interval_ms) =
        parse_worker_descriptor(&descriptor)?;

    let ctx = Rc::new(RefCell::new(WorkerContext {
        cmd: RingBufferConsumer::from_layout(&cmd_layout)?,
        evt: RingBufferProducer::from_layout(&evt_layout)?,
        frame_pool: SlotPoolHandle::from_layout(&frame_layout)?,
        running: false,
        frame_id: 0,
        command_interval: None,
        frame_interval: None,
        frame_interval_ms,
    }));

    WORKER_CONTEXT.with(|slot| {
        slot.borrow_mut().replace(ctx.clone());
    });

    start_command_loop(ctx);
    log_str("worker: worker initialized");
    Ok(())
}

fn start_event_loop(ctx: Rc<RefCell<MainContext>>) {
    let poll_ctx = ctx.clone();
    let interval = Interval::new(16, move || poll_main(&poll_ctx));
    ctx.borrow_mut().event_interval = Some(interval);
}

fn poll_main(ctx: &Rc<RefCell<MainContext>>) {
    let mut state = ctx.borrow_mut();

    while let Some((env, payload, advance)) = state.evt.core.try_read_slice() {
        if env.tag == FRAME_EVENT_TAG {
            log_str(&format!(
                "main: received event payload len {}",
                payload.len()
            ));
            if let Some(event) = unpack_frame_event(payload) {
                log_str(&format!(
                    "event slot {} frame {}",
                    event.slot_idx, event.frame_id
                ));
            }
        }
        advance(&mut state.evt.core);
    }

    let mut ready = Vec::new();
    while let Some(slot_idx) = state.frame_pool.pop_ready() {
        ready.push(slot_idx);
    }

    for slot_idx in ready {
        let (_frame_id, head) = unsafe { read_slot_head(&state.frame_pool, slot_idx) };
        log_str(&format!("frame {slot_idx} head bytes: {head}"));
        let _ = state.frame_pool.release_free(slot_idx);
    }
}

/// # Safety
///
/// Callers must ensure the slot index is valid and no other mutable references
/// to the slot are alive while the returned data is derived.
unsafe fn read_slot_head(pool: &SlotPoolHandle, slot_idx: u32) -> (u32, String) {
    let slice = pool.slot_slice_bytes(slot_idx);
    let head = format_head_bytes(slice);
    let frame_id = if slice.len() >= 4 {
        u32::from_le_bytes(slice[0..4].try_into().unwrap())
    } else {
        0
    };
    (frame_id, head)
}

fn start_command_loop(ctx: Rc<RefCell<WorkerContext>>) {
    let poll_ctx = ctx.clone();
    let interval = Interval::new(10, move || poll_worker_commands(&poll_ctx));
    ctx.borrow_mut().command_interval = Some(interval);
}

fn poll_worker_commands(ctx: &Rc<RefCell<WorkerContext>>) {
    let mut state = ctx.borrow_mut();
    let mut start = None;
    let mut stop = false;

    const COMMAND_PACKET_SIZE: usize = core::mem::size_of::<CommandPacket>();
    loop {
        let result = state.cmd.core.try_read_slice();
        if result.is_none() {
            break;
        }
        let (_env, slice, advance) = result.unwrap();
        log_str(&format!(
            "worker: command payload len {} bytes: {}",
            slice.len(),
            format_bytes(slice, 16)
        ));
        if slice.len() != COMMAND_PACKET_SIZE {
            log_error(&format!(
                "command payload wrong size: have {}, expected {}",
                slice.len(),
                COMMAND_PACKET_SIZE
            ));
            advance(&mut state.cmd.core);
            continue;
        }
        match try_from_bytes::<CommandPacket>(slice)
            .ok()
            .and_then(Command::from_packet)
        {
            Some(Command::Start { frame_interval_ms }) => {
                let ms = (frame_interval_ms as f32) / 1000.0;
                start = Some(ms);
                log_str(&format!(
                    "worker: decoded start command micros={} ms={}",
                    frame_interval_ms, ms
                ));
            }
            Some(Command::Stop) => {
                stop = true;
            }
            None => log_error("unknown command tag in payload"),
        }
        advance(&mut state.cmd.core);
        log_str("worker: command advanced");
    }
    log_str("worker: finished draining command ring");
    log_str(&format!(
        "worker: command loop result start={:?} stop={}",
        start, stop
    ));
    if let Some(interval) = start {
        log_str(&format!("worker: start command with interval {interval}"));
        state.frame_interval_ms = interval;
    }

    let should_start = start.is_some();
    let should_stop = stop;

    drop(state);

    if should_start {
        start_frames(ctx.clone());
    }
    if should_stop {
        stop_frames(ctx.clone());
    }
}

fn start_frames(ctx: Rc<RefCell<WorkerContext>>) {
    let mut state = ctx.borrow_mut();
    if state.running {
        return;
    }
    state.running = true;
    log_str("worker: starting frame production");
    let frame_ctx = ctx.clone();
    let interval_ms = state.frame_interval_ms.max(1.0).round() as u32;
    let interval = Interval::new(interval_ms, move || produce_frame(&frame_ctx));
    state.frame_interval = Some(interval);
    log_str("worker: start command acknowledged");
}

fn stop_frames(ctx: Rc<RefCell<WorkerContext>>) {
    let mut state = ctx.borrow_mut();
    if !state.running {
        return;
    }
    state.running = false;
    if let Some(interval) = state.frame_interval.take() {
        drop(interval);
    }
    log_str("worker: stop command acknowledged");
}

fn produce_frame(ctx: &Rc<RefCell<WorkerContext>>) {
    let mut state = ctx.borrow_mut();
    if !state.running {
        return;
    }

    if let Some(slot_idx) = state.frame_pool.acquire_free() {
        let frame_id = state.frame_id;
        let mut keep_slot_ready = false;
        log_str(&format!(
            "worker: producing frame {frame_id} into slot {slot_idx}"
        ));
        // SAFETY: the slot index was freshly acquired from the free ring, so we
        // hold exclusive access until it is pushed to the ready ring or
        // released back to the free ring.
        unsafe {
            let buffer = state.frame_pool.slot_slice_bytes_mut(slot_idx);
            fill_frame_buffer(buffer, frame_id);
        }

        if state.frame_pool.push_ready(slot_idx) {
            keep_slot_ready = true;
            let event = FrameEvent { slot_idx, frame_id };
            if !state.evt.try_emit_frame_event(&event) {
                log_str("event ring full; dropping frame event");
            }
        }

        state.frame_id = frame_id.wrapping_add(1);

        if !keep_slot_ready {
            let _ = state.frame_pool.release_free(slot_idx);
        }
    }
}

fn fill_frame_buffer(buffer: &mut [u8], frame_id: u32) {
    buffer.fill(0);
    let id_bytes = frame_id.to_le_bytes();
    if buffer.len() >= 4 {
        buffer[..4].copy_from_slice(&id_bytes);
    }
    for (idx, byte) in buffer.iter_mut().enumerate().skip(4).take(4) {
        *byte = (frame_id.wrapping_add(idx as u32)) as u8;
    }
}

fn send_command(ctx: &Rc<RefCell<MainContext>>, command: &Command) {
    for _ in 0..32 {
        let success = {
            let mut state = ctx.borrow_mut();
            state.cmd.try_emit_command(command)
        };
        if success {
            return;
        }
    }
    log_error("command ring full; unable to send command");
}

fn build_worker_descriptor(
    cmd_layout: JsValue,
    evt_layout: JsValue,
    frame_layout: JsValue,
) -> Result<JsValue, JsValue> {
    let descriptor = Object::new();
    Reflect::set(&descriptor, &"cmdRing".into(), &cmd_layout)?;
    Reflect::set(&descriptor, &"evtRing".into(), &evt_layout)?;
    Reflect::set(&descriptor, &"framePool".into(), &frame_layout)?;
    Reflect::set(
        &descriptor,
        &"frameIntervalMs".into(),
        &JsValue::from_f64(DEFAULT_FRAME_INTERVAL_MS as f64),
    )?;
    Ok(descriptor.into())
}

fn build_worker_message(descriptor: JsValue) -> Result<JsValue, JsValue> {
    let message = Object::new();
    let memory = wasm_bindgen::memory();
    Reflect::set(&message, &"memory".into(), &memory)?;
    Reflect::set(&message, &"descriptor".into(), &descriptor)?;
    Ok(message.into())
}

fn spawn_worker(message: &JsValue) -> Result<Worker, JsValue> {
    let options = WorkerOptions::new();
    options.set_type(WorkerType::Module);
    let worker = Worker::new_with_options("worker.js", &options)?;
    worker.post_message(message)?;
    Ok(worker)
}

fn parse_worker_descriptor(
    descriptor: &JsValue,
) -> Result<(JsValue, JsValue, JsValue, f32), JsValue> {
    let cmd = Reflect::get(descriptor, &"cmdRing".into())?;
    let evt = Reflect::get(descriptor, &"evtRing".into())?;
    let frame = Reflect::get(descriptor, &"framePool".into())?;
    let interval = Reflect::get(descriptor, &"frameIntervalMs".into())?
        .as_f64()
        .unwrap_or(DEFAULT_FRAME_INTERVAL_MS as f64);
    Ok((cmd, evt, frame, interval as f32))
}

fn format_head_bytes(slice: &[u8]) -> String {
    slice
        .iter()
        .take(8)
        .map(|byte| format!("{:02x}", byte))
        .collect::<Vec<_>>()
        .join(" ")
}

fn log_str(message: &str) {
    web_sys::console::log_1(&JsValue::from_str(message));
}

fn log_error(message: &str) {
    web_sys::console::error_1(&JsValue::from_str(message));
}

fn format_bytes(slice: &[u8], limit: usize) -> String {
    use std::fmt::Write;

    let mut out = String::new();
    for (idx, byte) in slice.iter().take(limit).enumerate() {
        if idx > 0 {
            out.push(' ');
        }
        let _ = write!(&mut out, "{:02x}", byte);
    }
    if slice.len() > limit {
        out.push_str(" …");
    }
    out
}

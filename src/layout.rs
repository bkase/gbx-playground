//! WASM layout descriptors shared with the host.

/// Byte-range descriptor within the shared linear memory.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Region {
    pub offset: u32,
    pub length: u32,
}

/// Layout metadata for a message ring.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MsgRingLayout {
    pub header: Region,
    pub data: Region,
    pub capacity_bytes: u32,
}

/// Layout metadata for an index ring (used by slot pools).
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IndexRingLayout {
    pub header: Region,
    pub entries: Region,
    pub capacity: u32,
}

/// Layout metadata for a slot pool.
#[repr(C)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SlotPoolLayout {
    pub slots: Region,
    pub slot_size: u32,
    pub slot_count: u32,
    pub free: IndexRingLayout,
    pub ready: IndexRingLayout,
}

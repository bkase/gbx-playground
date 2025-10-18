#![cfg_attr(target_arch = "wasm32", feature(stdarch_wasm_atomic_wait))]
//! Shared entry point for the SAB ring playground.

mod core;
mod layout;
mod slot_pool;

pub use core::{
    Envelope, MsgRingHeader, ProducerGrant, RingCore, ALIGN, CONTROL_BLOCK_SIZE, ENVELOPE_LEN,
    HEAD_OFFSET, SENTINEL, SLEEP_OFFSET, TAIL_OFFSET,
};
pub use layout::{IndexRingLayout, MsgRingLayout, Region, SlotPoolLayout};
pub use slot_pool::{SlotPoolAllocation, SlotPoolView};

#[cfg(target_arch = "wasm32")]
mod wasm;
#[cfg(target_arch = "wasm32")]
pub use wasm::{
    start_demo, worker_main, RingBufferConsumer, RingBufferProducer, RingHandle, SlotPoolHandle,
};

#[cfg(not(target_arch = "wasm32"))]
pub mod native;

use bytemuck::{Pod, Zeroable};

/// Demo message type exchanged across the ring in the playground.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Message {
    pub x: i32,
    pub y: i32,
}

/// Event emitted on the transport event ring when a frame slot becomes ready.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, Pod, Zeroable, PartialEq, Eq)]
pub struct FrameEvent {
    pub slot_idx: u32,
    pub frame_id: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Command {
    Start { frame_interval_ms: u32 },
    Stop,
}

#[repr(C)]
#[derive(Clone, Copy, Debug, Default, Pod, Zeroable, PartialEq, Eq)]
pub struct CommandPacket {
    pub tag: u32,
    pub arg0: u32,
    pub arg1: u32,
}

pub const FRAME_EVENT_TAG: u8 = 0x01;
pub const FRAME_EVENT_VERSION: u8 = 1;
pub const COMMAND_TAG: u8 = 0x10;
pub const COMMAND_VERSION: u8 = 1;

impl Command {
    pub const TAG_START: u32 = 0;
    pub const TAG_STOP: u32 = 1;

    pub fn to_packet(&self) -> CommandPacket {
        match *self {
            Command::Start { frame_interval_ms } => CommandPacket {
                tag: Self::TAG_START,
                arg0: frame_interval_ms,
                arg1: 0,
            },
            Command::Stop => CommandPacket {
                tag: Self::TAG_STOP,
                arg0: 0,
                arg1: 0,
            },
        }
    }

    pub fn from_packet(packet: &CommandPacket) -> Option<Self> {
        match packet.tag {
            Self::TAG_START => Some(Command::Start {
                frame_interval_ms: packet.arg0,
            }),
            Self::TAG_STOP => Some(Command::Stop),
            _ => None,
        }
    }
}

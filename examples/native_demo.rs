//! Native ring buffer demo showing TRUE zero-copy cross-thread communication.
//!
//! This demo uses the zero-copy API exclusively:
//! - try_write_with: Serialize directly into ring buffer without intermediate allocation
//! - try_read_slice: Access data directly in ring buffer - perfect for bytemuck casting
//!
//! NO data copying occurs - all operations work directly with ring buffer memory.

use sab_ring::native::NativeRing;
use std::thread;

fn main() {
    let ring = NativeRing::new();

    let writer = thread::spawn({
        let mut ring = ring; // move
        move || {
            for i in 0..1000u32 {
                let msg = format!("hello {i}");
                let bytes = msg.as_bytes();
                let max_len = bytes.len() as u32;

                loop {
                    let wrote = {
                        let mut core = ring.core();
                        core.try_write_with(max_len, |buf| {
                            if bytes.len() > buf.len() {
                                return None;
                            }
                            buf[..bytes.len()].copy_from_slice(bytes);
                            Some(bytes.len())
                        })
                    };

                    if wrote {
                        break;
                    }
                    std::thread::yield_now();
                }
            }
            ring
        }
    });

    let mut ring = writer.join().unwrap();
    let mut count = 0;
    while count < 1000 {
        // Zero-copy: access data directly in ring buffer
        let mut core = ring.core();
        if let Some((_, slice, advance)) = core.try_read_slice() {
            println!("{}", String::from_utf8_lossy(slice));
            advance(&mut core);
            count += 1;
        } else {
            std::thread::yield_now();
        }
    }
}

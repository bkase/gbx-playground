# Zero-Copy JavaScript-Rust-WASM SharedArrayBuffer Demo

This demo showcases high-performance data transfer between JavaScript and WebAssembly using SharedArrayBuffer and Atomics for zero-copy communication.

## Requirements

- Modern browser with SharedArrayBuffer + Atomics (requires COOP/COEP headers)
- Node.js 18+ (development server & tooling)
- Rust 1.77+ with `wasm32-unknown-unknown` target
- `wasm-pack` (for packaging) and `devenv` (optional, for tasks)

## Running the Demo

### Using devenv tasks (recommended):

```bash
# Build WASM module and start server in one command
devenv tasks run demo:dev
```

Or run separately:

```bash
# Build WASM module
devenv tasks run demo:build

# Start development server
devenv tasks run demo:serve
```

### Manual method:

```bash
# Build WASM module
wasm-pack build --target web

# Start server
node server.js
```

Then open http://localhost:8080 in your browser and check the console for output.

## Transport Topology (High-Level)

```text
┌─────────────┐        Shared SAB         ┌──────────────┐
│ Main Thread │ ─────── descriptor ─────▶ │ Worker Thread│
│ (JavaScript)│ ◀────── events (ring) ─── │  (JavaScript)│
└─────┬───────┘                          └──────┬───────┘
      │                                          │
      │ builds `RingHandle` + `SlotPoolHandle`   │ reconstructs views from
      │ and posts layouts + memory handle        │ descriptor; drives WASM
      ▼                                          ▼
┌────────────────────────────────────────────────────────┐
│                 WebAssembly (Rust)                     │
│   ┌───────────────┐            ┌────────────────────┐  │
│   │ Cmd Ring (SPSC)│ commands  │ Event Ring (SPSC)  │  │
│   └──────┬────────┘            └───────┬───────────┘  │
│          │                             │              │
│   ┌──────▼────────┐            ┌───────▼────────┐     │
│   │   Slot Pool   │ payloads   │   Slot Pool    │     │
│   │ (frames data) │◀──────────▶│ (free/ready)   │     │
│   └───────────────┘            └────────────────┘     │
└────────────────────────────────────────────────────────┘
```

The main thread owns the SharedArrayBuffer. Instead of a single global ring, we now cut the buffer into **views** described by lightweight layout structs. JavaScript hands these descriptors to workers, which reconstruct Rust-side `RingCore` and `SlotPoolView` types for zero-copy access.

### Message Ring Layout

```text
Offset
0x00  [ MsgRingHeader (32 B, 8-byte aligned) ]
      ├─ capacity_bytes
      ├─ head_bytes (AtomicU32)
      ├─ tail_bytes (AtomicU32)
      └─ sleep_seq  (AtomicU32)
0x20  [ Data Region (capacity_bytes, 8-byte aligned) ]
      ┌──────────────────────────────────────────────────────┐
      │ Record (aligned to 8 bytes):                         │
      │  u32 total_len                                       │
      │  u8  tag | u8 ver | u16 flags                        │
      │  archived payload bytes…                             │
      │  0-padding → next 8-byte boundary                    │
      │ Sentinel record: total_len == 0xFFFF_FFFF            │
      └──────────────────────────────────────────────────────┘
```

### Slot Pool Layout

```text
┌─────────────────────────────┐
│ Slots region (slot_count × slot_size, 64B aligned)
├─────────────────────────────┤
│ Free ring layout: header + u32 entries (SPSC)
├─────────────────────────────┤
│ Ready ring layout: header + u32 entries (SPSC)
└─────────────────────────────┘
```

Each slot pool uses two single-producer/single-consumer index rings: one for free slots and one for ready slots. Producers pop from `free`, write bytes directly into the slot buffer, then push onto `ready`. Consumers pop `ready`, read the payload, and recycle the slot back into `free`.

## Detailed Flow

1. **Descriptor Construction (main thread)**  
   `main.js` instantiates `RingHandle` and `SlotPoolHandle` from Rust exports. These allocate aligned regions inside WASM linear memory and return JSON-serialisable layouts (header/data offsets, lengths, capacities).

2. **Worker Bootstrap**  
   `worker.js` receives `{ memory, descriptor }`, initialises the WASM module against the shared memory, reconstructs handles via `RingBufferConsumer::fromLayout`, `RingBufferProducer::fromLayout`, and `SlotPoolHandle::fromLayout`, and starts command/event loops.

3. **Command Ring**  
   Main thread creates commands (JSON messages) and calls `RingBufferProducer::write_string`. The Rust core reserves space using `try_reserve`, writes the envelope + payload, and advances the tail with proper release semantics. Wrap-around uses a sentinel record to reset the cursor safely.

4. **Event Ring**  
   Workers publish structured events (`frame-ready`, `log`, etc.) back to the main thread. The consumer API returns `(Envelope, &[u8], advance)` so the main thread can inspect metadata before advancing the head.

5. **Slot Pool**  
   Workers grab indices from the free ring, render frame bytes directly into shared slots, push the slot ID to the ready ring, and emit an event on the event ring. The main thread drains ready slots, inspects the bytes, and recycles the slot.

6. **Atomics & Waiting**  
   Both sides use stable `Atomics.wait/notify` via small externs in JS. In wasm, the `RingCore` maintains the release/acquire ordering so payload bytes are visible when head/tail pointers change.

## How The Rust Core Works

- `src/core.rs` defines the transport-grade ring with sentinels, 8-byte alignment, `ProducerGrant` reservations, and envelope metadata (`tag`, `ver`, `flags`) for schema versioning.
- `src/slot_pool.rs` mirrors the transport slot pool: two index rings plus slot storage, all zero-copy, parameterised by layout descriptors so multiple pools can coexist.
- `src/wasm.rs` is the wasm façade exporting `RingHandle`, `RingBufferProducer/Consumer`, and `SlotPoolHandle`. It handles layout marshaling, pointer math, and bridging JS `Atomics`.
- `src/native.rs` offers a native adapter for integration tests and CLI demos; the `NativeRing` reuses the same core logic but with `std::sync::atomic`.

## Architecture Diagrams

```mermaid
flowchart LR
    subgraph Main Thread
        A[main.js] -->|RingHandle| B[Cmd Ring View]
        A -->|SlotPoolHandle| C[Frame Pool View]
        A -->|RingHandle| D[Event Ring View]
        A -->|postMessage {descriptor,memory}| W
    end

    subgraph Worker Thread
        W[worker.js]
        W -->|fromLayout| E[RingBufferConsumer (cmd)]
        W -->|fromLayout| F[RingBufferProducer (evt)]
        W -->|fromLayout| G[SlotPoolHandle]
        E -->|commands| H[WASM consumer loop]
        H -->|produce frames| G
        G -->|ready slot| F
        F -->|event| A
    end
```

## Key Features

- **Zero-copy rings** for commands and events with envelope metadata.
- **Sentinel-based wrap** ensures safe reuse without masked arithmetic.
- **Slot pools** for large payloads (frames/audio), backed by index rings.
- **Portable core** shared between wasm and native targets for testing.
- **Configurable topology** (ring sizes, slot counts) via runtime descriptor.
- **Devenv tasks** automate building, linting, formatting, demo serving, and browser tests.

## Key Features

- **Zero-copy**: Data is read/written directly from shared memory
- **Lock-free**: No mutexes, uses atomic operations
- **High-performance**: Both producer and consumer run in compiled WASM
- **Minimal JavaScript**: JS only provides callbacks and initialization
- **Cross-origin isolated**: Required headers set by development server
- **Symmetric architecture**: Both sides use WASM for maximum performance

## Security Requirements

The development server sets these required HTTP headers:

```
Cross-Origin-Opener-Policy: same-origin
Cross-Origin-Embedder-Policy: require-corp
```

These headers create a cross-origin isolated context, which is required for SharedArrayBuffer support in modern browsers (Spectre/Meltdown mitigation).

## Files

- `src/core.rs` – transport-grade ring core shared by wasm & native.
- `src/slot_pool.rs` – slot pool implementation with free/ready rings.
- `src/wasm.rs` – wasm exports (`RingHandle`, consumers/producers, slot pools).
- `src/native.rs` – native adapter used by CLI demo & tests.
- `main.js` – main thread orchestration (descriptor build & event loop).
- `worker.js` – worker bootstrap, command processing, frame generation.
- `server.js` – development server with COOP/COEP headers.
- `tests/chrome_test.js` – end-to-end browser test driving the worker pipeline.
- `examples/native_demo.rs` – native zero-copy demonstration.

## Learn More

Based on the article: https://devtechtools.org/en/blog/zero-copy-javascript-rust-wasm-sharedarraybuffer-atomics

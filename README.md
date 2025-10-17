# Zero-Copy JavaScript-Rust-WASM SharedArrayBuffer Demo

This demo showcases high-performance data transfer between JavaScript and WebAssembly using SharedArrayBuffer and Atomics for zero-copy communication.

## Architecture

- **Producer (worker.js)**: WebAssembly-powered worker that writes messages to a shared ring buffer
- **Consumer (wasm_worker.js)**: WebAssembly-powered worker that reads messages from the shared buffer using zero-copy techniques
- **Ring Buffer**: Lock-free circular buffer with atomic operations for synchronization
- **Both sides in WASM**: Complete producer and consumer logic runs in compiled WebAssembly

## Requirements

- Modern browser with SharedArrayBuffer support (Chrome, Firefox, Safari)
- Node.js (for development server)
- Rust and wasm-pack (for building WASM module)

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

## How It Works

1. **Shared Memory Setup**: A SharedArrayBuffer is created with:
   - Control block (8 bytes): head pointer (4 bytes) + tail pointer (4 bytes)
   - Data buffer (16KB): circular buffer for message data

2. **Producer (WebAssembly)**:
   - Runs infinite loop in WASM with 500ms interval
   - Calls JavaScript generator function to create messages
   - Writes 2-byte length prefix + UTF-8 payload to ring buffer
   - Updates tail pointer atomically
   - Notifies consumer using Atomics.notify()

3. **Consumer (WebAssembly)**:
   - Runs infinite loop in WASM with 5-second timeout
   - Waits for data using Atomics.wait_with_timeout()
   - Reads directly from shared memory (zero-copy)
   - Decodes UTF-8 messages and calls JavaScript callback
   - Updates head pointer atomically

4. **Synchronization**:
   - Atomic operations ensure thread-safe access
   - Lock-free ring buffer algorithm prevents data races
   - Proper wrapping with bitwise AND operations
   - All loop logic runs in compiled WASM for maximum performance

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

- `src/lib.rs` - Rust WebAssembly ring buffer (producer + consumer)
- `worker.js` - WASM producer worker wrapper
- `wasm_worker.js` - WASM consumer worker wrapper
- `main.js` - Main thread setup
- `constants.js` - Shared constants (for main thread)
- `server.js` - Development server with required headers
- `index.html` - Demo page

## Learn More

Based on the article: https://devtechtools.org/en/blog/zero-copy-javascript-rust-wasm-sharedarraybuffer-atomics

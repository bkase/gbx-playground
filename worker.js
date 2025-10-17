import init, { run_producer_worker, run_consumer_worker, set_wasm_ring_buffer_ptr } from './pkg/sab_ring.js';

self.onmessage = async (e) => {
  const { mode, memory, bufferAddr } = e.data;

  console.log(`Worker (${mode}) received message, initializing with shared memory...`);
  console.log(`Worker (${mode}) buffer address: 0x${bufferAddr.toString(16)}`);

  // Initialize WASM with the shared memory passed from main thread
  // This ensures all WASM instances (main + workers) use the SAME memory
  await init(undefined, memory);

  // Set this worker's WASM instance to use the buffer allocated by main thread
  set_wasm_ring_buffer_ptr(bufferAddr);

  console.log(`Worker (${mode}) WASM initialized with shared memory and buffer pointer`);

  if (mode === 'producer') {
    run_producer_worker();
  } else if (mode === 'consumer') {
    run_consumer_worker();
  } else {
    console.error(`Unknown worker mode: ${mode}`);
  }
};

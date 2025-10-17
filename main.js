// Import the wasm-bindgen generated bindings
import init, { init_wasm_ring_buffer } from './pkg/sab_ring.js';

// DOM logger helper
const logDiv = document.getElementById('log-content');
const log = (msg, isError = false) => {
  console.log(msg);
  const entry = document.createElement('div');
  entry.textContent = `[${new Date().toLocaleTimeString()}] ${msg}`;
  entry.style.color = isError ? 'red' : 'black';
  entry.style.marginBottom = '4px';
  logDiv.appendChild(entry);
  logDiv.parentElement.scrollTop = logDiv.parentElement.scrollHeight;
};

// Check SharedArrayBuffer support
if (typeof SharedArrayBuffer === 'undefined') {
  log('ERROR: SharedArrayBuffer not available!', true);
  log('This browser does not support SharedArrayBuffer.', true);
  log('Requirements: HTTPS + COOP/COEP headers', true);
  log(`Current protocol: ${window.location.protocol}`, true);
  throw new Error('SharedArrayBuffer not supported');
}

log('✓ SharedArrayBuffer is available');
log('Initializing WASM with imported shared memory...');

// Initialize WASM - it will import shared memory due to --import-memory flag
const wasm = await init();

log('WASM initialized');

try {
  // Initialize the ring buffer in WASM linear memory and get its address
  const bufferAddr = init_wasm_ring_buffer();
  log(`Ring buffer allocated at address: 0x${bufferAddr.toString(16)}`);

  // Get the shared memory from WASM module
  const sharedMemory = wasm.memory;
  log(`Shared memory: ${sharedMemory.buffer.byteLength} bytes`);
  log(`SharedArrayBuffer: ${sharedMemory.buffer instanceof SharedArrayBuffer}`);

  if (!(sharedMemory.buffer instanceof SharedArrayBuffer)) {
    log('ERROR: Memory is not SharedArrayBuffer! Workers will not share memory.', true);
  }

  // Create and start workers, passing the WASM's shared memory AND the buffer address
  log('Creating producer worker...');
  const producerWorker = new Worker('./worker.js', { type: 'module' });
  log('Posting message to producer...');
  producerWorker.postMessage({ mode: 'producer', memory: sharedMemory, bufferAddr });

  log('Creating consumer worker...');
  const consumerWorker = new Worker('./worker.js', { type: 'module' });
  log('Posting message to consumer...');
  consumerWorker.postMessage({ mode: 'consumer', memory: sharedMemory, bufferAddr });

  log('✅ Workers started! Messages should appear below...');
} catch (e) {
  log(`ERROR: ${e.message}`, true);
  console.error(e);
}

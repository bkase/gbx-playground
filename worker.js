import init, { worker_main } from './pkg/sab_ring.js';

let initialized = false;

self.onmessage = async (event) => {
  const { memory, descriptor } = event.data;
  if (!initialized) {
    await init(undefined, memory);
    initialized = true;
  }
  worker_main(descriptor);
};

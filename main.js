import init, { start_demo } from './pkg/sab_ring.js';

async function main() {
  await init();
  await start_demo();
}

main().catch((err) => {
  console.error('Failed to start demo:', err);
});

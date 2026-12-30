// Multi-process test worker (spawned by file-store.test.mjs). Modes:
//   register <store> <taskId> <sessionId>
//   ingest-many <store> <taskId> <sessionId> <prefix> <count>
//   loop-ingest <store> <taskId> <sessionId> <prefix> <intervalMs>
// loop-ingest holds ONE Bridge/fileKV instance for the process lifetime
// (like a long-running SSE listener) and prints "ACK <true|false>" per event.
import { Bridge, fileKV } from "../../core/store.mjs";

const [mode, store, taskId, sessionId, prefix, arg] = process.argv.slice(2);
if (!mode) process.exit(0); // tolerate `node --test` discovery executing this helper
const bridge = new Bridge(await fileKV(store));
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const startedEvent = (id) => ({
  id, sessionId, source: "opencode", rawType: "session.execution.started",
  status: "started", timestamp: Date.now(), roundRef: id,
});

if (mode === "register") {
  await bridge.registerTask({ taskId, sessionId, source: "opencode" });
  process.stdout.write("registered\n");
} else if (mode === "ingest-many") {
  const count = Number(arg);
  let accepted = 0;
  for (let i = 0; i < count; i++) {
    const r = await bridge.ingest(startedEvent(`${prefix}-${i}`));
    if (r.accepted) accepted++;
  }
  process.stdout.write(`done ${accepted}\n`);
} else if (mode === "loop-ingest") {
  const interval = Number(arg);
  let n = 0;
  for (;;) {
    const r = await bridge.ingest(startedEvent(`${prefix}-${n++}`));
    process.stdout.write(`ACK ${r.accepted}\n`);
    await sleep(interval);
  }
} else {
  process.stderr.write(`unknown mode ${mode}\n`);
  process.exit(2);
}

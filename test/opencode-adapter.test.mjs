import { test } from "node:test";
import assert from "node:assert/strict";
import { setupOpenCodeBridge, fromOpenCodeEvent, OPENCODE_EVENT_TYPES } from "../core/opencode-plugin.mjs";
import { Bridge, opencodeKV } from "../core/store.mjs";

function fakeStorage() {
  const map = new Map();
  return {
    _map: map,
    async get(k) { return map.has(k) ? structuredClone(map.get(k)) : undefined; },
    async set(k, v) { map.set(k, structuredClone(v)); },
    async remove(k) { map.delete(k); },
    async scan({ prefix = "", after, limit = 500 }) {
      const keys = [...map.keys()].filter((k) => k.startsWith(prefix) && (!after || k > after)).sort();
      const page = keys.slice(0, limit);
      return {
        entries: page.map((k) => ({ key: k, value: structuredClone(map.get(k)) })),
        ...(keys.length > limit ? { next: page[page.length - 1] } : {}),
      };
    },
  };
}

const ev = (id, created, type, sessionID = "ses-1") => ({ id, created, type, data: { sessionID } });

test("extractor maps only verified types and tolerates documented envelope", () => {
  assert.equal(fromOpenCodeEvent(ev("1", 1, "session.execution.succeeded")).status, "succeeded");
  assert.equal(fromOpenCodeEvent(ev("1", 1, "execution.succeeded")), null); // bare name is not a real type
  assert.equal(fromOpenCodeEvent({ id: "1", created: 1, type: "session.idle", data: {} }), null);
  assert.equal(fromOpenCodeEvent(ev("1", 1, "session.tool.called")), null);
  // Round refs: started defines the boundary with its own id when no explicit
  // execution ref is present; terminals only carry an explicit ref.
  assert.equal(fromOpenCodeEvent(ev("st-1", 1, "session.execution.started")).roundRef, "st-1");
  assert.equal(fromOpenCodeEvent(ev("en-1", 1, "session.execution.succeeded")).roundRef, undefined);
  const explicit = fromOpenCodeEvent({
    id: "en-2", created: 2, type: "session.execution.succeeded",
    data: { sessionID: "ses-1", executionID: "exec-9" },
  });
  assert.equal(explicit.roundRef, "exec-9");
});

test("setup subscribes with verified types only, persists via ctx.storage, cleanup aborts", async () => {
  const storage = fakeStorage();
  let subscribeArgs;
  const controller = new AbortController();
  const ctx = {
    storage,
    event: { subscribe(opts) {
      subscribeArgs = opts;
      return (async function* () {
        yield ev("e1", 1735689601000, "session.execution.started");
        yield ev("e2", 1735689602000, "permission.asked");
        yield ev("e3", 1735689603000, "session.execution.succeeded");
        yield ev("e4", 1735689604000, "session.execution.succeeded", "ses-unregistered");
        await new Promise((res) => opts.signal.addEventListener("abort", res, { once: true }));
      })();
    } },
  };
  const cleanup = await setupOpenCodeBridge(ctx, {
    enabled: true, now: () => 1735689000000,
    tasks: [{ taskId: "job-oc-1", sessionId: "ses-1" }],
  });
  assert.deepEqual(subscribeArgs.types, OPENCODE_EVENT_TYPES);
  assert.ok(subscribeArgs.signal instanceof AbortSignal);
  await new Promise((r) => setTimeout(r, 30));

  const bridge = new Bridge(opencodeKV(storage));
  const [task] = await bridge.listTasks();
  assert.equal(task.taskId, "job-oc-1");
  assert.equal(task.phase, "succeeded");
  assert.equal(task.completedRound, true);
  const events = await bridge.listEvents("job-oc-1");
  assert.deepEqual(events.map((e) => e.rawType), [
    "session.execution.started", "permission.asked", "session.execution.succeeded",
  ]);
  assert.deepEqual(events.map((e) => e.association), [
    "round_start", "round_permission", "matched_terminal",
  ]);
  await cleanup();
  await new Promise((r) => setTimeout(r, 20));
  const stream = await bridge.getStreamState();
  assert.equal(stream.state, "disconnected");
  // Transport-level last seen event (e4 was seen on the stream but rejected
  // downstream as unregistered, so it is absent from the task events above).
  assert.equal(stream.lastEventId, "e4");
});

test("disabled by default: no subscription", async () => {
  let called = false;
  const ctx = {
    storage: fakeStorage(),
    event: { subscribe() { called = true; return (async function* () {})(); } },
  };
  const cleanup = await setupOpenCodeBridge(ctx, {});
  assert.equal(called, false);
  await cleanup();
});

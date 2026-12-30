import { test } from "node:test";
import assert from "node:assert/strict";
import { activate } from "../core/alma-plugin.mjs";
import { Bridge, almaKV } from "../core/store.mjs";

function fakeContext({ enabled = true } = {}) {
  const store = new Map();
  const handlers = new Map();
  const tools = new Map();
  const panel = {
    messages: [], posted: [], disposed: false,
    onMessage(h) { this._handler = h; return { dispose() { panel._subDisposed = true; } }; },
    postMessage(m) { this.posted.push(m); },
    toggle() {}, dispose() { this.disposed = true; },
  };
  const ctx = {
    id: "alma-dot-bridge",
    logger: { info() {}, warn() {}, error() {} },
    storage: { local: {
      async get(k, d) { return store.has(k) ? structuredClone(store.get(k)) : d; },
      async set(k, v) { store.set(k, structuredClone(v)); },
      async delete(k) { store.delete(k); },
      async keys() { return [...store.keys()]; },
    } },
    settings: { async get(k, d) { return k === "enabled" ? enabled : d; } },
    events: { on(name, h) {
      handlers.set(name, h);
      const rec = { name, disposed: false };
      rec.dispose = () => { rec.disposed = true; };
      ctx._subs.push(rec);
      return rec;
    } },
    tools: { register(id, def) {
      const rec = { id, def, disposed: false };
      rec.dispose = () => { rec.disposed = true; };
      tools.set(id, rec);
      return rec;
    } },
    commands: { register(id, h) {
      const rec = { id, h, disposed: false };
      rec.dispose = () => { rec.disposed = true; };
      ctx._cmds.push(rec);
      return rec;
    } },
    ui: {
      createPanel(def) { ctx._panelDef = def; return panel; },
      createToolbarButton(def) { ctx._buttonDef = def; return { dispose() { ctx._buttonDisposed = true; }, show() {}, hide() {} }; },
      showNotification() {},
    },
    _subs: [], _cmds: [], _store: store, _handlers: handlers, _tools: tools, _panel: panel,
  };
  return ctx;
}

const SENTINEL = "SENTINEL_SECRET_CONTENT_do_not_store";

test("disabled by default setting: subscribes to nothing", async () => {
  const ctx = fakeContext({ enabled: false });
  const handle = await activate(ctx);
  assert.equal(ctx._subs.length, 0);
  assert.equal(ctx._tools.size, 0);
  await handle.dispose();
});

test("enabled: willSend starts round, didReceive succeeds, content never stored, tools+panel work, dispose cleans up", async () => {
  const ctx = fakeContext({ enabled: true });
  const handle = await activate(ctx);
  assert.deepEqual([...ctx._handlers.keys()].sort(), [
    "chat.message.didReceive", "chat.message.willSend", "chat.subagent.didComplete",
    "permission.request", "tool.onError",
  ].sort());

  const bridge = new Bridge(almaKV(ctx.storage.local));
  const reg = ctx._tools.get("register_task");
  const regResult = await reg.def.execute({ taskId: "dot-job-1", sessionId: "thread-1", source: "alma" });
  assert.equal(regResult.ok, true);

  // Non-registered thread must be ignored entirely.
  await ctx._handlers.get("chat.message.didReceive")({
    threadId: "thread-other", model: "m", providerId: "p",
    response: { content: SENTINEL, providerResponseId: "resp-other" },
  });
  assert.equal((await bridge.listEvents("dot-job-1")).length, 0);

  await ctx._handlers.get("chat.message.willSend")({
    threadId: "thread-1", content: SENTINEL, parts: [], model: "m", providerId: "p",
  });
  let [task] = await bridge.listTasks();
  assert.equal(task.phase, "running");
  assert.equal(task.completedRound, false);

  await ctx._handlers.get("chat.message.didReceive")({
    threadId: "thread-1", model: "m", providerId: "p",
    message: { id: "msg-1" },
    response: { content: SENTINEL, providerResponseId: "resp-1" },
  });
  [task] = await bridge.listTasks();
  assert.equal(task.phase, "succeeded");
  assert.equal(task.completedRound, true);

  // tool.onError is an observation, not a task failure.
  await ctx._handlers.get("tool.onError")({
    tool: "someTool", args: { x: SENTINEL }, error: new Error("boom"), duration: 1,
    context: { threadId: "thread-1", messageId: "msg-1" },
  });
  [task] = await bridge.listTasks();
  assert.equal(task.phase, "succeeded");

  const events = await bridge.listEvents("dot-job-1");
  assert.deepEqual(events.map((e) => e.status), ["started", "succeeded", "tool_error"]);
  assert.deepEqual(events.map((e) => e.association), ["round_start", "matched_terminal", "observation"]);
  assert.equal(JSON.stringify([...ctx._store.values()]).includes(SENTINEL), false);

  // Panel only ever receives registered-task summaries.
  await ctx._panel._handler({ type: "ready" });
  assert.equal(ctx._panel.posted.length, 1);
  assert.equal(ctx._panel.posted[0].tasks.length, 1);
  assert.equal(JSON.stringify(ctx._panel.posted).includes(SENTINEL), false);

  // Tools: unknown task status does not leak others.
  const st = await ctx._tools.get("get_task_status").def.execute({ taskId: "nope" });
  assert.deepEqual(st, { ok: false, error: "not_registered" });

  await handle.dispose();
  assert.ok(ctx._subs.every((s) => s.disposed));
  assert.ok([...ctx._tools.values()].every((t) => t.disposed));
  assert.equal(ctx._panel.disposed, true);
});

test("subagent completion is recorded as non-terminal observation", async () => {
  const ctx = fakeContext({ enabled: true });
  const handle = await activate(ctx);
  const bridge = new Bridge(almaKV(ctx.storage.local));
  await bridge.registerTask({ taskId: "job-sub", sessionId: "thread-9", source: "alma" });
  await ctx._handlers.get("chat.subagent.didComplete")({ threadId: "thread-9", id: "sub-1" });
  const events = await bridge.listEvents("job-sub");
  assert.equal(events.length, 1);
  assert.equal(events[0].status, "subagent_succeeded");
  const [task] = await bridge.listTasks();
  assert.equal(task.phase, "none");
  assert.equal(task.completedRound, false);
  await handle.dispose();
});

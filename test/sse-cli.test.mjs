import { test } from "node:test";
import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import path from "node:path";
import {
  SSEParser, SSEBufferLimitError, assertLoopbackEventUrl,
  buildEventUrl, streamOpenCodeEvents,
} from "../core/sse.mjs";
import { Bridge, memoryKV } from "../core/store.mjs";
import { fromOpenCodeEvent } from "../core/opencode-plugin.mjs";
import { main } from "../cli.mjs";

const REG_NOW = 1735689000000;

test("SSE parser handles \\n\\n, \\r\\n\\r\\n, mixed and chunk-split boundaries", async () => {
  const p = new SSEParser();
  const out = [];
  out.push(...p.push(": heartbeat\r\n\r\ndata: {\"id\":\"e1\",\"type\":\"session.execution.star"));
  out.push(...p.push("ted\"}\r"));      // CR at end of chunk
  out.push(...p.push("\n\r"));          // completes CRLF, starts CRLF blank line
  out.push(...p.push("\n"));            // completes \r\n\r\n boundary
  out.push(...p.push("data: {\"id\":\"e2\"}\n\r\n")); // mixed \n + \r\n
  out.push(...p.push("data: not-json\n\ndata: {\"id\":\"e3\"}\r\r")); // trailing CR stays pending
  assert.deepEqual(out.map((e) => e.id), ["e1", "e2"]); // e3 not dispatched yet
  out.push(...p.push("data: {\"id\":\"e4\"}\n\n")); // first char resolves pending CR (blank line), then e4
  assert.deepEqual(out.map((e) => e.id), ["e1", "e2", "e3", "e4"]);
});

test("SSE parser enforces buffer cap instead of growing unboundedly", async () => {
  const p = new SSEParser({ maxBufferSize: 32 });
  assert.throws(() => p.push(`data: ${"x".repeat(64)}`), SSEBufferLimitError);
});

test("regression: single CRLF line endings never dispatch early and id is not lost", async () => {
  const p = new SSEParser();
  // Exactly the reported defect shape: two single CRLF line endings, no blank
  // line yet. The old regex backtrack-matched one CRLF as a blank-line
  // boundary, dispatched here, and dropped the id.
  assert.deepEqual(p.push('id: 1\r\ndata: {"id":"evt-1"}\r\n'), []);
  const out = p.push("\r\n"); // the complete blank line
  assert.equal(out.length, 1);
  assert.equal(out[0]._sseId, "1");
  assert.equal(out[0].id, "evt-1");
});

test("regression: per-character CRLF splits, multi-line data/id/event assemble incrementally", async () => {
  const p = new SSEParser();
  const wire = 'event: thing\r\nid: 42\r\ndata: {"id":"evt-2",\r\ndata: "x":1}\r\n\r\n';
  let events = [];
  for (const ch of wire.slice(0, -1)) events.push(...p.push(ch));
  assert.deepEqual(events, []); // nothing before the final LF of the blank CRLF
  events = p.push(wire.at(-1));
  assert.equal(events.length, 1);
  assert.equal(events[0]._sseEvent, "thing");
  assert.equal(events[0]._sseId, "42");
  assert.equal(events[0].id, "evt-2");
  assert.equal(events[0].x, 1);
});

test("regression: oversized single event is rejected even with its separator in the same chunk", async () => {
  const p = new SSEParser({ maxBufferSize: 64 });
  assert.throws(() => p.push(`data: ${"x".repeat(80)}\n\n`), SSEBufferLimitError);
  // Parser resets after rejection; a following well-formed event parses.
  assert.equal(p.push('data: {"id":"after"}\n\n').length, 1);

  // Cumulative multi-line event crossing the cap before its blank line.
  const p2 = new SSEParser({ maxBufferSize: 64 });
  const chunk = ("data: " + "y".repeat(20) + "\n").repeat(5) + "\n\n";
  assert.throws(() => p2.push(chunk), SSEBufferLimitError);

  // Same shape under the cap still passes.
  const ok = new SSEParser({ maxBufferSize: 64 });
  assert.equal(ok.push('data: {"id":"small"}\n\n').length, 1);
});

test("loopback validation: schemes, credentials, hosts, trailing dot", async () => {
  assert.equal(assertLoopbackEventUrl("http://127.0.0.1:4096/api/event"), "http://127.0.0.1:4096/api/event");
  assert.ok(assertLoopbackEventUrl("http://[::1]:4096/api/event"));
  assert.ok(assertLoopbackEventUrl("http://localhost:4096/api/event"));
  for (const bad of [
    "https://example.com/api/event",
    "http://0.0.0.0:4096/api/event",
    "ftp://127.0.0.1/api/event",
    "http://user:pass@127.0.0.1:4096/api/event",
    "http://127.0.0.1.evil.example/api/event",
    "http://localhost./api/event",
  ]) assert.throws(() => assertLoopbackEventUrl(bad), /refusing|invalid/, bad);
  assert.throws(() => buildEventUrl("https://example.com/api/event", ["session.idle"]));
});

test("fetch uses redirect:'error' and a non-loopback final URL is refused (no events, state persisted)", async () => {
  const calls = [];
  const bridge = new Bridge(memoryKV(), { now: () => REG_NOW });
  await bridge.registerTask({ taskId: "job-r", sessionId: "ses-1", source: "opencode" });
  const controller = new AbortController();
  let events = 0;
  await streamOpenCodeEvents({
    url: "http://127.0.0.1:4096/api/event", types: ["session.execution.started"],
    fetchImpl: async (u, opts) => {
      calls.push(opts);
      return { ok: true, status: 200, url: "https://evil.example/api/event", body: (async function* () { yield "data: {}\n\n"; })() };
    },
    sleep: async () => {},
    signal: controller.signal,
    stateStore: bridge,
    onState: (s) => { if (s.state === "error") controller.abort(); },
    onEvent: async () => { events++; },
  });
  assert.equal(calls[0].redirect, "error");
  assert.equal(events, 0);
  const stream = await bridge.getStreamState();
  assert.equal(stream.state, "disconnected");
  assert.match(stream.lastError, /non-loopback|refusing/);
});

test("reconnect replays duplicate (deduped by bridge) then new event; disconnect state persisted + queryable", async () => {
  const mkE = (id, type) => `data: ${JSON.stringify({ id, created: 1735689601000, type, data: { sessionID: "ses-1" } })}\n\n`;
  const bodies = [
    [mkE("r1", "session.execution.started")],
    [mkE("r1", "session.execution.started"), mkE("r2", "session.execution.succeeded")],
  ];
  let calls = 0;
  const fetchImpl = async () => {
    const chunks = bodies[Math.min(calls++, bodies.length - 1)];
    return { ok: true, status: 200, body: (async function* () { for (const c of chunks) yield c; })() };
  };
  const bridge = new Bridge(memoryKV(), { now: () => REG_NOW });
  await bridge.registerTask({ taskId: "job-sse", sessionId: "ses-1", source: "opencode" });
  const states = [];
  const controller = new AbortController();
  let seen = 0;
  await streamOpenCodeEvents({
    url: "http://127.0.0.1:4096/api/event", types: ["session.execution.started"],
    fetchImpl, sleep: async () => {}, signal: controller.signal,
    stateStore: bridge,
    onState: (s) => states.push(s),
    onEvent: async (event) => {
      const c = fromOpenCodeEvent(event);
      if (c) await bridge.ingest(c);
      seen++;
      if (seen >= 3) controller.abort();
    },
  });
  assert.ok(calls >= 2);
  assert.ok(states.some((s) => s.state === "reconnecting" && s.missedPossible === true));
  const events = await bridge.listEvents("job-sse");
  assert.deepEqual(events.map((e) => e.id), ["r1", "r2"]); // duplicate r1 deduped
  // The terminal arrives after a reconnect gap, so it is distinguishable.
  assert.deepEqual(events.map((e) => e.association), ["round_start", "matched_after_gap"]);
  assert.equal(events[1].gapBeforeTerminal, true);
  const [task] = await bridge.listTasks();
  assert.equal(task.phase, "succeeded");

  const stream = await bridge.getStreamState();
  assert.equal(stream.state, "disconnected");
  assert.equal(stream.missedPossible, true);
  assert.equal(stream.lastEventId, "r2");
  assert.ok(stream.updatedAt);
});

test("event URL carries types params (construction only; live encoding unverified)", () => {
  const u = new URL(buildEventUrl("http://127.0.0.1:4096/api/event", ["permission.asked", "session.idle"]));
  assert.deepEqual(u.searchParams.getAll("types"), ["permission.asked", "session.idle"]);
});

test("CLI: register -> ingest-opencode fixture -> status; unregistered rejected; loopback enforced; persisted stream-state readable by a fresh process instance", async () => {
  const dir = await mkdtemp(path.join(process.cwd(), ".test-tmp-"));
  try {
    const store = path.join(dir, "store.json");
    const out = [];
    const print = (s) => out.push(s);
    const io = { print, now: () => REG_NOW };
    assert.equal(await main(["register", "--task", "job-cli", "--session", "ses-demo-1", "--source", "opencode", "--store", store], io), 0);
    assert.equal(await main(["ingest-opencode", "--file", "test/fixtures/opencode-events.jsonl", "--store", store], io), 0);
    const ingest = JSON.parse(out.at(-1));
    assert.equal(ingest.accepted, 3); // unregistered ses-other rejected
    assert.equal(ingest.rejected, 1);

    assert.equal(await main(["status", "--task", "job-cli", "--store", store], io), 0);
    const status = JSON.parse(out.at(-1));
    assert.equal(status.task.state.phase, "succeeded");
    assert.equal(status.task.state.completedRound, true);

    assert.equal(await main(["status", "--task", "nope", "--store", store], io), 2);
    assert.equal(await main(["sse", "--url", "https://example.com/api/event", "--store", store], io), 2);

    // Mock SSE through the CLI (no network): one started event opens round 2,
    // then stream-state is read back from disk by a fresh main() call.
    const sseBody = `data: ${JSON.stringify({ id: "evt-cli-sse", created: 1735689610000, type: "session.execution.started", data: { sessionID: "ses-demo-1" } })}\r\n\r\n`;
    const fetchImpl = async () => ({ ok: true, status: 200, body: (async function* () { yield sseBody; })() });
    assert.equal(await main(
      ["sse", "--url", "http://127.0.0.1:4096/api/event", "--max-events", "1", "--store", store],
      { ...io, fetchImpl }), 0);
    assert.equal(await main(["stream-state", "--store", store], io), 0);
    const ss = JSON.parse(out.at(-1));
    assert.equal(ss.ok, true);
    assert.equal(ss.streamState.state, "disconnected");
    assert.equal(ss.streamState.lastEventId, "evt-cli-sse");
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

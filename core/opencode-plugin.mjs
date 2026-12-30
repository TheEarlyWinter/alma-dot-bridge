// OpenCode adapter. Verified against https://opencode.ai/docs/build/api and
// https://opencode.ai/docs/build/plugins/server :
//  - Server plugin: Plugin.define({ id, async setup(ctx) {...} }), setup may
//    return a cleanup function (build/plugins/server, Lifecycle).
//  - Events: ctx.event.subscribe({ types, signal }) -> AsyncIterable of typed
//    events; pass `types` to receive only those. Plugins never receive
//    server.connected. Unknown type names are ignored with a server-log warning.
//  - Event types (full names; there is no bare "execution.succeeded"):
//      session.execution.started | .succeeded | .failed | .interrupted
//      permission.asked | permission.replied | session.idle
//    (build/api, event.subscribe `types` enum + V2Event list.)
//  - Envelope shape on the wire (build/api schema list):
//      { id: Event.ID, created: number, metadata?, type, durable?, location?, data }
//    The docs pages do NOT expand `data` inner fields -> extraction below is
//    tolerant over candidate session-id keys and MUST be confirmed against a
//    live local sample by Dot at acceptance. Nothing else from `data` is kept.
//  - Storage: ctx.storage { get, set, remove, scan } (StorageContext).
//  - Options: ctx.options from the plugin entry in opencode.json(c)
//    { plugins: [{ package, options }] }. We never edit that file; the
//    isolated-install docs show Dot adding it in a workspace copy later.

import { Bridge, opencodeKV } from "./store.mjs";
import { fnv1aHex } from "./util.mjs";

export const OPENCODE_EVENT_TYPES = [
  "session.execution.started",
  "session.execution.succeeded",
  "session.execution.failed",
  "session.execution.interrupted",
  "permission.asked",
  "permission.replied",
  "session.idle",
];

const STATUS_BY_TYPE = {
  "session.execution.started": "started",
  "session.execution.succeeded": "succeeded",
  "session.execution.failed": "failed",
  "session.execution.interrupted": "interrupted",
  "permission.asked": "permission_asked",
  "permission.replied": "permission_replied",
  "session.idle": "idle",
};

function sessionIdOf(event) {
  const d = event?.data ?? {};
  const cands = [
    d.sessionID, d.sessionId, d.session_id, d.id,
    event?.metadata?.sessionID, event?.metadata?.sessionId,
    event?.sessionID, event?.sessionId,
  ];
  for (const c of cands) if (typeof c === "string" && c.trim()) return c.trim();
  return null;
}

function explicitRefOf(event) {
  const d = event?.data ?? {};
  const cands = [
    d.executionID, d.executionId, d.execution_id,
    d.runID, d.runId, d.run_id,
    event?.metadata?.executionID, event?.metadata?.executionId,
  ];
  for (const c of cands) if (typeof c === "string" && c.trim()) return c.trim();
  return null;
}

export function fromOpenCodeEvent(event = {}) {
  const status = STATUS_BY_TYPE[event.type];
  if (!status) return null;
  const sessionId = sessionIdOf(event);
  if (!sessionId) return null;
  const created = typeof event.created === "number" ? event.created : undefined;
  const id = (typeof event.id === "string" && event.id.trim())
    ? event.id.trim()
    : `derived-${fnv1aHex(`opencode:${event.type}:${sessionId}:${created ?? ""}:${status}`)}`;
  // Round binding (blocker 3): a started event defines the round ref
  // (its explicit execution ref if the source carries one, else its own
  // event id as the boundary). Terminals carry a ref only when explicit;
  // otherwise the Bridge binds them to the open round by event boundary.
  const explicitRef = explicitRefOf(event);
  const roundRef = status === "started" ? (explicitRef ?? id) : explicitRef;
  return {
    id, sessionId, source: "opencode", rawType: event.type, status,
    timestamp: created, sourceCreated: created,
    ...(roundRef ? { roundRef } : {}),
  };
}

export async function setupOpenCodeBridge(ctx, options = {}) {
  const opts = options ?? ctx?.options ?? {};
  const bridge = new Bridge(opencodeKV(ctx.storage), { now: opts.now });
  if (Array.isArray(opts.tasks)) {
    for (const t of opts.tasks) {
      try { await bridge.registerTask({ ...t, source: t.source ?? "opencode" }); } catch { /* invalid entry skipped */ }
    }
  }
  if (opts.enabled !== true) {
    return () => {};
  }
  const controller = new AbortController();
  const loop = (async () => {
    let lastEventId = null;
    try {
      // Subscribe first (synchronously) so no early events are missed while
      // the connected state is being persisted.
      const stream = ctx.event.subscribe({
        types: OPENCODE_EVENT_TYPES, signal: controller.signal,
      });
      await bridge.recordStreamState({ state: "connected", missedPossible: false }).catch(() => {});
      for await (const event of stream) {
        const c = fromOpenCodeEvent(event);
        if (c) {
          await bridge.ingest(c).catch(() => {});
          lastEventId = c.id;
          await bridge.recordStreamState({
            state: "connected", missedPossible: false, lastEventId,
          }).catch(() => {});
        }
      }
      if (controller.signal.aborted) {
        await bridge.recordStreamState({
          state: "disconnected", missedPossible: false, lastEventId,
        }).catch(() => {});
      }
      // Iterator ended without abort: treat as a disconnect gap.
      if (!controller.signal.aborted) {
        await bridge.recordStreamState({
          state: "disconnected", missedPossible: true, lastEventId,
          lastError: "event iterator ended",
        }).catch(() => {});
      }
    } catch (e) {
      const aborted = e?.name === "AbortError" || controller.signal.aborted;
      if (!aborted)
        console.error("alma-dot-bridge opencode subscribe ended:", e?.message ?? e);
      await bridge.recordStreamState({
        state: aborted ? "disconnected" : "error",
        missedPossible: !aborted, lastEventId,
        lastError: aborted ? null : String(e?.message ?? e).slice(0, 200),
      }).catch(() => {});
    }
  })();
  return () => { controller.abort(); return loop.catch(() => {}); };
}

export { Bridge };

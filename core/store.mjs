// Shared bridge core: opt-in registry, minimal envelope persistence, dedupe,
// per-task round state machine. Host-agnostic over a tiny async KV interface:
//   { get(key), set(key, value), delete(key), keys?(), withTransaction?(fn) }
// Values are plain JSON. Message text, tool args, credentials and titles are
// never accepted here: ingest() only takes the candidate fields below.

import { cleanId, fnv1aHex, toISO, toMs } from "./util.mjs";

export const ENVELOPE_SCHEMA = 1;
export const REGISTRY_KEY = "registry:v1";
export const STREAM_STATE_KEY = "stream:opencode-sse";

const TERMINAL = new Set(["succeeded", "failed", "interrupted"]);
export const STATUSES = new Set([
  "started", "succeeded", "failed", "interrupted",
  "permission_asked", "permission_replied", "idle",
  "tool_error", "subagent_succeeded",
]);

const evKey = (source, id) => `ev:${source}:${id}`;
const stateKey = (taskId) => `state:${taskId}`;
const taskEventsKey = (taskId) => `taskevents:${taskId}`;

export function memoryKV(initial = {}) {
  const map = new Map(Object.entries(initial));
  return {
    async get(key) { return map.has(key) ? structuredClone(map.get(key)) : undefined; },
    async set(key, value) { map.set(key, structuredClone(value)); },
    async delete(key) { map.delete(key); },
    async keys() { return [...map.keys()]; },
    _map: map,
  };
}

// Alma: context.storage.local { get(key, default?), set, delete, keys } (skill §3).
export function almaKV(storageLocal) {
  return {
    async get(key) { return storageLocal.get(key, undefined); },
    async set(key, value) { await storageLocal.set(key, value); },
    async delete(key) { await storageLocal.delete(key); },
    async keys() { return storageLocal.keys(); },
  };
}

// OpenCode server plugin: ctx.storage { get, set, remove, scan({prefix,after,limit}) }
// (build/plugins/server docs, StorageContext).
export function opencodeKV(storage) {
  return {
    async get(key) { return storage.get(key); },
    async set(key, value) { await storage.set(key, value); },
    async delete(key) { await storage.remove(key); },
    async keys(prefix = "") {
      const out = [];
      let after;
      for (;;) {
        const page = await storage.scan({ prefix, after, limit: 500 });
        for (const e of page.entries ?? []) out.push(e.key);
        if (!page.next) break;
        after = page.next;
      }
      return out;
    },
  };
}

export class StoreCorruptError extends Error {
  constructor(path, cause) {
    super(`store corrupt (fail closed, file untouched): ${path}: ${cause?.message ?? cause}`);
    this.name = "StoreCorruptError";
    this.path = path;
  }
}

// Standalone CLI/daemon store: one JSON file, safe across processes.
//  - NO cached snapshot: every operation re-reads the file, so a long-lived
//    SSE listener sees register/unregister from a separate CLI process and
//    vice versa (same persistent state for query/register/listen).
//  - Writes are atomic: unique temp file + rename over the target.
//  - Multi-step Bridge operations run inside withTransaction(): an in-process
//    queue plus a cross-process lock file (exclusive create, pid-checked
//    stale steal, bounded wait -> throws). ALS distinguishes nested KV calls
//    from independent concurrent calls in the same process.
//  - Corrupt/non-object JSON throws StoreCorruptError and is never cleared.
export async function fileKV(path) {
  const fs = await import("node:fs/promises");
  const nodePath = await import("node:path");
  const { AsyncLocalStorage } = await import("node:async_hooks");
  const als = new AsyncLocalStorage();
  const lockPath = `${path}.lock`;
  let tmpCounter = 0;
  let chain = Promise.resolve();

  async function readFresh() {
    let text;
    try { text = await fs.readFile(path, "utf8"); }
    catch (e) { if (e?.code === "ENOENT") return {}; throw e; }
    let parsed;
    try { parsed = JSON.parse(text); }
    catch (e) { throw new StoreCorruptError(path, e); }
    if (!parsed || typeof parsed !== "object" || Array.isArray(parsed))
      throw new StoreCorruptError(path, new Error("top level is not an object"));
    return parsed;
  }

  async function writeAtomic(data) {
    await fs.mkdir(nodePath.dirname(nodePath.resolve(path)), { recursive: true });
    const tmp = `${path}.tmp-${process.pid}-${++tmpCounter}-${Math.random().toString(16).slice(2)}`;
    await fs.writeFile(tmp, JSON.stringify(data, null, 2), "utf8");
    await fs.rename(tmp, path);
  }

  function pidAlive(pid) {
    if (!Number.isInteger(pid) || pid <= 0) return false;
    try { process.kill(pid, 0); return true; } catch { return false; }
  }

  async function acquireFileLock() {
    await fs.mkdir(nodePath.dirname(nodePath.resolve(path)), { recursive: true });
    const deadline = Date.now() + 15_000;
    for (;;) {
      try {
        const h = await fs.open(lockPath, "wx");
        await h.writeFile(`${process.pid}\n${new Date().toISOString()}\n`);
        return async () => {
          try { await h.close(); } catch { /* already closed */ }
          try { await fs.unlink(lockPath); } catch { /* stolen/removed */ }
        };
      } catch (e) {
        if (e?.code !== "EEXIST") throw e;
        // Stale steal only when the recorded holder is demonstrably gone
        // (age > 1s) or the lock is unreadable and old (> 30s).
        try {
          const [content, st] = await Promise.all([
            fs.readFile(lockPath, "utf8").catch(() => ""),
            fs.stat(lockPath),
          ]);
          const pid = Number.parseInt(content.split(/\s+/)[0], 10);
          const age = Date.now() - st.mtimeMs;
          if ((age > 1000 && !pidAlive(pid)) || (age > 30_000 && !Number.isInteger(pid))) {
            await fs.unlink(lockPath).catch(() => {});
            continue;
          }
        } catch { /* lock vanished; retry create */ }
        if (Date.now() > deadline) throw new Error(`timeout acquiring store lock: ${lockPath}`);
        await new Promise((r) => setTimeout(r, 5 + Math.random() * 15));
      }
    }
  }

  function withTransaction(fn) {
    if (als.getStore()) return fn(); // nested KV op inside an active transaction
    const run = async () => {
      const release = await acquireFileLock();
      try { return await als.run(true, fn); }
      finally { await release().catch(() => {}); }
    };
    const p = chain.then(run, run);
    chain = p.catch(() => {});
    return p;
  }

  return {
    async get(key) {
      return withTransaction(async () => {
        const d = await readFresh();
        return key in d ? structuredClone(d[key]) : undefined;
      });
    },
    async set(key, value) {
      return withTransaction(async () => {
        const d = await readFresh();
        d[key] = structuredClone(value);
        await writeAtomic(d);
      });
    },
    async delete(key) {
      return withTransaction(async () => {
        const d = await readFresh();
        delete d[key];
        await writeAtomic(d);
      });
    },
    async keys() {
      return withTransaction(async () => Object.keys(await readFresh()));
    },
    withTransaction,
    _path: path,
  };
}

function emptyState(entry) {
  return {
    taskId: entry.taskId, jobId: entry.taskId, sessionId: entry.sessionId,
    source: entry.source, round: 0, phase: "none", completedRound: false,
    openRound: false, roundStartedEventId: null, roundStartedRef: null,
    roundStartedAt: null, roundStartedTs: 0, roundAmbiguous: false,
    gapPossible: false,
    permissionPending: false, permissionPendingCount: 0,
    lastStatus: null, lastEventId: null,
    lastEventAt: null, lastEventTs: 0, lastTerminalTs: 0, seq: 0,
  };
}

const APPLIED = new Set([
  "round_start", "matched_terminal", "matched_after_gap",
  "round_permission", "duplicate_permission", "round_permission_reply", "round_idle",
]);

// Pure transition. Returns { state, association, ignoredTransition }.
// ctx: { registeredTs, ref (explicit execution/start ref or null), eventId, gapBefore }
// Strict round binding (Dot blocker 3):
//  - A terminal only completes a round that was opened by an ingested
//    `started` at/after registration, with ts >= that start, and (when the
//    terminal carries an explicit execution ref) matching the round's ref.
//    Otherwise it is stored as unbound/duplicate/ref-mismatch/stale and
//    never marks the current round complete.
//  - `idle` never completes and never downgrades a terminal phase.
//  - Duplicate `started` while a round is open is recorded but does not
//    silently replace the round (roundAmbiguous), so a missed terminal in a
//    disconnect gap stays distinguishable.
//  - Permission asks are counted; repeats are `duplicate_permission`.
export function applyTransition(state, status, ts, ctx = {}) {
  const s = { ...state };
  s.permissionPendingCount = s.permissionPendingCount ?? (s.permissionPending ? 1 : 0);
  s.openRound = s.openRound ?? false;
  const terminalPhase = TERMINAL.has(s.phase);
  const registeredTs = ctx.registeredTs ?? 0;
  let association;

  switch (status) {
    case "started":
      if (ts < registeredTs) { association = "pre_registration_started"; break; }
      if (terminalPhase && ts <= s.lastTerminalTs) { association = "stale_started"; break; }
      if (s.openRound) {
        association = "duplicate_started";
        if (ts > s.roundStartedTs) s.roundAmbiguous = true;
        break;
      }
      s.round += 1;
      s.openRound = true;
      s.completedRound = false;
      s.permissionPendingCount = 0;
      s.roundStartedEventId = ctx.eventId ?? ctx.ref ?? null;
      s.roundStartedRef = ctx.ref ?? ctx.eventId ?? null;
      s.roundStartedTs = ts;
      s.roundStartedAt = toISO(ts);
      s.roundAmbiguous = false;
      s.gapPossible = false;
      s.phase = "running";
      association = "round_start";
      break;
    case "permission_asked":
      if (terminalPhase) { association = "permission_after_terminal"; break; }
      if (!s.openRound) { association = "unmatched_permission"; break; }
      if (s.permissionPendingCount > 0) association = "duplicate_permission";
      else { association = "round_permission"; }
      s.permissionPendingCount += 1;
      s.phase = "awaiting_permission";
      break;
    case "permission_replied":
      if (terminalPhase) { association = "permission_after_terminal"; break; }
      if (s.permissionPendingCount > 0) {
        s.permissionPendingCount -= 1;
        association = "round_permission_reply";
        if (s.permissionPendingCount === 0 && s.phase === "awaiting_permission") s.phase = "running";
      } else association = "unmatched_permission_reply";
      break;
    case "succeeded": case "failed": case "interrupted": {
      const refMismatch = Boolean(ctx.ref) && Boolean(s.roundStartedRef)
        && ctx.ref !== s.roundStartedRef && ctx.ref !== s.roundStartedEventId;
      if (terminalPhase) association = "duplicate_terminal";
      else if (!s.openRound) association = "unbound_terminal";
      else if (refMismatch) association = "ref_mismatch_terminal";
      else if (ts < s.roundStartedTs || ts < registeredTs) association = "stale_terminal";
      else {
        s.phase = status;
        s.completedRound = status === "succeeded";
        s.openRound = false;
        s.permissionPendingCount = 0;
        s.lastTerminalTs = ts;
        s.gapPossible = false;
        association = ctx.gapBefore ? "matched_after_gap" : "matched_terminal";
      }
      break;
    }
    case "idle":
      if (terminalPhase) association = "idle_after_terminal";
      else if (s.openRound) { s.phase = "idle"; association = "round_idle"; }
      else { s.phase = "idle"; s.completedRound = false; association = "unmatched_idle"; }
      break;
    case "tool_error": case "subagent_succeeded":
      association = "observation";
      break;
    default:
      association = "unknown_status";
  }
  s.permissionPending = s.permissionPendingCount > 0;
  return { state: s, association, ignoredTransition: !APPLIED.has(association) };
}

export class Bridge {
  constructor(kv, { now = () => Date.now() } = {}) {
    if (!kv || typeof kv.get !== "function" || typeof kv.set !== "function")
      throw new TypeError("Bridge requires a KV {get,set,delete}");
    this.kv = kv;
    this.now = now;
  }

  // Whole-operation transaction when the KV supports it (fileKV); plain
  // sequential execution for host-owned KV (Alma/OpenCode in-process stores).
  async _txn(fn) {
    return this.kv.withTransaction ? this.kv.withTransaction(fn) : fn();
  }

  async registry() {
    const v = await this.kv.get(REGISTRY_KEY);
    return Array.isArray(v) ? v : [];
  }

  // Explicit opt-in only. Empty registry = deny everything (default).
  async registerTask({ taskId, sessionId, source } = {}) {
    return this._txn(async () => {
      const nowTs = this.now();
      const entry = {
        taskId: cleanId(taskId, "taskId"),
        sessionId: cleanId(sessionId, "sessionId"),
        source: cleanId(source, "source"),
        registeredAt: toISO(nowTs),
        registeredTs: nowTs,
      };
      if (entry.source !== "alma" && entry.source !== "opencode")
        throw new TypeError('source must be "alma" or "opencode"');
      const reg = await this.registry();
      const i = reg.findIndex((r) => r.taskId === entry.taskId);
      if (i >= 0) reg[i] = entry; else reg.push(entry);
      await this.kv.set(REGISTRY_KEY, reg);
      const st = (await this.kv.get(stateKey(entry.taskId))) ?? emptyState(entry);
      st.sessionId = entry.sessionId; st.source = entry.source;
      await this.kv.set(stateKey(entry.taskId), st);
      return entry;
    });
  }

  async unregisterTask(taskId) {
    return this._txn(async () => {
      const id = cleanId(taskId, "taskId");
      const reg = (await this.registry()).filter((r) => r.taskId === id ? false : true);
      await this.kv.set(REGISTRY_KEY, reg);
      return { taskId: id, registered: false };
    });
  }

  async findRegistration(source, sessionId) {
    if (!sessionId) return null;
    const reg = await this.registry();
    return reg.find((r) => r.source === source && r.sessionId === sessionId) ?? null;
  }

  // candidate: { id, sessionId, source, rawType, status, timestamp?,
  //   sourceCreated?, roundRef? }  roundRef = explicit execution/start ref
  //   carried by the raw event, when the source provides one.
  async ingest(candidate = {}) {
    const { source, sessionId, rawType, status } = candidate;
    if (!STATUSES.has(status)) return { accepted: false, reason: "unknown_status" };
    if (source !== "alma" && source !== "opencode") return { accepted: false, reason: "unknown_source" };
    return this._txn(async () => {
      const entry = await this.findRegistration(source, sessionId);
      if (!entry) return { accepted: false, reason: "not_registered" };
      const registeredTs = entry.registeredTs ?? toMs(entry.registeredAt, 0);

      const ts = toMs(candidate.timestamp ?? candidate.sourceCreated, this.now());
      const rawId = (typeof candidate.id === "string" && candidate.id.trim())
        ? candidate.id.trim()
        : `derived-${fnv1aHex(`${source}:${sessionId}:${rawType}:${ts}:${status}`)}`;
      const key = evKey(source, rawId);
      const existing = await this.kv.get(key);
      if (existing) return { accepted: false, reason: "duplicate", envelope: existing };

      const ref = (typeof candidate.roundRef === "string" && candidate.roundRef.trim())
        ? candidate.roundRef.trim() : null;
      let state = (await this.kv.get(stateKey(entry.taskId))) ?? emptyState(entry);
      const gapBefore = Boolean(state.gapPossible && state.openRound);
      const { state: next, association, ignoredTransition } = applyTransition(state, status, ts, {
        registeredTs, ref, eventId: rawId, gapBefore,
      });
      next.seq += 1;
      next.lastStatus = status; next.lastEventId = rawId;
      next.lastEventAt = toISO(ts); next.lastEventTs = ts;

      const envelope = {
        schemaVersion: ENVELOPE_SCHEMA,
        id: rawId,
        taskId: entry.taskId, jobId: entry.taskId,
        sessionId: entry.sessionId, source,
        rawType: String(rawType ?? status),
        status, timestamp: toISO(ts),
        association,
        ...(ref ? { executionRef: ref } : {}),
        ...(typeof candidate.sourceCreated === "number" ? { sourceCreated: candidate.sourceCreated } : {}),
        ...(association === "matched_after_gap" ? { gapBeforeTerminal: true } : {}),
        seq: next.seq, round: next.round,
        ...(ignoredTransition ? { outOfOrder: true } : {}),
      };
      await this.kv.set(key, envelope);
      const ids = (await this.kv.get(taskEventsKey(entry.taskId))) ?? [];
      ids.push(rawId);
      await this.kv.set(taskEventsKey(entry.taskId), ids);
      await this.kv.set(stateKey(entry.taskId), next);
      return { accepted: true, envelope, state: next };
    });
  }

  // Disconnect/stream state, persisted in the same KV so it is queryable
  // after the fact and across processes (fileKV). Whitelisted fields only.
  // missedPossible=true also flags every open round gapPossible, which the
  // next terminal envelope surfaces as matched_after_gap/gapBeforeTerminal.
  async recordStreamState(patch = {}) {
    return this._txn(async () => {
      const prev = (await this.kv.get(STREAM_STATE_KEY)) ?? null;
      const next = {
        source: "opencode-sse",
        state: typeof patch.state === "string" ? patch.state : prev?.state ?? "unknown",
        attempt: Number.isFinite(patch.attempt) ? patch.attempt : prev?.attempt ?? 0,
        missedPossible: typeof patch.missedPossible === "boolean" ? patch.missedPossible : prev?.missedPossible ?? false,
        lastEventId: typeof patch.lastEventId === "string" ? patch.lastEventId : prev?.lastEventId ?? null,
        lastEventAt: typeof patch.lastEventAt === "string" ? patch.lastEventAt : prev?.lastEventAt ?? null,
        lastError: typeof patch.lastError === "string" ? patch.lastError.slice(0, 200) : prev?.lastError ?? null,
        updatedAt: toISO(this.now()),
      };
      await this.kv.set(STREAM_STATE_KEY, next);
      if (next.missedPossible) {
        for (const entry of await this.registry()) {
          const st = await this.kv.get(stateKey(entry.taskId));
          if (st?.openRound && !st.gapPossible) {
            st.gapPossible = true;
            await this.kv.set(stateKey(entry.taskId), st);
          }
        }
      }
      return next;
    });
  }

  async getStreamState() {
    return (await this.kv.get(STREAM_STATE_KEY)) ?? null;
  }

  async getTask(taskId) {
    const id = cleanId(taskId, "taskId");
    const entry = (await this.registry()).find((r) => r.taskId === id);
    if (!entry) return null;
    const state = (await this.kv.get(stateKey(id))) ?? emptyState(entry);
    return { ...entry, state };
  }

  async listTasks() {
    const reg = await this.registry();
    const out = [];
    for (const entry of reg) {
      const state = (await this.kv.get(stateKey(entry.taskId))) ?? emptyState(entry);
      out.push({
        taskId: entry.taskId, jobId: entry.taskId, sessionId: entry.sessionId,
        source: entry.source, registeredAt: entry.registeredAt,
        round: state.round, phase: state.phase, status: state.lastStatus,
        completedRound: state.completedRound, openRound: Boolean(state.openRound),
        roundStartedEventId: state.roundStartedEventId ?? null,
        roundStartedAt: state.roundStartedAt ?? null,
        roundAmbiguous: Boolean(state.roundAmbiguous),
        gapPossible: Boolean(state.gapPossible),
        permissionPending: state.permissionPendingCount > 0,
        permissionPendingCount: state.permissionPendingCount ?? 0,
        lastEventAt: state.lastEventAt,
      });
    }
    return out.sort((a, b) => a.taskId.localeCompare(b.taskId));
  }

  async listEvents(taskId, limit = 100) {
    const id = cleanId(taskId, "taskId");
    const entry = (await this.registry()).find((r) => r.taskId === id);
    if (!entry) return null;
    const ids = (await this.kv.get(taskEventsKey(id))) ?? [];
    const slice = limit > 0 ? ids.slice(-limit) : ids;
    const events = [];
    for (const eid of slice) {
      const ev = await this.kv.get(evKey(entry.source, eid));
      if (ev) events.push(ev);
    }
    return events;
  }
}

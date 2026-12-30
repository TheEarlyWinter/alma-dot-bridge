// Standalone OpenCode SSE client for GET /api/event (build/api):
//  "Subscribe to events ... Volatile by contract: a slow consumer overflows
//   and fails the stream, and events during disconnection are missed."
// Therefore: this client reconnects, dedupe happens downstream in Bridge,
// and `missedPossible: true` is reported on every reconnect — replay of
// missed events is NOT claimed. The `types` query encoding below (repeated
// params) is our construction; the docs list `types` as a query parameter
// without showing wire encoding, so Dot must confirm against a live server.
//
// Safety (Dot blocker 2):
//  - Parser is truly incremental line-by-line: lines end at CRLF, LF, or CR;
//    a lone trailing CR stays pending until the next char decides CRLF vs CR,
//    and events dispatch only on a complete blank line. A regex split on
//    /(?:\r\n|\r|\n)(?:\r\n|\r|\n)/ must NOT be used: it can backtrack-match
//    a single CRLF as two line endings and dispatch prematurely. The cap
//    charges every char of the in-flight event, so an oversized event is
//    rejected even when its blank-line separator is in the same chunk.
//  - URL is revalidated as loopback http(s) before every attempt and
//    fetch uses redirect:'error'; a response whose final URL is not
//    loopback is rejected. No redirect can bounce this client off-machine.
//  - Stream state is persisted via stateStore.recordStreamState (the
//    Bridge) on connect/error/reconnect/disconnect and after each event,
//    so disconnect state is queryable afterwards instead of callback-only.

export class SSEBufferLimitError extends Error {
  constructor(limit) {
    super(`SSE buffer limit exceeded (${limit} chars without a complete event)`);
    this.name = "SSEBufferLimitError";
  }
}

const LOOPBACK_HOSTS = new Set(["127.0.0.1", "localhost", "::1"]);

export function assertLoopbackEventUrl(rawUrl) {
  let u;
  try { u = new URL(rawUrl); } catch { throw new Error(`invalid event URL: ${rawUrl}`); }
  if (u.protocol !== "http:" && u.protocol !== "https:")
    throw new Error(`refusing non-http(s) event URL protocol: ${u.protocol}`);
  if (u.username || u.password)
    throw new Error("refusing event URL with embedded credentials");
  const host = u.hostname.toLowerCase().replace(/^\[/, "").replace(/\]$/, "");
  if (!LOOPBACK_HOSTS.has(host))
    throw new Error(`refusing non-loopback event URL host: ${u.hostname}`);
  return u.toString();
}

// Incremental line parser. State: current partial line, fields of the
// in-flight event, a pending-CR flag, and the in-flight event's char count
// (since the last dispatched blank line) for the hard cap.
export class SSEParser {
  constructor({ maxBufferSize = 65_536 } = {}) {
    this.maxBufferSize = maxBufferSize;
    this._line = "";
    this._data = [];
    this._id = undefined;
    this._event = undefined;
    this._pendingCR = false;
    this._eventSize = 0;
  }

  _resetEvent() {
    this._data = [];
    this._id = undefined;
    this._event = undefined;
  }

  _resetAll() {
    this._line = "";
    this._pendingCR = false;
    this._eventSize = 0;
    this._resetEvent();
  }

  _dispatch() {
    const data = this._data.join("\n");
    const id = this._id;
    const event = this._event;
    this._resetEvent();
    if (!data) return null;
    try {
      const json = JSON.parse(data);
      return { ...(id ? { _sseId: id } : {}), ...(event ? { _sseEvent: event } : {}), ...json };
    } catch {
      return null; // ignore non-JSON keepalive payloads
    }
  }

  // Returns { ev, blank } — blank=true when the line was a complete empty
  // line (event boundary), so the caller can restart the size accounting.
  _emitLine(line) {
    if (line === "") return { ev: this._dispatch(), blank: true };
    if (!line.startsWith(":")) { // comments / heartbeats are ignored
      const colon = line.indexOf(":");
      const field = colon >= 0 ? line.slice(0, colon) : line;
      const value = colon >= 0 ? line.slice(colon + 1).replace(/^ /, "") : "";
      if (field === "data") this._data.push(value);
      else if (field === "id") this._id = value;
      else if (field === "event") this._event = value;
    }
    return { ev: null, blank: false };
  }

  push(chunk) {
    const events = [];
    for (const ch of String(chunk)) {
      this._eventSize += ch.length;
      if (this._eventSize > this.maxBufferSize) {
        const limit = this.maxBufferSize;
        this._resetAll();
        throw new SSEBufferLimitError(limit);
      }
      if (this._pendingCR) {
        // Previous char was CR: it either ended that line alone (next char
        // is not LF) or was the first half of a CRLF ending that line.
        this._pendingCR = false;
        const line = this._line;
        this._line = "";
        const { ev, blank } = this._emitLine(line);
        if (blank) this._eventSize = 0;
        if (ev) events.push(ev);
        if (ch === "\n") continue; // consumed as second half of CRLF
        if (blank) this._eventSize += ch.length; // ch starts the next event
        // fall through: ch is the first char of the next line/terminator
      }
      if (ch === "\r") { this._pendingCR = true; continue; }
      if (ch === "\n") {
        const line = this._line;
        this._line = "";
        const { ev, blank } = this._emitLine(line);
        if (blank) this._eventSize = 0;
        if (ev) events.push(ev);
        continue;
      }
      this._line += ch;
    }
    return events;
  }
}

export function buildEventUrl(baseUrl, types = []) {
  const u = new URL(assertLoopbackEventUrl(baseUrl));
  for (const t of types) u.searchParams.append("types", t);
  return u.toString();
}

// Reconnecting subscriber. fetchImpl/sleep injectable for tests.
// onState({state:"connected"|"error"|"reconnecting"|"disconnected", attempt,
// missedPossible, ...}) mirrors what is persisted via stateStore.
export async function streamOpenCodeEvents({
  url, types = [], fetchImpl = fetch, sleep = (ms) => new Promise((r) => setTimeout(r, ms)),
  signal, onEvent, onState = () => {}, stateStore = null,
  backoffMs = 500, maxBackoffMs = 30_000, now = () => Date.now(),
}) {
  const baseUrl = assertLoopbackEventUrl(url); // fail fast before any attempt
  let attempt = 0;
  let lastEventId = null;

  const persist = async (patch) => {
    const merged = { attempt, missedPossible: false, lastEventId, ...patch };
    if (stateStore?.recordStreamState) {
      try { await stateStore.recordStreamState({ source: "opencode-sse", ...merged }); } catch { /* state is best-effort mirror */ }
    }
    try { onState(merged); } catch { /* observer errors must not kill the stream */ }
  };

  while (!signal?.aborted) {
    try {
      const res = await fetchImpl(buildEventUrl(baseUrl, types), {
        headers: { accept: "text/event-stream" }, signal, redirect: "error",
      });
      if (res?.redirected) throw new Error("event stream redirected (refused)");
      if (typeof res?.url === "string" && res.url) assertLoopbackEventUrl(res.url);
      if (!res.ok) throw new Error(`event stream HTTP ${res.status}`);
      await persist({
        state: "connected", attempt, missedPossible: attempt > 0,
        lastEventAt: new Date(now()).toISOString(),
      });
      const parser = new SSEParser();
      const decoder = new TextDecoder();
      for await (const chunk of res.body) {
        const text = typeof chunk === "string" ? chunk : decoder.decode(chunk, { stream: true });
        for (const ev of parser.push(text)) {
          await onEvent(ev);
          if (typeof ev?.id === "string") lastEventId = ev.id;
          await persist({
            state: "connected", attempt, missedPossible: attempt > 0,
            lastEventAt: new Date(now()).toISOString(),
          });
        }
        if (signal?.aborted) break;
      }
    } catch (e) {
      if (signal?.aborted || e?.name === "AbortError") break;
      await persist({
        state: "error", attempt, missedPossible: true,
        lastError: String(e?.message ?? e).slice(0, 200),
      });
    }
    if (signal?.aborted) break;
    attempt += 1;
    await persist({ state: "reconnecting", attempt, missedPossible: true });
    await sleep(Math.min(backoffMs * 2 ** (attempt - 1), maxBackoffMs));
  }
  await persist({ state: "disconnected", attempt, missedPossible: attempt > 0 || lastEventId !== null });
}
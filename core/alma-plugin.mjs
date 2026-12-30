// Alma adapter. Verified against bundled plugin-creator SKILL.md and
// https://alma.now/docs/plugins/hooks-events :
//  - entry: export async function activate(context); return { dispose() }
//  - hooks: context.events.on(name, (input, output) => ...)
//  - chat.message.didReceive input { threadId, message, model, providerId,
//      response: { content, usage?, finishReason?, finishReasonNormalized?,
//      providerResponseId? }, pricing? } — fires after persist, top-level
//      turns reporting token usage only.
//  - chat.subagent.didComplete / permission.request are listed in the bundled
//    skill, but the hooks page gives no input schema for them -> guarded,
//    tolerant extraction, subscription failure must not break other hooks.
// Content fields (response.content, message parts) are never read into the
// store except providerResponseId/message.id used only to derive the event id.

import { Bridge, almaKV } from "./store.mjs";
import { fnv1aHex } from "./util.mjs";

let counter = 0;
function derivedId(kind, seed, ts) {
  counter += 1;
  return `alma-${kind}-${ts}-${counter}-${fnv1aHex(seed)}`;
}

function firstString(...vals) {
  for (const v of vals) if (typeof v === "string" && v.trim()) return v.trim();
  return null;
}

export function fromAlmaWillSend(input = {}, ts = Date.now()) {
  const sessionId = firstString(input.threadId, input.sessionId);
  if (!sessionId) return null;
  const id = derivedId("willSend", `willSend:${sessionId}:${input.model ?? ""}`, ts);
  // The willSend event itself is the round boundary for this turn; the
  // matching didReceive binds to the open round (see store.applyTransition).
  return {
    id, roundRef: id,
    sessionId, source: "alma", rawType: "chat.message.willSend",
    status: "started", timestamp: ts,
  };
}

export function fromAlmaDidReceive(input = {}, ts = Date.now()) {
  const sessionId = firstString(input.threadId, input.sessionId);
  if (!sessionId) return null;
  const seed = firstString(input.response?.providerResponseId, input.message?.id) ?? sessionId;
  return {
    id: derivedId("didReceive", `didReceive:${seed}`, ts),
    sessionId, source: "alma", rawType: "chat.message.didReceive",
    status: "succeeded", timestamp: ts,
  };
}

export function fromAlmaSubagentDidComplete(input = {}, ts = Date.now()) {
  const sessionId = firstString(
    input.threadId, input.sessionId, input.threadID,
    input.context?.threadId, input.context?.sessionId,
    input.parentThreadId, input.parent?.threadId,
  );
  if (!sessionId) return null;
  const seed = firstString(input.id, input.message?.id, input.response?.providerResponseId) ?? sessionId;
  return {
    id: derivedId("subagent", `subagent:${seed}:${sessionId}`, ts),
    sessionId, source: "alma", rawType: "chat.subagent.didComplete",
    status: "subagent_succeeded", timestamp: ts,
  };
}

export function fromAlmaToolOnError(input = {}, ts = Date.now()) {
  const sessionId = firstString(input.context?.threadId, input.context?.sessionId, input.threadId);
  if (!sessionId) return null;
  return {
    id: derivedId("toolError", `toolError:${sessionId}:${input.tool ?? ""}`, ts),
    sessionId, source: "alma", rawType: "tool.onError",
    status: "tool_error", timestamp: ts,
  };
}

export function fromAlmaPermissionRequest(input = {}, ts = Date.now()) {
  const sessionId = firstString(
    input.threadId, input.sessionId, input.context?.threadId, input.context?.sessionId,
  );
  if (!sessionId) return null;
  return {
    id: derivedId("permission", `permission:${sessionId}`, ts),
    sessionId, source: "alma", rawType: "permission.request",
    status: "permission_asked", timestamp: ts,
  };
}

const PANEL_HTML = `
<style>body{font-family:system-ui,sans-serif;padding:12px;color:var(--alma-foreground,#111);background:var(--alma-background,#fff)}li{margin:6px 0}code{font-size:12px}</style>
<h3>Alma–Dot Bridge</h3>
<p>Registered tasks only. Empty list = collecting nothing.</p>
<ul id="list"></ul>
<script>
  const list = document.getElementById('list');
  alma.onMessage((state) => {
    list.replaceChildren(...(state.tasks || []).map((t) => {
      const li = document.createElement('li');
      li.textContent = [t.taskId, t.source, t.phase, 'round ' + t.round,
        t.completedRound ? 'completedRound=true' : 'completedRound=false'].join(' · ');
      return li;
    }));
  });
  alma.postMessage({ type: 'ready' });
</script>`;

export async function activate(context) {
  const logger = context.logger ?? console;
  const bridge = new Bridge(almaKV(context.storage.local));
  const disposables = [];

  const enabled = await context.settings?.get("enabled", false).catch(() => false);
  if (enabled !== true) {
    logger.info?.("alma-dot-bridge: disabled by setting (opt-in); collecting nothing");
    return { dispose() { for (const d of disposables.splice(0)) d.dispose?.(); } };
  }

  const on = (name, extract) => {
    try {
      const sub = context.events.on(name, async (input) => {
        try {
          const c = extract(input ?? {});
          if (c) await bridge.ingest(c);
        } catch (e) { logger.warn?.(`alma-dot-bridge hook ${name} failed`, e); }
      });
      if (sub?.dispose) disposables.push(sub);
    } catch (e) {
      logger.warn?.(`alma-dot-bridge: hook ${name} unavailable: ${e?.message ?? e}`);
    }
  };
  on("chat.message.willSend", (i) => fromAlmaWillSend(i));
  on("chat.message.didReceive", (i) => fromAlmaDidReceive(i));
  on("chat.subagent.didComplete", (i) => fromAlmaSubagentDidComplete(i));
  on("tool.onError", (i) => fromAlmaToolOnError(i));
  on("permission.request", (i) => fromAlmaPermissionRequest(i));

  const tool = (id, description, parameters, execute) => {
    const d = context.tools.register(id, { description, parameters, execute });
    if (d?.dispose) disposables.push(d);
    return d;
  };
  tool("register_task", "Register a Dot task for event capture (explicit opt-in).",
    { type: "object", properties: {
        taskId: { type: "string" }, sessionId: { type: "string" },
        source: { type: "string", enum: ["alma", "opencode"] },
      }, required: ["taskId", "sessionId", "source"] },
    async (p) => ({ ok: true, task: await bridge.registerTask(p) }));
  tool("unregister_task", "Stop capturing a registered Dot task.",
    { type: "object", properties: { taskId: { type: "string" } }, required: ["taskId"] },
    async (p) => ({ ok: true, ...(await bridge.unregisterTask(p.taskId)) }));
  tool("list_tasks", "List registered Dot tasks and their round phases (no message content).",
    { type: "object", properties: {} },
    async () => ({ ok: true, tasks: await bridge.listTasks() }));
  tool("get_task_status", "Get one registered task's round state. idle != completed.",
    { type: "object", properties: { taskId: { type: "string" } }, required: ["taskId"] },
    async (p) => {
      const t = await bridge.getTask(p.taskId);
      return t ? { ok: true, task: t } : { ok: false, error: "not_registered" };
    });
  tool("get_stream_state", "Get persisted OpenCode SSE stream state (shared store deployments), if any.",
    { type: "object", properties: {} },
    async () => ({ ok: true, streamState: await bridge.getStreamState() }));
  tool("list_events", "List minimal envelopes for one registered task only.",
    { type: "object", properties: {
        taskId: { type: "string" }, limit: { type: "number" },
      }, required: ["taskId"] },
    async (p) => {
      const events = await bridge.listEvents(p.taskId, p.limit ?? 100);
      return events ? { ok: true, events } : { ok: false, error: "not_registered" };
    });

  try {
    const cmd = context.commands?.register("show_status", async () => {
      const tasks = await bridge.listTasks();
      context.ui?.showNotification?.(
        tasks.length ? tasks.map((t) => `${t.taskId}: ${t.phase}`).join("; ") : "No registered tasks",
        { type: "info" });
      return { ok: true, tasks };
    });
    if (cmd?.dispose) disposables.push(cmd);
  } catch (e) {
    logger.warn?.(`alma-dot-bridge command unavailable: ${e?.message ?? e}`);
  }

  try {
    const enablePanel = await context.settings?.get("enablePanel", true).catch(() => true);
    if (enablePanel !== false && context.ui?.createPanel) {
      const panel = context.ui.createPanel({
        id: "alma-dot-bridge", title: "Alma–Dot Bridge",
        icon: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M4 12h16M12 4v16"/></svg>',
        html: PANEL_HTML,
      });
      const sub = panel.onMessage(async (msg) => {
        if (msg?.type === "ready") panel.postMessage({ type: "state", tasks: await bridge.listTasks() });
      });
      if (sub?.dispose) disposables.push(sub);
      if (panel.dispose) disposables.push({ dispose: () => panel.dispose() });
      const button = context.ui.createToolbarButton?.({
        id: "alma-dot-bridge", icon: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M4 12h16M12 4v16"/></svg>',
        tooltip: "Alma–Dot Bridge", onClick: () => panel.toggle(),
      });
      if (button?.dispose) disposables.push({ dispose: () => button.dispose() });
    }
  } catch (e) {
    logger.warn?.(`alma-dot-bridge panel unavailable: ${e?.message ?? e}`);
  }

  return {
    async dispose() {
      for (const d of disposables.splice(0).reverse()) {
        try { await d.dispose?.(); } catch { /* best effort */ }
      }
    },
  };
}

export { Bridge };

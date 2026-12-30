# Alma–Dot Bridge (prototype)

Local, opt-in event bridge for Dot-dispatched Alma / Herdr / OpenCode agents.
When a registered agent submits, fails, is interrupted, or waits for approval,
the bridge persists a **minimal envelope** that Dot can query locally — no
polling of every chat, no message bodies, no credentials, no cloud calls.

> Status: prototype in this repo only. **Nothing is installed** (no plugin
> load, no global config change). One live standalone acceptance run against
> an independent local OpenCode service is recorded under “Acceptance
> evidence” below; plugin-path live load remains unverified.

## Verified official contract (only sources used)

Sources read: the bundled Alma `plugin-creator` SKILL.md, Alma
<https://alma.now/docs/plugins/hooks-events>, OpenCode
<https://opencode.ai/docs/build/api>, and
<https://opencode.ai/docs/build/plugins/server>.

### Alma plugin

- Directory: `manifest.json` + `main.ts` entry; Alma auto-compiles TS entry
  points (bundled Bun). Entry: `export async function activate(context)`,
  return `{ dispose() }`.
- Required manifest fields used here: `id`, `name`, `version`, `description`,
  `author`, `main`, `engines.alma`, `type` (array incl. `tool`/`ui`/`integration`),
  `permissions`, `activationEvents`, `contributes.{tools,commands,configuration}`.
- Hooks: `context.events.on(name, (input, output) => …)` returns a disposable.
- `chat.message.willSend` input: `{ threadId, content, parts, model, providerId }`.
- `chat.message.didReceive` (observable, fires after the assistant message is
  persisted; **only top-level turns that report token usage**; sub-agent turns
  use `chat.subagent.didComplete`) input:
  `{ threadId, message, model, providerId, response: { content, usage?,
  finishReason?, finishReasonNormalized?, providerResponseId? }, pricing? }`.
- `chat.subagent.didComplete` and `permission.request` are named in the bundled
  skill’s hook list, but the hooks page gives **no input schema** for them.
  This prototype subscribes defensively (failure is logged, other hooks keep
  working) and extracts only IDs tolerantly. Treat their payloads as unverified.
- Storage: `context.storage.local.{get,set,delete,keys}` (async).
  `context.storage.secrets` is **never used**.
- Tools: `context.tools.register(id, {description, parameters (plain JSON
  Schema), execute})` requires the `tools:register` permission — the only
  permission in `manifest.json`.
- UI: `context.ui.createPanel/createToolbarButton/createStatusBarItem`,
  `context.commands.register` (skill templates). Panel pages have no
  `localStorage`; state comes from the plugin via `postMessage`.

### OpenCode (corrections to common shorthand)

- The real event type names are **`session.execution.started|succeeded|failed|
  interrupted`**, not bare `execution.*`. Also verified:
  `permission.asked`, `permission.replied`, `session.idle`.
- Server plugin: `export default Plugin.define({ id, async setup(ctx) {…} })`;
  `setup` may return a cleanup function. Options arrive as `ctx.options` from
  the plugin entry `{ "package": …, "options": {…} }` in `opencode.json(c)` —
  this repo never edits that file.
- Events (in-plugin): `ctx.event.subscribe({ types, signal })` →
  `AsyncIterable`; pass `types` to receive only those; plugins never receive
  `server.connected`; unknown type names are ignored with a server-log warning.
- Events (standalone HTTP): `GET /api/event?types=…` (`event.subscribe`).
  Documented as **volatile**: a slow consumer overflows/fails the stream and
  **events during disconnection are missed** — reconnect therefore reports
  `missedPossible: true` and never claims replay.
  `session.prompt` likewise “returns once the message is queued, not when the
  agent finishes: wait with … the `session.execution.*` events”.
  Live-confirmed at acceptance: repeated `types` query parameters
  (`?types=A&types=B`) returned HTTP 200 from a local OpenCode 2.7.0 service.
- Wire envelope (schema list): `{ id, created (number, ms), metadata?, type,
  durable?, location?, data }`. The docs pages do not expand `data` inner
  fields, but the acceptance run **observed** `session.execution.started` and
  `session.execution.succeeded` events with exactly
  `{ id, created, type, data: { sessionID } }` and **no `executionID` field**
  — so `data.sessionID` is the verified session key for those two types, and
  round binding relies on the started→terminal event boundary (this repo’s
  tolerant extraction of other candidate keys remains only a fallback). No
  other `data` fields are kept. Payloads of other event types (`permission.*`,
  `failed`, `interrupted`, `session.idle`) were not observed live.
- Storage: `ctx.storage.{get,set,remove,scan({prefix,after,limit})}`.
- Version scope of the live observation: an independent local OpenCode 2.7.0
  service, `started`/`succeeded` only (see “Acceptance evidence”).

## Design

```
Alma hooks ──► Alma adapter ──┐
                              ├─► Bridge (opt-in registry + dedupe + state machine)
OpenCode ctx.event.subscribe ─┤        │
OpenCode GET /api/event (CLI)─┘        ▼
                          minimal envelopes + per-task round state (host KV / local JSON file)
                              │
                  Dot query: Alma plugin tools + panel, or cli.mjs
```

- **Opt-in, default deny.** `manifest.json` sets `enabled=false`; the Alma
  plugin subscribes to nothing until enabled **and** tasks are registered.
  The OpenCode plugin requires `options.enabled === true` and seeds its
  registry only from `options.tasks`. Empty registry ⇒ every event rejected
  (`not_registered`) and not stored. Unregistered sessions are never persisted.
- **Minimal envelope only** (`schemaVersion: 1`): `id, taskId, jobId,
  sessionId, source, rawType, status, timestamp, seq, round, association`
  (+ optional `sourceCreated`, `executionRef`, `gapBeforeTerminal`,
  `outOfOrder`). No message content, tool args/results,
  titles, paths, or credentials are accepted by `Bridge.ingest`
  (tests plant a sentinel string in inputs and assert it never reaches the
  store or the panel).
- **Statuses → round state, strictly bound.** Top-level turns: Alma
  `willSend→started`, `didReceive→succeeded`; OpenCode
  `session.execution.*→started|succeeded|failed|interrupted`,
  `permission.asked/replied` (non-terminal, asks counted), and
  `session.idle→idle` (**idle never equals completion** and never downgrades
  a terminal phase). A terminal only completes a round opened by an ingested
  `started` at/after registration (and, when the terminal carries an explicit
  execution ref, matching that ref); otherwise the minimal envelope is stored
  with `association` = `unbound_terminal` / `duplicate_terminal` /
  `ref_mismatch_terminal` / `stale_terminal` and `completedRound` stays
  false. Duplicate `started` while a round is open is flagged
  `duplicate_started`/`roundAmbiguous` instead of silently replacing the
  round. Alma `tool.onError→tool_error` and
  `chat.subagent.didComplete→subagent_succeeded` are observations, not
  completion. A terminal matching after a disconnect gap is
  `matched_after_gap` with `gapBeforeTerminal: true`.
- **Cross-process file store.** `fileKV` keeps no cached snapshot: every
  operation re-reads the JSON file under an in-process queue + cross-process
  lock file (exclusive create, pid-checked stale steal, bounded wait),
  writes via unique temp + atomic rename, and runs whole Bridge operations
  in one transaction. A long-lived SSE listener and a separate CLI
  `register`/`unregister` therefore share one live registry — dynamic
  revocation takes effect without restart, and concurrent writers lose
  nothing (gapless per-task `seq`). Corrupt JSON throws `StoreCorruptError`
  (fail closed; the file is left untouched, never silently cleared).
  Stream state (`connected|error|reconnecting|disconnected`, attempt,
  `missedPossible`, last event) is persisted in the same store and readable
  via the `get_stream_state` tool / `cli.mjs stream-state`; a gap flags open
  rounds `gapPossible`.
- **Dedupe & reconnect.** OpenCode events dedupe on the official event `id`.
  Alma hook inputs carry no official event id/timestamp, so the adapter
  derives one (`providerResponseId`/`message.id` when present, else
  timestamp+counter+hash) — adequate for the prototype, note as a limitation.
  The SSE client reconnects with backoff; duplicates after reconnect are
  deduped by the bridge, and missed-during-disconnect events are explicitly
  not claimed (volatile contract above). Its parser accepts any canonical
  blank-line separator (`\n\n`, `\r\n\r\n`, `\r\r`, mixed, split across
  chunks) under a hard buffer cap, revalidates the loopback URL before
  every attempt, and fetches with `redirect: 'error'` plus final-URL
  revalidation so a redirect cannot bounce it off-machine.
- **Least privilege.** Alma manifest permission is only `tools:register`
  (no network, shell, filesystem, or secrets). The CLI refuses non-loopback
  SSE URLs. Nothing listens on any port; nothing is sent anywhere.
- **Dot query surface.** Alma tools `register_task`, `unregister_task`,
  `list_tasks`, `get_task_status`, `list_events`, `get_stream_state`,
  command `show_status`, and an optional status panel listing registered
  tasks only. Standalone CLI (`cli.mjs`) covers the file-store deployment:
  `register|unregister|tasks|status|events|stream-state|ingest-opencode|sse`.
  Deployments do not share a live store in v1 (Alma storage vs OpenCode
  storage vs JSON file); pick one per task. Within the file-store
  deployment, listener and CLI processes share the same locked store.
- **MCP Events adapter: reserved, not implemented**
  (`core/mcp-events.mjs`). Waking Dot would require Dot’s official MCP
  Events/subscription capability, which the allowed docs do not specify.
  No unverified Dot cloud webhook exists here and **this bridge does not
  wake Dot**; Dot reads the local query surface until that capability ships.

## Files

| Path | Role |
| --- | --- |
| `manifest.json`, `main.ts` | Alma plugin (entry re-exports `core/alma-plugin.mjs`) |
| `opencode/index.ts` | OpenCode server-plugin entry (thin `Plugin.define` wrapper) |
| `core/store.mjs` | Registry, envelope store, dedupe, round state machine, KV adapters (Alma/OpenCode/file/memory) |
| `core/alma-plugin.mjs` | Alma hooks/tools/panel wiring |
| `core/opencode-plugin.mjs` | OpenCode `ctx.event.subscribe` wiring |
| `core/sse.mjs` | `GET /api/event` SSE parser + reconnecting subscriber |
| `core/mcp-events.mjs` | Reserved adapter stub (unsupported) |
| `cli.mjs` | Local query/ingest/SSE CLI (JSON output) |
| `test/` | `node:test` mock/fixture tests + synthetic OpenCode fixture |

## Tests (automated mock/fixture suite — no real sessions subscribed)

```bash
node --test        # Node ≥ 20, zero dependencies
```

Covers: empty-registry denial, non-registered rejection, dedupe, minimal
envelope shape + `association`, unbound/pre-registration/ref-mismatch/stale
terminals never completing a round, duplicate started/terminal, counted
permission asks, idle≠succeeded, disconnect-gap flagging, unregister; fake
Alma context (disabled-by-default, hook flow, sentinel content never
stored, tools, panel, dispose); fake OpenCode ctx (verified type list,
execution refs, storage-backed persistence, persisted stream state,
disabled default, bare `execution.*` rejected); SSE `\n\n`/`\r\n\r\n`/mixed
and chunk-split boundaries, buffer cap, loopback validation,
`redirect:'error'` + non-loopback final-URL refusal, reconnect with
duplicate replay + persisted `missedPossible` state; CLI
register→ingest→status→stream-state against a temp file store; and real
multi-process tests (spawned workers): concurrent cross-process
register/ingest with gapless seq, restart read-back, dynamic revocation of
a long-lived listener by a separate CLI process, and corrupt-store
fail-closed with the file byte-identical afterwards.

## Acceptance evidence

Two separate evidence kinds — do not conflate them:

1. **Automated fixture suite (29/29).** `node --test` at the repo root
   reported **29/29 pass**. Everything in the suite is mock/fixture or
   spawned local worker processes against synthetic events; no real session
   was subscribed by the suite itself.
2. **Real local turns (2 short turns).** Against an independent local
   OpenCode 2.7.0 service on a random localhost port (service stopped after
   the run; only an in-memory Basic-auth wrapper was used in the harness),
   two short minimal turns via a Muse model succeeded:
   - `GET /api/event` with repeated `types` query parameters returned
     HTTP 200.
   - `session.execution.started` and `session.execution.succeeded` were
     observed with shape `{ id, created, type, data: { sessionID } }` and no
     `executionID`.
   - Re-run through this repo’s standalone path
     (`streamOpenCodeEvents` + `fromOpenCodeEvent` + Bridge on `fileKV`):
     both events `accepted=true`, ending at `round=1`, `phase=succeeded`,
     `completedRound=true`, `seq=2`; a fresh Bridge instance re-reading the
     same store agreed.
   - **Not covered by this evidence:** the plugin was not installed (the
     verified path is the standalone library/CLI path, not in-plugin
     `ctx.event.subscribe`); `permission.*`, `failed`, and `interrupted`
     were not live-tested; no Dot cloud push or wake-up was tested or is
     claimed. No session IDs, credentials, ports, or local paths from the
     run are recorded here.

## Isolated install / uninstall (for Dot acceptance — not done here)

This repo was not installed anywhere and no global plugin dir/config was
touched. At acceptance, Dot may, in a **workspace-local staging copy only**:

1. Alma: copy this folder to `<workspace>/.alma/plugins/alma-dot-bridge/`
   (workspace-local dir per the bundled skill; alternatively a staging copy
   pointed to by `ALMA_PLUGINS_DIR` for the test instance), enable the plugin,
   set `enabled=true`, register tasks via the `register_task` tool, verify
   with `GET /api/plugins/alma-dot-bridge` (`status: "enabled"`).
2. OpenCode: load this folder as the plugin package from the workspace
   project config only, e.g. `plugins: [{ "package": "<path/to/this-folder>",
   "options": { "enabled": true, "tasks": [{ "taskId": "…", "sessionId": "…" }] } }]`
   (shape per build/plugins/server “Options”), `data.sessionID` is now live-confirmed for `started`/`succeeded`
   (see “Acceptance evidence”); confirm the remaining event types’
   payloads before relying on them.
3. Standalone: `node cli.mjs register …` then
   `node cli.mjs sse --url http://127.0.0.1:<port>/api/event`.

Uninstall: disable/remove only that copied folder (Alma: Settings → Plugins
or delete the workspace-local copy; OpenCode: remove the workspace config
entry Dot added), and delete `./.alma-dot-bridge/` if the CLI store was used.
`dispose()` hooks/tools/panel are wired for clean disable/reload.

## Not verified (explicit)

- Live Alma load of `main.ts` re-exporting `./core/*.mjs`, and live shapes of
  `chat.subagent.didComplete` / `permission.request` / Alma `tool.onError`
  context beyond the documented fields.
- Live OpenCode `data` payloads beyond the observed
  `session.execution.started|succeeded` (`permission.*`, `failed`,
  `interrupted`, `session.idle`), the in-plugin `ctx.event.subscribe` path
  (the acceptance run used the standalone HTTP path), and any “2.7.0”
  specifics beyond the two observed event types. The repeated-`types` query
  encoding on `GET /api/event` **is** verified (HTTP 200).
- OpenCode-plugin-side query tools for Dot (registration there is via
  `options.tasks`; querying that store is a follow-up needing a verified
  tool-registration shape). Cross-host shared store is out of v1 scope.
- Any Dot-side wake-up: requires Dot’s official MCP Events subscription.
- File-lock semantics are tested on this Windows host only; other OSes are
  unverified (the lock relies on exclusive-create + rename, with a bounded
  wait rather than silent overwrite on timeout).

#!/usr/bin/env node
// Local query / standalone-ingest CLI for Dot. Reads/writes only the local
// JSON store (--store, env ALMA_DOT_BRIDGE_STORE, default
// ./.alma-dot-bridge/store.json). No public listening; `sse` mode only
// connects to an explicitly given loopback URL of the user's own OpenCode
// server. Commands print JSON to stdout.
//
//   node cli.mjs register   --task T --session S --source alma|opencode
//   node cli.mjs unregister --task T
//   node cli.mjs tasks
//   node cli.mjs status     --task T
//   node cli.mjs events     --task T [--limit N]
//   node cli.mjs ingest-opencode --file events.jsonl   (JSONL of raw events)
//   node cli.mjs sse --url http://127.0.0.1:<port>/api/event

import { Bridge, fileKV } from "./core/store.mjs";
import { fromOpenCodeEvent, OPENCODE_EVENT_TYPES } from "./core/opencode-plugin.mjs";
import { assertLoopbackEventUrl, streamOpenCodeEvents } from "./core/sse.mjs";

function args(argv) {
  const out = { _: [] };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a.startsWith("--")) out[a.slice(2)] = argv[i + 1] && !argv[i + 1].startsWith("--") ? argv[++i] : true;
    else out._.push(a);
  }
  return out;
}

export async function main(argv = process.argv.slice(2), io = {}) {
  const a = args(argv);
  const print = io.print ?? ((s) => console.log(s));
  const storePath = a.store ?? process.env.ALMA_DOT_BRIDGE_STORE ?? ".alma-dot-bridge/store.json";
  const bridge = io.bridge ?? new Bridge(await fileKV(storePath), { now: io.now });
  const cmd = a._[0];
  try {
    switch (cmd) {
      case "register": {
        const task = await bridge.registerTask({
          taskId: a.task, sessionId: a.session, source: a.source ?? "opencode",
        });
        print(JSON.stringify({ ok: true, task }, null, 2));
        return 0;
      }
      case "unregister":
        print(JSON.stringify({ ok: true, ...(await bridge.unregisterTask(a.task)) }, null, 2));
        return 0;
      case "tasks":
        print(JSON.stringify({
          ok: true, tasks: await bridge.listTasks(), streamState: await bridge.getStreamState(),
        }, null, 2));
        return 0;
      case "stream-state":
        print(JSON.stringify({ ok: true, streamState: await bridge.getStreamState() }, null, 2));
        return 0;
      case "status": {
        const t = await bridge.getTask(a.task);
        print(JSON.stringify(t ? { ok: true, task: t } : { ok: false, error: "not_registered" }, null, 2));
        return t ? 0 : 2;
      }
      case "events": {
        const events = await bridge.listEvents(a.task, Number(a.limit ?? 100));
        print(JSON.stringify(events ? { ok: true, events } : { ok: false, error: "not_registered" }, null, 2));
        return events ? 0 : 2;
      }
      case "ingest-opencode": {
        const fs = await import("node:fs/promises");
        const text = await fs.readFile(a.file, "utf8");
        let accepted = 0, rejected = 0;
        for (const line of text.split(/\r?\n/)) {
          if (!line.trim()) continue;
          const c = fromOpenCodeEvent(JSON.parse(line));
          if (!c) { rejected++; continue; }
          const r = await bridge.ingest(c);
          if (r.accepted) accepted++; else rejected++;
        }
        print(JSON.stringify({ ok: true, accepted, rejected }, null, 2));
        return 0;
      }
      case "sse": {
        const url = assertLoopbackEventUrl(a.url);
        const controller = new AbortController();
        const stopAfter = Number(a["max-events"] ?? 0);
        let seen = 0;
        await streamOpenCodeEvents({
          url, types: OPENCODE_EVENT_TYPES,
          signal: controller.signal, stateStore: bridge,
          fetchImpl: io.fetchImpl, sleep: io.sleep,
          onEvent: async (event) => {
            const c = fromOpenCodeEvent(event);
            if (c) await bridge.ingest(c);
            seen++;
            if (stopAfter > 0 && seen >= stopAfter) controller.abort();
          },
        });
        return 0;
      }
      default:
        print(JSON.stringify({ ok: false, error: "unknown_command", usage:
          "register|unregister|tasks|status|events|stream-state|ingest-opencode|sse" }, null, 2));
        return 2;
    }
  } catch (e) {
    print(JSON.stringify({ ok: false, error: String(e?.message ?? e) }, null, 2));
    return 2;
  }
}

import { pathToFileURL } from "node:url";
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  process.exitCode = await main();
}

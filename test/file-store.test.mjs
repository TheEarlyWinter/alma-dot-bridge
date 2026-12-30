import { test } from "node:test";
import assert from "node:assert/strict";
import { spawn, execFile } from "node:child_process";
import { mkdtemp, rm, readFile, writeFile } from "node:fs/promises";
import { promisify } from "node:util";
import path from "node:path";
import { Bridge, fileKV, StoreCorruptError } from "../core/store.mjs";

const execFileP = promisify(execFile);
const WORKER = path.join(process.cwd(), "test/fixtures/worker.mjs");
const CLI = path.join(process.cwd(), "cli.mjs");
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function runWorker(args) {
  return execFileP(process.execPath, [WORKER, ...args], { timeout: 30_000 });
}

async function waitFor(predicate, timeoutMs = 8_000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await sleep(15);
  }
  throw new Error("waitFor timed out");
}

test("dual-process: concurrent registers + same-task ingests lose nothing; restart reads evidence; corrupt file fails closed",
  { timeout: 60_000 }, async () => {
    const dir = await mkdtemp(path.join(process.cwd(), ".test-tmp-"));
    const store = path.join(dir, "store.json");
    try {
      // Three separate processes register concurrently.
      await Promise.all([
        runWorker(["register", store, "job-a", "ses-a"]),
        runWorker(["register", store, "job-b", "ses-b"]),
        runWorker(["register", store, "job-c", "ses-c"]),
      ]);

      // Two separate processes ingest the SAME task concurrently.
      await Promise.all([
        runWorker(["ingest-many", store, "job-a", "ses-a", "w1", "15"]),
        runWorker(["ingest-many", store, "job-a", "ses-a", "w2", "15"]),
      ]);

      // CLI process registers another task on the same store.
      const { stdout } = await execFileP(process.execPath,
        [CLI, "register", "--task", "job-d", "--session", "ses-d", "--source", "opencode", "--store", store]);
      assert.equal(JSON.parse(stdout).ok, true);
      await runWorker(["ingest-many", store, "job-d", "ses-d", "wd", "3"]);

      // Fresh instance (restart) sees everything: no lost registrations/events,
      // per-task seq is a gapless 1..N despite cross-process writers.
      const bridge = new Bridge(await fileKV(store));
      const tasks = await bridge.listTasks();
      assert.deepEqual(tasks.map((t) => t.taskId), ["job-a", "job-b", "job-c", "job-d"]);
      const eventsA = await bridge.listEvents("job-a", 100);
      assert.equal(eventsA.length, 30);
      assert.deepEqual(eventsA.map((e) => e.seq).sort((x, y) => x - y),
        Array.from({ length: 30 }, (_, i) => i + 1));
      assert.equal(new Set(eventsA.map((e) => e.id)).size, 30);
      const eventsD = await bridge.listEvents("job-d", 100);
      assert.equal(eventsD.length, 3);
      assert.equal(eventsD[0].association, "round_start");
    } finally {
      await rm(dir, { recursive: true, force: true });
    }

    // Corrupt file: fail closed, bytes untouched.
    const dir2 = await mkdtemp(path.join(process.cwd(), ".test-tmp-"));
    try {
      const badStore = path.join(dir2, "store.json");
      const garbage = "not json{{{";
      await writeFile(badStore, garbage, "utf8");
      const bridge = new Bridge(await fileKV(badStore));
      await assert.rejects(() => bridge.listTasks(), StoreCorruptError);
      await assert.rejects(
        () => bridge.registerTask({ taskId: "x", sessionId: "y", source: "opencode" }),
        StoreCorruptError);
      assert.equal(await readFile(badStore, "utf8"), garbage);
    } finally {
      await rm(dir2, { recursive: true, force: true });
    }
  });

test("dynamic revocation: long-lived listener process stops accepting after a separate CLI unregister",
  { timeout: 60_000 }, async () => {
    const dir = await mkdtemp(path.join(process.cwd(), ".test-tmp-"));
    const store = path.join(dir, "store.json");
    let child;
    try {
      await runWorker(["register", store, "job-dyn", "ses-dyn"]);
      child = spawn(process.execPath,
        [WORKER, "loop-ingest", store, "job-dyn", "ses-dyn", "dyn", "25"],
        { stdio: ["ignore", "pipe", "pipe"] });
      let buffer = "";
      child.stdout.on("data", (d) => { buffer += d; });
      const acks = () => buffer.split("\n").filter((l) => l.startsWith("ACK ")).map((l) => l.slice(4) === "true");

      await waitFor(() => acks().length >= 4);
      assert.ok(acks().slice(0, 4).every(Boolean));

      // Separate CLI process revokes while the listener keeps running.
      await execFileP(process.execPath,
        [CLI, "unregister", "--task", "job-dyn", "--store", store]);
      await sleep(150); // settle: anything already ACKed was pre-revoke
      const settledCount = acks().length;
      await waitFor(() => acks().length >= settledCount + 3);
      const after = acks().slice(settledCount);
      assert.ok(after.length >= 3);
      assert.ok(after.every((a) => a === false),
        `listener accepted events after cross-process revocation: ${after.join(",")}`);
    } finally {
      child?.kill();
      await sleep(50);
      await rm(dir, { recursive: true, force: true });
    }
  });

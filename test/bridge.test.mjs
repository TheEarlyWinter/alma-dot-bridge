import { test } from "node:test";
import assert from "node:assert/strict";
import { Bridge, memoryKV } from "../core/store.mjs";

const REG_NOW = 1735689000000; // before all event timestamps below
const T = (s) => 1735689600000 + s * 1000;
const mk = () => new Bridge(memoryKV(), { now: () => REG_NOW });
const oc = (id, status, ts, sessionId = "ses-1", roundRef) => ({
  id, sessionId, source: "opencode", rawType: `session.execution.${status}`, status, timestamp: ts,
  ...(roundRef ? { roundRef } : {}),
});

test("empty registry rejects everything; non-registered session rejected and not stored", async () => {
  const kv = memoryKV();
  const b = new Bridge(kv, { now: () => REG_NOW });
  assert.equal((await b.ingest(oc("e1", "succeeded", T(1)))).reason, "not_registered");

  await b.registerTask({ taskId: "job-1", sessionId: "ses-1", source: "opencode" });
  assert.equal((await b.ingest(oc("e2", "succeeded", T(1), "ses-other"))).reason, "not_registered");
  const events = await b.listEvents("job-1");
  assert.equal(events.length, 0);
  assert.equal(JSON.stringify([...kv._map.values()]).includes("ses-other"), false);
});

test("duplicate event id is deduped; envelope is minimal and carries association", async () => {
  const b = mk();
  await b.registerTask({ taskId: "job-1", sessionId: "ses-1", source: "opencode" });
  const r1 = await b.ingest(oc("dup-1", "started", T(1)));
  const r2 = await b.ingest(oc("dup-1", "started", T(1)));
  assert.equal(r1.accepted, true);
  assert.equal(r1.envelope.association, "round_start");
  assert.equal(r2.reason, "duplicate");
  const events = await b.listEvents("job-1");
  assert.equal(events.length, 1);
  assert.deepEqual(Object.keys(events[0]).sort(), [
    "association", "id", "jobId", "round", "schemaVersion", "sessionId",
    "seq", "source", "status", "taskId", "timestamp", "rawType",
  ].sort());
});

test("terminal without a registered round start is unbound, never completion", async () => {
  const b = mk();
  await b.registerTask({ taskId: "job-1", sessionId: "ses-1", source: "opencode" });
  const r = await b.ingest(oc("u1", "succeeded", T(1)));
  assert.equal(r.envelope.association, "unbound_terminal");
  let [task] = await b.listTasks();
  assert.equal(task.phase, "none");
  assert.equal(task.completedRound, false);
  assert.equal(task.openRound, false);

  // Pre-registration started opens nothing; its terminal stays unbound.
  const pre = await b.ingest(oc("u2", "started", REG_NOW - 1000));
  assert.equal(pre.envelope.association, "pre_registration_started");
  const r2 = await b.ingest(oc("u3", "succeeded", T(2)));
  assert.equal(r2.envelope.association, "unbound_terminal");

  // A proper started -> succeeded sequence completes round 1.
  await b.ingest(oc("u4", "started", T(3)));
  const done = await b.ingest(oc("u5", "succeeded", T(4)));
  assert.equal(done.envelope.association, "matched_terminal");
  [task] = await b.listTasks();
  assert.equal(task.completedRound, true);
  assert.equal(task.round, 1);
});

test("explicit execution ref mismatch is distinguishable and does not complete the round", async () => {
  const b = mk();
  await b.registerTask({ taskId: "job-1", sessionId: "ses-1", source: "opencode" });
  await b.ingest(oc("s1", "started", T(1), "ses-1", "exec-1"));
  const wrong = await b.ingest(oc("s2", "succeeded", T(2), "ses-1", "exec-2"));
  assert.equal(wrong.envelope.association, "ref_mismatch_terminal");
  let [task] = await b.listTasks();
  assert.equal(task.phase, "running");
  assert.equal(task.completedRound, false);

  const right = await b.ingest(oc("s3", "succeeded", T(3), "ses-1", "exec-1"));
  assert.equal(right.envelope.association, "matched_terminal");
  [task] = await b.listTasks();
  assert.equal(task.completedRound, true);

  const dup = await b.ingest(oc("s4", "failed", T(4)));
  assert.equal(dup.envelope.association, "duplicate_terminal");
  [task] = await b.listTasks();
  assert.equal(task.phase, "succeeded");
});

test("idle is not completion; idle after terminal does not downgrade", async () => {
  const b = mk();
  await b.registerTask({ taskId: "job-1", sessionId: "ses-1", source: "opencode" });
  await b.ingest(oc("a1", "started", T(1)));
  await b.ingest({ ...oc("a2", "idle", T(2)), rawType: "session.idle" });
  let [task] = await b.listTasks();
  assert.equal(task.phase, "idle");
  assert.equal(task.completedRound, false);
  assert.equal(task.openRound, true);

  await b.ingest(oc("a3", "succeeded", T(3)));
  [task] = await b.listTasks();
  assert.equal(task.phase, "succeeded");
  assert.equal(task.completedRound, true);

  await b.ingest({ ...oc("a4", "idle", T(4)), rawType: "session.idle" });
  [task] = await b.listTasks();
  assert.equal(task.phase, "succeeded");
  assert.equal(task.completedRound, true);
});

test("multiple permission asks are counted and distinguishable; failed/interrupted terminal", async () => {
  const b = mk();
  await b.registerTask({ taskId: "job-1", sessionId: "ses-1", source: "opencode" });
  await b.registerTask({ taskId: "job-2", sessionId: "ses-2", source: "opencode" });
  const oc2 = (id, status, ts) => oc(id, status, ts, "ses-2");

  await b.ingest(oc("p1", "started", T(1)));
  const ask1 = await b.ingest({ ...oc("p2", "permission_asked", T(2)), rawType: "permission.asked" });
  assert.equal(ask1.envelope.association, "round_permission");
  const ask2 = await b.ingest({ ...oc("p2b", "permission_asked", T(3)), rawType: "permission.asked" });
  assert.equal(ask2.envelope.association, "duplicate_permission");
  let [t1] = await b.listTasks();
  assert.equal(t1.permissionPendingCount, 2);
  assert.equal(t1.phase, "awaiting_permission");

  await b.ingest({ ...oc("p3", "permission_replied", T(4)), rawType: "permission.replied" });
  [t1] = await b.listTasks();
  assert.equal(t1.permissionPendingCount, 1);
  assert.equal(t1.phase, "awaiting_permission");
  await b.ingest({ ...oc("p4", "permission_replied", T(5)), rawType: "permission.replied" });
  [t1] = await b.listTasks();
  assert.equal(t1.phase, "running");
  const stray = await b.ingest({ ...oc("p4b", "permission_replied", T(6)), rawType: "permission.replied" });
  assert.equal(stray.envelope.association, "unmatched_permission_reply");

  await b.ingest(oc("p5", "failed", T(7)));
  await b.ingest(oc2("q1", "started", T(1)));
  await b.ingest(oc2("q2", "interrupted", T(2)));
  const tasks = await b.listTasks();
  assert.equal(tasks.find((t) => t.taskId === "job-1").phase, "failed");
  assert.equal(tasks.find((t) => t.taskId === "job-1").completedRound, false);
  assert.equal(tasks.find((t) => t.taskId === "job-2").phase, "interrupted");
});

test("out-of-order stale started/duplicate terminal do not regress; duplicate started flagged; later started opens round 2", async () => {
  const b = mk();
  await b.registerTask({ taskId: "job-1", sessionId: "ses-1", source: "opencode" });
  await b.ingest(oc("o1", "started", T(1)));
  const dupStart = await b.ingest(oc("o1b", "started", T(2)));
  assert.equal(dupStart.envelope.association, "duplicate_started");
  let [task] = await b.listTasks();
  assert.equal(task.round, 1);
  assert.equal(task.roundAmbiguous, true);

  await b.ingest(oc("o2", "succeeded", T(5)));
  const late = await b.ingest(oc("o3", "started", T(2)));
  assert.equal(late.envelope.association, "stale_started");
  assert.equal(late.envelope.outOfOrder, true);
  [task] = await b.listTasks();
  assert.equal(task.phase, "succeeded");
  assert.equal(task.round, 1);

  const lateFail = await b.ingest(oc("o4", "failed", T(6)));
  assert.equal(lateFail.envelope.association, "duplicate_terminal");
  [task] = await b.listTasks();
  assert.equal(task.phase, "succeeded");

  const staleTerm = await b.ingest(oc("o5", "succeeded", T(1)));
  assert.equal(staleTerm.envelope.association, "duplicate_terminal");

  await b.ingest(oc("o6", "started", T(7)));
  [task] = await b.listTasks();
  assert.equal(task.phase, "running");
  assert.equal(task.round, 2);
  assert.equal(task.completedRound, false);
  assert.equal(task.roundAmbiguous, false);
});

test("stale terminal earlier than round start does not complete it", async () => {
  const b = mk();
  await b.registerTask({ taskId: "job-1", sessionId: "ses-1", source: "opencode" });
  await b.ingest(oc("t1", "started", T(5)));
  const stale = await b.ingest(oc("t2", "succeeded", T(1)));
  assert.equal(stale.envelope.association, "stale_terminal");
  const [task] = await b.listTasks();
  assert.equal(task.phase, "running");
  assert.equal(task.completedRound, false);
});

test("disconnect gap is persisted on state + stream state, and surfaces on the next terminal", async () => {
  const b = mk();
  await b.registerTask({ taskId: "job-1", sessionId: "ses-1", source: "opencode" });
  await b.ingest(oc("g1", "started", T(1)));
  await b.recordStreamState({ state: "reconnecting", attempt: 1, missedPossible: true });
  const stream = await b.getStreamState();
  assert.equal(stream.state, "reconnecting");
  assert.equal(stream.missedPossible, true);
  let [task] = await b.listTasks();
  assert.equal(task.gapPossible, true);

  const done = await b.ingest(oc("g2", "succeeded", T(2)));
  assert.equal(done.envelope.association, "matched_after_gap");
  assert.equal(done.envelope.gapBeforeTerminal, true);
  [task] = await b.listTasks();
  assert.equal(task.completedRound, true);
  assert.equal(task.gapPossible, false);
});

test("unregister stops capture; queries for unknown task return null/not_registered", async () => {
  const b = mk();
  await b.registerTask({ taskId: "job-1", sessionId: "ses-1", source: "opencode" });
  await b.unregisterTask("job-1");
  assert.equal((await b.ingest(oc("u1", "succeeded", T(1)))).reason, "not_registered");
  assert.equal(await b.getTask("job-1"), null);
  assert.equal(await b.listEvents("job-1"), null);
});

import test from "node:test";
import assert from "node:assert/strict";
import { copyFile, mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import firestormWatchExtension, {
  type BufferedEventRecord,
  type JobActivityEvent,
  WatchBuffer,
  createDeliveryPolicy,
  formatEventDigest,
  formatJobDigest,
  isFirestormEventUrgent,
  isJobEventUrgent,
  updateDeliveryPolicy,
} from "../extensions/firestorm-watch.ts";

function ev(id: string, overrides: Partial<BufferedEventRecord> = {}): BufferedEventRecord {
  return {
    id,
    job_id: "sv-ktf",
    kind: "dispatch",
    source: "session_registered",
    summary: `Session ${id}`,
    ...overrides,
  };
}

test("WatchBuffer compacts high-rate events in batch mode and flushes on maxBuffer", () => {
  const policy = createDeliveryPolicy({ delivery: "batch", flush_seconds: 300, max_buffer: 4 });
  const buf = new WatchBuffer<BufferedEventRecord>(policy, isFirestormEventUrgent);

  assert.deepEqual(buf.push([ev("1"), ev("2")], 1000), { shouldFlush: false, urgentTriggered: false });
  assert.equal(buf.size, 2);

  assert.deepEqual(
    buf.push([ev("3", { kind: "lifecycle", source: "pr_head_changed", pr: 1202, summary: "Head moved" }), ev("4")], 61000),
    { shouldFlush: true, urgentTriggered: false },
  );

  const batch = buf.drain();
  assert.equal(buf.size, 0);
  const text = formatEventDigest("activity", batch, { mode: "batch" });
  assert.match(text, /Firestorm digest `activity` \(4 event\(s\) over 1m\):/);
  assert.match(text, /\[dispatch\/session_registered\] \(sv-ktf\) ×3: Session 4/);
  assert.match(text, /\[lifecycle\/pr_head_changed\] PR#1202 \(sv-ktf\): Head moved/);
});

test("WatchBuffer urgent bypass flushes buffered ambient context together with urgent event", () => {
  const policy = createDeliveryPolicy({
    delivery: "ambient",
    urgent_kinds: ["notification"],
    urgent_sources: ["review_repair_circuit_open"],
  });
  const buf = new WatchBuffer<BufferedEventRecord>(policy, isFirestormEventUrgent);

  assert.deepEqual(buf.push([ev("a1"), ev("a2")], 1000), { shouldFlush: false, urgentTriggered: false });
  const outcome = buf.push(
    [ev("u1", { kind: "notification", source: "agent_notification", summary: "Runner wedged" })],
    5000,
  );
  assert.deepEqual(outcome, { shouldFlush: true, urgentTriggered: true });

  const digest = formatEventDigest("mixed", buf.drain(), { mode: "ambient" });
  assert.match(digest, /Urgent:\n\s+- \[notification\/agent_notification\] \(sv-ktf\): Runner wedged/);
  assert.match(digest, /Buffered activity:\n\s+- \[dispatch\/session_registered\] \(sv-ktf\) ×2: Session a2/);
});

test("WatchBuffer ambient mode enforces maxBuffer and tracks dropped count", () => {
  const policy = createDeliveryPolicy({ delivery: "ambient", max_buffer: 2 });
  const buf = new WatchBuffer<BufferedEventRecord>(policy, isFirestormEventUrgent);

  assert.deepEqual(buf.push([ev("1"), ev("2"), ev("3"), ev("4")], 1000), { shouldFlush: false, urgentTriggered: false });
  assert.equal(buf.size, 2);
  assert.equal(buf.droppedCount, 2);

  const digest = formatEventDigest("quiet", buf.drain(), { mode: "ambient" });
  assert.match(digest, /2 event\(s\) over instant, 2 dropped/);
  assert.match(digest, /Session 4/);
});

test("updateDeliveryPolicy switches modes live and updates default wakeOnFlush", () => {
  const policy = createDeliveryPolicy({ delivery: "push" });
  assert.equal(policy.wakeOnFlush, true);

  updateDeliveryPolicy(policy, { delivery: "ambient" });
  assert.equal(policy.delivery, "ambient");
  assert.equal(policy.wakeOnFlush, false);

  updateDeliveryPolicy(policy, { delivery: "batch", flush_seconds: 600, urgent_kinds: ["error"] });
  assert.equal(policy.delivery, "batch");
  assert.equal(policy.flushSeconds, 600);
  assert.equal(policy.wakeOnFlush, true);
  assert.ok(policy.urgentKinds.has("error"));
});

test("formatJobDigest compacts repeated session transitions", () => {
  const policy = createDeliveryPolicy({ delivery: "batch" });
  const buf = new WatchBuffer<JobActivityEvent>(policy, isJobEventUrgent);
  buf.push(
    [
      {
        job_id: "sv-ktf",
        session_id: "sv22ff-1",
        persona: "supervisor",
        reason: "turn_completed_idle",
        status: "running",
        activity_label: "Idle",
        attention_count: 0,
        attention_question_id: null,
        atMs: 1000,
      },
    ],
    1000,
  );
  buf.push(
    [
      {
        job_id: "sv-ktf",
        session_id: "sv22ff-1",
        persona: "supervisor",
        reason: "turn_completed_idle",
        status: "running",
        activity_label: "Idle",
        attention_count: 0,
        attention_question_id: null,
        atMs: 61000,
      },
    ],
    61000,
  );
  const text = formatJobDigest("sv-ktf", "http://127.0.0.1:8766", buf.drain(), { mode: "batch" });
  assert.match(text, /Firestorm job digest for `sv-ktf` \(2 transition\(s\) over 1m\)/);
  assert.match(text, /sv22ff-1 \[supervisor\]: turn_completed_idle ×2/);
});

function watchHarness(t: import("node:test").TestContext) {
  const tools = new Map<string, any>();
  const handlers = new Map<string, (...args: any[]) => any>();
  const sent: Array<{ msg: any; opts: any }> = [];
  firestormWatchExtension({
    registerTool(tool: any) {
      tools.set(tool.name, tool);
    },
    on(event: string, fn: (...args: any[]) => any) {
      handlers.set(event, fn);
    },
    sendMessage(msg: any, opts: any) {
      sent.push({ msg, opts });
    },
  } as any);
  t.after(() => handlers.get("session_shutdown")?.());
  const call = (suffix: string, params: Record<string, unknown> = {}) =>
    tools.get(`firestorm_${suffix}`).execute("test", params, undefined, undefined, { hasUI: false });
  return { call, sent };
}

function eventHarness(t: import("node:test").TestContext) {
  t.mock.timers.enable({ apis: ["setInterval"] });
  const harness = watchHarness(t);
  const seed = ev("seed-0");
  let feed = [seed];
  const fetch = t.mock.method(globalThis, "fetch", async () => Response.json({ events: feed }));
  return {
    ...harness,
    fetch,
    async tick(ms: number, newestFirst: BufferedEventRecord[]) {
      feed = [...newestFirst, seed];
      t.mock.timers.tick(ms);
      // Complete fetch and JSON microtasks started by this controlled poll.
      await new Promise<void>((resolve) => setImmediate(resolve));
    },
  };
}

const base_url = "http://example.invalid";

test("default push shows every matching notice from a single poll", async (t) => {
  const { call, sent, tick } = eventHarness(t);
  const armed = await call("watch_events", { name: "push", sources: ["agent_notification"], base_url });
  assert.equal(armed.details.policy.delivery, "push");
  assert.equal(sent.length, 0);
  const notices = Array.from({ length: 6 }, (_, i) => ev(`notice-${i}`, {
    kind: "notification", source: "agent_notification", summary: `Distinct notice ${i}`,
  }));
  const newestFirst = [...notices].reverse();
  await tick(15_000, newestFirst);
  assert.equal(sent.length, 1);
  assert.equal(sent[0].opts.triggerTurn, true);
  assert.deepEqual(sent[0].msg.details.events.map((e: BufferedEventRecord) => e.id), notices.map((e) => e.id));
  assert.deepEqual(sent[0].msg.content.split("\n"), [
    "Firestorm event stream `push` matched 6 event(s):",
    ...notices.map((e) => `- [notification/agent_notification] (sv-ktf): ${e.summary}`),
  ]);
  await tick(15_000, newestFirst);
  assert.equal(sent.length, 1, "unchanged feed must not replay seeds or delivered events");
});

test("event watch reconfiguration preserves the backlog and seen IDs", async (t) => {
  const { call, sent, tick, fetch } = eventHarness(t);
  const armed = await call("watch_events", { name: "activity", delivery: "ambient", interval_seconds: 15, base_url });
  assert.equal(armed.details.policy.delivery, "ambient");
  const backlog = [ev("three"), ev("two"), ev("one")];
  await tick(15_000, backlog);
  assert.equal(sent.length, 0);
  assert.match((await call("watches")).content[0].text, /activity .*buffered=3/);
  const updated = await call("watch_configure", {
    name: "activity", delivery: "batch", max_buffer: 2, flush_now: true,
  });
  assert.equal(fetch.mock.callCount(), 2, "configuration does not reseed the feed");
  assert.equal(updated.details.flushed, true);
  assert.equal(sent.length, 1);
  assert.equal(sent[0].opts.triggerTurn, true);
  assert.deepEqual(sent[0].msg.details.events.map((e: BufferedEventRecord) => e.id), ["one", "two", "three"]);
  assert.equal(sent[0].msg.details.dropped, 0);
  assert.match(sent[0].msg.content, /3 event\(s\).*\n.*×3: Session three/);

  await call("watch_configure", { name: "activity", delivery: "ambient" });
  await tick(15_000, [ev("four"), ...backlog]);
  assert.equal(sent.length, 1, "ambient collection must not wake the agent");
  const drained = await call("watch_flush", { names: ["activity"] });
  assert.match(drained.content[0].text, /1 event\(s\).*\n.*Session four/);
  assert.equal(sent.length, 1, "manual flush returns the digest without sending a message");
  assert.match((await call("watch_flush", { names: ["activity"] })).content[0].text, /No buffered events/);
  await assert.rejects(() => call("watch_configure", { name: "absent", delivery: "batch" }), /No configurable event watch/);
});

test("batch watch polls independently and obeys the digest timer and wake policy", async (t) => {
  const { call, sent, tick } = eventHarness(t);
  const armed = await call("watch_events", {
    name: "batch", delivery: "batch", flush_seconds: 20, wake_on_flush: false,
    urgent_kinds: ["notification"], base_url,
  });
  assert.equal(armed.details.interval_seconds, 15);
  await tick(15_000, [ev("first")]);
  assert.equal(sent.length, 0);
  await tick(5_000, [ev("first")]);
  assert.equal(sent.length, 1);
  assert.equal(sent[0].opts.triggerTurn, false);
  assert.match(sent[0].msg.content, /Session first/);
  await tick(10_000, [ev("urgent", { kind: "notification" }), ev("first")]);
  assert.equal(sent.length, 2, "urgent event bypasses the digest timer");
  assert.equal(sent[1].opts.triggerTurn, true);
  assert.match(sent[1].msg.content, /Urgent:\n.*Session urgent/);
});

function jobHarness(t: import("node:test").TestContext) {
  const sockets: FakeSocket[] = [];
  class FakeSocket {
    onmessage?: (event: { data: string }) => void;
    constructor() { sockets.push(this); }
    close() {}
  }
  const originalWebSocket = globalThis.WebSocket;
  globalThis.WebSocket = FakeSocket as unknown as typeof WebSocket;
  t.after(() => { globalThis.WebSocket = originalWebSocket; });
  const harness = watchHarness(t);
  return {
    ...harness,
    sockets,
    frame(...sessions: unknown[]) {
      sockets[0].onmessage?.({ data: JSON.stringify({ sessions }) });
    },
  };
}

function session(id: string, phase: string, attention = 0) {
  return {
    id, status: "running", activity: { phase }, attention_count: attention,
    attention_question_id: attention ? "consult-1" : null,
  };
}

test("default job watch delivers the legacy wake details and closes once", async (t) => {
  const { call, sent, frame } = jobHarness(t);
  const armed = await call("watch", { job_ids: ["sv-ktf"], base_url });
  assert.equal(armed.details.delivery, "push");
  assert.equal(armed.details.once, true);
  frame(session("job-session", "active"));
  assert.equal(sent.length, 0);
  frame(session("job-session", "idle"));
  assert.equal(sent.length, 1);
  assert.equal(sent[0].opts.triggerTurn, true);
  assert.match(sent[0].msg.content, /Firestorm event on `sv-ktf` \(turn_completed_idle\)/);
  assert.equal(sent[0].msg.details.session_id, "job-session");
  assert.equal(sent[0].msg.details.status, "running");
  assert.deepEqual(sent[0].msg.details.activity, { phase: "idle" });
  frame(session("job-session", "active", 1));
  assert.equal(sent.length, 1);
});

test("routine job transition in the same snapshot cannot suppress a consultation", async (t) => {
  const { call, sent, frame } = jobHarness(t);
  await call("watch", { job_ids: ["sv-ktf"], delivery: "ambient", max_buffer: 1, base_url });
  frame(session("routine", "active"), session("urgent", "active"));
  assert.equal(sent.length, 0);
  frame(session("routine", "idle"), session("urgent", "active", 1));
  assert.equal(sent.length, 1);
  assert.equal(sent[0].opts.triggerTurn, true);
  assert.deepEqual(sent[0].msg.details.events.map((e: JobActivityEvent) => e.session_id), ["routine", "urgent"]);
  assert.deepEqual(sent[0].msg.details.urgent.map((e: JobActivityEvent) => e.reason), ["needs_attention"]);
  assert.match(sent[0].msg.content, /consult-1/);
  frame(session("routine", "idle"), session("urgent", "active", 1));
  assert.equal(sent.length, 1, "processing the whole frame does not duplicate the wake");
});

test("lowering a job batch limit delivers the entire backlog without reconnecting", async (t) => {
  const { call, sent, sockets, frame } = jobHarness(t);
  await call("watch", { job_ids: ["sv-ktf"], delivery: "ambient", base_url });
  for (const id of ["one", "two", "three"]) {
    frame(session(id, "active"));
    frame(session(id, "idle"));
  }
  assert.equal(sent.length, 0);
  const updated = await call("watch_configure", { job_id: "sv-ktf", delivery: "batch", max_buffer: 2 });
  assert.equal(sockets.length, 1);
  assert.equal(updated.details.flushed, true);
  assert.equal(sent.length, 1);
  assert.equal(sent[0].opts.triggerTurn, true);
  assert.deepEqual(sent[0].msg.details.events.map((e: JobActivityEvent) => e.session_id), ["one", "two", "three"]);
  assert.equal(sent[0].msg.details.dropped, 0);
});

test("the documented loose extension copy loads without the package source tree", async (t) => {
  const dir = await mkdtemp(join(process.env.TEST_TMPDIR ?? tmpdir(), "firestorm-watch-loose-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const destination = join(dir, "firestorm-watch.ts");
  await copyFile(new URL("../extensions/firestorm-watch.ts", import.meta.url), destination);
  const { default: extension } = await import(pathToFileURL(destination).href);
  const names = new Set<string>();
  extension({ on() {}, registerTool(tool: { name: string }) { names.add(tool.name); } });
  assert.ok(names.has("firestorm_watch"));
  assert.ok(names.has("firestorm_watch_events"));
  assert.ok(names.has("firestorm_watch_configure"));
  assert.ok(names.has("firestorm_watch_briefing"));
});
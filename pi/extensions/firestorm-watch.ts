/**
 * Firestorm Event Watcher & Spawner Pi Extension
 *
 * Subscribes to Firestorm's live WebSocket feeds (`/ws/jobs/{job_id}/sessions`)
 * and wakes this Pi session via `pi.sendMessage(..., { triggerTurn: true, deliverAs: "steer" })`
 * when a watched Firestorm agent completes its turn (`activity.phase === "idle"`),
 * ends/archives (`status !== "running"`), or raises a consultation (`attention_count > 0`).
 *
 * Base URL defaults to `process.env.FIRESTORM_URL` or `http://127.0.0.1:8766`.
 */

import type { ExtensionAPI, ExtensionContext } from "@earendil-works/pi-coding-agent";

// Plain JSON Schema builders matching TypeBox's wire shape with zero external runtime deps.
const Type = {
  Object(properties: Record<string, Record<string, unknown>>, options: Record<string, unknown> = {}) {
    const required = Object.entries(properties)
      .filter(([, schema]) => !schema._optional)
      .map(([key]) => key);
    const clean = Object.fromEntries(
      Object.entries(properties).map(([key, { _optional: _, ...rest }]) => [key, rest]),
    );
    return { type: "object", properties: clean, ...(required.length ? { required } : {}), ...options } as any;
  },
  Optional<T extends Record<string, unknown>>(schema: T): T {
    return { ...schema, _optional: true };
  },
  String(options: Record<string, unknown> = {}) {
    return { type: "string", ...options };
  },
  Number(options: Record<string, unknown> = {}) {
    return { type: "number", ...options };
  },
  Integer(options: Record<string, unknown> = {}) {
    return { type: "integer", ...options };
  },
  Boolean(options: Record<string, unknown> = {}) {
    return { type: "boolean", ...options };
  },
  Array(items: Record<string, unknown>, options: Record<string, unknown> = {}) {
    return { type: "array", items, ...options };
  },
  Unsafe<T = unknown>(schema: Record<string, unknown>): T & Record<string, unknown> {
    return schema as T & Record<string, unknown>;
  },
};

interface SessionActivity {
  phase?: string;
  label?: string;
  since?: number | null;
}

interface SessionSnapshot {
  id: string;
  display_name?: string;
  agent_name?: string;
  persona?: string;
  tasking?: string;
  status?: string;
  ended_epoch?: number | null;
  last_event_seq?: number | null;
  activity?: SessionActivity;
  attention_count?: number;
  attention_question_id?: string | null;
  question_wait_state?: string | null;
}

interface WatchEntry {
  jobId: string;
  baseUrl: string;
  once: boolean;
  notifyIfAlreadyIdle: boolean;
  ws: WebSocket | null;
  reconnectTimer: ReturnType<typeof setTimeout> | null;
  flushTimer: ReturnType<typeof setInterval> | null;
  buffer: WatchBuffer<JobActivityEvent>;
  retryDelayMs: number;
  closed: boolean;
  state: "connecting" | "live" | "reconnecting" | "ended";
  seenActive: Set<string>;
  lastAttention: Map<string, number>;
  lastSessions: SessionSnapshot[];
  initialized: boolean;
}

type FirestormEventRecord = BufferedEventRecord;

interface PollWatch {
  kind: "events" | "briefing";
  name: string;
  timer: ReturnType<typeof setInterval> | null;
  flushTimer?: ReturnType<typeof setInterval> | null;
  closed: boolean;
  modeLabel?: string;
}

interface EventWatchEntry extends PollWatch {
  kind: "events";
  baseUrl: string;
  kinds: Set<string>;
  sources: Set<string>;
  prs: Set<number>;
  jobId?: string;
  project?: string;
  once: boolean;
  intervalMs: number;
  flushTimer: ReturnType<typeof setInterval> | null;
  buffer: WatchBuffer<FirestormEventRecord>;
  initialized: boolean;
  seenIds: Set<string>;
}

interface BriefingPage {
  cursor: string;
  interval_seconds: number;
  done: boolean;
  briefing: { content: string; wake: boolean; items: unknown[] } | null;
}

async function readBriefing(url: URL, signal?: AbortSignal): Promise<BriefingPage> {
  const timeout = AbortSignal.timeout(10000);
  const response = await fetch(url, { signal: signal ? AbortSignal.any([signal, timeout]) : timeout });
  if (!response.ok) {
    const body = await response.json().catch(() => null);
    throw new Error(`Firestorm briefing failed (${response.status}): ${body?.error || response.statusText}`);
  }
  return await response.json() as BriefingPage;
}

const DEFAULT_BASE_URL = "http://127.0.0.1:8766";
const FINAL_WS_CODES = new Set([4400, 4404]);

function normalizeBaseUrl(url?: string): string {
  return (url || process.env.FIRESTORM_URL || DEFAULT_BASE_URL).replace(/\/+$/, "");
}

function toWsUrl(baseUrl: string, jobId: string): string {
  const wsBase = baseUrl.replace(/^https:/, "wss:").replace(/^http:/, "ws:");
  return `${wsBase}/ws/jobs/${encodeURIComponent(jobId)}/sessions`;
}

function summarizeSession(s: SessionSnapshot): string {
  const phase = s.activity?.phase || "unknown";
  const label = s.activity?.label || phase;
  const attn = s.attention_count ? ` · needs_attention(${s.attention_count})` : "";
  return `${s.id} [${s.persona || "agent"}] status=${s.status || "?"} activity=${label}${attn}`;
}

export default function firestormWatchExtension(pi: ExtensionAPI) {
  const watches = new Map<string, WatchEntry>();
  const eventWatches = new Map<string, PollWatch>();
  let lastCtx: ExtensionContext | null = null;

  function updateStatus() {
    if (!lastCtx?.hasUI) return;
    const total = watches.size + eventWatches.size;
    if (total === 0) {
      lastCtx.ui.setStatus("firestorm-watch", undefined);
      return;
    }
    const live = [...watches.values()].filter((w) => w.state === "live").length;
    const parts: string[] = [];
    if (watches.size > 0) parts.push(`${watches.size} job${watches.size === 1 ? "" : "s"} (${live} live)`);
    if (eventWatches.size > 0) parts.push(`${eventWatches.size} event feed${eventWatches.size === 1 ? "" : "s"}`);
    lastCtx.ui.setStatus("firestorm-watch", `firestorm: ${parts.join(", ")}`);
  }

  function closeWatch(jobId: string): boolean {
    const entry = watches.get(jobId);
    if (!entry) return false;
    entry.closed = true;
    entry.state = "ended";
    if (entry.reconnectTimer) {
      clearTimeout(entry.reconnectTimer);
      entry.reconnectTimer = null;
    }
    if (entry.flushTimer) {
      clearInterval(entry.flushTimer);
      entry.flushTimer = null;
    }
    if (entry.ws) {
      entry.ws.onopen = null;
      entry.ws.onmessage = null;
      entry.ws.onclose = null;
      entry.ws.onerror = null;
      try {
        entry.ws.close();
      } catch {
        // Ignore close errors during cleanup.
      }
      entry.ws = null;
    }
    watches.delete(jobId);
    updateStatus();
    return true;
  }

  function closeEventWatch(name: string): boolean {
    const entry = eventWatches.get(name);
    if (!entry) return false;
    entry.closed = true;
    if (entry.timer) {
      clearInterval(entry.timer);
      entry.timer = null;
    }
    if (entry.flushTimer) {
      clearInterval(entry.flushTimer);
      entry.flushTimer = null;
    }
    eventWatches.delete(name);
    updateStatus();
    return true;
  }

  function closeAllWatches() {
    for (const jobId of [...watches.keys()]) {
      closeWatch(jobId);
    }
    for (const name of [...eventWatches.keys()]) {
      closeEventWatch(name);
    }
  }

  function flushEventWatch(entry: EventWatchEntry, opts: { forceWake?: boolean; deliver?: boolean } = {}): string | null {
    if (entry.buffer.size === 0) return null;
    const batch = entry.buffer.drain();
    const content = formatEventDigest(entry.name, batch, { mode: entry.buffer.policy.delivery });
    if (opts.deliver !== false) {
      const wake = opts.forceWake ?? (entry.buffer.policy.wakeOnFlush || batch.urgent.length > 0);
      pi.sendMessage(
        {
          customType: "firestorm_events",
          content,
          display: true,
          details: {
            name: entry.name,
            delivery: entry.buffer.policy.delivery,
            events: batch.events,
            urgent: batch.urgent,
            dropped: batch.dropped,
          },
        },
        { triggerTurn: wake, deliverAs: "steer" },
      );
      if (entry.once) {
        closeEventWatch(entry.name);
      }
    }
    return content;
  }

  function scheduleEventFlush(entry: EventWatchEntry) {
    if (entry.flushTimer) {
      clearInterval(entry.flushTimer);
      entry.flushTimer = null;
    }
    if (entry.closed || entry.buffer.policy.delivery !== "batch") return;
    entry.flushTimer = setInterval(() => {
      if (entry.closed) return;
      flushEventWatch(entry);
    }, entry.buffer.policy.flushSeconds * 1000);
  }

  function flushJobWatch(entry: WatchEntry, opts: { forceWake?: boolean; deliver?: boolean } = {}): string | null {
    if (entry.buffer.size === 0) return null;
    const batch = entry.buffer.drain();
    const content = formatJobDigest(entry.jobId, entry.baseUrl, batch, { mode: entry.buffer.policy.delivery });
    if (opts.deliver !== false) {
      const wake = opts.forceWake ?? (entry.buffer.policy.wakeOnFlush || batch.urgent.length > 0);
      const primary = batch.urgent[0] ?? batch.events[0];
      pi.sendMessage(
        {
          customType: "firestorm-event",
          content,
          display: true,
          details: {
            job_id: entry.jobId,
            delivery: entry.buffer.policy.delivery,
            session_id: primary.session_id,
            reason: primary.reason,
            status: primary.status,
            activity: primary.activity,
            attention_count: primary.attention_count,
            attention_question_id: primary.attention_question_id,
            events: batch.events,
            urgent: batch.urgent,
            dropped: batch.dropped,
          },
        },
        { triggerTurn: wake, deliverAs: "steer" },
      );
      if (entry.once) {
        closeWatch(entry.jobId);
      }
    }
    return content;
  }

  function scheduleJobFlush(entry: WatchEntry) {
    if (entry.flushTimer) {
      clearInterval(entry.flushTimer);
      entry.flushTimer = null;
    }
    if (entry.closed || entry.buffer.policy.delivery !== "batch") return;
    entry.flushTimer = setInterval(() => {
      if (entry.closed) return;
      flushJobWatch(entry);
    }, entry.buffer.policy.flushSeconds * 1000);
  }

  async function pollEventWatch(entry: EventWatchEntry) {
    if (entry.closed) return;
    try {
      const qs = new URLSearchParams({ limit: "80" });
      if (entry.jobId) qs.set("job_id", entry.jobId);
      if (entry.project) qs.set("project", entry.project);
      if (entry.kinds.size === 1) qs.set("kind", [...entry.kinds][0]);
      const resp = await fetch(`${entry.baseUrl}/api/events?${qs.toString()}`);
      if (!resp.ok) return;
      const payload = (await resp.json()) as { events?: FirestormEventRecord[] };
      const events = Array.isArray(payload.events) ? payload.events : [];
      if (!entry.initialized) {
        for (const ev of events) {
          if (ev.id) entry.seenIds.add(ev.id);
        }
        entry.initialized = true;
        return;
      }
      const matched: FirestormEventRecord[] = [];
      for (const ev of events) {
        if (!ev.id || entry.seenIds.has(ev.id)) continue;
        entry.seenIds.add(ev.id);
        if (entry.kinds.size > 0 && (!ev.kind || !entry.kinds.has(ev.kind))) continue;
        if (entry.sources.size > 0 && (!ev.source || !entry.sources.has(ev.source))) continue;
        if (entry.prs.size > 0 && (typeof ev.pr !== "number" || !entry.prs.has(ev.pr))) continue;
        if (entry.jobId && ev.job_id !== entry.jobId) continue;
        if (entry.project && ev.project !== entry.project) continue;
        matched.push(ev);
      }
      if (entry.seenIds.size > 2000) {
        const keep = [...entry.seenIds].slice(-1000);
        entry.seenIds = new Set(keep);
      }
      if (matched.length === 0) return;
      const outcome = entry.buffer.push(matched.reverse());
      if (outcome.shouldFlush) {
        flushEventWatch(entry, { forceWake: outcome.urgentTriggered ? true : undefined });
      }
    } catch {
      // Transient fetch failure; next interval tick retries.
    }
  }


  function handleFrame(entry: WatchEntry, raw: string) {
    let packet: { sessions?: SessionSnapshot[]; type?: string };
    try {
      packet = JSON.parse(raw);
    } catch {
      return;
    }
    if (!Array.isArray(packet.sessions)) return;

    const sessions = packet.sessions;
    entry.lastSessions = sessions;

    const transitions: JobActivityEvent[] = [];
    const atMs = Date.now();
    for (const s of sessions) {
      const phase = s.activity?.phase || "";
      const isRunning = s.status === "running";
      const isIdle = phase === "idle";
      const isActive = isRunning && !isIdle && phase !== "paused";
      const attn = s.attention_count ?? 0;
      const prevAttn = entry.lastAttention.get(s.id) ?? 0;
      entry.lastAttention.set(s.id, attn);

      if (isActive) {
        entry.seenActive.add(s.id);
      }

      // Update transition state for the whole snapshot before delivering. A
      // routine completion earlier in the frame must not mask a consultation.
      const finished = (!isRunning || isIdle) && (
        entry.seenActive.has(s.id) || (!entry.initialized && entry.notifyIfAlreadyIdle)
      );
      if (finished) entry.seenActive.delete(s.id);
      const reason = attn > prevAttn && attn > 0
        ? "needs_attention"
        : finished
          ? isRunning ? "turn_completed_idle" : `session_${s.status || "ended"}`
          : null;
      if (reason) {
        transitions.push({
          job_id: entry.jobId,
          session_id: s.id,
          persona: s.persona || "agent",
          reason,
          status: s.status || "?",
          activity: s.activity,
          activity_label: s.activity?.label || phase || "unknown",
          attention_count: attn,
          attention_question_id: s.attention_question_id ?? null,
          atMs,
        });
      }
    }

    entry.initialized = true;
    if (entry.buffer.push(transitions, atMs).shouldFlush) flushJobWatch(entry);
  }

  function connectWatch(entry: WatchEntry) {
    if (entry.closed) return;
    const wsUrl = toWsUrl(entry.baseUrl, entry.jobId);
    const ws = new WebSocket(wsUrl);
    entry.ws = ws;

    ws.onopen = () => {
      if (entry.closed) {
        ws.close();
        return;
      }
      entry.state = "live";
      entry.retryDelayMs = 1000;
      updateStatus();
    };

    ws.onmessage = (ev) => {
      if (entry.closed) return;
      const data = typeof ev.data === "string" ? ev.data : String(ev.data ?? "");
      handleFrame(entry, data);
    };

    ws.onerror = () => {
      // onclose will handle reconnect
    };

    ws.onclose = (ev) => {
      if (entry.closed) return;
      entry.ws = null;
      if (FINAL_WS_CODES.has(ev.code)) {
        entry.state = "ended";
        watches.delete(entry.jobId);
        updateStatus();
        return;
      }
      entry.state = "reconnecting";
      updateStatus();
      const delay = entry.retryDelayMs;
      entry.retryDelayMs = Math.min(entry.retryDelayMs * 2, 15000);
      entry.reconnectTimer = setTimeout(() => {
        entry.reconnectTimer = null;
        connectWatch(entry);
      }, delay);
    };
  }

  function startWatch(
    jobId: string,
    baseUrl: string,
    once: boolean,
    notifyIfAlreadyIdle: boolean,
    policyPatch: DeliveryPolicyPatch = {},
  ): WatchEntry {
    closeWatch(jobId);
    const entry: WatchEntry = {
      jobId,
      baseUrl,
      once,
      notifyIfAlreadyIdle,
      ws: null,
      reconnectTimer: null,
      flushTimer: null,
      buffer: new WatchBuffer<JobActivityEvent>(createDeliveryPolicy(policyPatch), isJobEventUrgent),
      retryDelayMs: 1000,
      closed: false,
      state: "connecting",
      seenActive: new Set(),
      lastAttention: new Map(),
      lastSessions: [],
      initialized: false,
    };
    watches.set(jobId, entry);
    connectWatch(entry);
    scheduleJobFlush(entry);
    updateStatus();
    return entry;
  }

  pi.on("session_start", async (_event, ctx) => {
    lastCtx = ctx;
    updateStatus();
  });

  pi.on("session_shutdown", async () => {
    closeAllWatches();
  });

  const deliveryModeSchema = Type.Optional(
    Type.Unsafe<DeliveryMode>({
      type: "string",
      enum: ["push", "batch", "ambient"],
      description:
        "Message handling mode: 'push' wakes immediately (default), 'batch' buffers and drips a compacted digest every flush_seconds, 'ambient' buffers silently for on-demand flush or urgent bypass.",
    }),
  );

  pi.registerTool({
    name: "firestorm_watch",
    label: "Firestorm Watch",
    description:
      "Subscribe to one or more Firestorm job/conversation IDs over WebSocket. Supports push (immediate wake), batch (compacted digest every flush_seconds), or ambient (silent buffer) delivery, and can be reconfigured live with firestorm_watch_configure.",
    parameters: Type.Object({
      job_ids: Type.Array(Type.String(), { description: "Firestorm job or conversation IDs to watch" }),
      once: Type.Optional(
        Type.Boolean({ description: "Auto-unwatch a job after its first delivered event/digest (default true for push, false for batch/ambient)" }),
      ),
      notify_if_already_idle: Type.Optional(
        Type.Boolean({ description: "Wake immediately if the session is already idle/ended when connecting (default false)" }),
      ),
      delivery: deliveryModeSchema,
      flush_seconds: Type.Optional(Type.Number({ description: "Digest flush interval in seconds when delivery='batch' (default 300, min 10)" })),
      max_buffer: Type.Optional(Type.Number({ description: "Max buffered transitions before flushing/dropping oldest (default 200)" })),
      wake_on_flush: Type.Optional(Type.Boolean({ description: "Whether a digest flush triggers a turn (default true for push/batch, false for ambient)" })),
      urgent_kinds: Type.Optional(Type.Array(Type.String(), { description: "Transition reasons that bypass buffering and flush immediately (needs_attention always bypasses)" })),
      base_url: Type.Optional(Type.String({ description: "Firestorm base URL (defaults to FIRESTORM_URL or http://127.0.0.1:8766)" })),
    }),
    async execute(_toolCallId, params, _signal, _onUpdate, ctx) {
      lastCtx = ctx;
      const baseUrl = normalizeBaseUrl(params.base_url);
      const delivery = params.delivery ?? "push";
      const once = params.once ?? delivery === "push";
      const notifyIfAlreadyIdle = params.notify_if_already_idle ?? false;
      const patch: DeliveryPolicyPatch = {
        delivery,
        flush_seconds: params.flush_seconds,
        max_buffer: params.max_buffer,
        wake_on_flush: params.wake_on_flush,
        urgent_kinds: params.urgent_kinds,
      };
      for (const jobId of params.job_ids) {
        startWatch(jobId, baseUrl, once, notifyIfAlreadyIdle, patch);
      }
      return {
        content: [
          {
            type: "text",
            text: `Watching ${params.job_ids.length} Firestorm job(s) on ${baseUrl} (delivery=${delivery}, once=${once}): ${params.job_ids.join(", ")}.`,
          },
        ],
        details: { job_ids: params.job_ids, base_url: baseUrl, once, delivery },
      };
    },
  });

  pi.registerTool({
    name: "firestorm_unwatch",
    label: "Firestorm Unwatch",
    description: "Stop watching one or more Firestorm job IDs (or all watched jobs if job_ids is omitted).",
    parameters: Type.Object({
      job_ids: Type.Optional(Type.Array(Type.String(), { description: "Job IDs to unwatch; omit to unwatch all" })),
    }),
    async execute(_toolCallId, params, _signal, _onUpdate, ctx) {
      lastCtx = ctx;
      const targets = params.job_ids && params.job_ids.length > 0 ? params.job_ids : [...watches.keys()];
      const removed = targets.filter((id) => closeWatch(id));
      return {
        content: [{ type: "text", text: removed.length ? `Unwatched: ${removed.join(", ")}` : "No active watches removed." }],
        details: { removed },
      };
    },
  });

  pi.registerTool({
    name: "firestorm_watches",
    label: "Firestorm Watches",
    description: "List all active Firestorm subscriptions (WebSocket job watches, event streams, and briefings) with their delivery policy and buffered event counts.",
    parameters: Type.Object({}),
    async execute(_toolCallId, _params, _signal, _onUpdate, ctx) {
      lastCtx = ctx;
      if (watches.size === 0 && eventWatches.size === 0) {
        return { content: [{ type: "text", text: "No active Firestorm watches." }], details: { watches: [], event_watches: [] } };
      }
      const rows = [...watches.values()].map((w) => ({
        job_id: w.jobId,
        state: w.state,
        once: w.once,
        buffered: w.buffer.size,
        dropped: w.buffer.droppedCount,
        policy: serializeDeliveryPolicy(w.buffer.policy),
        sessions: w.lastSessions.map(summarizeSession),
      }));
      const evRows = [...eventWatches.values()].map((e) => {
        if (e.kind === "events") {
          const ev = e as EventWatchEntry;
          return {
            name: ev.name,
            kind: "events",
            interval_seconds: ev.intervalMs / 1000,
            once: ev.once,
            buffered: ev.buffer.size,
            dropped: ev.buffer.droppedCount,
            policy: serializeDeliveryPolicy(ev.buffer.policy),
          };
        }
        return { name: e.name, kind: "briefing", mode: e.modeLabel || "briefing" };
      });
      const lines: string[] = [];
      for (const r of rows) {
        const pol = `${r.policy.delivery}${r.policy.delivery === "batch" ? `/${r.policy.flush_seconds}s` : ""}`;
        lines.push(
          `- [job] ${r.job_id} (${r.state}, ${pol}, buffered=${r.buffered}, once=${r.once}): ${r.sessions.length ? r.sessions.join("; ") : "no sessions yet"}`,
        );
      }
      for (const e of evRows) {
        if (e.kind === "events" && "policy" in e && e.policy) {
          const pol = `${e.policy.delivery}${e.policy.delivery === "batch" ? `/${e.policy.flush_seconds}s` : ""}`;
          lines.push(`- [events] ${e.name} (${pol}, poll=${e.interval_seconds}s, buffered=${e.buffered}, once=${e.once})`);
        } else {
          lines.push(`- [briefing] ${e.name} (${"mode" in e ? e.mode : "briefing"})`);
        }
      }
      return {
        content: [{ type: "text", text: lines.join("\n") }],
        details: { watches: rows, event_watches: evRows },
      };
    },
  });

  pi.registerTool({
    name: "firestorm_spawn",
    label: "Firestorm Spawn",
    description:
      "Spawn a detached Firestorm coding agent (POST /api/agents) and optionally auto-watch it over WebSocket so this session wakes when it finishes.",
    parameters: Type.Object({
      project: Type.String({ description: "Mounted Firestorm project name (e.g. arrdem/source)" }),
      task: Type.String({ description: "Task prompt for the Firestorm agent" }),
      mode: Type.Optional(Type.String({ description: "Conversation mode (default: implementer)" })),
      chat_model: Type.Optional(Type.String({ description: "Optional model override (provider/model)" })),
      watch: Type.Optional(Type.Boolean({ description: "Automatically watch the spawned job for completion (default true)" })),
      base_url: Type.Optional(Type.String({ description: "Firestorm base URL (defaults to FIRESTORM_URL or http://127.0.0.1:8766)" })),
    }),
    async execute(_toolCallId, params, _signal, _onUpdate, ctx) {
      lastCtx = ctx;
      const baseUrl = normalizeBaseUrl(params.base_url);
      const body: Record<string, unknown> = {
        project: params.project,
        mode: params.mode || "implementer",
        task: params.task,
      };
      if (params.chat_model) {
        body.chat_model = params.chat_model;
      }
      const resp = await fetch(`${baseUrl}/api/agents`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body),
      });
      const payload = (await resp.json()) as Record<string, unknown>;
      if (!resp.ok) {
        throw new Error(`Firestorm spawn failed (${resp.status}): ${String(payload.error || JSON.stringify(payload))}`);
      }
      const jobId = String(payload.job_id || payload.conversation_id || "");
      const shouldWatch = params.watch ?? true;
      if (shouldWatch && jobId) {
        startWatch(jobId, baseUrl, true, false);
      }
      return {
        content: [
          {
            type: "text",
            text: `Spawned Firestorm agent \`${jobId}\` on ${params.project} (${baseUrl}${String(payload.url || "")})${shouldWatch ? " and started WebSocket watch." : "."}`,
          },
        ],
        details: { ...payload, watched: shouldWatch },
      };
    },
  });

  pi.registerTool({
    name: "firestorm_watch_events",
    label: "Firestorm Watch Events",
    description:
      "Subscribe to Firestorm /api/events with configurable message handling: 'push' (immediate wake), 'batch' (buffer and drip a compacted digest every flush_seconds, e.g. 300-600s for high-rate agent/branch activity), or 'ambient' (silent buffer drained on demand or on urgent bypass). Reconfigure live with firestorm_watch_configure.",
    parameters: Type.Object({
      name: Type.String({ description: "Short unique name for this event watch (e.g. 'merges', 'activity-digest')" }),
      kinds: Type.Optional(Type.Array(Type.String(), { description: "Optional event kind filter(s)" })),
      sources: Type.Optional(Type.Array(Type.String(), { description: "Optional event source filter(s) (e.g. review_merge, review_posted)" })),
      prs: Type.Optional(Type.Array(Type.Number(), { description: "Optional PR number filter(s)" })),
      job_id: Type.Optional(Type.String({ description: "Optional job_id filter (e.g. 'source-review')" })),
      project: Type.Optional(Type.String({ description: "Optional project filter (e.g. 'arrdem/source')" })),
      once: Type.Optional(Type.Boolean({ description: "Auto-unwatch after the first delivered batch/digest (default false)" })),
      interval_seconds: Type.Optional(Type.Number({ description: "Poll interval in seconds (default 15, min 5; independent of digest interval)" })),
      delivery: deliveryModeSchema,
      flush_seconds: Type.Optional(Type.Number({ description: "Digest flush interval in seconds when delivery='batch' (default 300, min 10)" })),
      max_buffer: Type.Optional(Type.Number({ description: "Max buffered events before auto-flushing (batch) or dropping oldest (ambient) (default 200)" })),
      wake_on_flush: Type.Optional(Type.Boolean({ description: "Whether a digest flush triggers a turn (default true for push/batch, false for ambient)" })),
      urgent_kinds: Type.Optional(Type.Array(Type.String(), { description: "Event kinds that bypass buffering and flush immediately (e.g. ['notification', 'error'])" })),
      urgent_sources: Type.Optional(Type.Array(Type.String(), { description: "Event sources that bypass buffering and flush immediately (e.g. ['review_repair_circuit_open'])" })),
      base_url: Type.Optional(Type.String({ description: "Firestorm base URL (defaults to FIRESTORM_URL or http://127.0.0.1:8766)" })),
    }),
    async execute(_toolCallId, params, _signal, _onUpdate, ctx) {
      lastCtx = ctx;
      const baseUrl = normalizeBaseUrl(params.base_url);
      closeEventWatch(params.name);
      const policy = createDeliveryPolicy({
        delivery: params.delivery,
        flush_seconds: params.flush_seconds,
        max_buffer: params.max_buffer,
        wake_on_flush: params.wake_on_flush,
        urgent_kinds: params.urgent_kinds,
        urgent_sources: params.urgent_sources,
      });
      const intervalMs = Math.max(5, params.interval_seconds ?? 15) * 1000;
      const entry: EventWatchEntry = {
        kind: "events",
        name: params.name,
        baseUrl,
        kinds: new Set(params.kinds || []),
        sources: new Set(params.sources || []),
        prs: new Set(params.prs || []),
        jobId: params.job_id,
        project: params.project,
        once: params.once ?? false,
        intervalMs,
        timer: null,
        flushTimer: null,
        buffer: new WatchBuffer<FirestormEventRecord>(policy, isFirestormEventUrgent),
        closed: false,
        initialized: false,
        seenIds: new Set(),
      };
      eventWatches.set(params.name, entry);
      await pollEventWatch(entry);
      if (!entry.closed) {
        entry.timer = setInterval(() => {
          void pollEventWatch(entry);
        }, intervalMs);
        scheduleEventFlush(entry);
      }
      updateStatus();
      const flushNote = policy.delivery === "batch" ? `, flush=${policy.flushSeconds}s` : "";
      return {
        content: [
          {
            type: "text",
            text: `Watching Firestorm /api/events as \`${params.name}\` (delivery=${policy.delivery}${flushNote}, poll=${intervalMs / 1000}s, once=${entry.once}).`,
          },
        ],
        details: {
          name: params.name,
          base_url: baseUrl,
          interval_seconds: intervalMs / 1000,
          once: entry.once,
          policy: serializeDeliveryPolicy(policy),
        },
      };
    },
  });

  pi.registerTool({
    name: "firestorm_watch_configure",
    label: "Firestorm Watch Configure",
    description:
      "Change how messages from an existing Firestorm subscription (event watch `name` or WebSocket `job_id`) are handled on the fly — switch between 'push', 'batch', and 'ambient', adjust flush_seconds / max_buffer / urgent filters / poll interval, or flush buffered events immediately without reconnecting or losing state.",
    parameters: Type.Object({
      name: Type.Optional(Type.String({ description: "Existing event watch name to reconfigure" })),
      job_id: Type.Optional(Type.String({ description: "Existing WebSocket job watch ID to reconfigure" })),
      delivery: deliveryModeSchema,
      flush_seconds: Type.Optional(Type.Number({ description: "New digest flush interval in seconds (min 10)" })),
      max_buffer: Type.Optional(Type.Number({ description: "New max buffered events before flushing/dropping" })),
      wake_on_flush: Type.Optional(Type.Boolean({ description: "Whether digest flushes trigger a turn" })),
      urgent_kinds: Type.Optional(Type.Array(Type.String(), { description: "Replace urgent kind bypass list" })),
      urgent_sources: Type.Optional(Type.Array(Type.String(), { description: "Replace urgent source bypass list" })),
      interval_seconds: Type.Optional(Type.Number({ description: "New poll interval in seconds for an event watch (min 5)" })),
      flush_now: Type.Optional(Type.Boolean({ description: "Immediately flush any currently buffered events after updating policy (default false)" })),
    }),
    async execute(_toolCallId, params, _signal, _onUpdate, ctx) {
      lastCtx = ctx;
      if (!params.name && !params.job_id) {
        throw new Error("Specify either `name` (event watch) or `job_id` (WebSocket job watch) to configure.");
      }
      const patch: DeliveryPolicyPatch = {
        delivery: params.delivery,
        flush_seconds: params.flush_seconds,
        max_buffer: params.max_buffer,
        wake_on_flush: params.wake_on_flush,
        urgent_kinds: params.urgent_kinds,
        urgent_sources: params.urgent_sources,
      };
      if (params.name) {
        const raw = eventWatches.get(params.name);
        if (!raw || raw.kind !== "events") {
          throw new Error(`No configurable event watch named \`${params.name}\`.`);
        }
        const entry = raw as EventWatchEntry;
        updateDeliveryPolicy(entry.buffer.policy, patch);
        const flushed = params.flush_now || entry.buffer.readyToFlush ? flushEventWatch(entry) : null;
        if (params.interval_seconds !== undefined) {
          entry.intervalMs = Math.max(5, params.interval_seconds) * 1000;
          if (entry.timer) clearInterval(entry.timer);
          if (!entry.closed) {
            entry.timer = setInterval(() => {
              void pollEventWatch(entry);
            }, entry.intervalMs);
          }
        }
        scheduleEventFlush(entry);
        const serialized = serializeDeliveryPolicy(entry.buffer.policy);
        return {
          content: [
            {
              type: "text",
              text: `Updated event watch \`${entry.name}\`: delivery=${serialized.delivery}, flush=${serialized.flush_seconds}s, poll=${entry.intervalMs / 1000}s, buffered=${entry.buffer.size}${flushed ? " (flushed buffered events)" : ""}.`,
            },
          ],
          details: { name: entry.name, interval_seconds: entry.intervalMs / 1000, buffered: entry.buffer.size, policy: serialized, flushed: Boolean(flushed) },
        };
      }
      const jobEntry = watches.get(params.job_id!);
      if (!jobEntry) {
        throw new Error(`No active WebSocket job watch for \`${params.job_id}\`.`);
      }
      updateDeliveryPolicy(jobEntry.buffer.policy, patch);
      const flushed = params.flush_now || jobEntry.buffer.readyToFlush ? flushJobWatch(jobEntry) : null;
      scheduleJobFlush(jobEntry);
      const serialized = serializeDeliveryPolicy(jobEntry.buffer.policy);
      return {
        content: [
          {
            type: "text",
            text: `Updated job watch \`${jobEntry.jobId}\`: delivery=${serialized.delivery}, flush=${serialized.flush_seconds}s, buffered=${jobEntry.buffer.size}${flushed ? " (flushed buffered events)" : ""}.`,
          },
        ],
        details: { job_id: jobEntry.jobId, buffered: jobEntry.buffer.size, policy: serialized, flushed: Boolean(flushed) },
      };
    },
  });

  pi.registerTool({
    name: "firestorm_watch_flush",
    label: "Firestorm Watch Flush",
    description:
      "Drain and return the compacted digest of buffered events from one or all active Firestorm subscriptions (useful for 'ambient' or 'batch' watches).",
    parameters: Type.Object({
      names: Type.Optional(Type.Array(Type.String(), { description: "Event watch name(s) to flush; omit to flush all event watches (when job_ids is also omitted)" })),
      job_ids: Type.Optional(Type.Array(Type.String(), { description: "WebSocket job watch ID(s) to flush" })),
    }),
    async execute(_toolCallId, params, _signal, _onUpdate, ctx) {
      lastCtx = ctx;
      const explicit = Boolean((params.names && params.names.length > 0) || (params.job_ids && params.job_ids.length > 0));
      const eventTargets = params.names?.length
        ? params.names
        : explicit
          ? []
          : [...eventWatches.keys()];
      const jobTargets = params.job_ids?.length
        ? params.job_ids
        : explicit
          ? []
          : [...watches.keys()];
      const sections: string[] = [];
      for (const name of eventTargets) {
        const raw = eventWatches.get(name);
        if (raw && raw.kind === "events") {
          const text = flushEventWatch(raw as EventWatchEntry, { deliver: false });
          if (text) sections.push(text);
        }
      }
      for (const jobId of jobTargets) {
        const entry = watches.get(jobId);
        if (entry) {
          const text = flushJobWatch(entry, { deliver: false });
          if (text) sections.push(text);
        }
      }
      return {
        content: [{ type: "text", text: sections.length ? sections.join("\n\n") : "No buffered events across the selected watches." }],
        details: { flushed_count: sections.length },
      };
    },
  });

  pi.registerTool({
    name: "firestorm_watch_briefing",
    label: "Firestorm Watch Briefing",
    description:
      "Subscribe to PR progress: by default wake only for verified merges and explicit operator blockers (requires exact project, repo and base_ref). Opt in to confirmed new heads for one exact PR. outcome_only is a one-shot verified merge watch; action_required is blockers only; routine_digest posts passive updates.",
    parameters: Type.Object({
      name: Type.String({ minLength: 1, maxLength: 120, description: "Unique watch name; used by firestorm_unwatch_events" }),
      mode: Type.Optional(Type.Unsafe<"pr_progress" | "outcome_only" | "action_required" | "routine_digest">({
        type: "string", enum: ["pr_progress", "outcome_only", "action_required", "routine_digest"],
      })),
      include_pushes: Type.Optional(Type.Boolean({ description: "Opt in to confirmed new heads; requires pr_progress and an exact PR number (default false)" })),
      once: Type.Optional(Type.Boolean({ description: "Stop after the first delivered briefing; outcome_only always stops after its verified merge (default false otherwise)" })),
      project: Type.Optional(Type.String({ description: "Exact mounted project name, e.g. arrdem/source" })),
      repo: Type.Optional(Type.String({ description: "Exact owner/repo" })),
      forge: Type.Optional(Type.String({ description: "Exact forge URL if needed to disambiguate repositories" })),
      base_ref: Type.Optional(Type.String({ description: "Exact PR target branch, e.g. arrdem/firestorm-review" })),
      pr: Type.Optional(Type.Integer({ minimum: 1, description: "Exact PR number" })),
      interval_seconds: Type.Optional(Type.Integer({ minimum: 1, description: "Poll cadence; defaults to 15s for wakes and 300s for quiet digests" })),
      base_url: Type.Optional(Type.String({ description: "Firestorm base URL (defaults to FIRESTORM_URL or http://127.0.0.1:8766)" })),
    }, { additionalProperties: false }),
    async execute(_toolCallId, params, signal, _onUpdate, ctx) {
      lastCtx = ctx;
      const { name, base_url, mode = "pr_progress", once = mode === "outcome_only", ...filters } = params;
      const url = new URL(`${normalizeBaseUrl(base_url)}/api/watch-briefings`);
      for (const [key, value] of Object.entries({ mode, ...filters })) {
        if (value !== undefined) url.searchParams.set(key, String(value));
      }
      const initial = await readBriefing(url, signal);
      if (!initial.cursor || typeof initial.cursor !== "string" || !Number.isInteger(initial.interval_seconds) || initial.interval_seconds <= 0 || initial.briefing !== null || initial.done !== false) {
        throw new Error("Firestorm returned an invalid briefing cursor or cadence.");
      }
      closeEventWatch(name);
      const entry: PollWatch = { kind: "briefing", name, timer: null, closed: false, modeLabel: mode };
      eventWatches.set(name, entry);
      url.searchParams.set("cursor", initial.cursor);
      let polling = false;
      async function poll() {
        if (polling || entry.closed) return;
        polling = true;
        try {
          const page = await readBriefing(url);
          if (entry.closed) return;
          if (page.briefing) {
            const { content, wake, items } = page.briefing;
            pi.sendMessage(
              { customType: "firestorm_briefing", content: `Watch ${name}: ${content}`, display: true,
                details: { name, mode, items } },
              { triggerTurn: wake, deliverAs: "steer" },
            );
          }
          url.searchParams.set("cursor", page.cursor);
          if (page.done || (once && page.briefing)) closeEventWatch(name);
        } catch {
          // Retry from the last successful cursor, without waking on a transient poll failure.
        } finally {
          polling = false;
        }
      }
      entry.timer = setInterval(() => { void poll(); }, initial.interval_seconds * 1000);
      updateStatus();
      return {
        content: [{ type: "text", text: `Armed ${mode} briefing \`${name}\` (every ${initial.interval_seconds}s). Already-confirmed history is not replayed.` }],
        details: { name, mode, once: once || mode === "outcome_only", ...filters, interval_seconds: initial.interval_seconds },
      };
    },
  });

  pi.registerTool({
    name: "firestorm_unwatch_events",
    label: "Firestorm Unwatch Events",
    description: "Stop one or all active Firestorm raw event or briefing watches.",
    parameters: Type.Object({
      names: Type.Optional(Type.Array(Type.String(), { description: "Event watch names to stop; omit to stop all" })),
    }),
    async execute(_toolCallId, params, _signal, _onUpdate, ctx) {
      lastCtx = ctx;
      const targets = params.names && params.names.length > 0 ? params.names : [...eventWatches.keys()];
      const removed = targets.filter((n) => closeEventWatch(n));
      return {
        content: [{ type: "text", text: removed.length ? `Stopped event watches: ${removed.join(", ")}` : "No active event watches." }],
        details: { removed },
      };
    },
  });
}

// Keep the delivery helpers in this file: director sessions also load it as
// a single loose extension, with no adjacent Firestorm package tree.
/**
 * Buffering, compaction, and dynamic delivery policy for Firestorm Pi watches.
 *
 * Keeps high-rate streams (session starts/pauses, PR head moves, routine sweeps)
 * from waking the Pi session on every event by supporting three delivery modes:
 * - "push": wake immediately on every matching event (default, backwards-compatible)
 * - "batch": buffer and emit a compacted digest every `flushSeconds` or at `maxBuffer`
 * - "ambient": buffer silently without waking; drain on demand or on an urgent bypass
 *
 * Subscriptions can switch modes and parameters live without dropping buffered items.
 */

export type DeliveryMode = "push" | "batch" | "ambient";

export interface DeliveryPolicy {
  delivery: DeliveryMode;
  flushSeconds: number;
  maxBuffer: number;
  wakeOnFlush: boolean;
  urgentKinds: Set<string>;
  urgentSources: Set<string>;
}

export interface DeliveryPolicyPatch {
  delivery?: DeliveryMode;
  flush_seconds?: number;
  max_buffer?: number;
  wake_on_flush?: boolean;
  urgent_kinds?: string[];
  urgent_sources?: string[];
}

export interface BufferedEventRecord {
  id: string;
  at?: string;
  job_id?: string | null;
  kind?: string;
  source?: string;
  summary?: string;
  session_id?: string | null;
  pr?: number | null;
  project?: string | null;
  pr_url?: string | null;
  review_url?: string | null;
}

export interface JobActivityEvent {
  job_id: string;
  session_id: string;
  persona: string;
  reason: string;
  status: string;
  activity_label: string;
  activity?: SessionActivity;
  attention_count: number;
  attention_question_id: string | null;
  atMs: number;
}

export interface DrainedBatch<T> {
  events: T[];
  urgent: T[];
  dropped: number;
  firstAtMs: number | null;
  lastAtMs: number | null;
}

export interface PushOutcome {
  shouldFlush: boolean;
  urgentTriggered: boolean;
}

export const DEFAULT_FLUSH_SECONDS = 300;
export const MIN_FLUSH_SECONDS = 10;
export const DEFAULT_MAX_BUFFER = 200;

export function createDeliveryPolicy(patch: DeliveryPolicyPatch = {}): DeliveryPolicy {
  const delivery: DeliveryMode = patch.delivery ?? "push";
  const flushSeconds = Math.max(MIN_FLUSH_SECONDS, Math.floor(patch.flush_seconds ?? DEFAULT_FLUSH_SECONDS));
  const maxBuffer = Math.max(1, Math.floor(patch.max_buffer ?? DEFAULT_MAX_BUFFER));
  const wakeOnFlush = patch.wake_on_flush ?? delivery !== "ambient";
  return {
    delivery,
    flushSeconds,
    maxBuffer,
    wakeOnFlush,
    urgentKinds: new Set(patch.urgent_kinds ?? []),
    urgentSources: new Set(patch.urgent_sources ?? []),
  };
}

export function updateDeliveryPolicy(policy: DeliveryPolicy, patch: DeliveryPolicyPatch): DeliveryPolicy {
  const prevDelivery = policy.delivery;
  if (patch.delivery !== undefined) {
    policy.delivery = patch.delivery;
  }
  if (patch.flush_seconds !== undefined) {
    policy.flushSeconds = Math.max(MIN_FLUSH_SECONDS, Math.floor(patch.flush_seconds));
  }
  if (patch.max_buffer !== undefined) {
    policy.maxBuffer = Math.max(1, Math.floor(patch.max_buffer));
  }
  if (patch.wake_on_flush !== undefined) {
    policy.wakeOnFlush = patch.wake_on_flush;
  } else if (patch.delivery !== undefined && patch.delivery !== prevDelivery) {
    policy.wakeOnFlush = patch.delivery !== "ambient";
  }
  if (patch.urgent_kinds !== undefined) {
    policy.urgentKinds = new Set(patch.urgent_kinds);
  }
  if (patch.urgent_sources !== undefined) {
    policy.urgentSources = new Set(patch.urgent_sources);
  }
  return policy;
}

export function serializeDeliveryPolicy(policy: DeliveryPolicy): Record<string, unknown> {
  return {
    delivery: policy.delivery,
    flush_seconds: policy.flushSeconds,
    max_buffer: policy.maxBuffer,
    wake_on_flush: policy.wakeOnFlush,
    urgent_kinds: [...policy.urgentKinds],
    urgent_sources: [...policy.urgentSources],
  };
}

export class WatchBuffer<T> {
  private items: T[] = [];
  private urgentItems: T[] = [];
  private dropped = 0;
  private firstAtMs: number | null = null;
  private lastAtMs: number | null = null;
  readonly policy: DeliveryPolicy;
  private readonly isUrgentFn: (item: T, policy: DeliveryPolicy) => boolean;

  constructor(policy: DeliveryPolicy, isUrgentFn: (item: T, policy: DeliveryPolicy) => boolean) {
    this.policy = policy;
    this.isUrgentFn = isUrgentFn;
  }

  get size(): number {
    return this.items.length;
  }

  get droppedCount(): number {
    return this.dropped;
  }

  get readyToFlush(): boolean {
    return this.size > 0 && (
      this.policy.delivery === "push" ||
      (this.policy.delivery === "batch" && this.size >= this.policy.maxBuffer)
    );
  }

  push(incoming: T[], nowMs: number = Date.now()): PushOutcome {
    if (incoming.length === 0) {
      return { shouldFlush: false, urgentTriggered: false };
    }
    if (this.firstAtMs === null) {
      this.firstAtMs = nowMs;
    }
    this.lastAtMs = nowMs;

    let urgentTriggered = false;
    for (const item of incoming) {
      this.items.push(item);
      if (this.isUrgentFn(item, this.policy)) {
        this.urgentItems.push(item);
        urgentTriggered = true;
      }
    }

    if (urgentTriggered || this.readyToFlush) {
      return { shouldFlush: true, urgentTriggered };
    }
    // Ambient retention applies to incoming traffic, not to an existing
    // backlog merely because the operator changed its policy.
    if (this.items.length > this.policy.maxBuffer) {
      const overflow = this.items.length - this.policy.maxBuffer;
      this.items.splice(0, overflow);
      this.dropped += overflow;
    }
    return { shouldFlush: false, urgentTriggered: false };
  }

  drain(): DrainedBatch<T> {
    const out: DrainedBatch<T> = {
      events: this.items,
      urgent: this.urgentItems,
      dropped: this.dropped,
      firstAtMs: this.firstAtMs,
      lastAtMs: this.lastAtMs,
    };
    this.items = [];
    this.urgentItems = [];
    this.dropped = 0;
    this.firstAtMs = null;
    this.lastAtMs = null;
    return out;
  }
}

export function isFirestormEventUrgent(ev: BufferedEventRecord, policy: DeliveryPolicy): boolean {
  if (ev.kind && policy.urgentKinds.has(ev.kind)) return true;
  if (ev.source && policy.urgentSources.has(ev.source)) return true;
  return false;
}

export function isJobEventUrgent(ev: JobActivityEvent, policy: DeliveryPolicy): boolean {
  if (ev.reason === "needs_attention") return true;
  if (policy.urgentKinds.has(ev.reason) || policy.urgentSources.has(ev.reason)) return true;
  return false;
}

function formatWindow(firstAtMs: number | null, lastAtMs: number | null): string {
  if (firstAtMs === null || lastAtMs === null || lastAtMs <= firstAtMs) return "instant";
  const secs = Math.max(1, Math.round((lastAtMs - firstAtMs) / 1000));
  if (secs < 60) return `${secs}s`;
  const mins = Math.floor(secs / 60);
  const rem = secs % 60;
  return rem ? `${mins}m${rem}s` : `${mins}m`;
}

function formatEventLine(ev: BufferedEventRecord): string {
  const prTag = typeof ev.pr === "number" ? ` PR#${ev.pr}` : "";
  const link = ev.pr_url || ev.review_url || "";
  return `- [${ev.kind || "?"}/${ev.source || "?"}]${prTag} (${ev.job_id || "instance"}): ${ev.summary || ev.id}${link ? ` (${link})` : ""}`;
}

export function formatEventDigest(
  name: string,
  batch: DrainedBatch<BufferedEventRecord>,
  opts: { maxGroups?: number; mode?: DeliveryMode } = {},
): string {
  const maxGroups = opts.maxGroups ?? 20;
  if (batch.events.length === 0) {
    return `Firestorm digest \`${name}\`: no buffered events.`;
  }
  if (opts.mode === "push") {
    const lines = batch.events.map(formatEventLine);
    if (batch.dropped > 0) lines.push(`- ${batch.dropped} earlier buffered event(s) dropped`);
    return [`Firestorm event stream \`${name}\` matched ${batch.events.length} event(s):`, ...lines].join("\n");
  }

  const win = formatWindow(batch.firstAtMs, batch.lastAtMs);
  const dropNote = batch.dropped > 0 ? `, ${batch.dropped} dropped` : "";
  const header = `Firestorm digest \`${name}\` (${batch.events.length} event(s) over ${win}${dropNote}):`;
  const out: string[] = [header];

  const urgentIds = new Set(batch.urgent.map((e) => e.id));
  if (batch.urgent.length > 0) {
    out.push("Urgent:");
    for (const ev of batch.urgent.slice(-8)) {
      out.push(`  ${formatEventLine(ev)}`);
    }
    if (batch.urgent.length > 8) {
      out.push(`  - ... and ${batch.urgent.length - 8} earlier urgent event(s)`);
    }
  }

  interface EventGroup {
    job: string;
    pr: number | null;
    kind: string;
    source: string;
    count: number;
    latest: BufferedEventRecord;
  }
  const groups = new Map<string, EventGroup>();
  for (const ev of batch.events) {
    if (urgentIds.has(ev.id)) continue;
    const job = ev.job_id || "instance";
    const pr = typeof ev.pr === "number" ? ev.pr : null;
    const kind = ev.kind || "?";
    const source = ev.source || "?";
    const key = `${job}\0${pr ?? ""}\0${kind}\0${source}`;
    const existing = groups.get(key);
    if (existing) {
      existing.count += 1;
      existing.latest = ev;
    } else {
      groups.set(key, { job, pr, kind, source, count: 1, latest: ev });
    }
  }

  const grouped = [...groups.values()];
  if (grouped.length > 0) {
    if (batch.urgent.length > 0) out.push("Buffered activity:");
    const shown = grouped.slice(0, maxGroups);
    for (const g of shown) {
      const prTag = g.pr !== null ? ` PR#${g.pr}` : "";
      const countTag = g.count > 1 ? ` ×${g.count}` : "";
      const link = g.latest.pr_url || g.latest.review_url || "";
      const summary = g.latest.summary || g.latest.id;
      const prefix = batch.urgent.length > 0 ? "  - " : "- ";
      out.push(
        `${prefix}[${g.kind}/${g.source}]${prTag} (${g.job})${countTag}: ${summary}${link ? ` (${link})` : ""}`,
      );
    }
    if (grouped.length > maxGroups) {
      out.push(`- ... and ${grouped.length - maxGroups} more event group(s)`);
    }
  }

  return out.join("\n");
}

export function formatJobDigest(
  jobId: string,
  baseUrl: string,
  batch: DrainedBatch<JobActivityEvent>,
  opts: { mode?: DeliveryMode } = {},
): string {
  const consoleUrl = `${baseUrl}/conversations/${encodeURIComponent(jobId)}`;
  if (batch.events.length === 0) {
    return `Firestorm digest for \`${jobId}\`: no buffered events.`;
  }
  if (opts.mode === "push" && batch.dropped === 0 && batch.events.length === 1) {
    const ev = batch.events[0];
    const attn = ev.attention_count ? ` · needs_attention(${ev.attention_count})` : "";
    return [
      `Firestorm event on \`${jobId}\` (${ev.reason}):`,
      `- Session: ${ev.session_id} [${ev.persona}] status=${ev.status} activity=${ev.activity_label}${attn}`,
      `- Console: ${consoleUrl}`,
      ev.attention_question_id ? `- Consultation ID: \`${ev.attention_question_id}\`` : null,
      `Use \`mcp__firestorm__session\` / \`mcp__firestorm__transcript\` (session_id: \`${ev.session_id}\`) to inspect the result.`,
    ]
      .filter(Boolean)
      .join("\n");
  }

  const win = formatWindow(batch.firstAtMs, batch.lastAtMs);
  const dropNote = batch.dropped > 0 ? `, ${batch.dropped} dropped` : "";
  const out: string[] = [
    `Firestorm job digest for \`${jobId}\` (${batch.events.length} transition(s) over ${win}${dropNote}) · ${consoleUrl}:`,
  ];
  const bySession = new Map<string, { counts: Map<string, number>; latest: JobActivityEvent }>();
  for (const ev of batch.events) {
    let entry = bySession.get(ev.session_id);
    if (!entry) {
      entry = { counts: new Map(), latest: ev };
      bySession.set(ev.session_id, entry);
    }
    entry.counts.set(ev.reason, (entry.counts.get(ev.reason) ?? 0) + 1);
    entry.latest = ev;
  }
  for (const [sid, { counts, latest }] of bySession.entries()) {
    const reasons = [...counts.entries()].map(([r, c]) => (c > 1 ? `${r} ×${c}` : r)).join(", ");
    const attn = latest.attention_count ? ` · needs_attention(${latest.attention_count})` : "";
    out.push(`- ${sid} [${latest.persona}]: ${reasons} (now status=${latest.status} activity=${latest.activity_label}${attn})`);
  }
  for (const ev of batch.urgent) {
    if (ev.attention_question_id) {
      out.push(`- Consultation ID: \`${ev.attention_question_id}\` (session \`${ev.session_id}\`)`);
    }
  }
  return out.join("\n");
}

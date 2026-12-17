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
import { Type } from "typebox";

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
  retryDelayMs: number;
  closed: boolean;
  state: "connecting" | "live" | "reconnecting" | "ended";
  seenActive: Set<string>;
  lastAttention: Map<string, number>;
  lastSessions: SessionSnapshot[];
  initialized: boolean;
}

interface FirestormEventRecord {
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

interface PollWatch {
  timer: ReturnType<typeof setInterval> | null;
  closed: boolean;
}

interface EventWatchEntry extends PollWatch {
  name: string;
  baseUrl: string;
  kinds: Set<string>;
  sources: Set<string>;
  prs: Set<number>;
  jobId?: string;
  project?: string;
  once: boolean;
  intervalMs: number;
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
      const lines = matched.reverse().map((ev) => {
        const prTag = typeof ev.pr === "number" ? ` PR#${ev.pr}` : "";
        const link = ev.pr_url || ev.review_url || "";
        return `- [${ev.kind || "?"}/${ev.source || "?"}]${prTag} (${ev.job_id || "instance"}): ${ev.summary || ev.id}${link ? ` (${link})` : ""}`;
      });
      pi.sendMessage(
        {
          customType: "firestorm_events",
          content: [`Firestorm event stream \`${entry.name}\` matched ${matched.length} event(s):`, ...lines].join("\n"),
          display: true,
          details: { name: entry.name, events: matched },
        },
        { triggerTurn: true, deliverAs: "steer" },
      );
      if (entry.once) {
        closeEventWatch(entry.name);
      }
    } catch {
      // Transient fetch failure; next interval tick retries.
    }
  }

  function wakeAgent(entry: WatchEntry, reason: string, session: SessionSnapshot) {
    const consoleUrl = `${entry.baseUrl}/conversations/${encodeURIComponent(entry.jobId)}`;
    const content = [
      `Firestorm event on \`${entry.jobId}\` (${reason}):`,
      `- Session: ${summarizeSession(session)}`,
      `- Console: ${consoleUrl}`,
      session.attention_question_id ? `- Consultation ID: \`${session.attention_question_id}\`` : null,
      `Use \`mcp__firestorm__session\` / \`mcp__firestorm__transcript\` (session_id: \`${session.id}\`) to inspect the result.`,
    ]
      .filter(Boolean)
      .join("\n");

    pi.sendMessage(
      {
        customType: "firestorm-event",
        content,
        display: true,
        details: {
          job_id: entry.jobId,
          session_id: session.id,
          reason,
          status: session.status,
          activity: session.activity,
          attention_count: session.attention_count ?? 0,
          attention_question_id: session.attention_question_id ?? null,
        },
      },
      {
        triggerTurn: true,
        deliverAs: "steer",
      },
    );

    if (entry.once) {
      closeWatch(entry.jobId);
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

      // 1. New consultation / attention request always wakes immediately.
      if (attn > prevAttn && attn > 0) {
        wakeAgent(entry, "needs_attention", s);
        return;
      }

      // 2. Session transitioned from active -> idle (turn completed).
      if (isRunning && isIdle && (entry.seenActive.has(s.id) || (!entry.initialized && entry.notifyIfAlreadyIdle))) {
        entry.seenActive.delete(s.id);
        wakeAgent(entry, "turn_completed_idle", s);
        return;
      }

      // 3. Session ended / archived after we saw it active (or on initial frame if notifyIfAlreadyIdle).
      if (!isRunning && (entry.seenActive.has(s.id) || (!entry.initialized && entry.notifyIfAlreadyIdle))) {
        entry.seenActive.delete(s.id);
        wakeAgent(entry, `session_${s.status || "ended"}`, s);
        return;
      }
    }

    entry.initialized = true;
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

  function startWatch(jobId: string, baseUrl: string, once: boolean, notifyIfAlreadyIdle: boolean): WatchEntry {
    closeWatch(jobId);
    const entry: WatchEntry = {
      jobId,
      baseUrl,
      once,
      notifyIfAlreadyIdle,
      ws: null,
      reconnectTimer: null,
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

  pi.registerTool({
    name: "firestorm_watch",
    label: "Firestorm Watch",
    description:
      "Subscribe to one or more Firestorm job/conversation IDs over WebSocket. Returns immediately; when a watched agent completes its turn (idle), ends, or opens a consultation, this Pi session is automatically woken with a steer message.",
    parameters: Type.Object({
      job_ids: Type.Array(Type.String(), { description: "Firestorm job or conversation IDs to watch" }),
      once: Type.Optional(
        Type.Boolean({ description: "Auto-unwatch a job after its first completion event (default true)" }),
      ),
      notify_if_already_idle: Type.Optional(
        Type.Boolean({ description: "Wake immediately if the session is already idle/ended when connecting (default false)" }),
      ),
      base_url: Type.Optional(Type.String({ description: "Firestorm base URL (defaults to FIRESTORM_URL or http://127.0.0.1:8766)" })),
    }),
    async execute(_toolCallId, params, _signal, _onUpdate, ctx) {
      lastCtx = ctx;
      const baseUrl = normalizeBaseUrl(params.base_url);
      const once = params.once ?? true;
      const notifyIfAlreadyIdle = params.notify_if_already_idle ?? false;
      for (const jobId of params.job_ids) {
        startWatch(jobId, baseUrl, once, notifyIfAlreadyIdle);
      }
      return {
        content: [
          {
            type: "text",
            text: `Watching ${params.job_ids.length} Firestorm job(s) on ${baseUrl} (once=${once}): ${params.job_ids.join(", ")}. You will be woken automatically when any finishes its turn, ends, or needs attention.`,
          },
        ],
        details: { job_ids: params.job_ids, base_url: baseUrl, once },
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
    description: "List currently active Firestorm WebSocket watches and their latest observed session state.",
    parameters: Type.Object({}),
    async execute(_toolCallId, _params, _signal, _onUpdate, ctx) {
      lastCtx = ctx;
      if (watches.size === 0) {
        return { content: [{ type: "text", text: "No active Firestorm watches." }], details: { watches: [] } };
      }
      const rows = [...watches.values()].map((w) => ({
        job_id: w.jobId,
        state: w.state,
        once: w.once,
        sessions: w.lastSessions.map(summarizeSession),
      }));
      const lines = rows.map(
        (r) => `- ${r.job_id} (${r.state}, once=${r.once}): ${r.sessions.length ? r.sessions.join("; ") : "no sessions yet"}`,
      );
      return {
        content: [{ type: "text", text: lines.join("\n") }],
        details: { watches: rows },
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
      "Debug/audit only: subscribe to raw Firestorm /api/events and wake on any matching event, even stale reviews. For normal PR subscriptions use firestorm_watch_briefing.",
    parameters: Type.Object({
      name: Type.String({ description: "Short unique name for this event watch (e.g. 'merges' or 'pr-1134')" }),
      kinds: Type.Optional(Type.Array(Type.String(), { description: "Optional event kind filter(s)" })),
      sources: Type.Optional(Type.Array(Type.String(), { description: "Optional event source filter(s) (e.g. review_merge, review_posted)" })),
      prs: Type.Optional(Type.Array(Type.Number(), { description: "Optional PR number filter(s)" })),
      job_id: Type.Optional(Type.String({ description: "Optional job_id filter (e.g. 'source-review')" })),
      project: Type.Optional(Type.String({ description: "Optional project filter (e.g. 'arrdem/source')" })),
      once: Type.Optional(Type.Boolean({ description: "Auto-unwatch after the first matching batch (default false)" })),
      interval_seconds: Type.Optional(Type.Number({ description: "Poll interval in seconds (default 15, min 5)" })),
      base_url: Type.Optional(Type.String({ description: "Firestorm base URL (defaults to FIRESTORM_URL or http://127.0.0.1:8766)" })),
    }),
    async execute(_toolCallId, params, _signal, _onUpdate, ctx) {
      lastCtx = ctx;
      const baseUrl = normalizeBaseUrl(params.base_url);
      closeEventWatch(params.name);
      const intervalMs = Math.max(5, params.interval_seconds ?? 15) * 1000;
      const entry: EventWatchEntry = {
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
      }
      updateStatus();
      return {
        content: [
          {
            type: "text",
            text: `Watching Firestorm /api/events as \`${params.name}\` every ${intervalMs / 1000}s (once=${entry.once}).`,
          },
        ],
        details: { name: params.name, base_url: baseUrl, interval_seconds: intervalMs / 1000, once: entry.once },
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
      const entry: PollWatch = { timer: null, closed: false };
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

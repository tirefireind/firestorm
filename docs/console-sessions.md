# Console Sessions & Rooms

The web console organizes work by registered project checkout: `/` (cross-project composer), `/projects` (checkout mounts), `/projects/{owner}/{repo}` (project home), `/conversations/{id}` (direct chat), `/jobs/{id}` (storm board, `/effectiveness`, `/workflow`), `/events`, `/scoreboard`, and `/instance`.

## Detached conversations & idle hibernation

Creating a new session in a project defaults to a **detached chat conversation** (`/conversations/{id}`) with no storm attached. It runs on its own branch with coding tools and Apex storm-control tools (`firestorm_look`, `firestorm_supervise`, `firestorm_bundles`).

- Detached conversations hibernate after `FIRESTORM_IDLE_HIBERNATE_SECONDS` (default 900s, configured on the dispatcher). Pi stops while the conversation remains open and retains its checkout.
- Sending a message, a watch trigger, or a requested-changes review resumes the saved Pi session. Checkouts mid-rebase keep their runner live until safe.
- Scrollback spans prior activations across wakes; inspect a single activation from **Actions → Sessions**.
- If Pi finishes a run with a provider error, the console reports **Model turn failed** and raises an owner incident. Firestorm skips automatic compaction and hibernation after that failed settlement so the conversation stays available for a follow-up. Pi may still compact as part of its own recovery before settlement. A helper that already submitted a valid `finish` still hands its result back to its parent, even if the final model response fails. Check the transcript before continuing: any tools that already ran are not rolled back.

### Transcript history and live replies

For runners that announce a native transcript, the console and `firestorm_look` read Pi's log through a disposable byte-offset index. A resumed activation gets its own slice of the shared log; its entries are not copied into the prior activation. Scrollback is an audit timeline, including compaction and branch summaries, not Pi's compacted model context. `/events` remains the operational timeline.

The session and conversation history APIs return an opaque `next_before`; pass it back unchanged. Native message IDs have the form `pi:<segment>:<sequence>` and are point-readable in their own session. Attachments sent by Firestorm include references to the original saved files, so they can still be opened after a reload even if Pi resized an image. Session catch-up keeps operational `after` and `native_after` separate. New panes request `native_cursor=segment` on HTTP and WebSocket reads. Pass the returned opaque native cursor back unchanged: its row belongs to one segment, and the reader drains that segment before moving to its successor. Use `0` to start. Without the opt-in, a single-segment session continues to accept and return numeric native cursors, so an already-open pane can reconnect after an upgrade. Multiple segments require the opt-in and a segment-qualified cursor or `0`. The session WebSocket sends committed entries before bounded live replacement frames from the same segment. A reconnect to a surviving runner can recover in-flight text and tool output; intermediate frames may be dropped, and only complete native entries are durable.

New activations write `lifecycle.jsonl`, a compact receipt log for command admission, turn boundaries, and runner stops. It never stores prompts, replies, tool payloads, or deltas. Web and mailbox replay those receipts independently of the transcript sidecar cursor. A receipt can fence committed native entries for usage, provider quota, conversation titles, and tool summaries. The byte checkpoint and its SQLite effects commit together, so a reconnect does not charge an already-accounted model call again.

The receipt log keeps verified model and effort changes for the next launch, plus just the read path or test-command classification needed by review and pipeline telemetry. A fork's archived bootstrap has a read-only slice over the staged native prefix: history stays visible after resume, but the prefix has no accounting cursor.

Pi owns its normal bounded provider retries. Firestorm records a model turn failure only at Pi's final settlement, if the last assistant response is still an error. It does not normally replay the prompt or restart the turn. An autonomous worker that owes a result follows its ordinary failure path instead of receiving a generic continuation prompt.

A fresh activation launched with a `PhaseHandoff` keeps its activation ID, journal, budget, and workspace while replacing its Pi child. `first_write` fences the first tool-complete turn that edits the workspace, or a shell-tool turn that leaves a previously clean Git worktree dirty. `plan` hands off at settlement and may use an exact tool allowlist and a same-path read-only workspace and Git store. The next child returns to the normal tools and mounts. The journal records the old slice's end and the new child's `runner_ready`; the continuation's copied prefix is context, not a second copy of the scrollback or model usage. When the planner fails or the fork cannot be used, the journal records the fallback and the next child starts without that transcript. Enable this launch option only with handoff-aware runner and web releases.

During a rolling upgrade, existing activations retain their `events.jsonl` and sequence numbers; new readers accept both formats. If older web code acknowledges a compact runner's receipts during a rollback, upgraded readers restore any missing summary cursor and validate the acknowledged byte samples against their native anchors before processing newer fences. The journal cursor and slice bounds stay unchanged. Restart discovery only reconnects running sessions; archived sessions are recovered on demand or through the immediate handoff on the same file, even when an older reader already registered the successor's slice. When web sees a running session retire, it drains the lifecycle log and accounts for any final complete native entries without waiting for a pane visit. Legacy log reclamation is a separate migration.

### Completing implementer conversations

- Push to the branch assigned to your conversation, or call `firestorm_supervise(action="create_branch", branch="...")` **before** pushing a custom branch. Use `register_pr` to bind an open PR immediately without waiting for a sweep.
- When all owned PRs reach a terminal state, Firestorm closes the idle conversation automatically. Otherwise call `firestorm_supervise(action="finish", summary="...")` and let the turn settle.

## Workspace retention & promotion

- Closed or stopped implementer conversations retain their worktrees for `FIRESTORM_DONE_WORKTREE_TTL_SECONDS` (default 24h); archived conversations are collected on the next dispatcher pass. Collection preserves transcripts, artifacts, and ledgers.
- Publish commits you want to keep before collection: reopening a collected conversation recreates the branch from the forge, not local-only edits. Detached-HEAD checkouts wait until a restoration branch is recorded (archiving does not wait).
- Promoting a hibernated chat into a storm starts the supervisor from `trusted_ref` in a separate clone without touching the chat's local edits; storm takeovers also import saved task refs so follow-up workers can recover unpublished work.

## Live session slash commands

Use `/help` inside a running session to inspect the commands, skills, and templates loaded by that Pi instance (slash commands are not offered on the new-session composer):

- `/status` — reports current session activity.
- `/goal <new goal>` (prime) — restates the storm goal and starts a fresh head.
- `/subgoal` (prime) — lists, adds, removes, or clears numbered subgoals without restarting the head.
- `/model [provider/model [effort]]` — inspects or switches an idle session's model and thinking effort. Verified selections persist as the launch override for that conversation or prime head (never mutating a storm's head from an individual worker).
- `/reload` — refreshes an idle conversation or prime head using the currently installed Firestorm release and the resources normally loaded for that session (tools, extensions, skills, prompts, and action manifests). It restarts the runner, not the conversation: the same Pi transcript, checkout (including uncommitted work), model, thinking effort, and compaction threshold carry over. No new model turn is started. Wait for the current turn or compaction to finish, and resume a paused storm before reloading. The console follows the replacement once it is ready.
- `/compact` — asks idle Pi to compact context without starting a chat turn. Firestorm deliberately omits `/clear` (`new_session`) because changing Pi's session ID breaks resume tracking; start a new conversation instead.

### Explicit Pi extensions, skills, and prompt templates

Firestorm does not discover Pi extensions, skills, or prompt templates from a head's worktree. The instance operator can attach specific resources using `pi-resources.json` in the **Firestorm instance root**, outside all worktrees. Keys are the full Forgejo repository URLs:

```json
{
  "https://git.example.com/owner/project": {
    "skills": [
      {
        "entry": ".pi/skills/triage/SKILL.md",
        "companions": [".pi/skills/triage/references/guide.md"]
      }
    ],
    "prompt_templates": [".pi/prompts/investigate.md"],
    "extensions": ["local-triage.ts"]
  }
}
```

The same binding applies to normal starts and `/reload` for that repository's tool-enabled conversation and prime heads:

- `skills` selects `SKILL.md` entrypoints from the head's current checkout, including local edits. Use a string for a self-contained skill or an object with `entry` and `companions` for a skill with supporting files. All listed paths are checkout-relative. Firestorm preserves their layout, so Pi resolves `references/guide.md` from the staged skill directory. Companion files are data, not additional skill or extension entrypoints; a missing companion for a present skill is a launch error.
- `prompt_templates` selects individual Markdown templates from the same checkout. Missing skill entrypoints and missing prompt templates stay unloaded on branches that do not have them.
- `extensions` selects individual `.ts`, `.js`, or `.mjs` entrypoints from the operator-controlled `pi-extensions/` directory **in the Firestorm instance root**, never from the checkout. Keep this directory outside agent-writable mounts. An extension executes with the authority of that Pi process; only bind trusted files. Use a self-contained entrypoint or bundle its local dependencies into one file. A missing selected extension is a launch error, not a fallback to workspace discovery.

Firestorm refuses symlinks, hardlinks, directories, and paths outside the applicable source root. Each launch snapshots only the selected files (at most 64 KiB each) and exposes them read-only to sandboxed Pi. To refresh an operator extension, update its file under `pi-extensions/` and run `/reload`; no Firestorm deploy is needed. `/help` on the replacement shows commands from the newly loaded resources.

## Experimental rooms

Open **Rooms** in the sidebar to run a shared-floor chat with 2–5 named participants:

- All participants share one room checkout of the mounted project's trusted branch (never linked to the host Git store; read-only by default; read-write mode allows file edits only — no shell commands, network, forge credentials, or storm controls).
- A director prompt grants the floor to `@mentioned` names (case-insensitive) or the full roster if none are mentioned; unknown names are rejected.
- Turns proceed in roster order for at most the configured round cap (default 2) or settle early when all selected participants pass (`[PASS]` or `pass`). **+1 round** extends a settled floor; **Stop** cancels pending turns.

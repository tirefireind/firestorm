<img src="src/firestorm/static/logo.svg" alt="firestorm" width="72" align="right">

# Firestorm

Firestorm is a Starlark-programmed orchestration runtime and web console for isolated, directed coding agents. Deterministic Starlark and host code handle mechanical work at `$0` model cost — watches, holds, CI triage, restacks, admission, and safety fences — waking an LLM actor only when policy explicitly asks for judgment.

Every session shares one actor lifecycle across a continuous autonomy dial: start in interactive chat on a branch, promote to a goal-driven autonomous **storm** with standing watches and burndown ledgers, or take over in chat at any time without losing branches, transcripts, or state.

## Architecture

Firestorm separates mechanism from workflow policy across four layers:

1. **Core Runtime (Python)** — SQLite state stores, bubblewrap sandboxes, capability/lease ceilings, scheduler, web console, and replay engine.
2. **Host Capabilities & Bridges** — Forgejo, Git worktrees, Midden CI, Tattle ledgers, Chit, webhooks, and Pi runner bridges.
3. **Starlark Standard Library (`starlark/firestorm_starlark/`)** — Declarative rules, turn state machines (`storm.machine`), and AST abstract interpretation for static graph/hotspot analysis and `$0` shadow replay.
4. **Checked-in Storms (`.firestorm/Stormfile`, `storms/`)** — Versioned repository bundles reconciled continuously from `trunk`, with runtime `storm.param` overrides clamped inside `trunk`-declared bounds.

## Quickstart

Inside the `arrdem/source` monorepo:

```sh
# Validate a Stormfile hermetically (no network, no secret reads)
bazel run //projects/firestorm:firestorm-bundle -- check "$PWD/projects/firestorm/storms/review.Stormfile"

# Run the Firestorm test suite
bazel test //projects/firestorm/...
```

Outside the monorepo, Firestorm is exported to [github.com/tirefireind/firestorm](https://github.com/tirefireind/firestorm) with generated SQL/chart bundles (requires sibling [tattle](https://github.com/tirefireind/tattle) checkout and Node 24.2+):

```sh
git clone https://github.com/tirefireind/firestorm && git clone https://github.com/tirefireind/tattle
cd firestorm && uv venv && uv pip install -e . pytest pytest-asyncio pytest-timeout httpx
uv run pytest tests --ignore=tests/test_session_browser.py
```

## Documentation

Start at the **[Documentation Index](docs/index.md)**, or jump straight to a topic:

| Topic | Start here |
| --- | --- |
| Design invariants & autonomy model | [`docs/principles.md`](docs/principles.md) |
| Writing and applying `Stormfile`s | [`docs/stormfile-guide.md`](docs/stormfile-guide.md) · [`storms/README.md`](storms/README.md) |
| Starlark rules, constructors & state machines | [`docs/rule-api.md`](docs/rule-api.md) |
| Standing watches, holds & protected landing | [`docs/watches.md`](docs/watches.md) · [`docs/review-workflows.md`](docs/review-workflows.md) |
| Interactive chat, hibernation & fish tanks | [`docs/console-sessions.md`](docs/console-sessions.md) |
| Pi tools, MCP servers & HTTP JSON API | [`docs/agent-tools.md`](docs/agent-tools.md) · [`docs/http-api.md`](docs/http-api.md) |
| Deployment, online restarts & operations | [`docs/operator-guide.md`](docs/operator-guide.md) · [`docs/isolation.md`](docs/isolation.md) |
| Testing Starlark policies & `$0` replay | [`starlark/testing/README.md`](starlark/testing/README.md) · [`docs/replay-and-forks.md`](docs/replay-and-forks.md) |

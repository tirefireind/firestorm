# Firestorm Design Principles

Firestorm is a **Starlark-programmed reactor and directed-actor platform**: always-on event-driven workflows and isolated, directed Pi actors running under explicit capability boundaries, with a continuous gradient from hand-driven chat to autonomous storms.

These five principles govern Firestorm's design:

1. **Classical-first reflexes (`$0` before LLM).** Every reactor evaluates deterministic Starlark and host code first. An LLM actor is only woken when deterministic policy explicitly emits `step.dispatch(...)`. Mechanical work — debouncing, hold-lease checks, CI triage, Git/Mergiraf/Gazelle restacks, admission gating, and quota enforcement — stays at `$0` model cost.

2. **One unified Actor primitive, one Autonomy dial.** Do not invent disconnected species of sessions. Every agent in Firestorm is an **isolated, directed actor** (never an undirected broadcast swarm or self-swarming mesh) sharing one core lifecycle and a continuous bidirectional gradient:
   - **Interactive (`implementer` / Chat):** The director drives every turn on a writable branch, with full coding tools, Tattle ledgers, and Apex control-plane tools.
   - **Supervised:** The actor proposes actions and pauses at structured `consultation` gates for director decisions.
   - **Autonomous (`prime` / standing minions):** The actor drives a plan within Starlark guardrails, escalating only on budget, divergence, or policy trips — and can be demoted back into interactive chat ("Take over in chat") or promoted back to a storm at any time without losing its branch, transcript, or ledgers.

3. **Explicit capability sandboxing.** Every actor declares its exact capabilities in Starlark (`read`, `write(branch)`, `mounts`, `secret(ref)`, `send(target)`, `budget(elapsed, tokens)`, `timeouts`), enforced by `bwrap` and the host bridge. There is no ambient authority, no hardcoded default repository, and no silent cross-repository bundle fallback. Having zero storms bound to a project is a valid state.

4. **GitOps skeleton, dynamic tunables.** Separate structural authority from runtime tuning:
   - **GitOps (`trunk`) defines the skeleton — and storms always run from `trunk`, continuously refreshed:** Standing reactor topology, actor rules, capability boundaries, secret references, `storm.param` bounds, and static `SKILL.md` files live in Starlark `Stormfile`s on `trusted_ref` (`trunk`) and reconcile continuously from Firestorm's bare mirrors. A storm's *work* lives on its working branch, but its *policy and capabilities* never execute from an untrusted feature branch (candidate `Stormfile` changes on branches are validated via `$0` shadow replay before merge).
   - **Dynamic tunables live above the skeleton:** Scale, slot/compute capacity, priority, model/effort selection, and operational directions declared via `storm.param(...)` are tuned dynamically against live usage, provider quotas, and observed bottlenecks — persisted independently so `trunk` reconciliation updates bounds without clobbering active overrides, and strictly clamped inside `trunk`-declared bounds.

5. **Everything is inspectable & replayable.** Every turn decision (`decision_chart_trace`), inter-actor message, capability lease, model spend, and consultation is structured, persisted data — never buried in opaque chat prose. Policy changes must be testable against recorded history before they touch live actors.

# Stormfile Guide

A **storm** is a managed line of autonomous work defined in Starlark: a goal-driven coordinator (`prime`) driving branches, pull requests, and tracked burndown ledgers, or a standing watch (`review_minion`, `mend_minion`, `rebase_minion`, `watchdog_minion`).

**Detached chat sessions** (`/conversations/{id}`) are separate from storms and are the default when starting a session in a project. A project with no `Stormfile` and zero storms is a first-class valid state.

## Typical workflow

1. **Cold boot:** Start Firestorm with zero projects and zero storms.
2. **Register a project:** Point `/projects` at a host checkout (its `origin` supplies forge, repository, and `trusted_ref`). Set **Stormfile path** to `.firestorm` for repo-level storms, or leave it empty for chat-only use.
3. **Start a detached chat session:** Works on its own branch with coding tools and Apex control-plane tools.
4. **Commit Stormfiles on `trusted_ref` (`trunk`):** Firestorm reconciles bundles continuously from the trusted ref. Policy and capabilities never execute from an unmerged feature branch.
5. **Launch storms explicitly:** Instantiate a repo-scoped or global template and steer/inspect it from the console or chat.

## Repository layout

Set the project's **Stormfile path** to `.firestorm`:

```text
.firestorm/
  Stormfile        # or one or more top-level *.star entrypoints
  _landing.star    # leading underscore: helper only, not an entrypoint
  defs/
    helper.star    # subdirectory: loaded explicitly, not auto-discovered
```

- Firestorm discovers top-level `*.star` files in filename order plus `Stormfile` if present, skipping `_*.star` and subdirectories.
- Load local helpers explicitly (e.g. `load(".firestorm/defs/helper.star", "symbol")`) and Firestorm's packaged rules with `@firestorm//defs:<file>`.
- Each entrypoint calls `storm.apply([...])` once; all entrypoints merge into one bundle. Deployment and target names cannot collide across files.
- If compilation fails, reconciliation keeps the previously applied bundle active. A missing directory or one with no entrypoints reconciles to zero storms. Keep entrypoints out of Git `export-ignore`.
- Single-file paths (e.g. `Stormfile` or `.firestorm/review.star`) evaluate only that file; an empty path disables discovery.

## Firestorm's shipped Starlark

The [`starlark/`](../starlark/) package (`//projects/firestorm/starlark`) owns Firestorm's packaged Starlark (`defs/` for rules, state machines, and ledger readers; `bundles/` for preludes and instance policy). Load shipped files via `@firestorm//defs:<file>` (the legacy `//projects/firestorm/defs:<file>` alias also resolves).

Installed bundles replay the exact sources captured in their manifests. Starter templates live in [`storms/`](../storms/README.md) and are not part of the shipped resource package.

## Four-section `Stormfile` layout

Read top-to-bottom in four flat sections (see [`storms/full.Stormfile`](../storms/full.Stormfile) for a complete runnable template):

```python
# 1. Loads
load("@firestorm//defs:minions.star", "mend_minion", "prime", "rebase_minion", "review_minion")

# 2. Repositories, Mounts & Identities
REPO = storm.repo(
    name = "widget",
    forge = "https://forge.example.com",
    repo = "example/widget",
    clone = "ssh://git@forge.example.com/example/widget.git",
    trusted_ref = "main",
)
DOCS = storm.mount("/srv/widget/design-docs", read_only = True)
AUTHOR = storm.identity(login = "widget-bot", token = storm.env_secret("WIDGET_AUTHOR_TOKEN"))
REVIEWER = storm.identity(login = "widget-reviewer", token = storm.env_secret("WIDGET_REVIEWER_TOKEN"))

# 3. Actor Bundles
critic = storm.actor(
    name = "critic",
    role = "critic",
    model = storm.model("openai/gpt-6.2-sol", thinking = "high", tier = "workhorse"),
    template = storm.prompt("prompts/critic.md.j2"),
    skill = storm.skill(REPO, "docs/review-checklist.md"),
    budget = storm.budget(elapsed = duration.hours(2)),
    timeouts = {"default": duration.minutes(30), "bash": duration.minutes(15)},
)

# 4. Targets, Triggers & Terminal storm.apply([...])
review = review_minion(name = "widget-review", repo = REPO, critic = critic, identity = REVIEWER, mounts = [DOCS])

storm.apply([
    storm.deployment(
        name = "widget",
        targets = [review],
        triggers = [
            storm.trigger(
                target = review,
                source = source.forgejo_pulls(REPO, REVIEWER, active_within = duration.hours(72)),
                on = [storm.timer(duration.minutes(5)), storm.webhook(REPO, ["pull_request", "pull_request_sync"])],
            ),
        ],
    ),
])
```

## Hermetic evaluation & content-addressed bundles

Evaluating a `Stormfile` performs zero side effects, opens no network connections, and resolves no secrets:

1. **Check / build (`firestorm-bundle check|build`):** Evaluates Starlark in a deterministic sandbox, validates `attr.*` schemas, embeds `storm.prompt(...)` templates by SHA-256 digest while statically checking Jinja2 variables against declared `inputs`, and stores secrets (`storm.env_secret`, `storm.onepassword`) strictly as symbolic descriptors.
2. **Apply (`firestorm-bundle apply`):** Resolves host secrets before writing `<instance>/bundles/<digest>` and advancing `<instance>/bundles/active/<deployment-name>.json`. Running activations keep the settings they launched with.

```sh
bazel run //projects/firestorm:firestorm-bundle -- check "$PWD/.firestorm"
bazel run //projects/firestorm:firestorm-bundle -- build "$PWD/projects/firestorm/storms/review.Stormfile" \
  -o "$PWD/.tmp/bundle"
bazel run //projects/firestorm:firestorm-bundle -- apply "$PWD/.firestorm" \
  --instance "$FIRESTORM_INSTANCE_ROOT" --env-file ~/.config/firestorm/instance.env
```

## Vector math (`vector`)

Stormfiles and their libraries can call `vector.norm(v)`, `vector.dot(a, b)`,
`vector.cosine(a, b)`, and `vector.cosine_distance(a, b)` (`1 - cosine`).
`vector.pairwise_cosine(left, right)` returns a list of rows in `left` order,
with a column for each vector in `right` order. These operations are pure.

A vector is a list or tuple of 1–8192 finite numbers. Compared vectors must
have matching dimensions, and cosine operations require nonzero vectors.
Pairwise cosine accepts at most 16,384 cells (an empty side counts as one for
this limit); empty inputs produce an empty matrix or rows with no columns.

## Dynamic parameters (`storm.param`)

Declare runtime-tunable parameters once and pass them directly as target/actor values (not in Starlark control flow):

```python
slots = storm.param("review-slots", "int", 3, min = 1, max = 8, doc = "Concurrent review turns.")
engine = storm.param(
    "review-engine", "model", storm.model("openai/gpt-6.2-sol", thinking = "high"),
    allowed = [storm.model("openai/gpt-6.2-sol", thinking = "high"), "openai/gpt-6.1-sol"],
)
```

- Supported kinds: `int`, `float`, `bool`, `string`, `model`. Numeric `min`/`max` are inclusive; string `allowed` is an enum; model `allowed` accepts `"provider/model"` (any effort) or `storm.model(...)` (pinned ref + effort). Runtime overrides cannot change actor tier, mounts, secrets, or repository trust.
- Custom rules opt scalar attributes in with `attr.int(tunable = True)` (and `float`/`bool`/`string` equivalents).
- Inspect/edit via **Dynamic parameters** in job settings or `GET`/`PATCH`/`DELETE /api/jobs/{id}/params`. `PATCH` validates atomically (`{"values": {"review-slots": 5}, "reason": "..."}`, optional ISO-8601 `expires_at`); model overrides use `{"ref": "provider/model", "thinking": "high"}`.
- Overrides persist in `state.sqlite3` per job and survive `trunk` reconciliation. If `trunk` tightens bounds, overrides are `clamped` (or marked `orphaned` if removed) without rewriting the saved override.

## Actors for repairs and follow-ups

A `mend_minion` chooses how to author fresh changes with `strategy`:

- `heavy` (default): the required `mender` does the whole first draft.
- `prewalk_light`: `mender` explores and makes the first write, then hands off to `finisher`.
- `plan_light`: optional `planner` (otherwise `mender`) makes a plan in a read-only workspace, then hands off to `finisher`. The executor sees the task prompt without the planning-only instructions.

Both light strategies require a configured `finisher`; the handoff switches provider, model, and thinking within the same activation. Follow-ups and PR takeovers still start directly with `finisher` if set, or `mender` otherwise. Rebase conflicts use the rebase minion's separate `resolver`. All three authoring actor bundles use `role = "mender"` and receive the same prompt inputs.

To revise an actor on a target with multiple actors, pass the target and the actor's `attr` (`mender`, `finisher`, or `planner`) from the `firestorm_bundles` read result. Blank prompt sources are rejected before the applied bundle changes.

## Repo-scoped targets vs. global templates

`prime`, `mend_minion`, `review_minion`, and `rebase_minion` accept an optional `repo` (`default = None`):

- **Repo-scoped (`repo = REPO` or `storm.current_repo()`):** Bound strictly to that `(forge, owner/repo)`. Bundle resolution never wildcards across repositories. Standing `storm.trigger(...)` always requires a concrete `repo`.
- **Global templates (`repo = None`):** Applied once to an instance and instantiated for any registered repository by `(project, template)` via the console, Apex `create_storm`, or `firestorm-mcp`. At launch time, Firestorm binds the target project's repo descriptor onto the prime and all referenced minions.

# Firestorm Pi battery

Firestorm and the director dashboard use the same shared TypeScript plugins.
There are three entry paths:

- **Sandboxed workers:** Firestorm pins `src/index.ts` from
  `//projects/firestorm/pi:worker` in its release runfiles. It loads the shared
  tools alongside the existing bridge, Bothash, Bazel guard, bounded tools,
  worker checks, and tool logs. Firestorm's role allowlist and sandbox still
  determine capabilities; read-only roles don't get structural edit or LSP rename.
- **Director dashboard:** Pi's package manifest loads `firestorm-watch` and the
  five shared plugins. It never starts the authenticated worker bridge.
- **Quota sampler:** the dispatcher runs a headless Pi with only
  `quota/src/usage-sampler.ts`, which reads every provider's subscription quota and
  balance through the pinned [pi-usage](https://github.com/patrick-lindemann/pi-extensions/tree/main/packages/usage)
  readers. Bazel copies the entry point and readers into the same `quota/` tree
  in the dispatcher's runfiles; worker and director launches do not use it.
  See the operator guide's "Quota sampling".

## Build, install, and release

```sh
bazel test //projects/firestorm/pi:test
bazel build //projects/firestorm/pi:package
# Optional: load the built tarball and worker entry with the real Pi CLI,
# not agent-wrapper. Adjust for your installation (e.g., /usr/bin/pi).
bazel test //projects/firestorm/pi:live_smoke --test_env=PI_SMOKE_BIN=/usr/bin/pi
# Add --test_env=PI_SMOKE_AST_GREP=/path/to/ast-grep to exercise real AST tools.
# Dev install (tracks this checkout; use an absolute path for global settings)
pi install "$(pwd)/projects/firestorm/pi"
```

For a versioned local install, extract
`bazel-bin/projects/firestorm/pi/firestorm-pi.tgz` to a new directory such as
`~/.local/share/firestorm-pi/0.1.0/` and run
`pi install ~/.local/share/firestorm-pi/0.1.0/package`.
To distribute internally, bump the manifest version and publish that tarball
to the internal npm registry (`npm publish <tarball> --registry <registry>`).
Pin the release in `~/.pi/agent/settings.json`, for example:

```json
{ "packages": ["npm:@tirefire/firestorm-pi@0.1.0"] }
```

Use the matching Firestorm Bazel release to update sandboxed workers; they
do not download npm packages at activation time.

## Tools and policy

- **Director PR briefings:** `firestorm_watch_briefing` defaults to verified
  merges and explicit operator blockers for a scoped PR or branch. Confirmed
  head changes are opt-in for one PR; routine digests stay passive. See the
  [briefing modes and filters](../docs/pr-events.md#watch-briefings).
  `firestorm_watch_events` remains the raw/debug subscription tool.
- **Hashline:** `read` produces `42:a7| content`; pass inclusive
  `{start:"42:a7", end:"48:c3", newText:"..."}` edits to `edit`. Omit
  `end` for a single line. Empty `newText` deletes the range. Exact-text
  edits and image reads still work. Re-read on a stale anchor. The two-digit
  hash is not a lock or a full-file checksum; recently read lines also
  get an exact comparison to catch collisions and interior changes.
- **LSP:** Write/edit results report new or changed errors. `lsp` supports
  definition, references, hover, symbols and rename; positions are one-based
  UTF-16. Rename refreshes every open buffer before the server request
  and refuses to apply if any of them changes while the request is in
  flight. It cannot overwrite unopened files. On the
  director host, enable with `pi --firestorm-lsp` in a trusted checkout.
  Servers must be on PATH, along with Linux `prlimit`; no binaries are
  fetched. Absent servers do not change write/edit results.
- **TTSR:** For a trusted local checkout, run `pi --firestorm-repo-rules`
  to load `.pi/ttsr.json`. A trusted launcher can supply the same JSON
  in `FIRESTORM_TTSR_RULES`. To opt a worker into a policy, set the
  variable in Firestorm's service environment and forward it from the
  actor's trusted Starlark bundle with
  `env = {"FIRESTORM_TTSR_RULES": env_secret("FIRESTORM_TTSR_RULES")}`.
  Workers never read policy from a candidate checkout; no rules are
  enabled by default. Rules are ordered and use
  Unicode JavaScript regexes. Use simple, linear-time patterns. Tool
  matching includes the name and JSON arguments and also examines raw string
  arguments. A hit is recorded in session history and the rule is inserted
  in system context only after its first hit. Rejected tool batches never
  execute; nested calls are checked before execution. Streaming matches are
  intercepted before the finalized answer is persisted, not retracted from
  UI pixels already shown. Retries are capped per rule and user request.
- **AST:** `ast_grep` returns file/line matches. `ast_edit` previews a
  unified diff. Set `apply=true` to commit an identical preview; if the
  tree changed you'll get a new preview instead. Narrow the search if the
  preview is clipped; partial previews cannot be applied. Requires
  `ast-grep` (or its `sg` alias) and `diff` on PATH. The CLI runs with a
  private config and built-in grammars, never checkout-supplied AST
  configuration or native plugins. Multi-file edits stage all changes and roll
  back ordinary failures; they are not crash-atomic across files.
- **Context:** `checkpoint(label)` records a marker on the session branch.
  `rewind(label, summary)` masks the intervening messages in model context
  and adds your summary. It does not restore working files or remove the
  original transcript. Take a new checkpoint after Pi compacts or adds a
  branch summary.

Example trusted rule:

```json
[
  {
    "id": "no-git-clean",
    "target": "tool_args",
    "pattern": "git[ ]+clean[ ]+-fd",
    "rule_text": "Use git status; do not delete untracked files.",
    "max_retries": 1
  }
]
```

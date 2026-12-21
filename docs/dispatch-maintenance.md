# Reclaim decision trace storage

`dispatch.sqlite3` records policy decisions for the events feed, operator diagnostics and shadow replay. The dispatcher stores one row for a consecutive run of equal observations in each `(watch, chart, entity, phase)` stream. An observation includes the revision, definition digest, path, exit, effect and complete recorded inputs, including target binding and decision slot. A change in any one of these starts a new run. Review publication, continuation and landing delivery receipts keep their individual timestamps and order: replay matches their phases by invocation, and publication recovery reads the latest write intent and its original time. Continuation receipts store one shared copy of each exact input payload; an unchanged poll adds only receipt metadata, not another copy of those inputs.

An unchanged PR can still produce different policy inputs as it ages. For review turns and their enclosing selection snapshots, Firestorm stores the stable JSON once and saves a short vector of the original age values per trace. This includes PR age, activity age, head age and case elapsed time. The trace still has its own ID and timestamp, so candidate policies can distinguish, for example, polls on opposite sides of an age threshold. The encoding preserves exact JSON numbers, field order, and all non-clock fields. An unsupported input shape stays inline; the writer never rounds, rebases or drops clock values to make snapshots equal. Use the updated build for replay of packed data.

`firestorm-bundle replay --since` counts retained runs, clock-varying observations, and individual receipts, **not sweeps**. A run is in an inclusive window if its first or last observed timestamp is at or after the cutoff. Report samples show the original `observed_at` and, for repeated runs, `last_seen_at`. The events feed uses the first observation and its original sweep link for the decision event. An exact repeat is not a fresh decision event, but a dispatch freezes the trace and exact sweep of the observation it used, even if the observation repeated an earlier event. The dispatcher expires replay inputs 30 days after their last observation.

## Plan and apply

Use the Firestorm build you intend to deploy. Upgrade the instance's schema with the normal Firestorm migration before using this command. Do not point it at `web.sqlite3`. A dry run takes a read-only SQLite snapshot and reports rows to deduplicate, expired superseded rows to delete, expired inputs to clear, and continuation or clock-varying inputs to move into shared storage. A scan of a large database can take time and pin its WAL; prefer to plan during the maintenance window.

```sh
firestorm dispatch prune-traces --instance-root /path/to/instance
```

Stop the dispatcher and console, including any automated restart or schema migration, before applying. Close other SQLite readers. The command will not wait for a held dispatch or schema owner lock or a busy SQLite database. Use a fresh backup path, preferably on a separate volume. Budget space for the full backup plus SQLite's cleanup transaction and, with `--vacuum`, up to twice the database size in free space on the instance volume. Test on a copy first if arranging downtime or disk headroom is difficult.

```sh
firestorm dispatch prune-traces --instance-root /path/to/instance \
  --apply --backup /path/to/backups/dispatch-before-prune.sqlite3 --vacuum
```

Apply replans under exclusive ownership and verifies a SQLite backup before changing the database. It collapses equal adjacent legacy inline snapshots, shares existing continuation inputs without combining receipts, packs retained review clock snapshots without combining their observations, removes traces strictly older than 30 days that are superseded in their stream, and applies the same input expiration as the dispatcher. It preserves the current trace of every stream, the decision ID high-water mark, definitions, and the exact trace predecessors used by recorded review and repair dispatches. The last rule includes predecessors that *did not* authorize dispatch: removing one could falsely link an older decision. Older sweep links refer only to retained events; historical trace and replay counts before the retention cutoff are partial after cleanup.

The plan also counts expired workflow documents and old, unreferenced embedding vectors. Apply deletes documents whose TTL has elapsed and prunes eligible vectors by least recent use toward the cache cap. It preserves each storm's document revision high-water mark even when no live documents remain, so an old fence cannot match a recreated document. Host-effect receipts follow their workflow run's lifetime, not the document TTL: old reads are snapshots, and every cached vector referenced by a retained receipt stays available for replay even if those vectors alone exceed the cap.

Without `--vacuum`, the database reuses freed pages but its filesystem size may not shrink. `--vacuum` runs after the cleanup transaction commits; if compaction fails, the cleanup and verified backup remain. Inspect the error and available space before retrying, with another fresh backup path. Restore only with the owners stopped and SQLite sidecars accounted for; never overwrite a running database with the backup.

For a Bazel checkout, use `bazel run //projects/firestorm:firestorm -- dispatch prune-traces ...`.

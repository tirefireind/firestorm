# Legacy transcript export and storage reclamation

Use the deployed release's `firestorm transcript export-legacy` and `firestorm transcript purge-db` on the instance host. These are maintenance commands, not part of service startup. They operate on **archived activations** only. Running, unknown, and hibernated activations are left intact; repeat after they archive. There is no force-delete option.

An archive with multiple closed Pi slices (a phase handoff) is listed under `activations_retained`: a proof against one slice cannot cover the whole activation. An archived activation with an unclosed local Pi slice, such as after abrupt runner termination, is also listed there. The commands still reject resident runners and missing or unsafe transcript files. For retained activations, neither command verifies the transcript contents or changes the slices, SQLite event rows, or journals. Both commands continue processing other archives.

## Prepare

1. Finish any rolling upgrade. Use web, dispatch and maintenance binaries from this release or newer; in particular, old web binaries do not take the maintenance lock. Let web and dispatch replay to the end of old journals before the maintenance window. Do not stop active Pi/tmux runners just to reclaim archived journals.
2. Use the configured, physical `FIRESTORM_INSTANCE_ROOT` and `FIRESTORM_STATE` paths, as the instance's service user. This procedure assumes the normal layout (`$INSTANCE/activations`, `$INSTANCE/driver`, `$INSTANCE/dispatch.sqlite3`). Pass `--archive-root /absolute/archive` once for each additional archive with files laid out as `/absolute/archive/<activation-id>/events.jsonl`. Supply all your archive roots; the CLI does not guess from basenames, search other instances, or resolve overlapping copies. It does not follow symlinks to journal files. Root directories and DB paths should not be symlink aliases.
3. Make a recoverable backup on a different volume. Keep the pre-change web and dispatch databases, the `activations` and `driver` trees, any existing `legacy-transcripts`, and each external archive root (or use a coordinated filesystem snapshot). Keep these private: they contain prompts, transcripts, and tool results. The CLI also requires a **fresh** `--backup` path for every `--apply`; it uses SQLite's backup API for a checked, mode-0600 web DB snapshot, including committed WAL data. This is not a backup of journals or Pi files.

## Preview and apply

Start with a plan. Without `--apply`, both commands leave the registry, event table, journals, and production indexes unchanged. Verification reads entire candidate slices and may use temporary disk space for scratch JSONL/index files; it is not a sampling check. Run previews during a quiet period and repeat after fencing services if an active owner or changing source prevents verification.

```sh
# From the instance environment (set ROOT and STATE to the actual configured paths).
ROOT="$FIRESTORM_INSTANCE_ROOT"
STATE="$FIRESTORM_STATE"
firestorm transcript export-legacy --instance-root "$ROOT" --web-state "$STATE"
```

For applying either command, stop both services and keep them stopped for the entire window (disable auto-deploy/restart automation and other tools that use the instance). For example, on a managed user instance:

```sh
systemctl --user stop "firestorm-dispatch@$INSTANCE.service" "firestorm-web@$INSTANCE.service"
# Confirm both units are inactive; do not launch either manually during maintenance.
systemctl --user show -p ActiveState -p MainPID \
  "firestorm-web@$INSTANCE.service" "firestorm-dispatch@$INSTANCE.service"
```

The tool takes exclusive locks for web, dispatch/mailbox and managed schema startup before any apply. Do not bypass these locks or launch runners by hand. The tool also refuses to act on a candidate with a listening runner socket or a birth marker that could still refer to a live process. Stop any separate web/dispatch processes or maintenance scripts not managed by these units. A dry run does not take owner locks; only the apply can establish their absence.

A reused Linux PID is not by itself evidence of a live runner. New birth markers record the process start tick. For older markers, the tool can rule out a process whose command line lacks the activation ID or whose start time is more than ten seconds after the marker's modification time. Run on the original host with its original marker timestamps; the legacy timestamp check assumes the wall clock has not shifted beyond that margin. If the available evidence cannot rule out a live runner, the tool stops.

```sh
# Append the same --archive-root options to *every* command, if used.
firestorm transcript export-legacy --instance-root "$ROOT" --web-state "$STATE" \
  --apply --backup /separate-volume/firestorm-before-export.sqlite3

firestorm transcript purge-db --instance-root "$ROOT" --web-state "$STATE" \
  --reclaim-journals --vacuum

firestorm transcript purge-db --instance-root "$ROOT" --web-state "$STATE" \
  --reclaim-journals --vacuum --apply --backup /separate-volume/firestorm-before-purge.sqlite3
```

- **Export** reconciles SQLite transcripts and complete archive journals by activation and exact runner sequence, never by fuzzy text matching. It writes a sealed JSONL and a rebuildable `.idx` under `$ROOT/legacy-transcripts`, verifies every source entry through TranscriptStore, and registers that slice. The encoded history is for Firestorm to read; don't pass it to Pi to resume. Existing shared Pi files are verified only within the activation's registered byte bounds, never copied, truncated or repointed. A saved Pi file from a pre-registry runner does not block export from SQLite or a journal; the saved file is left untouched. If registry-era receipts or a lifecycle journal indicate that a Pi slice is missing, stop and investigate. Do not guess byte boundaries.
- **Purge** independently verifies the same coverage. It deletes legacy `message_update`, `tool_execution_update` and transient queue updates, and removes transcript bodies from legacy event rows while preserving the IDs and fields needed by operational consumers. Native completion rows must match records in the exact slice. Pi does not commit separate records for codemode sub-calls; their live start, end and progress events are covered only when that slice contains both the outer codemode call and its result. Each owner or activation delivery needs a distinct matching Pi entry with the same attachment references and the prompt as shown by Pi (for example, `See attached images.` for an image-only send with no text). If coverage cannot be proved, the purge leaves the bodies and journal in place. A legacy export retains payload-bearing updates, including an interrupted reply that never reached `message_end`; empty update tombstones are not exported. If a registered Pi slice cannot account for an update payload, the purge refuses rather than assuming a completion covered it. Duplicate turn/agent snapshots are not additional canonical Pi messages. Session History and MCP use the registered transcript; Lookout also pages through the original SQLite verdicts, outcomes, and settlement receipts. Old numeric event IDs may now refer to operational summaries rather than full transcript bodies. Historical Pi forks still require a unique matching checkpoint in the untouched Pi file. No journal is deleted unless `--reclaim-journals` is set.
- **Reclaim** additionally requires an exact, unchanged regular file with one link, contiguous records belonging to the activation, a final `runner_stopped` receipt, matching web replay receipts and sequence, and both mailbox cursors at the exact sequence **and byte length**. Unsettled journal-dependent claims or an alternative lifecycle log beside it prevent unlinking. Archive-only transcripts can be exported even when these conditions cannot be proved. Their journals are retained and the JSON report says why. Do not edit cursors or rename files to get around any of these checks.
- **VACUUM** is optional and runs outside the purge transaction, before any journal unlink. Allow at least twice the current DB plus WAL size as free space on the state volume, in addition to backups and scratch exports. Close other DB readers so the WAL can be checkpointed and truncated. The command checks SQLite integrity after compaction. You can purge without `--vacuum` and compact later; a failed VACUUM does not undo the already committed, verified row cleanup and it does not reclaim journals in that invocation.

## Verify, resume or recover

Inspect the JSON plan and final report. For archives not covered by the `activations_retained` cases above, both dry-run and apply stop at the first verification failure (such as a partial or misidentified journal, conflicting copies, unresolved native records, or missing or corrupt segments) and name the blocking activation in the error. Apply does not commit DB changes or reclaim journals on a verification failure. For a narrower maintenance window, use `--activation ID` (repeatable) on both commands. If even a single scoped activation cannot be verified, keep its history in place and investigate the original files and replay state; don't substitute a file from a sibling activation. An unregistered staged export from an interruption may remain; a retry will adopt it only if the bytes agree. Don't delete any registered JSONL, even if its disposable index is damaged.

After a successful apply, rerun the dry-run purge with the same scope and options. Already reclaimed copies should report zero further rows/bytes; investigate rather than manually removing any reported retained journals. Restart web and dispatch using the version that shipped these maintenance commands or later, and check the session/conversation history for an exported activation and both sides of a resumed Pi session, and keep the backups through the rollback window.

If restoring, fence the services again and restore a coherent set of the registry DB and files it references. If returning to the pre-purge state, restore the retained copies of any reclaimed journals as well; do not mix a pre-change DB with post-change journal or dispatch cursors. Preserve the failed state for diagnosis instead of overwriting it in place. Reruns after a successful export, committed purge or interrupted journal reclaim can use a new backup path without duplicating segments or removing additional files outside the verified set.

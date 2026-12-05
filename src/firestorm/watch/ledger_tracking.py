"""The ledgers a goal tracks, each on a git ref, sampled whenever that ref's head moves.

The coordinator tracks a ledger on a branch it owns, or on the trusted ref for comparison:
`track_ledger` measures it at once, and that measurement is the baseline. Each sweep, a tracked
ref whose head has moved is fetched and every ledger on it measured again; the sample is kept,
and a change is told to the coordinator with the delta and the commits it is credited to.
`untrack_ledger` takes a reason and keeps the history. See firestorm.flows.ledgers for how a
ledger is read.
"""

from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime, timezone
from typing import Any

from firestorm.flows.ledgers import Ledger, LedgerError, delta, measure

#: Rows of a delta named in the coordinator's message; the rest are counted.
SHOWN_ROWS = 6
#: First-parent commits a ref's history is measured back over, at most: the burndown's reach.
HISTORY = 200
_REMOVED_FROM_SCOPE = re.compile(
    r"\b(?:out of scope|separate (?:goal|work)|not (?:in|part of) (?:this|the) goal)\b", re.I
)


def _stamp(now: datetime) -> str:
    return now.astimezone(timezone.utc).isoformat()


def definition_digest(ledger: Ledger) -> str:
    return hashlib.sha256(json.dumps(ledger.to_json(), sort_keys=True).encode()).hexdigest()[:16]


class LedgerTracking:
    def __init__(self, store: Any, checkout: Any, forgejo: Any) -> None:
        self.store, self.checkout, self.forgejo = store, checkout, forgejo

    # -- the coordinator's actions ---------------------------------------------------

    def track(self, watch_id: str, trusted_ref: str, own: set[str], payload: dict[str, Any], now: datetime) -> str:
        ref = payload["ref"]
        if ref != trusted_ref and ref not in own:
            raise ValueError(
                f"a goal tracks ledgers on its own branches or on {trusted_ref}; create or adopt {ref} first"
            )
        ledger = Ledger.from_json(payload["ledger"])
        with self.store.db:
            self.store.q.track_ledger(
                watch_id=watch_id,
                ref=ref,
                name=ledger.name,
                definition=json.dumps(ledger.to_json(), sort_keys=True),
                reason=payload["reason"],
                at=_stamp(now),
            )
        head = self.checkout.fetch_tracked(ref)
        # Every first-parent commit from where the goal started to the head, the head last. The
        # head must read; an earlier commit that cannot is left out of the history and counted.
        skipped = self._measure_history(watch_id, ref, [ledger], head, trusted_ref, now)
        self._set_head(watch_id, ref, head, now)
        with self.store.db:
            self.store.q.mark_ledger_backfilled(watch_id=watch_id, ref=ref, name=ledger.name)
        sample = self._latest(watch_id, ref, ledger)
        where = "absent" if not sample["present"] else f"{sample['count']} rows"
        unread = (
            f"; {skipped} earlier commit{'' if skipped == 1 else 's'} could not be read and "
            f"{'is' if skipped == 1 else 'are'} left out of its history"
            if skipped
            else ""
        )
        return f"tracking {ledger.name} ({ledger.kind}) on {ref}: {where} at {sample['sha'][:10]}, its baseline{unread}"

    def untrack(self, watch_id: str, payload: dict[str, Any], now: datetime) -> str:
        row = self.store.q.tracked_ledger(watch_id=watch_id, ref=payload["ref"], name=payload["name"])
        if row is None or row.state != "tracked":
            raise ValueError(f"no ledger {payload['name']} is tracked on {payload['ref']}")
        with self.store.db:
            self.store.q.untrack_ledger(
                watch_id=watch_id, ref=payload["ref"], name=payload["name"], reason=payload["reason"], at=_stamp(now)
            )
        return f"stopped tracking {payload['name']} on {payload['ref']}; its samples are kept"

    # -- sampling ----------------------------------------------------------------------

    def _sample(self, watch_id: str, ref: str, ledger: Ledger, sha: str, now: datetime) -> dict[str, Any]:
        result = measure(self.checkout.repo, sha, ledger)
        with self.store.db:
            self.store.q.insert_ledger_sample(
                watch_id=watch_id,
                ref=ref,
                name=ledger.name,
                sha=sha,
                definition_digest=definition_digest(ledger),
                sampled_at=_stamp(now),
                present=int(result["present"]),
                count=result["count"],
                digest=result["digest"],
                rows=json.dumps(result["rows"]),
            )
        return {**result, "sha": sha}

    def sample(self, watch_id: str, now: datetime, *, trusted_ref: str | None = None) -> list[str]:
        """Measure every first-parent commit a tracked ref has gained since its last sample, and
        the history of any ledger not yet measured back to the goal's start. Returns what the
        coordinator should hear: one line per ledger that changed at the head."""
        told = []
        tracked = [row for row in self.store.q.ledgers(watch_id=watch_id).fetchall() if row.state == "tracked"]
        heads: dict[str, str | None] = {}
        fetched: dict[str, str] = {}
        for row in tracked:
            ledger = Ledger.from_json(json.loads(row.definition))
            if row.ref not in heads:
                heads[row.ref] = self.forgejo.branch_head(row.ref)
            head = heads[row.ref]
            if head is None:
                continue  # The ref is gone; its ledgers stay tracked until the coordinator says otherwise.
            last = self.store.q.latest_ledger_sample(
                watch_id=watch_id, ref=row.ref, name=ledger.name, definition_digest=definition_digest(ledger)
            )
            if last is not None and last.sha == head and row.backfilled:
                continue
            if row.ref not in fetched:
                fetched[row.ref] = self.checkout.fetch_tracked(row.ref)
            sha = fetched[row.ref]
            if row.failed_sha == sha:
                continue  # Told already; tried again when the ref moves.
            try:
                if not row.backfilled:
                    self._measure_history(watch_id, row.ref, [ledger], sha, trusted_ref, now)
                    with self.store.db:
                        self.store.q.mark_ledger_backfilled(watch_id=watch_id, ref=row.ref, name=ledger.name)
                elif last is not None and last.sha != sha:
                    self._measure_history(watch_id, row.ref, [ledger], sha, trusted_ref, now, since=last.sha)
                else:
                    self._measure_history(watch_id, row.ref, [ledger], sha, trusted_ref, now)
            except LedgerError as exc:
                # One ledger that cannot be read at the head stops nothing else, and is told once.
                with self.store.db:
                    self.store.q.set_ledger_failure(watch_id=watch_id, ref=row.ref, name=ledger.name, sha=sha)
                stands = (
                    f"the last good count, {last.count} rows, stands"
                    if last is not None
                    else "it has no good count yet"
                )
                told.append(
                    f"Ledger {ledger.name} on {row.ref}: could not be read at {sha[:10]} ({str(exc)[:200]}); {stands}"
                )
                continue
            if row.failed_sha:
                with self.store.db:
                    self.store.q.set_ledger_failure(watch_id=watch_id, ref=row.ref, name=ledger.name, sha=None)
            sample = self._latest_at(watch_id, row.ref, ledger, sha)
            if last is None or last.sha == sha or last.digest == sample["digest"]:
                continue
            told.append(self._told(ledger, row.ref, last, sample))
        for ref, sha in fetched.items():
            self._set_head(watch_id, ref, sha, now)
        return told

    # -- history --------------------------------------------------------------------

    def _start(self, ref: str, head: str, trusted_ref: str | None) -> str | None:
        """Where the goal's history on `ref` starts: where it left the trusted ref. On the trusted
        ref itself, and with nothing to compare, the burndown reaches back HISTORY commits."""
        if not trusted_ref or ref == trusted_ref:
            return None
        return self.checkout.merge_base(head, self.checkout.fetch_tracked(trusted_ref))

    def _measure_history(
        self,
        watch_id: str,
        ref: str,
        ledgers: list[Ledger],
        head: str,
        trusted_ref: str | None,
        now: datetime,
        since: str | None = None,
    ) -> int:
        """Measure each ledger at every first-parent commit from the start (or after `since`) to
        `head`, oldest first, skipping commits already measured, and record the commits. A commit
        before the head that a reader cannot read is left out and counted; at the head it raises."""
        chain = self.checkout.first_parent_chain(
            head, since=since, until=None if since else self._start(ref, head, trusted_ref), limit=HISTORY
        )
        with self.store.db:
            for commit in chain:
                self.store.q.record_ledger_commit(watch_id=watch_id, ref=ref, **commit)
        skipped = 0
        for commit in reversed(chain):
            for ledger in ledgers:
                if (
                    self.store.q.has_ledger_sample(
                        watch_id=watch_id,
                        ref=ref,
                        name=ledger.name,
                        sha=commit["sha"],
                        definition_digest=definition_digest(ledger),
                    )
                    is None
                ):
                    try:
                        self._sample(watch_id, ref, ledger, commit["sha"], now)
                    except LedgerError:
                        if commit["sha"] == head:
                            raise
                        skipped += 1
        return skipped

    def _set_head(self, watch_id: str, ref: str, sha: str, now: datetime) -> None:
        with self.store.db:
            self.store.q.set_ledger_ref_head(watch_id=watch_id, ref=ref, sha=sha, at=_stamp(now))

    def _latest(self, watch_id: str, ref: str, ledger: Ledger) -> dict[str, Any]:
        row = self.store.q.latest_ledger_sample(
            watch_id=watch_id, ref=ref, name=ledger.name, definition_digest=definition_digest(ledger)
        )
        return {
            "present": bool(row.present),
            "count": row.count,
            "digest": row.digest,
            "rows": json.loads(row.rows),
            "sha": row.sha,
        }

    def _latest_at(self, watch_id: str, ref: str, ledger: Ledger, sha: str) -> dict[str, Any]:
        row = self.store.q.ledger_sample_at(
            watch_id=watch_id, ref=ref, name=ledger.name, sha=sha, definition_digest=definition_digest(ledger)
        )
        return {
            "present": bool(row.present),
            "count": row.count,
            "digest": row.digest,
            "rows": json.loads(row.rows),
            "sha": sha,
        }

    def burndown(self, watch_id: str, ref: str, limit: int = HISTORY) -> dict[str, Any]:
        """A ref's tracked ledgers over its first-parent commits, newest first, as midden draws a ref:
        each ledger's count at every commit measured, and that count as a share of its count at
        the oldest commit shown, the goal's start."""
        head = self.store.q.ledger_ref_head(watch_id=watch_id, ref=ref)
        commits: list[dict[str, Any]] = []
        sha = head.sha if head else None
        while sha and len(commits) < limit:
            commit = self.store.q.ledger_commit(watch_id=watch_id, ref=ref, sha=sha)
            if commit is None:
                if not commits:
                    commits.append({"sha": sha, "committed_at": None, "subject": ""})
                break
            commits.append({"sha": commit.sha, "committed_at": commit.committed_at, "subject": commit.subject})
            sha = commit.parent
        position = {commit["sha"]: index for index, commit in enumerate(commits)}
        counts: dict[tuple[str, str], dict[int, int | None]] = {}
        for row in self.store.q.ref_ledger_samples(watch_id=watch_id, ref=ref).fetchall():
            if row.sha in position:
                counts.setdefault((row.name, row.definition_digest), {})[position[row.sha]] = (
                    row.count if row.present else None
                )
        series = []
        for row in self.store.q.ledgers(watch_id=watch_id).fetchall():
            if row.ref != ref:
                continue
            ledger = Ledger.from_json(json.loads(row.definition))
            key = definition_digest(ledger)
            samples = counts.get((ledger.name, key))
            if not samples:
                continue
            first_present = max((index for index, value in samples.items() if value is not None), default=None)
            if row.state != "tracked" or first_present is None:
                last = self.store.q.latest_ledger_sample(
                    watch_id=watch_id, ref=ref, name=ledger.name, definition_digest=key
                )
                if not self._completed(row, key, last, head):
                    continue
            # An observed absence after the file existed is zero. An unsampled commit stays a gap.
            measured = {
                index: value or 0 for index, value in samples.items() if first_present is None or index <= first_present
            }
            # The burndown starts where the ledger first had rows: before that it had nothing to
            # burn down, and a share of an empty start means nothing. Indices run newest first.
            filled = [index for index, count in measured.items() if count > 0]
            if filled:
                measured = {index: count for index, count in measured.items() if index <= max(filled)}
            if not measured:
                continue
            start = measured[max(measured)]
            points = [
                [index, count, round(100 * count / start, 1) if start else (0.0 if count == 0 else 100.0)]
                for index, count in sorted(measured.items())
            ]
            series.append(
                {"name": ledger.name, "kind": ledger.kind, "state": row.state, "start": start, "points": points}
            )
        return {"ref": ref, "commits": commits, "series": sorted(series, key=lambda line: line["name"])}

    def debt_rows(self, watch_id: str, refs: set[str]) -> dict[str, list[str]]:
        """Each tracked ledger's rows as last sampled on the first of `refs` that tracks it."""
        out: dict[str, list[str]] = {}
        for row in self.store.q.ledgers(watch_id=watch_id).fetchall():
            if row.state != "tracked" or row.ref not in refs or row.name in out:
                continue
            ledger = Ledger.from_json(json.loads(row.definition))
            key = definition_digest(ledger)
            last = self.store.q.latest_ledger_sample(
                watch_id=watch_id, ref=row.ref, name=row.name, definition_digest=key
            )
            if last is None:
                continue
            if last.present:
                out[ledger.name] = json.loads(last.rows)
            else:
                head = self.store.q.ledger_ref_head(watch_id=watch_id, ref=row.ref)
                if self._completed(row, key, last, head):
                    out[ledger.name] = []
        return out

    def grew_since(self, watch_id: str, since: datetime) -> bool:
        """Whether any tracked ledger counts more rows now than it did at `since`: work that arrived after it."""
        for row in self.store.q.ledgers(watch_id=watch_id).fetchall():
            if row.state != "tracked":
                continue
            ledger = Ledger.from_json(json.loads(row.definition))
            now = self.store.q.latest_ledger_sample(
                watch_id=watch_id, ref=row.ref, name=row.name, definition_digest=definition_digest(ledger)
            )
            if now is None or not now.present:
                continue
            then = self.store.q.ledger_sample_before(
                watch_id=watch_id, ref=row.ref, name=row.name, at=since.isoformat()
            )
            if now.count > (then.count if then is not None and then.present else 0):
                return True
        return False

    def zero_delta_merges(self, watch_id: str, ref: str) -> list[str]:
        """The run of a ref's latest first-parent commits, newest first, that retired no row of any tracked
        debt ledger: each measured, with its parent, at a count no lower. Empty with no debt ledger."""
        found = self.burndown(watch_id, ref)
        debt = [
            {index: count for index, count, _share in series["points"]}
            for series in found["series"]
            if series.get("state", "tracked") == "tracked"
        ]
        run: list[str] = []
        for index, commit in enumerate(found["commits"]):
            if not debt or any(index not in counts or index + 1 not in counts for counts in debt):
                break
            if any(counts[index] < counts[index + 1] for counts in debt):
                break
            run.append(commit["sha"])
        return run

    def _told(self, ledger: Ledger, ref: str, last: Any, sample: dict[str, Any]) -> str:
        change = delta(json.loads(last.rows), sample["rows"])
        removed, added = sum(change["removed"].values()), sum(change["added"].values())
        commits = self.checkout.first_parent_log(last.sha, sample["sha"])
        named = [f"-{key}" for key in list(change["removed"])[:SHOWN_ROWS]]
        named += [f"+{key}" for key in list(change["added"])[: max(0, SHOWN_ROWS - len(named))]]
        more = removed + added - len(named)
        return (
            f"Ledger {ledger.name} on {ref}: {last.count} → {sample['count']} rows at {sample['sha'][:10]} "
            f"({removed} retired, {added} added; {ledger.kind})"
            + (f", across {'; '.join(commits)}" if commits else "")
            + (f". Rows: {', '.join(named)}" + (f" and {more} more" if more > 0 else "") if named else "")
        )

    # -- reading ------------------------------------------------------------------------

    def _completed(self, row: Any, key: str, last: Any, head: Any) -> bool:
        """A verified zero from a file that existed on this ledger's first-parent history."""
        if last is None or last.count != 0 or row.failed_sha:
            return False
        if row.state == "tracked" and head is not None and last.sha != head.sha:
            return False
        # Older records only distinguish a scope removal from a retirement in the untrack reason.
        if row.state == "untracked" and _REMOVED_FROM_SCOPE.search(row.reason):
            return False
        return bool(
            last.present
            or self.store.q.ledger_seen_on_ancestry(
                watch_id=row.watch_id, ref=row.ref, name=row.name, sha=last.sha, definition_digest=key
            ).seen
        )

    def status(self, watch_id: str) -> list[dict[str, Any]]:
        """Each ledger the goal has tracked, its definition, and its latest sample."""
        out = []
        heads = {}
        for row in self.store.q.ledgers(watch_id=watch_id).fetchall():
            ledger = Ledger.from_json(json.loads(row.definition))
            key = definition_digest(ledger)
            last = self.store.q.latest_ledger_sample(
                watch_id=watch_id, ref=row.ref, name=row.name, definition_digest=key
            )
            if row.ref not in heads:
                heads[row.ref] = self.store.q.ledger_ref_head(watch_id=watch_id, ref=row.ref)
            out.append(
                {
                    "ref": row.ref,
                    "name": row.name,
                    "state": row.state,
                    "completed": self._completed(row, key, last, heads[row.ref]),
                    "reason": row.reason,
                    "tracked_at": row.tracked_at,
                    "untracked_at": row.untracked_at,
                    "definition": ledger.to_json(),
                    "latest": None
                    if last is None
                    else {
                        "sha": last.sha,
                        "sampled_at": last.sampled_at,
                        "present": bool(last.present),
                        "count": last.count,
                        "digest": last.digest,
                    },
                }
            )
        return out

    def timeline(self, watch_id: str) -> list[dict[str, Any]]:
        return [
            {
                "ref": row.ref,
                "name": row.name,
                "sha": row.sha,
                "sampled_at": row.sampled_at,
                "present": bool(row.present),
                "count": row.count,
                "digest": row.digest,
            }
            for row in self.store.q.ledger_timeline(watch_id=watch_id).fetchall()
        ]

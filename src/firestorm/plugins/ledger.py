"""A sinbin ledger as a mending source's work list.

A ledger is a remove-only list of violations a repository still tolerates: one line
per `(site, key)`, `<value> <site>[ :: <key>]`, sorted, with comment lines. Each
entry is one item to repair, read at the trusted branch's head from the source's own
clone. It is done when the entry is gone from the ledger there: the repair removed the
violation and the repository's CI lowered the ledger to match.

Read only, like midden's spans: nothing here edits a ledger.
"""

from __future__ import annotations

import hashlib
from typing import Any

from firestorm.plugins.git import CheckoutError
from firestorm.plugins.midden import Span, SpanSource
from firestorm.plugins.protocol import Effect, EffectSignature, NativePlugin
from firestorm.plugins.values import require, source_repo


def item_id(key: str) -> int:
    """A stable number for an entry, which carries no number of its own. It names the
    entry's branch and its rows here, so it must not change while the entry exists."""
    return int(hashlib.sha256(key.encode()).hexdigest()[:7], 16)


def parse_ledger(text: str, *, path: str, sha: str) -> list[Span]:
    """Every entry of a ledger, as the items a mending source works through."""
    items = {}
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        _value, _, rest = line.partition(" ")
        site, _, key = rest.partition(" :: ")
        label = (key or site).strip()
        if not label:
            continue
        items[item_id(label)] = Span(
            id=item_id(label),
            label=label,
            open_sha=sha,
            opened_at=None,
            opened_by="",
            active=True,
            reason=f"tolerated by {path}" + (f" at {site}" if key else ""),
        )
    return sorted(items.values(), key=lambda item: item.id)


class LedgerItems:
    """What a `sinbin_ledger` source reads: the ledger at the trusted branch's head."""

    def __init__(self, checkout: Any, path: str, forge_url: str, repo: str) -> None:
        self.checkout, self.path = checkout, path
        self.web = f"{forge_url.rstrip('/')}/{repo}"

    def open_spans(self, ref: str) -> tuple[str, list[Span]]:
        sha = self.checkout.fetch_ref(ref)
        try:
            text = self.checkout.show(sha, self.path)
        except CheckoutError:
            return sha, []  # No ledger: the rule retired, and nothing is left to repair.
        return sha, parse_ledger(text, path=self.path, sha=sha)

    def signal(self, _sha: str, _label: str) -> dict[str, Any] | None:
        return None

    def commit_url(self, sha: str) -> str:
        """The ledger as it stood when the item was read."""
        return f"{self.web}/src/commit/{sha}/{self.path}"


class SinbinEntries(SpanSource):
    kind = "sinbin_entries"


PLUGIN = NativePlugin("ledger", facts={
    "sinbin_entries": lambda repo, path: {"kind": SinbinEntries.kind, **source_repo(repo), "path": path},
    "ledger_home": lambda name: {"kind": "ledger_home", "name": name},
    "tattle_plan": lambda path, mount=None: {
        "kind": "tattle_plan", "path": path,
        **({"mount": require(mount, "host_mount", "a tattle plan mount")} if mount is not None else {}),
    },
}, effects={
    "observe_entries": Effect(EffectSignature(("cursor", "now"), "ledger_snapshot", "read_entries"), SinbinEntries.poll),
})

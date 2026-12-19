"""The midden a mending watch reads: the flake spans still in effect on a branch.

Watches only read. The dispatcher-owned verified probe reporter is separate from
watch policy and uses a narrowly scoped span request on the same bound client.
"""

from __future__ import annotations

import http.client
import json
import re
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, ClassVar, Protocol

from firestorm.plugins.protocol import Effect, EffectSignature, NativePlugin
from firestorm.plugins.values import require, source_repo
from firestorm.watch.sources import EventRecord, SnapshotComplete, snapshot_records

FLAKE, SIGNAL = "ci/flake", "ci/flake-signal"


class MiddenError(RuntimeError):
    pass


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        # Never forward the operator's bearer token or change a write into a GET.
        return None


def _stamp(value: Any) -> datetime | None:
    if not isinstance(value, str) or not value:
        return None
    try:
        when = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    # SQLite's CURRENT_TIMESTAMP carries no zone; midden's clock is UTC.
    return when.replace(tzinfo=timezone.utc) if when.tzinfo is None else when.astimezone(timezone.utc)


@dataclass(frozen=True)
class Span:
    """One `ci/flake` span: a test known to fail from `open_sha` on."""

    id: int
    label: str
    open_sha: str
    opened_at: datetime | None
    opened_by: str
    #: True when in effect at the head asked about; None where midden cannot tell.
    active: bool | None
    reason: str = ""
    #: Set when the suite's judge opened it for a failure first seen on trunk:
    #: the commit, Bazel's status and the CI run.
    absorbed: dict[str, str] | None = None
    #: The branch a repair of this item is cut from and opened against; the source's
    #: trusted branch when empty. Assigned tasks may name their own.
    base: str = ""
    #: An open pull request handed to this item to finish, rather than one it opens itself.
    pr: int | None = None
    allow_new_tests: bool = False


def parse_span(data: dict[str, Any]) -> Span | None:
    """A span as midden reports it; None for one a watch cannot act on."""
    label = data.get("key")
    if type(data.get("id")) is not int or not isinstance(label, str) or not label.startswith("//"):
        return None
    value = data.get("value") if isinstance(data.get("value"), dict) else {}
    absorbed = value.get("absorbed") if isinstance(value.get("absorbed"), dict) else None
    return Span(
        id=data["id"],
        label=label,
        open_sha=str(data.get("open", "")),
        opened_at=_stamp(data.get("opened_at")),
        opened_by=str(data.get("opened_by") or ""),
        active=data.get("active") if data.get("active") in (True, False) else None,
        reason=str(value.get("reason", ""))[:600],
        absorbed={key: str(item)[:300] for key, item in absorbed.items()} if absorbed else None,
    )


class Midden:
    def __init__(self, base_url: str, forge: str, repo: str, token: str, *, timeout: float = 30) -> None:
        self.root = base_url.rstrip("/")
        self.forge, self.repo = forge, repo
        self.base = f"{self.root}/v1/repos/{forge}/{repo}"
        self._token = token
        self.timeout = timeout

    def __repr__(self) -> str:
        return f"Midden({self.base!r})"

    def _get(
        self,
        path: str,
        query: dict[str, Any],
        *,
        missing: Any = None,
        pinned: bool = False,
    ) -> Any:
        url = f"{self.base}{path}?{urllib.parse.urlencode(query)}"
        request = urllib.request.Request(
            url, headers={"Authorization": f"Bearer {self._token}", "Accept": "application/json"}
        )
        try:
            open_url = urllib.request.build_opener(_NoRedirect()).open if pinned else urllib.request.urlopen
            with open_url(request, timeout=min(self.timeout, 5) if pinned else self.timeout) as response:
                if pinned:
                    cap = 16 * 1024 * 1024
                    body = response.read(cap + 1)
                    return json.loads(body) if body and len(body) <= cap else missing
                return json.loads(response.read() or b"{}")
        except urllib.error.HTTPError as exc:
            if exc.code == 404 and missing is not None:
                return missing
            # The auth proxy answers a rejected token with a redirect to sign in or a 401.
            raise MiddenError(f"GET {path} -> {exc.code}") from exc
        except (OSError, http.client.HTTPException, ValueError) as exc:
            raise MiddenError(f"GET {path} failed: {exc}") from exc

    def _probe_spans(self, rev: str, *, label: str | None = None, value: dict | None = None) -> Any:
        """Read at an exact probe revision, or submit one ci/flake open there."""
        method = "GET" if label is None else "POST"
        url = f"{self.base}/spans"
        headers = {"Authorization": f"Bearer {self._token}", "Accept": "application/json"}
        body = None
        if label is None:
            url += "?" + urllib.parse.urlencode({"kind": FLAKE, "state": "open", "rev": rev})
        else:
            headers["Content-Type"] = "application/json"
            body = json.dumps({"kind": FLAKE, "key": label, "value": value, "open": rev}).encode()
        try:
            request = urllib.request.Request(url, data=body, headers=headers, method=method)
            with urllib.request.build_opener(_NoRedirect()).open(request, timeout=self.timeout) as response:
                return json.load(response)
        except urllib.error.HTTPError as exc:
            exc.close()
            raise MiddenError(f"{method} /spans returned HTTP {exc.code}") from None
        except (OSError, ValueError, RecursionError, http.client.HTTPException):
            # URLs, response bodies, and transport exceptions need not be safe to log.
            raise MiddenError(f"{method} /spans failed") from None

    def open_spans(self, rev: str) -> tuple[str, list[Span]]:
        """The commit `rev` names, and every flake span in effect there (or unknown)."""
        data = self._get("/spans", {"kind": FLAKE, "state": "open", "rev": rev})
        if not isinstance(data, dict) or not isinstance(data.get("spans"), list):
            raise MiddenError("GET /spans returned no span list")
        spans = [span for span in map(parse_span, data["spans"]) if span is not None]
        return str(data.get("rev", "")), sorted(spans, key=lambda span: span.id)

    def signal(self, rev: str, label: str) -> dict[str, Any] | None:
        """The newest `ci/flake-signal` for a label on `rev`'s ancestry: what the
        detector measured about how it fails. None when it has measured nothing."""
        data = self._get("/nearest", {"rev": rev, "kind": SIGNAL, "key": label, "limit": 400}, missing={"found": False})
        notes = data.get("annotations") if isinstance(data, dict) and data.get("found") else None
        if not isinstance(notes, list) or not notes or not isinstance(notes[-1], dict):
            return None
        value = notes[-1].get("value")
        return {
            "sha": str(data.get("sha", "")),
            "distance": data.get("distance"),
            "value": value if isinstance(value, dict) else {},
        }

    def ci_samples(self, sha: str, labels: tuple[str, ...]) -> set[tuple[str, str, str, str, str, str]]:
        """Clean samples with Bazel impact and per-invocation repository-source evidence."""
        if not re.fullmatch(r"[0-9a-f]{40}", sha):
            return set()
        data = self._get(f"/commits/{sha}/samples", {}, missing={}, pinned=True)
        if not isinstance(data, dict) or data.get("sha") != sha:
            return set()
        runs = data.get("runs")
        if not isinstance(runs, list):
            return set()
        found = set()
        for run in runs:
            if not isinstance(run, dict) or run.get("sha") != sha or run.get("dirty") is not False:
                continue
            uuid, receipts = run.get("key"), run.get("invocation_inputs_v1")
            if not isinstance(uuid, str) or not isinstance(receipts, dict):
                continue
            for label in labels:
                receipt = receipts.get(label)
                if not isinstance(receipt, dict):
                    continue
                impact, source = receipt.get("impact"), receipt.get("source")
                if not all(isinstance(d, str) and re.fullmatch(r"[0-9a-f]{64}", d) for d in (impact, source)):
                    continue
                # Do not join with the mutable commit-wide sample fingerprint or
                # borrow outcomes appended by a later upload of the same UUID.
                failures = receipt.get("failures")
                if isinstance(failures, list):
                    for pair in failures:
                        if isinstance(pair, list) and len(pair) == 2 and all(isinstance(s, str) and s for s in pair):
                            found.add((label, pair[0], pair[1], impact, uuid, source))
        return found

    def commit_url(self, sha: str) -> str:
        """Where a person reads this commit's recorded runs."""
        return f"{self.root}/ui/{self.forge}/{self.repo}/commits/{sha}"


class SpanReader(Protocol):
    def open_spans(self, ref: str, /) -> tuple[str, list[Span]]: ...


@dataclass(frozen=True)
class SpanSource:
    kind: ClassVar[str]

    items: SpanReader
    trusted_ref: Callable[[], str]

    def poll(self, cursor: str | None, now: datetime) -> list[EventRecord[Span | SnapshotComplete]]:
        revision, spans = self.items.open_spans(self.trusted_ref())
        return snapshot_records(self.kind, now, spans, key=lambda span: str(span.id), revision=revision)


class MiddenFlakes(SpanSource):
    kind = "midden_flakes"




def midden_flakes(repo: Any, url: str, token: Any) -> dict[str, Any]:
    return {"kind": MiddenFlakes.kind, **source_repo(repo), "url": url, "token": require(token, "secret", "a midden token")}


PLUGIN = NativePlugin("midden", facts={"midden_flakes": midden_flakes}, effects={
    "observe_flakes": Effect(EffectSignature(("cursor", "now"), "flake_snapshot", "read_flakes"), MiddenFlakes.poll),
})

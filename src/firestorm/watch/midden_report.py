"""Report verified trunk-probe failures from the dispatcher, never from a watch actor."""

from __future__ import annotations

import re
from collections.abc import Callable

from firestorm.plugins.midden import FLAKE, Midden, MiddenError

_SHA = re.compile(r"(?:[0-9a-f]{40}|[0-9a-f]{64})")
_SHA256 = re.compile(r"[0-9a-f]{64}")
# Explicit main-repository label, not a Bazel target pattern. Allow the root package.
_LABEL = re.compile(r"//([a-zA-Z0-9_./+-]*):([a-zA-Z0-9_./+-]+)")
_EVIDENCE = {"status", "sha", "label", "bep_sha256", "log_sha256", "detail"}


class ReportLookupError(MiddenError):
    """The initial span lookup failed before any report POST could be attempted."""


def _matches(pattern: re.Pattern[str], value: object) -> bool:
    return type(value) is str and pattern.fullmatch(value) is not None


def _is_label(label: object) -> bool:
    match = _LABEL.fullmatch(label) if type(label) is str and len(label) <= 512 else None
    if match is None:
        return False
    package, target = match.groups()
    if target in {"all", "all-targets"}:
        return False
    parts = target.split("/") + (package.split("/") if package else [])
    return not {"", ".", "..", "..."}.intersection(parts)


def _short_text(value: object, limit: int) -> bool:
    return type(value) is str and 0 < len(value) <= limit and value.isprintable() and value == value.strip()


def _effective_span(client: Midden, sha: str, label: str) -> dict | None:
    data = client._probe_spans(sha)
    if not isinstance(data, dict) or data.get("rev") != sha or not isinstance(data.get("spans"), list):
        raise MiddenError("Midden did not return a span list at the probe commit")
    effective = None
    unknown = False
    for row in data["spans"]:
        if not isinstance(row, dict) or not isinstance(row.get("key"), str):
            raise MiddenError("Midden returned a malformed flake span")
        if row["key"] != label:
            continue
        if (
            row.get("kind") != FLAKE
            or type(row.get("id")) is not int
            or row["id"] <= 0
            or not _matches(_SHA, row.get("open"))
            or "active" not in row
            or (row["active"] is not None and type(row["active"]) is not bool)
        ):
            raise MiddenError("Midden returned a malformed flake span")
        if row["active"] is True:
            if effective is not None:
                raise MiddenError("Midden returned more than one effective flake span")
            effective = row
        elif row["active"] is None:
            unknown = True
    if effective is None and unknown:
        raise MiddenError("Midden cannot tell whether the flake span is in effect")
    return effective


def _opened_here(posted: object, span: dict, sha: str, value: dict) -> bool:
    if span["open"] != sha:
        return False
    if (
        isinstance(posted, dict)
        and type(posted.get("id")) is int
        and posted["id"] == span["id"]
        and posted.get("open") == sha
        and posted.get("key") == span["key"]
        and posted.get("kind") == FLAKE
        and type(posted.get("new")) is bool
    ):
        return posted["new"]
    # A dropped or malformed reply is not a reason to POST twice. Confirm the
    # probe's own payload is the *opening* value, not a report joining a span.
    return span.get("value") == value


def validate_failure(evidence: dict) -> None:
    """Check the shape of a failure packet, not its host-owned provenance."""
    if (
        type(evidence) is not dict
        or evidence.keys() != _EVIDENCE
        or type(evidence["status"]) is not str
        or evidence["status"] != "failed"
    ):
        raise MiddenError("Expected a failed trunk-probe evidence packet")
    if not _matches(_SHA, evidence["sha"]) or not _is_label(evidence["label"]):
        raise MiddenError("Invalid trunk-probe commit or target label")
    if not all(_matches(_SHA256, evidence[key]) for key in ("bep_sha256", "log_sha256")):
        raise MiddenError("Invalid trunk-probe evidence digests")
    if not _short_text(evidence["detail"], 300):
        raise MiddenError("Invalid trunk-probe detail")


def lookup_report(client: Midden, sha: str, label: str) -> dict | None:
    """Read the effective span without publishing, distinguishing absence from uncertainty."""
    try:
        span = _effective_span(client, sha, label)
    except MiddenError as exc:
        raise ReportLookupError(str(exc)) from None
    if span is not None:
        return {"status": "existing", "span_id": span["id"], "sha": sha, "label": label}
    return None


def report_failure(
    client: Midden,
    evidence: dict,
    *,
    reason: str,
    before_post: Callable[[], tuple[dict, str]] | None = None,
) -> dict:
    """Ensure an effective ci/flake span for one host-verified failure at its exact SHA.

    The caller chooses the disposition and owns trusted execution and authority
    checks. Reusing an effective span (including one opened on an ancestor) and
    confirming uncertain writes are transport idempotency, not policy. The
    caller can reauthorize and revise the payload after lookup, but the commit
    and label must still match the lookup.
    """
    validate_failure(evidence)
    if not _short_text(reason, 600):
        raise MiddenError("Invalid trunk-probe reason")
    sha, label = evidence["sha"], evidence["label"]
    existing = lookup_report(client, sha, label)
    if existing is not None:
        return existing
    if before_post is not None:
        evidence, reason = before_post()
        validate_failure(evidence)
        if (evidence["sha"], evidence["label"]) != (sha, label) or not _short_text(reason, 600):
            raise MiddenError("Invalid trunk-probe publication payload")
    # Sift's flake value carries label and reason. This is not a suite
    # judge absorption; store the probe's evidence under its own key.
    value = {"label": label, "reason": reason, "probe": evidence.copy()}
    try:
        posted = client._probe_spans(sha, label=label, value=value)
    except MiddenError:
        posted = None
    # Do not trust the write receipt on its own; 200 can mean another
    # reporter opened the effective span between our read and write.
    span = _effective_span(client, sha, label)
    if span is None:
        raise MiddenError("Midden did not confirm an effective flake span after the probe report")
    status = "reported" if _opened_here(posted, span, sha, value) else "existing"
    return {"status": status, "span_id": span["id"], "sha": sha, "label": label}

"""Report verified trunk-probe failures from the dispatcher, never from a watch actor."""

from __future__ import annotations

import re

from firestorm.watch.midden import FLAKE, Midden, MiddenError

_SHA = re.compile(r"(?:[0-9a-f]{40}|[0-9a-f]{64})")
_SHA256 = re.compile(r"[0-9a-f]{64}")
# Explicit main-repository label, not a Bazel target pattern. Allow the root package.
_LABEL = re.compile(r"//([a-zA-Z0-9_./-]*):([a-zA-Z0-9_./+-]+)")
_EVIDENCE = {"status", "sha", "label", "bep_sha256", "log_sha256", "detail"}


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


def report_failure(client: Midden, evidence: dict, *, reason: str) -> dict:
    """Open one ci/flake span for a host-verified failing target at its exact SHA.

    The caller owns trusted execution and authority checks; this function checks
    the packet's shape, not its provenance. An effective span at the SHA, even
    one opened on an ancestor, is sufficient and needs no write.
    """
    if (
        type(evidence) is not dict
        or evidence.keys() != _EVIDENCE
        or type(evidence["status"]) is not str
        or evidence["status"] != "failed"
    ):
        raise MiddenError("Expected a failed trunk-probe evidence packet")
    sha, label = evidence["sha"], evidence["label"]
    if not _matches(_SHA, sha) or not _is_label(label):
        raise MiddenError("Invalid trunk-probe commit or target label")
    if not all(_matches(_SHA256, evidence[key]) for key in ("bep_sha256", "log_sha256")):
        raise MiddenError("Invalid trunk-probe evidence digests")
    if not _short_text(evidence["detail"], 300) or not _short_text(reason, 600):
        raise MiddenError("Invalid trunk-probe detail or reason")

    span = _effective_span(client, sha, label)
    status = "existing"
    if span is None:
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
        if _opened_here(posted, span, sha, value):
            status = "reported"
    return {"status": status, "span_id": span["id"], "sha": sha, "label": label}

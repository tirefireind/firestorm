"""Display titles, including zero-model-call extraction from Pi compaction summaries."""

from __future__ import annotations

import re

MAX_JOB_TITLE = 120
_LIST_MARKER = re.compile(r"^(?:[-*+]\s+|\d+[.)]\s+)(?:\[[ xX]\]\s+)?")


def normalize_job_title(title: object) -> str:
    """Flatten whitespace and reject empty, oversized or non-printing titles."""
    normalized = " ".join(title.split()) if isinstance(title, str) else ""
    if not 1 <= len(normalized) <= MAX_JOB_TITLE or not normalized.isprintable():
        raise ValueError(f"title must be 1 to {MAX_JOB_TITLE} printable characters after whitespace normalization")
    return normalized


def compaction_title(summary: object) -> str | None:
    """Use the current work in Pi's default summary, falling back to its goal.

    Also accept an explicit leading Title: from custom compaction summaries.
    Don't retitle from an unstructured summary or a completed-work section.
    """
    if not isinstance(summary, str) or not summary.strip():
        return None
    lines = summary.strip().splitlines()
    if lines[0].startswith("Title:"):
        return _summary_line_title(lines[0].removeprefix("Title:"))

    section = ""
    goal = None
    for line in lines:
        line = line.strip()
        if line.startswith("#"):
            section = line.lstrip("#").strip().casefold()
        elif section in {"in progress", "goal"} and (title := _summary_line_title(line)):
            if section == "in progress":
                return title
            if goal is None:
                goal = title
    return goal


def _summary_line_title(line: str) -> str | None:
    text = " ".join(_LIST_MARKER.sub("", line.strip()).strip("*_ ").split())
    if not text or text.casefold().rstrip(".") in {"none", "n/a", "nothing in progress", "(none)"}:
        return None
    try:
        title = normalize_job_title(text[:MAX_JOB_TITLE])
    except ValueError:
        return None
    if len(text) > MAX_JOB_TITLE:
        title = title[: MAX_JOB_TITLE - 1].rstrip() + "…"
    return title

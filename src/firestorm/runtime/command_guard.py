"""Bounded project preferences, not sandbox or shared-capacity permissions."""

from __future__ import annotations

import re

_TAG = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,63}")


def validate(value):
    if value is None:
        return {}
    if not isinstance(value, dict) or set(value) - {"linear_git", "exclude_build_tags"}:
        raise ValueError("invalid command guard")
    tags = value.get("exclude_build_tags", [])
    if (
        type(value.get("linear_git", False)) is not bool
        or not isinstance(tags, list)
        or len(tags) > 16
        or any(not isinstance(t, str) or not _TAG.fullmatch(t) for t in tags)
        or len(set(tags)) != len(tags)
    ):
        raise ValueError("invalid command guard tags or history restriction")
    return value

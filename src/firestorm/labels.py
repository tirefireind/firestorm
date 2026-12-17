"""Shared validation and serialization for the generalized annotation store."""

from __future__ import annotations

import json
import re
from dataclasses import asdict
from typing import Any

FINDING_QUALITY_NAMESPACE = "review_finding_quality"
POSITIVE_LABEL = "contrived"
NEGATIVE_LABEL = "genuine_p1"
BINARY_FINDING_LABELS = frozenset((POSITIVE_LABEL, NEGATIVE_LABEL))
QUALITY_LABELS = (NEGATIVE_LABEL, "overweighted_p2", POSITIVE_LABEL, "duplicate")
LABEL_FILTERS = ("session_id", "job_id", "subject_kind", "subject_ref", "namespace", "label")
_TOKENS = frozenset(("subject_kind", "namespace", "label"))
_TOKEN = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9_.:-]{0,79}")


def label_field(field: str, value: Any, limit: int = 512, *, blank: bool = False) -> str:
    if isinstance(value, str):
        value = value.strip()
        try:
            value.encode("utf-8")
        except UnicodeError:
            raise ValueError(f"{field} must be valid UTF-8") from None
        if field in _TOKENS:
            if _TOKEN.fullmatch(value):
                return value
        elif (blank or value) and len(value) <= limit and "\x00" not in value:
            return value
    if field in _TOKENS:
        raise ValueError(f"{field} must be a token of 1 to 80 characters (letters, digits, _, ., :, -)")
    raise ValueError(f"{field} must be text of {0 if blank else 1} to {limit} characters")


def label_filters(**given: str | None) -> dict[str, str | None]:
    if unknown := given.keys() - set(LABEL_FILTERS):
        raise ValueError(f"unknown label filter: {min(unknown)}")
    return {
        field: label_field(field, given[field]) if given.get(field) is not None else None for field in LABEL_FILTERS
    }


def encode_metadata(metadata: Any) -> str:
    if not isinstance(metadata, dict):
        raise ValueError("metadata must be a JSON object")  # noqa: TRY004 -- user input validation
    try:
        encoded = json.dumps(metadata, allow_nan=False, ensure_ascii=False, separators=(",", ":"))
        size = len(encoded.encode("utf-8"))
    except (TypeError, ValueError, RecursionError) as exc:
        raise ValueError("metadata must be a valid JSON object") from exc
    if size > 256 * 1024:
        raise ValueError("metadata exceeds 256 KiB")
    return encoded


def label_record(row: Any) -> dict[str, Any]:
    result = asdict(row)
    result["metadata"] = json.loads(result.pop("metadata_json"))
    return result

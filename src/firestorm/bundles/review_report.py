"""The versioned JSON result of a reviewer activation."""

from __future__ import annotations

import json
from pathlib import PurePosixPath
from typing import Any

from jsonschema import Draft202012Validator

_LINE = {"type": "integer", "minimum": 1}
_TEXT = {"type": "string", "minLength": 1, "maxLength": 1200}
_NOTES = {"type": "array", "items": _TEXT, "maxItems": 24}
_SCHEMA = Draft202012Validator(
    {
        "type": "object",
        "required": ["schema_version", "findings"],
        "additionalProperties": False,
        "properties": {
            "schema_version": {"const": 1},
            "checks": _NOTES,
            "limitations": _NOTES,
            "findings": {
                "type": "array",
                "maxItems": 24,
                "items": {
                    "type": "object",
                    "additionalProperties": False,
                    "required": ["severity", "path", "start_line", "end_line", "title", "evidence"],
                    "properties": {
                        "severity": {"enum": ["P0", "P1", "P2", "P3"]},
                        "path": {"type": "string", "minLength": 1, "maxLength": 1024},
                        "start_line": _LINE,
                        "end_line": _LINE,
                        "title": {"type": "string", "minLength": 1, "maxLength": 200},
                        "evidence": _TEXT,
                        "suggestion": _TEXT,
                    },
                },
            },
        },
    }
)


def validate_report(report: Any) -> dict[str, Any]:
    error = next(_SCHEMA.iter_errors(report), None)
    if error:
        field = ".".join(map(str, error.path)) or "report"
        raise ValueError(f"invalid review report at {field}: {error.message[:220]}")
    if len(json.dumps(report).encode()) > 60_000:
        raise ValueError("review report exceeds 60000 bytes")
    for finding in report["findings"]:
        path = PurePosixPath(finding["path"])
        if path.is_absolute() or ".." in path.parts or not path.parts or any(ord(c) < 32 for c in finding["path"]):
            raise ValueError("review findings must name repository-relative paths")
        if finding["end_line"] < finding["start_line"]:
            raise ValueError("review finding ends before its start line")
    return {"checks": [], "limitations": [], **report}

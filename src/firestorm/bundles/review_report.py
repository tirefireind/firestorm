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


# V2 describes the actor's observations, not the persisted fragment document.
# The workflow supplies identity, canonical text, and scoring policy separately.
FRAGMENT_REPORT_VERSION = 2
_FRAGMENT_TEXT = {**_TEXT, "pattern": r"\S"}
_FRAGMENT_PATH = {**_FRAGMENT_TEXT, "maxLength": 1024}
_FRAGMENT_LINE = {**_LINE, "maximum": 2**31 - 1}
_FRAGMENT_SCHEMA = Draft202012Validator(
    {
        "type": "object",
        "required": ["schema_version", "findings"],
        "additionalProperties": False,
        "properties": {
            "schema_version": {"const": FRAGMENT_REPORT_VERSION},
            "summary": {**_FRAGMENT_TEXT, "maxLength": 600},
            "checks": {**_NOTES, "items": _FRAGMENT_TEXT},
            "limitations": {**_NOTES, "items": _FRAGMENT_TEXT},
            "incomplete": {"type": "boolean", "default": False},
            "rechecks": {
                "type": "array", "maxItems": 256,
                "items": {
                    "type": "object", "additionalProperties": False,
                    "required": ["finding_key", "disposition", "evidence"],
                    "properties": {
                        "finding_key": {"type": "string", "pattern": r"^f-[a-zA-Z0-9_.-]{1,120}\Z"},
                        "disposition": {"enum": ["confirmed", "resolved", "inconclusive"]},
                        "evidence": _FRAGMENT_TEXT,
                    },
                },
            },
            "findings": {
                "type": "array",
                "maxItems": 24,
                "items": {
                    "type": "object",
                    "additionalProperties": False,
                    "required": ["location", "classification", "title", "claim", "evidence"],
                    "properties": {
                        "location": {
                            "type": "object",
                            "additionalProperties": False,
                            "required": ["path", "start_line", "end_line"],
                            "properties": {
                                "path": _FRAGMENT_PATH,
                                "start_line": _FRAGMENT_LINE,
                                "end_line": _FRAGMENT_LINE,
                                "symbol": {**_FRAGMENT_TEXT, "maxLength": 200},
                                "related_paths": {"type": "array", "maxItems": 24, "items": _FRAGMENT_PATH},
                            },
                        },
                        "classification": {
                            "type": "object",
                            "additionalProperties": False,
                            "required": ["category", "fault_steps", "evidence_kind", "raw_severity"],
                            "properties": {
                                "category": {
                                    "enum": [
                                        "bug_or_contract",
                                        "security_or_trust",
                                        "convergence_or_lifecycle",
                                        "race_or_failure_edge",
                                        "build_ci_or_config",
                                        "test_integrity",
                                        "test_coverage_gap",
                                        "requirement_drift",
                                        "style_or_maintainability",
                                    ],
                                },
                                "fault_steps": {"enum": [1, 2, 3]},
                                "evidence_kind": {"enum": ["executed_check", "code_trace", "speculative"]},
                                "raw_severity": {"enum": ["P0", "P1", "P2", "P3"]},
                            },
                        },
                        "title": {**_FRAGMENT_TEXT, "maxLength": 200},
                        "claim": _FRAGMENT_TEXT,
                        "evidence": _FRAGMENT_TEXT,
                        "suggestion": _FRAGMENT_TEXT,
                        "acceptance": {
                            "type": "object",
                            "additionalProperties": False,
                            "required": ["required", "actual", "acceptance_condition"],
                            "properties": {
                                field: _FRAGMENT_TEXT for field in ("required", "actual", "acceptance_condition")
                            },
                        },
                    },
                },
            },
        },
    }
)


_LENS_SCHEMA = Draft202012Validator(
    {
        "type": "object",
        "required": ["lens", "verdict_hint", "summary", "findings"],
        "additionalProperties": False,
        "properties": {
            "lens": {"type": "string", "pattern": r"^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,79}\Z"},
            "verdict_hint": {"enum": ["approve", "request_changes", "no_verdict"]},
            "summary": {**_TEXT, "maxLength": 600},
            "findings": {
                "type": "array",
                "maxItems": 24,
                "items": {
                    "type": "object",
                    "additionalProperties": False,
                    "required": ["severity", "file", "line", "title", "claim", "reproduction"],
                    "properties": {
                        "severity": {"enum": ["P0", "P1", "P2", "P3"]},
                        "file": {**_TEXT, "maxLength": 1024},
                        "line": {**_LINE, "maximum": 2**31 - 1},
                        "title": {**_TEXT, "maxLength": 200},
                        "claim": _TEXT,
                        "reproduction": {"anyOf": [_TEXT, {"type": "null"}]},
                    },
                },
            },
        },
    }
)


ACCEPTANCE_ACTOR = "firestorm/acceptance"

_DEFICIENCY = {
    "type": "object",
    "additionalProperties": False,
    "required": ["file", "line", "required", "actual", "evidence", "acceptance_condition"],
    "properties": {
        "file": {**_TEXT, "maxLength": 1024},
        "line": {**_LINE, "maximum": 2**31 - 1},
        **{field: _TEXT for field in ("required", "actual", "evidence", "acceptance_condition")},
    },
}
_ACCEPTANCE_VARIANTS = {
    "accepted": ("evidence", _TEXT),
    "rejected": ("deficiencies", {"type": "array", "minItems": 1, "maxItems": 12, "items": _DEFICIENCY}),
    "inconclusive": ("missing_verification", _TEXT),
    "needs_decision": ("decision_needed", _TEXT),
}
_ACCEPTANCE_SCHEMA = Draft202012Validator(
    {
        "oneOf": [
            {
                "type": "object",
                "additionalProperties": False,
                "required": ["lens", "acceptance_verdict", "summary", field],
                "properties": {
                    "lens": {"const": "acceptance"},
                    "acceptance_verdict": {"const": verdict},
                    "summary": {**_TEXT, "maxLength": 600},
                    field: specification,
                },
            }
            for verdict, (field, specification) in _ACCEPTANCE_VARIANTS.items()
        ],
    }
)


def validate_acceptance_report(report: Any) -> dict[str, Any]:
    _validate(_ACCEPTANCE_SCHEMA, report)
    field, _ = _ACCEPTANCE_VARIANTS[report["acceptance_verdict"]]
    if not report["summary"].strip() or (field != "deficiencies" and not report[field].strip()):
        raise ValueError("acceptance report text must not be blank")
    for finding in report.get("deficiencies", []):
        file = finding["file"]
        _check_path(file)
        if PurePosixPath(file).as_posix() != file or type(finding["line"]) is not int:
            raise ValueError("acceptance deficiencies need a canonical file path and an integer line")
        if any(not value.strip() for value in finding.values() if isinstance(value, str)):
            raise ValueError("acceptance deficiency text must not be blank")
    return report


def _validate(schema: Draft202012Validator, report: Any) -> None:
    error = next(schema.iter_errors(report), None)
    if error:
        field = ".".join(map(str, error.path)) or "report"
        raise ValueError(f"invalid review report at {field}: {error.message[:220]}")
    if len(json.dumps(report).encode()) > 60_000:
        raise ValueError("review report exceeds 60000 bytes")


def _check_path(file: str) -> None:
    path = PurePosixPath(file)
    if path.is_absolute() or ".." in path.parts or not path.parts or any(ord(c) < 32 for c in file):
        raise ValueError("review findings must name repository-relative paths")


def _validate_fragment_report(report: dict[str, Any]) -> dict[str, Any]:
    _validate(_FRAGMENT_SCHEMA, report)
    if type(report["schema_version"]) is not int:
        raise ValueError("review report schema_version must be an integer")
    if "rechecks" in report:
        keys = {check["finding_key"] for check in report["rechecks"]}
        if report["findings"] or len(keys) != len(report["rechecks"]):
            raise ValueError("recheck reports require unique finding keys and no new findings")
    for finding in report["findings"]:
        location = finding["location"]
        for path in (location["path"], *location.get("related_paths", [])):
            _check_path(path)
            if PurePosixPath(path).as_posix() != path or "\\" in path or "\x7f" in path:
                raise ValueError("review finding locations must use canonical repository-relative paths")
        start, end = location["start_line"], location["end_line"]
        if type(start) is not int or type(end) is not int:
            raise ValueError("review finding location lines must be integers")
        if end < start:
            raise ValueError("review finding ends before its start line")
        classification = finding["classification"]
        if type(classification["fault_steps"]) is not int:
            raise ValueError("review finding fault_steps must be an integer")
        if "acceptance" in finding and classification["category"] != "requirement_drift":
            raise ValueError("review finding acceptance detail requires category requirement_drift")
    return report


def validate_report(report: Any) -> dict[str, Any]:
    if isinstance(report, dict) and report.get("schema_version") == FRAGMENT_REPORT_VERSION:
        return _validate_fragment_report(report)
    if isinstance(report, dict) and "acceptance_verdict" in report:
        return validate_acceptance_report(report)
    if isinstance(report, dict) and "lens" in report:
        _validate(_LENS_SCHEMA, report)
        if not report["summary"].strip():
            raise ValueError("review lens summary must not be blank")
        for finding in report["findings"]:
            _check_path(finding["file"])
            if PurePosixPath(finding["file"]).as_posix() != finding["file"]:
                raise ValueError("review lens findings must use canonical file paths")
            if type(finding["line"]) is not int:
                raise ValueError("review lens finding line must be an integer")
            for field in ("title", "claim", "reproduction"):
                if finding[field] is not None and not finding[field].strip():
                    raise ValueError(f"review lens finding {field} must not be blank")
        return report

    _validate(_SCHEMA, report)
    for finding in report["findings"]:
        _check_path(finding["path"])
        if finding["end_line"] < finding["start_line"]:
            raise ValueError("review finding ends before its start line")
    return {"checks": [], "limitations": [], **report}

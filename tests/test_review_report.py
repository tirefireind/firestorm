"""The actor submits observations; only the workflow supplies identity and policy."""

import json
import os
import subprocess
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator

from firestorm.bundles.review_report import validate_report


def _report():
    return {
        "schema_version": 2,
        "summary": "Traced the reader's request boundary.",
        "checks": ["Traced the read loop from its caller."],
        "limitations": ["Did not run the service."],
        "findings": [
            {
                "location": {
                    "path": "src/reader.py",
                    "start_line": 14,
                    "end_line": 16,
                    "symbol": "read_record",
                    "related_paths": ["src/worker.py"],
                },
                "classification": {
                    "category": "bug_or_contract",
                    "fault_steps": 1,
                    "evidence_kind": "code_trace",
                    "raw_severity": "P1",
                },
                "title": "An empty record loses its caller's offset",
                "claim": "Reading an empty record resets the offset to zero.",
                "evidence": "Line 14 returns a constant before accounting for the caller's offset.",
                "suggestion": "Preserve the offset in the empty-record return value.",
            }
        ],
    }


def _pi_parameters(params, **launch):
    script = Path(__file__).resolve().parent.parent / "pi/tests/submit_review_tool.ts"
    result = subprocess.run(
        [os.environ["TATTLE_NODE"], str(script)],
        input=json.dumps({"activationId": "reviewer", "params": params, **launch}),
        capture_output=True,
        text=True,
        check=True,
        timeout=10,
    )
    captured = json.loads(result.stdout)
    assert captured["body"] == {**params, "activation_id": "reviewer", "idempotency_key": "review-call"}
    return Draft202012Validator(captured["schema"])


@pytest.fixture(scope="module")
def pi_schema():
    assignment = {"pr": 31, "head_sha": "a" * 40}
    params = {**assignment, "report": _report()}
    tool = _pi_parameters(params, reportContract="fragments")
    tool.validate(params)
    assert not tool.is_valid(assignment)
    assert not tool.is_valid({**params, "verdict": "request_changes"})
    assert not tool.is_valid({**assignment, "report": {"schema_version": 1, "findings": []}})
    return Draft202012Validator(tool.schema["properties"]["report"])


def test_fragment_reports_round_trip_without_policy_or_identity(pi_schema):
    report = _report()
    [finding] = report["findings"]
    pi_schema.validate(report)
    assert validate_report(report) == report

    # A lens can return no observations, or name a location without optional context.
    empty = {"schema_version": 2, "findings": []}
    pi_schema.validate(empty)
    assert validate_report(empty) == empty
    for field in ("symbol", "related_paths"):
        del finding["location"][field]
    del finding["suggestion"]
    finding["classification"]["category"] = "requirement_drift"
    finding["acceptance"] = {
        "required": "Preserve the caller's offset.",
        "actual": "An empty record resets the offset.",
        "acceptance_condition": "An empty record returns the caller's offset unchanged.",
    }
    pi_schema.validate(report)
    assert validate_report(report) == report


@pytest.mark.parametrize("contract", ["fragments", "recheck"])
def test_v2_incomplete_is_optional_and_boolean_in_both_wire_schemas(contract):
    report = {"schema_version": 2, "findings": [], "limitations": ["Build not run."]}
    if contract == "recheck":
        report["rechecks"] = [{"finding_key": "f-prior", "disposition": "resolved", "evidence": "Read the patch."}]
    assignment = {"pr": 31, "head_sha": "a" * 40}
    tool = _pi_parameters({**assignment, "report": report}, reportContract=contract)
    for candidate in (report, {**report, "incomplete": False}, {**report, "incomplete": True}):
        tool.validate({**assignment, "report": candidate})
        assert validate_report(candidate) == candidate

    invalid = {**report, "incomplete": "true"}
    assert not tool.is_valid({**assignment, "report": invalid})
    with pytest.raises(ValueError, match="invalid review report at incomplete"):
        validate_report(invalid)


@pytest.mark.parametrize(
    "scope, field, value",
    [
        ("report", "schema_version", 3),
        ("report", "lens", "sql_and_transactions"),
        ("report", "verdict_hint", "request_changes"),
        ("report", "acceptance_verdict", "accepted"),
        ("finding", "run_id", "other-run"),
        ("finding", "head_sha", "other-head"),
        ("finding", "canonical_text", "replacement embedding input"),
        ("finding", "blocking", True),
        ("finding", "policy_severity", "P0"),
        ("finding", "claim", "   "),
        ("classification", "category", "other"),
        ("classification", "fault_steps", 4),
        ("classification", "fault_steps", True),
        ("classification", "evidence_kind", "inferred"),
        ("classification", "raw_severity", "P4"),
        ("location", "start_line", 0),
    ],
)
def test_rejects_invalid_field_values_in_both_wire_schemas(pi_schema, scope, field, value):
    report = _report()
    [finding] = report["findings"]
    scopes = {
        "report": report,
        "finding": finding,
        "classification": finding["classification"],
        "location": finding["location"],
    }
    scopes[scope][field] = value
    with pytest.raises(ValueError, match="invalid review report"):
        validate_report(report)
    assert not pi_schema.is_valid(report)


@pytest.mark.parametrize(
    "changes, message",
    [
        ({"path": "/etc/passwd"}, "repository-relative"),
        ({"path": "src/../reader.py"}, "repository-relative"),
        ({"path": "src//reader.py"}, "canonical"),
        ({"related_paths": ["../worker.py"]}, "repository-relative"),
        ({"related_paths": ["src\\worker.py"]}, "canonical"),
        ({"start_line": 14.0}, "integer"),
        ({"end_line": 13}, "ends before"),
    ],
)
def test_host_checks_locations(changes, message):
    report = _report()
    report["findings"][0]["location"].update(changes)
    with pytest.raises(ValueError, match=message):
        validate_report(report)


def test_host_only_allows_acceptance_detail_for_requirement_drift():
    report = _report()
    report["findings"][0]["acceptance"] = {field: "Detail" for field in ("required", "actual", "acceptance_condition")}
    with pytest.raises(ValueError, match="requirement_drift"):
        validate_report(report)


def test_host_bounds_total_report_bytes():
    report = _report()
    [finding] = report["findings"]
    report["findings"] = [{**finding, "claim": "x" * 1200, "evidence": "x" * 1200} for _ in range(24)]
    with pytest.raises(ValueError, match="exceeds 60000 bytes"):
        validate_report(report)


def test_preserves_pinned_v1_and_legacy_lens_reports():
    v1 = {"schema_version": 1, "findings": []}
    lens = {"lens": "technical", "verdict_hint": "no_verdict", "summary": "Lens pass.", "findings": []}
    assignment = {"pr": 31, "head_sha": "a" * 40}
    tool = _pi_parameters({**assignment, "report": v1})
    tool.validate({**assignment, "report": v1})
    tool.validate({**assignment, "report": lens})
    tool.validate({**assignment, "verdict": "approve", "body": "Clean.", "summary": "No defects.", "checks": []})
    assert not tool.is_valid({**assignment, "report": _report()})
    assert validate_report(v1) == {**v1, "checks": [], "limitations": []}
    assert validate_report(lens) == lens

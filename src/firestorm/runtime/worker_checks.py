"""Launch-local, data-only worker checks. No policy-supplied paths, Git refs, or commands execute."""

from __future__ import annotations

import json
import re

_SHA = re.compile(r"[a-f0-9]{40}(?:[a-f0-9]{24})?")
_SOAK_BLOCK = (
    "Repeated test runs (--runs_per_test, --flaky_test_attempts) are flake repair, "
    "not this task: CI runs the suite. Run the tests covering your change once."
)
DEFAULT_SHIP_WHEN_GREEN_RULES: list[dict[str, object]] = [
    {"on": "bash_call", "match": ["bazel", flag], "block": _SOAK_BLOCK}
    for flag in ("--runs_per_test", "--flaky_test_attempts")
]


def validate(rules) -> None:
    if not isinstance(rules, list) or len(rules) > 32:
        raise ValueError("worker_checks must return at most 32 rules")
    for r in rules:
        if not isinstance(r, dict):
            raise TypeError("expected a worker rule")
        channel = r.get("on")
        if channel not in ("bash_call", "bash_passed", "added_path"):
            raise ValueError("unknown worker_checks channel")
        effect = "steer" if channel == "bash_passed" else "block"
        if (
            set(r) != {"on", "match", effect}
            or not isinstance(r[effect], str)
            or not r[effect].strip()
            or len(r[effect]) > 1200
        ):
            raise ValueError(f"{channel} requires match and {effect} text")
        terms = r["match"]
        if (
            not isinstance(terms, list)
            or not 1 <= len(terms) <= (1 if channel == "bash_passed" else 8)
            or any(not isinstance(s, str) or not s.strip() or len(s) > 300 for s in terms)
        ):
            raise ValueError("expected nonempty literal match terms")
    if len(json.dumps(rules)) > 24000:
        raise ValueError("worker policy is too large")


def check_packet(data) -> None:
    if not isinstance(data, dict) or not data.get("rules"):
        raise ValueError("missing worker rules")
    validate(data["rules"])
    with_git = any(r["on"] == "added_path" for r in data["rules"])
    if set(data) - ({"rules", "base", "target"} if with_git else {"rules"}):
        raise ValueError("unknown worker policy field")
    if with_git and any(
        not isinstance(s, str) or not _SHA.fullmatch(s)
        for s in (data.get("base"), data.get("target", data.get("base")))
    ):
        raise ValueError("changed path checks require pinned Git objects")


def packet(rules, base: str | None = None, target: str | None = None) -> str | None:
    if not rules:
        return None
    data: dict[str, object] = {"rules": rules}
    if any(r["on"] == "added_path" for r in rules):
        data["base"] = base
        if target is not None:
            data["target"] = target
    check_packet(data)
    return json.dumps(data, separators=(",", ":"))


def default_ship_when_green_packet() -> str:
    return json.dumps({"rules": DEFAULT_SHIP_WHEN_GREEN_RULES}, separators=(",", ":"))


def resolve_worker_checks(
    checks_json: str | None,
    *,
    allowed: bool,
    ship_when_green: bool,
    ship_grant_error: str,
    packet_grant_error: str,
) -> str | None:
    """Validate the launch packet, preserving its bytes and caller's grant diagnostics."""
    if ship_when_green:
        if not allowed:
            raise ValueError(ship_grant_error)
        if checks_json is None:
            checks_json = default_ship_when_green_packet()
    if checks_json is not None:
        if not allowed:
            raise ValueError(packet_grant_error)
        check_packet(json.loads(checks_json))
    return checks_json


def validate_test_policy(
    test_policy: str | None,
    test_base: str | None,
    test_target: str | None,
    *,
    allowed: bool,
    strict: bool,
    invalid_policy_error: str,
) -> None:
    """Require the grant and base for a test policy; the runner additionally validates pins."""
    if test_policy is None and (not strict or (test_base is None and test_target is None)):
        return
    if (
        not allowed
        or (strict and test_policy not in {"existing_first", "open"})
        or test_base is None
        or (
            strict
            and (not _SHA.fullmatch(test_base or "") or (test_target is not None and not _SHA.fullmatch(test_target)))
        )
    ):
        raise ValueError(invalid_policy_error)

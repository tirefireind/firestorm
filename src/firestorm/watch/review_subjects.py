"""Stable label subjects for the immutable review submitted by a critic."""

from __future__ import annotations

from typing import Any

from firestorm.bundles.review_report import FRAGMENT_REPORT_VERSION
from firestorm.watch.finding_classifier import split_blocking_findings


def review_subjects(review: dict[str, Any]) -> list[dict[str, str]]:
    ref = review["command_id"]
    subjects = [{"kind": "review_submission", "ref": ref, "title": f"Review of PR #{review['pr']}"}]
    report = review["report"]
    if report is not None and (
        "acceptance_verdict" in report or report.get("schema_version") == FRAGMENT_REPORT_VERSION
    ):
        # Neither acceptance nor unscored observations provide blocking findings.
        return subjects
    if report is not None:
        entries = (
            (
                index,
                f"{finding['severity']} · {finding['title']}",
                "\n".join(
                    part
                    for part in (
                        finding["title"],
                        finding.get("evidence") or finding.get("claim"),
                        finding.get("reproduction"),
                    )
                    if part
                ),
            )
            for index, finding in enumerate(report["findings"], 1)
            if finding["severity"] in {"P0", "P1"}
        )
    else:
        entries = (
            (index, text.split("\n", 1)[0], text)
            for index, text in enumerate(split_blocking_findings(review["body"]), 1)
        )
    for index, title, text in entries:
        subjects.append({"kind": "review_finding", "ref": f"{ref}#finding-{index}", "title": title[:200], "text": text})
    return subjects

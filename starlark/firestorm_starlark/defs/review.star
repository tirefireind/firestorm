"""Reusable review workflow. A project supplies its reviewer actors and selection rules."""

def _segment(pattern, text):
    positions = [0]
    for i in range(len(pattern)):
        part = pattern[i]
        if part == "*":
            positions = range(positions[0], len(text) + 1) if positions else []
        else:
            positions = [j + 1 for j in positions if j < len(text) and (part == "?" or part == text[j])]
    return len(text) in positions

def glob(pattern, path):
    """Match a repository-relative path. ** spans segments; * and ? stay inside a segment."""
    parts = path.split("/")
    positions = [0]
    for part in pattern.split("/"):
        if part == "**":
            positions = range(positions[0], len(parts) + 1) if positions else []
        else:
            positions = [i + 1 for i in positions if i < len(parts) and _segment(part, parts[i])]
    return len(parts) in positions

def _paths(patch):
    return sorted({path: True for file in patch["files"] for path in [file["path"], file.get("old_path")] if path})

def select_reviewers(profiles, novelty):
    paths = _paths(novelty)
    selected = []
    for profile in profiles:
        patterns = getattr(profile, "globs", [])
        if not patterns or [path for path in paths for pattern in patterns if glob(pattern, path)]:
            selected.append(profile)
    return selected

def _finding_key(finding):
    return (
        finding["severity"], finding["path"], finding["start_line"], finding["end_line"],
        finding["title"], finding["evidence"], finding.get("suggestion", ""),
    )

def _plain(text):
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace("@", "&#64;")

def fold_reports(profiles, results, change):
    """Merge exact duplicates with provenance and retain findings on unchanged paths."""
    merged, missing, checks, coverage = {}, [], {}, []
    touched = _paths(change["novelty"])
    prior = change.get("previous_review") or {}
    if not change["novelty"]["full"]:
        for finding in prior.get("findings", []):
            if finding["path"] not in touched:
                merged[_finding_key(finding)] = dict(finding, reviewers = list(finding["reviewers"]))
    for profile, result in zip(profiles, results):
        name = profile.name
        required = getattr(profile, "required", True)
        report = result.get("report")
        coverage.append({
            "reviewer": name,
            "state": result["state"],
            "limitations": report["limitations"] if report else [],
        })
        if report == None:
            if required:
                missing.append(name)
            continue
        if report["limitations"] and required:
            missing.append(name)
        for check in report["checks"]:
            checks[check] = True
        for finding in report["findings"]:
            key = _finding_key(finding)
            entry = merged.setdefault(key, dict(finding, reviewers = []))
            if name not in entry["reviewers"]:
                entry["reviewers"].append(name)
    findings = [merged[key] for key in sorted(merged)]
    blockers = [finding for finding in findings if finding["severity"] in ("P0", "P1")]
    uncovered = not profiles and (touched or not prior)
    verdict = "no_verdict" if uncovered else ("request_changes" if blockers else ("no_verdict" if missing else "approve"))
    summary = "%d blocking, %d advisory findings" % (len(blockers), len(findings) - len(blockers))
    lines = [summary + "."]
    if missing:
        lines.append("Required reports missing: %s." % ", ".join([_plain(name) for name in sorted(missing)]))
    if uncovered:
        lines.append("No reviewer matched the new changes.")
    for finding in findings:
        lines.append(
            "- **%s** `%s:%d` — %s (%s)\n  %s" % (
                finding["severity"], _plain(finding["path"]).replace("`", "&#96;"), finding["start_line"],
                _plain(finding["title"]), ", ".join(sorted(finding["reviewers"])), _plain(finding["evidence"]),
            ),
        )
        if finding.get("suggestion"):
            lines.append("  %s" % _plain(finding["suggestion"]))
    if checks:
        lines.extend(["", "Checks:"] + ["- " + _plain(check) for check in sorted(checks)])
    if coverage:
        lines.extend(["", "Reviewer coverage:"])
        for entry in coverage:
            lines.append("- %s: %s" % (entry["reviewer"], entry["state"]))
            lines.extend(["  - " + _plain(note) for note in entry["limitations"]])
    return {
        "schema_version": 1, "verdict": verdict, "summary": summary, "body": "\n".join(lines),
        "findings": findings, "checks": sorted(checks), "missing": sorted(missing),
        "coverage": coverage,
    }

def select_novelty(event):
    """Compare the previous posted review with the current Git evidence to pick the patch to review."""
    change = event["change"]
    previous = change.get("previous")
    patch = change["patch"]
    incremental = (
        previous != None and
        previous["manifest_id"] == event["manifest_id"] and
        previous["base_ref"] == event["pr"]["base_ref"] and
        previous["base_ancestor"] and
        previous["merge_base"] == patch["from_sha"] and
        previous["patch_since"] != None and
        previous["review"]["verdict"] in ("approve", "request_changes")
    )
    return dict(
        change,
        novelty = dict(previous["patch_since"] if incremental else patch, full = not incremental),
        previous_review = previous["review"] if incremental else None,
    )

def review_workflow(ctx):
    change = select_novelty(ctx.event)
    profiles = select_reviewers(ctx.attr.workflow_options.reviewers, change["novelty"])
    futures = [
        ctx.actions.spawn_actor(
            key = profile.name,
            actor = profile.actor,
            deadline = getattr(profile, "deadline", None) or duration.hours(2),
            retry = getattr(profile, "retry", None) or struct(
                attempts = 2,
                initial = duration.minutes(1),
                cap = duration.minutes(5),
            ),
            inputs = {
                "patch": change["patch"],
                "novelty": change["novelty"],
                "instructions": getattr(profile, "instructions", ""),
            },
        )
        for profile in profiles
    ]
    reports = ctx.actions.await_all(futures)
    result = fold_reports(profiles, reports, change)
    ctx.item.post(result, publish = result["verdict"] != "no_verdict", max_body_chars = 59000)

def review_key(pr):
    return "%d@%s" % (pr.number, pr.head)

def review_supersedes(pr):
    return str(pr.number)

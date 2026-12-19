"""Default owner CI notice policy. Keep v1 immutable for older review bundles."""

def owner_ci_wake(facts):
    failed = [
        check["id"]
        for check in facts["checks"]
        if check["status"] in ("failure", "error")
        and not check["context"].startswith("firestorm/")
        and check["context"] not in facts["annotations"]
    ]
    if failed:
        return {"action": "notify", "check_ids": failed, "reason": "Repository CI failed at the observed head"}
    return {"action": "skip", "check_ids": [], "reason": "No failing repository CI checks"}

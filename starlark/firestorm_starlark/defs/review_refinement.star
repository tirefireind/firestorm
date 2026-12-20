"""Decide whether the same reviewer should take one more focused pass."""


def refine(facts, max_passes = 1, trivial_lines = 40, approval_lines = 120, approval_unread_files = 2):
    if facts["draft_verdict"] == "no_verdict" or facts["prior_passes"] >= max_passes:
        return None

    prod = [file for file in facts["changed_files"] if not file["is_test"]]
    prod_lines = 0
    for file in prod:
        prod_lines += file["additions"] + file["deletions"]
    if prod_lines <= trivial_lines and len(prod) <= 1:
        return None

    if facts["draft_verdict"] == "request_changes":
        cited = {path: True for path in facts["cited_files"]}
        uncovered = [file["path"] for file in prod if file["path"] not in cited]
        if uncovered:
            if facts["prior_passes"]:
                # A capped first pass can leave more files to cover even if it found no blockers.
                read = {path: True for path in facts["read_files"]}
                uncovered = [path for path in uncovered if path not in read] + [path for path in uncovered if path in read]
            return {"mode": "uncovered_components", "files": uncovered[:8]}
        return {"mode": "unexamined_paths", "files": []}

    if facts["draft_verdict"] == "approve" and facts["prior_passes"] == 0:
        read = {path: True for path in facts["read_files"]}
        unread = [file["path"] for file in prod if file["path"] not in read]
        if prod_lines >= approval_lines or len(unread) >= approval_unread_files:
            return {"mode": "unread_coverage", "files": unread[:8]}
    return None


review_refinement = storm.rule(
    name = "review_refinement",
    arguments = [storm.provider("dict"), storm.provider("int")],
    graph = {"run": storm.node(refine, storm.provider("dict", nullable = True))},
)

"""Common, payload-only PR coordinates for the event feed."""

from __future__ import annotations

import re
from typing import Any
from urllib.parse import quote


def exact_sha(value: object) -> bool:
    return isinstance(value, str) and bool(
        re.fullmatch(r"(?:[0-9a-fA-F]{40}|[0-9a-fA-F]{64})", value) and value.strip("0")
    )


def revision(snapshot: Any) -> dict[str, str | None]:
    return {key: getattr(snapshot, key, None) or None for key in ("head_sha", "base_ref", "base_sha")}


def location(forge: str, repo: str, pr: int) -> dict[str, Any]:
    forge = forge.rstrip("/")
    return {"forge": forge, "repo": repo, "pr": pr, "pr_url": f"{forge}/{quote(repo)}/pulls/{pr}"}


def reason(code: str, message: str, **detail: Any) -> dict[str, Any]:
    return {"code": code, "message": message, **detail}

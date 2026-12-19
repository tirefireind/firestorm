"""Pure validation shared by Starlark declarations."""

import re
from typing import Any

_KEY = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,79}")


def require(value: Any, kind: str, what: str) -> Any:
    if not (isinstance(value, dict) and value.get("kind") == kind):
        raise ValueError(f"{what} must be a {kind}")
    return value


def source_repo(repo: Any) -> dict[str, str]:
    repo = require(repo, "git_repo", "a source repository")
    return {"repo": repo["name"], "project": repo["repo"], "forge": repo["forge"]}


def valid_key(value: Any) -> bool:
    return isinstance(value, str) and _KEY.fullmatch(value) is not None

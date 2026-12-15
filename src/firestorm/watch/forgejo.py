"""The Forgejo a watch reads, and the one write it makes: a review bound to a commit."""

from __future__ import annotations

import json
import re
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

VERDICT_STATES = ("APPROVED", "REQUEST_CHANGES")
GREEN = ("success", "warning")


class ForgejoError(RuntimeError):
    pass


def _stamp(value: str | None) -> datetime:
    if not value:
        return datetime.fromtimestamp(0, timezone.utc)
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)


@dataclass(frozen=True)
class PullRequest:
    number: int
    title: str
    body: str
    author: str
    state: str
    draft: bool
    merged: bool
    head_sha: str
    head_ref: str
    head_repo: str
    base_sha: str
    base_ref: str
    base_repo: str
    labels: tuple[str, ...]
    created_at: datetime
    updated_at: datetime
    html_url: str
    #: When it was merged or closed; None while it is open.
    closed_at: datetime | None = None
    #: False when the forge cannot merge it into its base without a conflict.
    mergeable: bool = True
    merge_commit_sha: str | None = None

    @property
    def wip(self) -> bool:
        """Forgejo marks a draft by title prefix; the draft flag alone does not stick."""
        return self.draft or self.title.strip().upper().startswith("WIP:")


@dataclass(frozen=True)
class Review:
    id: int
    user: str
    state: str
    commit_id: str
    dismissed: bool
    body: str
    submitted_at: datetime
    html_url: str


def parse_pull(data: dict[str, Any]) -> PullRequest:
    head, base = data.get("head") or {}, data.get("base") or {}
    return PullRequest(
        number=int(data["number"]),
        title=data.get("title") or "",
        body=data.get("body") or "",
        author=(data.get("user") or {}).get("login") or "",
        state=data.get("state") or "open",
        draft=bool(data.get("draft")),
        merged=bool(data.get("merged")),
        head_sha=head.get("sha") or "",
        head_ref=head.get("ref") or "",
        head_repo=(head.get("repo") or {}).get("full_name") or "",
        base_sha=base.get("sha") or "",
        base_ref=base.get("ref") or "",
        base_repo=(base.get("repo") or {}).get("full_name") or "",
        labels=tuple(label.get("name") or "" for label in data.get("labels") or []),
        created_at=_stamp(data.get("created_at")),
        updated_at=_stamp(data.get("updated_at")),
        html_url=data.get("html_url") or "",
        closed_at=(
            _stamp(data.get("merged_at") or data.get("closed_at"))
            if data.get("merged_at") or data.get("closed_at")
            else None
        ),
        mergeable=data.get("mergeable") is not False,
        merge_commit_sha=data.get("merge_commit_sha") or None,
    )


def parse_review(data: dict[str, Any]) -> Review | None:
    user = (data.get("user") or {}).get("login")
    if not user:
        return None
    return Review(
        id=int(data.get("id") or 0),
        user=user,
        state=data.get("state") or "",
        commit_id=data.get("commit_id") or "",
        dismissed=bool(data.get("dismissed")),
        body=data.get("body") or "",
        submitted_at=_stamp(data.get("submitted_at")),
        html_url=data.get("html_url") or "",
    )


#: Statuses that annotate the checks rather than being one. sift posts what CI forgave from
#: inside the job, minutes before the job's own check reports.
ANNOTATIONS = ("ci/forgiven",)


def failed_action_runs(host: str, repo: str, contexts: list[dict[str, str]]) -> list[int]:
    """Read repo-local run numbers from failed checks that link to this Forgejo repository."""
    site = urllib.parse.urlsplit(host)
    prefix = site.path.rstrip("/") + f"/{repo}/actions/runs/"
    runs = set()
    for context in contexts:
        if context.get("status") != "failure":
            continue
        try:
            target = urllib.parse.urlsplit(context.get("target_url", ""))
        except ValueError:
            continue
        if (target.scheme or target.netloc) and (target.scheme, target.netloc) != (site.scheme, site.netloc):
            continue
        if not target.path.startswith(prefix):
            continue
        run = target.path.removeprefix(prefix).partition("/")[0]
        if re.fullmatch(r"[1-9][0-9]{0,18}", run) and int(run) < 2**63:
            runs.add(int(run))
    return sorted(runs)


def ci_verdict(contexts: list[dict[str, str]]) -> str:
    """What a commit's checks say, from each one's own status. Never Forgejo's combined state:
    that ranks warning above pending, so a job still running beside a warning reads as warning.
    An annotation alone is no verdict, and any check not finished is pending."""
    if not contexts:
        return "none"
    checks = [context["status"] for context in contexts if context["context"] not in ANNOTATIONS]
    for state in ("failure", "error"):
        if state in checks:
            return state
    if not checks or any(state not in ("success", "warning") for state in checks):
        return "pending"
    return "warning" if "warning" in checks else "success"


class Forgejo:
    def __init__(self, base_url: str, repo: str, token: str, *, timeout: float = 30) -> None:
        owner, _, name = repo.partition("/")
        if not owner or not name or "/" in name:
            raise ValueError(f"repository must be owner/name, got {repo!r}")
        if not token:
            raise ValueError("a Forgejo token is required")
        self.repo = repo
        self.base_url = base_url.rstrip("/")
        self._root = self.base_url + "/api/v1"
        self._repo = f"/repos/{owner}/{name}"
        self._token = token
        self._timeout = timeout

    def _request(
        self,
        method: str,
        path: str,
        *,
        query: dict[str, Any] | None = None,
        body: dict[str, Any] | None = None,
        accept: str = "application/json",
    ) -> urllib.request.Request:
        url = self._root + path + ("?" + urllib.parse.urlencode(query) if query else "")
        headers = {"Authorization": f"token {self._token}", "Accept": accept}
        if body is not None:
            headers["Content-Type"] = "application/json"
        return urllib.request.Request(
            url, method=method, data=json.dumps(body).encode() if body is not None else None, headers=headers
        )

    def _call(
        self, method: str, path: str, *, query: dict[str, Any] | None = None, body: dict[str, Any] | None = None
    ) -> Any:
        try:
            with urllib.request.urlopen(
                self._request(method, path, query=query, body=body), timeout=self._timeout
            ) as response:
                return json.loads(response.read() or b"null")
        except urllib.error.HTTPError as exc:
            raise ForgejoError(f"{method} {path} -> {exc.code}: {exc.read()[:300].decode(errors='replace')}") from exc
        except (urllib.error.URLError, TimeoutError, ValueError) as exc:
            raise ForgejoError(f"{method} {path} failed: {exc}") from exc

    def _pages(self, path: str, query: dict[str, Any] | None = None, *, limit: int = 50) -> list[Any]:
        rows: list[Any] = []
        for page in range(1, 41):
            batch = self._call("GET", path, query={**(query or {}), "limit": limit, "page": page})
            rows.extend(batch or [])
            if not batch or len(batch) < limit:
                return rows
        raise ForgejoError(f"GET {path} did not end within 40 pages")

    def whoami(self) -> str:
        return str(self._call("GET", "/user").get("login") or "")

    def open_pulls(self) -> list[PullRequest]:
        return [parse_pull(row) for row in self._pages(f"{self._repo}/pulls", {"state": "open"})]

    def pull(self, number: int) -> PullRequest:
        return parse_pull(self._call("GET", f"{self._repo}/pulls/{number}"))

    def pull_paths(self, number: int) -> set[str]:
        """Paths touched by this pull, including the original names of renamed files."""
        return {
            row[field]
            for row in self._pages(f"{self._repo}/pulls/{number}/files")
            for field in ("filename", "previous_filename")
            if row.get(field)
        }

    def _run_id(self, run: int) -> int:
        """The global id of this repository's run number `run`. Commit statuses link a run by
        its repo-local number, but Forgejo's run routes take the global id."""
        data = self._call("GET", f"{self._repo}/actions/runs", query={"run_number": run, "limit": 1})
        rows = data.get("workflow_runs") if isinstance(data, dict) else None
        if not rows or not isinstance(rows[0], dict) or not isinstance(rows[0].get("id"), int):
            raise ForgejoError(f"{self.repo} has no Actions run #{run}")
        return rows[0]["id"]

    def actions_jobs(self, run: int) -> list[dict[str, Any]]:
        """The jobs of this repository's run number `run`."""
        data = self._call("GET", f"{self._repo}/actions/runs/{self._run_id(run)}/jobs")
        if isinstance(data, dict):
            data = data.get("jobs", data.get("workflow_runs"))
        if not isinstance(data, list) or not all(isinstance(job, dict) for job in data):
            raise ForgejoError("unexpected Forgejo Actions jobs response")
        return data

    def reviews(self, number: int) -> list[Review]:
        parsed = (parse_review(row) for row in self._pages(f"{self._repo}/pulls/{number}/reviews"))
        return [review for review in parsed if review]

    def ci(self, sha: str) -> tuple[str, list[dict[str, str]]]:
        """The verdict of the commit's checks (none when nothing reported) and the newest status
        per context."""
        data = self._call("GET", f"{self._repo}/commits/{sha}/status")
        contexts: dict[str, dict[str, str]] = {}
        for status in data.get("statuses") or []:
            contexts.setdefault(
                str(status.get("context") or ""),
                {
                    "context": str(status.get("context") or ""),
                    "status": str(status.get("status") or ""),
                    "target_url": str(status.get("target_url") or ""),
                },
            )
        return ci_verdict(list(contexts.values())), list(contexts.values())

    def rerun_action_run(self, run: int) -> None:
        """Rerun every job of this repository's finished run number `run`."""
        self._call("POST", f"{self._repo}/actions/runs/{self._run_id(run)}/rerun")

    def _call_text(self, path: str, *, max_bytes: int = 262_144) -> str:
        try:
            with urllib.request.urlopen(
                self._request("GET", path, accept="text/plain, */*"), timeout=self._timeout
            ) as response:
                return response.read(max_bytes).decode(errors="replace")
        except (urllib.error.HTTPError, urllib.error.URLError, TimeoutError):
            return ""

    def failed_job_logs(self, run_ids: list[int], *, max_jobs: int = 4) -> str:
        chunks: list[str] = []
        for run in run_ids:
            try:
                jobs = self.actions_jobs(run)
            except ForgejoError:
                continue
            for job in jobs:
                if str(job.get("conclusion") or job.get("status") or "").lower() not in {"failure", "failed", "error"}:
                    continue
                if job.get("id") and (text := self._call_text(f"{self._repo}/actions/jobs/{job['id']}/logs")):
                    chunks.append(text)
                    if len(chunks) >= max_jobs:
                        return "\n".join(chunks)
        return "\n".join(chunks)

    def _label_id(self, name: str) -> int:
        for label in self._pages(f"{self._repo}/labels"):
            if label.get("name") == name:
                return int(label["id"])
        raise ForgejoError(f"the repository has no label {name!r}")

    def add_label(self, number: int, name: str) -> None:
        self._call("POST", f"{self._repo}/issues/{number}/labels", body={"labels": [self._label_id(name)]})

    def remove_label(self, number: int, name: str) -> None:
        self._call("DELETE", f"{self._repo}/issues/{number}/labels/{self._label_id(name)}")

    def branch_head(self, name: str) -> str | None:
        """Where a branch is on the forge, or None where it has no such branch."""
        try:
            data = self._call("GET", f"{self._repo}/branches/{urllib.parse.quote(name, safe='')}")
        except ForgejoError as exc:
            if "-> 404" in str(exc):
                return None
            raise
        return str((data.get("commit") or {}).get("id") or "") or None

    def create_branch(self, name: str, start: str) -> str:
        """Make a branch at the forge's own head of `start`; returns where it points."""
        data = self._call("POST", f"{self._repo}/branches", body={"new_branch_name": name, "old_ref_name": start})
        return str((data.get("commit") or {}).get("id") or "")

    def open_pull(self, *, head: str, base: str, title: str, body: str) -> PullRequest:
        return parse_pull(
            self._call("POST", f"{self._repo}/pulls", body={"head": head, "base": base, "title": title, "body": body})
        )

    def edit_pull(
        self, number: int, *, title: str | None = None, body: str | None = None, base: str | None = None
    ) -> PullRequest:
        changes = {key: value for key, value in (("title", title), ("body", body), ("base", base)) if value is not None}
        return parse_pull(self._call("PATCH", f"{self._repo}/pulls/{number}", body=changes))

    def comment(self, number: int, body: str) -> None:
        self._call("POST", f"{self._repo}/issues/{number}/comments", body={"body": body})

    def close_pull(self, number: int) -> PullRequest:
        return parse_pull(self._call("PATCH", f"{self._repo}/pulls/{number}", body={"state": "closed"}))

    def default_merge_style(self) -> str:
        return str(self._call("GET", self._repo).get("default_merge_style") or "merge")

    def allows_fast_forward_only(self) -> bool:
        return self._call("GET", self._repo).get("allow_fast_forward_only_merge") is True

    def merge(self, number: int, *, head_sha: str, message: str, style: str) -> None:
        self._call(
            "POST",
            f"{self._repo}/pulls/{number}/merge",
            body={"Do": style, "head_commit_id": head_sha, "merge_message_field": message},
        )

    def dismiss_review(self, number: int, review_id: int, *, reason: str) -> None:
        review = parse_review(
            self._call("POST", f"{self._repo}/pulls/{number}/reviews/{review_id}/dismissals", body={"message": reason})
        )
        if review is None or review.id != review_id or not review.dismissed:
            raise ForgejoError(f"forge did not confirm dismissal of review {review_id} on #{number}")

    def post_review(self, number: int, *, event: str, commit_id: str, body: str) -> Review:
        if event not in VERDICT_STATES:
            raise ValueError("a watch posts only approvals and change requests")
        review = parse_review(
            self._call(
                "POST",
                f"{self._repo}/pulls/{number}/reviews",
                body={"event": event, "commit_id": commit_id, "body": body},
            )
        )
        if review is None:
            raise ForgejoError("review response named no reviewer")
        return review

"""The Forgejo API used by watches to observe and act on pull requests."""

from __future__ import annotations

import http.client
import json
import re
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import Executor, wait
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from firestorm.plugins.protocol import Effect, EffectSignature, NativePlugin
from firestorm.plugins.values import require, source_repo
from firestorm.watch.sources import EventRecord, SnapshotComplete, snapshot_records

VERDICT_STATES = ("APPROVED", "REQUEST_CHANGES")
GREEN = ("success", "warning")
_MAX_ERROR_JSON_BYTES = 65_536


class ForgejoError(RuntimeError):
    def __init__(
        self, message: str, *, status: int | None = None, api_message: str | None = None,
        api_data: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.status = status
        self.api_message = api_message
        self.api_data = api_data


class ForgejoMergeNeedsUpdate(ForgejoError):
    """The merge endpoint explicitly enforced the up-to-date branch protection rule."""


class ForgejoMergeRebaseConflict(ForgejoError):
    """The merge endpoint reported a stopped rebase; Git must still verify it."""

    def __init__(self, message: str, *, commit_sha: str) -> None:
        super().__init__(message, status=409)
        self.commit_sha = commit_sha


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
    merge_base: str | None = None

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
    # Older servers (and malformed responses) are not evidence of equivalence.
    stale: bool | None = None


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
        mergeable=data.get("mergeable") is True,
        merge_commit_sha=data.get("merge_commit_sha") or None,
        merge_base=data.get("merge_base") if isinstance(data.get("merge_base"), str) else None,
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
        stale=data["stale"] if isinstance(data.get("stale"), bool) else None,
    )


#: Statuses that annotate the checks rather than being one. sift posts what CI forgave from
#: inside the job, minutes before the job's own check reports.
ANNOTATIONS = ("ci/forgiven",)
STATUS_DESCRIPTION_LIMIT = 140


def failed_action_runs(
    host: str, repo: str, contexts: list[dict[str, str]], *, states: tuple[str, ...] = ("failure",)
) -> list[int]:
    """Read repo-local run numbers from failed checks that link to this Forgejo repository."""
    site = urllib.parse.urlsplit(host)
    prefix = site.path.rstrip("/") + f"/{repo}/actions/runs/"
    runs = set()
    for context in contexts:
        if context.get("status") not in states:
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
    contexts = [context for context in contexts if not context["context"].startswith("firestorm/")]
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
        self,
        method: str,
        path: str,
        *,
        query: dict[str, Any] | None = None,
        body: dict[str, Any] | None = None,
        timeout: float | None = None,
    ) -> Any:
        try:
            with urllib.request.urlopen(
                self._request(method, path, query=query, body=body),
                timeout=self._timeout if timeout is None else timeout,
            ) as response:
                return json.loads(response.read() or b"null")
        except urllib.error.HTTPError as exc:
            # Parse the complete bounded body, not the much shorter diagnostic prefix.
            raw, api_data = b"", None
            try:
                with exc:
                    raw = exc.read(_MAX_ERROR_JSON_BYTES + 1)
                if len(raw) <= _MAX_ERROR_JSON_BYTES:
                    decoded = json.loads(raw)
                    if isinstance(decoded, dict):
                        api_data = decoded
            except (OSError, http.client.HTTPException, ValueError, RecursionError):
                pass
            api_message = api_data.get("message") if api_data else None
            detail = raw[:300].decode(errors="replace")
            raise ForgejoError(
                f"{method} {path} -> {exc.code}: {detail}", status=exc.code,
                api_message=api_message if isinstance(api_message, str) else None, api_data=api_data,
            ) from exc
        except (OSError, http.client.HTTPException, ValueError) as exc:
            raise ForgejoError(f"{method} {path} failed: {exc}") from exc

    def _pages(
        self, path: str, query: dict[str, Any] | None = None, *, limit: int = 50, key: str | None = None
    ) -> list[Any]:
        rows: list[Any] = []
        for page in range(1, 41):
            data = self._call("GET", path, query={**(query or {}), "limit": limit, "page": page})
            batch = data[key] if key else data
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

    def _run_id(self, run: int, *, head_sha: str | None = None) -> int:
        """The global id of this repository's run number `run`. Commit statuses link a run by
        its repo-local number, but Forgejo's run routes take the global id."""
        data = self._call("GET", f"{self._repo}/actions/runs", query={"run_number": run, "limit": 1})
        rows = data.get("workflow_runs") if isinstance(data, dict) else None
        if not rows or not isinstance(rows[0], dict) or not isinstance(rows[0].get("id"), int):
            raise ForgejoError(f"{self.repo} has no Actions run #{run}")
        if head_sha is not None and (rows[0].get("commit_sha"), rows[0].get("index_in_repo")) != (head_sha, run):
            raise ForgejoError(f"{self.repo} Actions run #{run} is not at the observed head")
        return rows[0]["id"]

    def actions_jobs(self, run: int) -> list[dict[str, Any]]:
        """The jobs of this repository's run number `run`."""
        return self._actions_jobs(self._run_id(run))

    def _actions_jobs(self, run_id: int, *, timeout: float | None = None) -> list[dict[str, Any]]:
        options = {"timeout": timeout} if timeout is not None else {}
        data = self._call("GET", f"{self._repo}/actions/runs/{run_id}/jobs", **options)
        if isinstance(data, dict):
            data = data.get("jobs", data.get("workflow_runs"))
        if not isinstance(data, list) or not all(isinstance(job, dict) for job in data):
            raise ForgejoError("unexpected Forgejo Actions jobs response")
        return data

    def reviews(self, number: int) -> list[Review]:
        parsed = (parse_review(row) for row in self._pages(f"{self._repo}/pulls/{number}/reviews"))
        return [review for review in parsed if review]

    def ci(self, sha: str) -> tuple[str, list[dict[str, str]]]:
        """Repository CI's verdict, plus the newest status per context (including Firestorm)."""
        # This endpoint paginates the contexts. A green first page is not enough to merge.
        statuses = self._pages(f"{self._repo}/commits/{sha}/status", key="statuses")
        contexts: dict[str, dict[str, str]] = {}
        for status in statuses:
            contexts.setdefault(
                str(status.get("context") or ""),
                {
                    "context": str(status.get("context") or ""),
                    "status": str(status.get("status") or ""),
                    "id": str(status.get("id") or ""),
                    "description": str(status.get("description") or ""),
                    "target_url": str(status.get("target_url") or ""),
                },
            )
        return ci_verdict(list(contexts.values())), list(contexts.values())

    def set_commit_status(
        self, sha: str, *, context: str, state: str, description: str, target_url: str | None = None
    ) -> None:
        if state not in ("pending", "success", "failure", "error"):
            raise ValueError(f"invalid commit status state: {state!r}")
        body = {
            "context": context,
            "state": state,
            "description": description[:STATUS_DESCRIPTION_LIMIT],
        }
        if target_url is not None:
            body["target_url"] = target_url
        self._call("POST", f"{self._repo}/statuses/{sha}", body=body)

    def rerun_action_run(self, run: int) -> None:
        """Rerun every job of this repository's finished run number `run`."""
        self._call("POST", f"{self._repo}/actions/runs/{self._run_id(run)}/rerun")

    def _call_text(self, path: str, *, max_bytes: int = 8 * 1024 * 1024) -> str:
        try:
            with urllib.request.urlopen(
                self._request("GET", path, accept="text/plain, */*"), timeout=self._timeout
            ) as response:
                data = response.read(max_bytes + 1)
        except (OSError, http.client.HTTPException):
            return ""
        return data.decode(errors="replace") if len(data) <= max_bytes else ""

    def failed_job_logs(self, head_sha: str, run_numbers: list[int], *, max_jobs: int = 4) -> tuple[str, ...]:
        """One log per failed job. An empty entry means a gap, not a clean job."""
        chunks = []
        remaining = max_jobs
        for run in run_numbers:
            if not remaining:
                return (*chunks, "")
            try:
                jobs = self._actions_jobs(self._run_id(run, head_sha=head_sha))
            except ForgejoError:
                chunks.append("")
                continue
            failed = [
                job for job in jobs
                if str(job.get("conclusion") or job.get("status") or "").lower() in {"failure", "failed", "error"}
            ]
            if not failed:
                chunks.append("")
            for job in failed:
                if not remaining:
                    return (*chunks, "")
                remaining -= 1
                job_id = job.get("id")
                chunks.append(
                    self._call_text(f"{self._repo}/actions/jobs/{job_id}/logs")
                    if type(job_id) is int and job_id > 0 else ""
                )
        return tuple(chunks)

    def failed_job_log_tails(self, head_sha: str, run_numbers: tuple[int, ...]) -> list[dict[str, Any]]:
        """Resolve web run numbers to API IDs at this exact head, then read a few failed jobs."""
        timeout = 1.0  # Caller also enforces an overall deadline across requests.
        data = self._call(
            "GET", f"{self._repo}/actions/runs", query={"head_sha": head_sha, "limit": 10}, timeout=timeout
        )
        runs = data.get("workflow_runs") if isinstance(data, dict) else None
        if not isinstance(runs, list):
            return []
        tails = []
        remaining = 3  # Bound attempts, not just successful downloads.
        for run in runs[:10]:
            if not isinstance(run, dict) or run.get("commit_sha") != head_sha:
                continue
            number, run_id = run.get("index_in_repo"), run.get("id")
            if number not in run_numbers or type(run_id) is not int or run_id <= 0:
                continue
            try:
                jobs = self._actions_jobs(run_id, timeout=timeout)
            except ForgejoError:
                continue
            for job in jobs:
                if str(job.get("conclusion") or job.get("status") or "").lower() not in {"failure", "failed", "error"}:
                    continue
                job_id = job.get("id")
                if type(job_id) is not int or job_id <= 0:
                    continue
                remaining -= 1
                if tail := self._job_log_tail(job_id, timeout=timeout):
                    tails.append({"run": number, "job": job_id, "text": tail})
                if not remaining:
                    return tails
        return tails

    def _job_log_tail(self, job: int, *, timeout: float) -> str:
        # The API streams from the start, so a capped prefix is not a tail. Skip logs that
        # exceed the download budget rather than silently passing startup output as evidence.
        max_download = 8 * 1024 * 1024
        try:
            request = self._request("GET", f"{self._repo}/actions/jobs/{job}/logs", accept="text/plain")
            with urllib.request.urlopen(request, timeout=timeout) as response:
                data = response.read(max_download + 1)
        except (OSError, http.client.HTTPException):
            return ""
        if not data or len(data) > max_download:
            return ""
        max_tail = 6 * 1024
        lines = data[-max_tail:].splitlines()
        clipped = len(data) > max_tail or len(lines) > 80
        tail = b"\n".join(lines[-80:]).decode(errors="replace")
        return ("[Earlier log output omitted]\n" if clipped else "") + tail

    def label_id(self, name: str) -> int:
        for label in self._pages(f"{self._repo}/labels"):
            if label.get("name") == name:
                return int(label["id"])
        raise ForgejoError(f"the repository has no label {name!r}")

    def label_events(self, number: int, label_id: int) -> list[tuple[int, str, bool]]:
        """Forgejo records a label addition with body "1", a removal with an empty body."""
        return sorted(
            (row["id"], (row.get("user") or {}).get("login", ""), row.get("body") == "1")
            for row in self._pages(f"{self._repo}/issues/{number}/timeline")
            if row.get("type") == "label" and (row.get("label") or {}).get("id") == label_id
        )

    def add_label(self, number: int, name: str | int) -> None:
        label_id = self.label_id(name) if isinstance(name, str) else name
        self._call("POST", f"{self._repo}/issues/{number}/labels", body={"labels": [label_id]})

    def remove_label(self, number: int, name: str | int) -> None:
        label_id = self.label_id(name) if isinstance(name, str) else name
        self._call("DELETE", f"{self._repo}/issues/{number}/labels/{label_id}")

    def _branch(self, name: str) -> dict[str, Any]:
        try:
            return self._call("GET", f"{self._repo}/branches/{urllib.parse.quote(name, safe='')}")
        except ForgejoError as exc:
            if exc.status == 404:
                return {}
            raise

    def branch_head(self, name: str) -> str | None:
        """Where a branch is on the forge, or None where it has no such branch."""
        data = self._branch(name)
        return str((data.get("commit") or {}).get("id") or "") or None

    def unprotected_branch_head(self, name: str) -> str | None:
        """Return the tip only if Forgejo confirms the branch is unprotected."""
        data = self._branch(name)
        if data.get("protected") is False:
            return str((data.get("commit") or {}).get("id") or "") or None
        return None

    def writable_branch_head(self, name: str) -> str | None:
        """Only unprotected branches explicitly writable by this identity are rewrite candidates."""
        data = self._branch(name)
        if data.get("protected") is False and data.get("user_can_push") is True:
            return str((data.get("commit") or {}).get("id") or "") or None
        return None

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

    def merge(
        self, number: int, *, head_sha: str, message: str, style: str, delete_branch_after_merge: bool = False
    ) -> None:
        body = {
            "Do": style,
            "head_commit_id": head_sha,
            "merge_message_field": message,
            "delete_branch_after_merge": delete_branch_after_merge,
        }
        try:
            self._call("POST", f"{self._repo}/pulls/{number}/merge", body=body)
        except ForgejoError as exc:
            # Forgejo CheckPullBranchProtections -> ErrDisallowedToMerge (v17).
            # Other 405s (including required checks and approvals) are not permission to rewrite.
            outdated = "not allowed to merge [reason: The head branch is behind the base branch]"
            if exc.status == 405 and exc.api_message == outdated:
                raise ForgejoMergeNeedsUpdate(str(exc), status=exc.status, api_message=exc.api_message) from exc
            # v17 serializes models.ErrRebaseConflicts directly, without a message field.
            data = exc.api_data or {}
            commit_sha = data.get("CommitSHA")
            if (
                exc.status == 409 and style in ("rebase", "rebase-merge") and data.get("Style") == style
                and isinstance(commit_sha, str) and re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", commit_sha)
            ):
                raise ForgejoMergeRebaseConflict(str(exc), commit_sha=commit_sha) from exc
            raise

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


def forge_identity(login: str, token: Any, name: str | None = None, email: str | None = None) -> dict[str, Any]:
    return {
        "kind": "forge_identity",
        "login": login,
        "token": require(token, "secret", "a forge token"),
        "name": name,
        "email": email,
    }


def read_review_evidence(
    forge: Forgejo, pr: PullRequest, *, ci_reader: Executor | None = None
) -> tuple[list[Review], str, list[dict[str, str]]]:
    """Read one PR's reviews and pinned-head CI, optionally overlapping their HTTP waits."""
    if ci_reader is None:
        reviews = forge.reviews(pr.number)
        state, checks = forge.ci(pr.head_sha)
        return reviews, state, checks
    ci = ci_reader.submit(forge.ci, pr.head_sha)
    try:
        reviews = forge.reviews(pr.number)
    except Exception:
        # Keep reviews-first error precedence and don't let a failed PR leave a
        # read racing the next PR's policy or projection writes.
        if not ci.cancel():
            wait((ci,))
        raise
    state, checks = ci.result()
    return reviews, state, checks


@dataclass(frozen=True)
class ForgejoPulls:
    kind = "forgejo_pulls"

    forgejo: Forgejo

    def poll(self, cursor: str | None, now: datetime) -> list[EventRecord[PullRequest | SnapshotComplete]]:
        pulls = sorted(self.forgejo.open_pulls(), key=lambda pr: pr.number)
        return snapshot_records(self.kind, now, pulls, key=lambda pr: str(pr.number))



def forgejo_pulls(repo: Any, identity: Any, active_within: Any = None, exclude_labels: Any = ()) -> dict[str, Any]:
    return {
        "kind": ForgejoPulls.kind,
        **source_repo(repo),
        "identity": require(identity, "forge_identity", "a source identity")["login"],
        "credential": identity["token"],
        "active_within": active_within,
        "exclude_labels": list(exclude_labels),
    }


PLUGIN = NativePlugin("forgejo", facts={"forge_identity": forge_identity, "forgejo_pulls": forgejo_pulls}, effects={
    "observe_pulls": Effect(EffectSignature(("cursor", "now"), "pull_snapshot", "read_pulls"), ForgejoPulls.poll),
    "follow_land": Effect(EffectSignature(("pull", "head", "base"), "merge_receipt", "merge_working_branch")),
    "follow_retarget": Effect(EffectSignature(("parent", "child", "head", "base"), "retarget_receipt", "retarget_pull")),
    "follow_release_hold": Effect(EffectSignature(("pull", "label"), "label_receipt", "release_owned_hold")),
    "post_review": Effect(
        EffectSignature(("number", "event", "commit_id", "body"), "review_receipt", "publish_review", "review_head"),
        lambda forge, number, **inputs: forge.post_review(number, **inputs),
    ),
    "post": Effect(
        EffectSignature(("result", "publish", "max_body_chars"), "review_receipt", "publish_review", "review_head"),
        lambda forge, *args, **kwargs: forge.post_review(*args, **kwargs),
        """    def post(result, publish = None, max_body_chars = None):
        publications.append({"result": result, "publish": publish, "max_body_chars": max_body_chars})
""",
    ),
})

"""The forge, the clone and the runners a watch talks to, as in-memory fakes shared by its tests."""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from subprocess import CompletedProcess
from types import SimpleNamespace

from firestorm.plugins.forgejo import ForgejoError, PullRequest, Review
from firestorm.plugins.git import CheckoutError, Fetched, ResumeCheckout
from firestorm.runtime.paths import CHECKOUT_PIN, checkout_identity

NOW = datetime(2026, 11, 22, 12, tzinfo=timezone.utc)
TRUNK = "f" * 40


def sha(number: int) -> str:
    return f"{number:040x}"


def pull(number: int, **changes) -> PullRequest:
    base = PullRequest(
        number=number,
        title=f"fix: change {number}",
        body="Stack parent: trunk.",
        author="claude",
        state="open",
        draft=False,
        merged=False,
        head_sha=sha(number),
        head_ref=f"chits/{number}",
        head_repo="o/r",
        base_sha=TRUNK,
        base_ref="trunk",
        base_repo="o/r",
        labels=(),
        created_at=NOW - timedelta(hours=20),
        updated_at=NOW - timedelta(hours=19),
        html_url=f"https://forge/o/r/pulls/{number}",
    )
    return replace(base, **changes)


class FakeForgejo:
    def __init__(self, pulls: list[PullRequest]) -> None:
        self.pulls = {pr.number: pr for pr in pulls}
        self.posted: list[dict] = []
        self.login = "claude-reviewer"
        self.fail_post = False
        self.ci_states: dict[str, str] = {}
        self.status_posts: list[tuple[str, str, str, str, str | None]] = []
        self.statuses: dict[tuple[str, str], dict[str, str]] = {}
        #: Reviews by anyone else, by pull request.
        self.others: dict[int, list[Review]] = {}
        self.labelled: list[tuple[str, int, str]] = []
        self._label_ids: dict[str, int] = {}
        self._label_events: list[tuple[int, int, str, bool]] = []
        #: Branches by name and where they point; and what was merged, at which head.
        self.branches: dict[str, str] = {"trunk": TRUNK}
        self.protected_branches: set[str] = set()
        self.merged: list[tuple[int, str]] = []
        #: The repository's default merge style, and how many merges to refuse first.
        self.merge_style = "squash"
        self.refuse_merges = 0
        self.merge_styles: list[str] = []
        self.deleted_merge_branches: list[str] = []
        self.comments: list[tuple[int, str]] = []

    def whoami(self) -> str:
        return self.login

    def pull_paths(self, number: int) -> set[str]:
        return getattr(self, "changed_paths", {}).get(number, set())

    def open_pulls(self) -> list[PullRequest]:
        return [pr for pr in self.pulls.values() if pr.state == "open"]

    def pull(self, number: int) -> PullRequest:
        if number not in self.pulls:
            raise ForgejoError(f"GET pull #{number} -> 404", status=404)
        return self.pulls[number]

    def reviews(self, number: int) -> list[Review]:
        return self.others.get(number, []) + [
            Review(
                id=index + 1,
                user=self.login,
                state=post["event"],
                commit_id=post["commit_id"],
                dismissed=False,
                body=post["body"],
                submitted_at=NOW,
                html_url="",
            )
            for index, post in enumerate(self.posted)
            if post["pr"] == number
        ]

    def review(self, number: int, user: str, state: str, commit_id: str, body: str = "") -> None:
        """Someone else reviews a pull request."""
        reviews = self.others.setdefault(number, [])
        reviews.append(
            Review(
                id=1000 + len(reviews),
                user=user,
                state=state,
                commit_id=commit_id,
                dismissed=False,
                body=body,
                submitted_at=NOW,
                html_url="",
            )
        )

    def dismiss_review(self, number: int, review_id: int, *, reason: str) -> None:
        reviews = self.others[number]
        index = next(i for i, review in enumerate(reviews) if review.id == review_id)
        reviews[index] = replace(reviews[index], dismissed=True)

    def label_id(self, name: str) -> int:
        return self._label_ids.setdefault(name, len(self._label_ids) + 1)

    def label_events(self, number: int, label_id: int) -> list[tuple[int, str, bool]]:
        return [
            (event_id, login, added)
            for event_id, (pr, label, login, added) in enumerate(self._label_events, 1)
            if (pr, label) == (number, label_id)
        ]

    def add_label(self, number: int, name: str | int) -> None:
        if isinstance(name, int):
            name = next(label for label, label_id in self._label_ids.items() if label_id == name)
        self.labelled.append(("add", number, name))
        pr = self.pulls[number]
        if name not in pr.labels:
            self._label_events.append((number, self.label_id(name), self.login, True))
        self.pulls[number] = replace(pr, labels=tuple(sorted({*pr.labels, name})))

    def remove_label(self, number: int, name: str | int) -> None:
        if isinstance(name, int):
            name = next(label for label, label_id in self._label_ids.items() if label_id == name)
        self.labelled.append(("remove", number, name))
        pr = self.pulls[number]
        if name in pr.labels:
            self._label_events.append((number, self.label_id(name), self.login, False))
        self.pulls[number] = replace(pr, labels=tuple(label for label in pr.labels if label != name))

    def branch_head(self, name: str) -> str | None:
        return self.branches.get(name)

    def unprotected_branch_head(self, name: str) -> str | None:
        return None if name in self.protected_branches else self.branch_head(name)

    def create_branch(self, name: str, start: str) -> str:
        self.branches[name] = self.branches[start]
        return self.branches[name]

    def open_pull(self, *, head: str, base: str, title: str, body: str) -> PullRequest:
        number = max(self.pulls, default=1400) + 1
        self.pulls[number] = pull(
            number,
            head_ref=head,
            base_ref=base,
            title=title,
            body=body,
            author=self.login,
            head_sha=self.branches.get(head, sha(number)),
        )
        return self.pulls[number]

    def edit_pull(
        self, number: int, *, title: str | None = None, body: str | None = None, base: str | None = None
    ) -> PullRequest:
        changes = {key: value for key, value in (("title", title), ("body", body)) if value is not None}
        if base is not None:
            changes.update(base_ref=base, base_sha=self.branches[base])
        self.pulls[number] = replace(self.pulls[number], **changes)
        return self.pulls[number]

    def comment(self, number: int, body: str) -> None:
        self.comments.append((number, body))

    def close_pull(self, number: int) -> PullRequest:
        self.pulls[number] = replace(self.pulls[number], state="closed", closed_at=NOW)
        return self.pulls[number]

    def default_merge_style(self) -> str:
        return self.merge_style

    def merge(
        self, number: int, *, head_sha: str, message: str, style: str, delete_branch_after_merge: bool = False
    ) -> None:
        pr = self.pulls[number]
        self.merge_styles.append(style)
        if style != self.merge_style:
            raise ForgejoError(f"POST merge -> 405: {style} is not an allowed merge style for this repository")
        if self.refuse_merges:
            self.refuse_merges -= 1
            raise ForgejoError("POST merge -> 409: try again later")
        if pr.head_sha != head_sha:
            raise ForgejoError(f"POST merge -> 409: head moved from {head_sha}")
        self.merged.append((number, head_sha))
        if delete_branch_after_merge:
            self.deleted_merge_branches.append(pr.head_ref)
        self.pulls[number] = replace(
            pr, state="closed", merged=True, closed_at=NOW, merge_commit_sha=sha(number + 100_000)
        )

    def ci(self, sha: str) -> tuple[str, list[dict]]:
        state = self.ci_states.get(sha, "success")
        contexts = [] if state == "none" else [{"context": "test", "status": state, "target_url": ""}]
        contexts.extend(row for (head, _), row in self.statuses.items() if head == sha)
        # Keep explicitly scripted CI states (such as `running`) for other watches.
        return state, contexts

    def set_commit_status(
        self, sha: str, *, context: str, state: str, description: str, target_url: str | None = None
    ) -> None:
        self.status_posts.append((sha, context, state, description, target_url))
        self.statuses[sha, context] = {
            "context": context,
            "status": state,
            "description": description,
            "target_url": target_url or "",
        }

    def failed_job_log_tails(self, head_sha: str, run_numbers: tuple[int, ...]) -> list[dict]:
        return []

    def post_review(self, number: int, *, event: str, commit_id: str, body: str) -> Review:
        if self.fail_post:
            raise ForgejoError("POST reviews -> 502")
        self.posted.append({"pr": number, "event": event, "commit_id": commit_id, "body": body})
        return Review(
            id=len(self.posted),
            user=self.login,
            state=event,
            commit_id=commit_id,
            dismissed=False,
            body=body,
            submitted_at=NOW,
            html_url=f"https://forge/reviews/{len(self.posted)}",
        )


class FakeCheckout:
    def __init__(self, forgejo: FakeForgejo, root: Path) -> None:
        self.forgejo, self.root, self.prepared, self.dropped = forgejo, root, [], []
        self.repo = root / "repo.git"
        #: Branches fetched by name, and the trees checked out at a path.
        self.fetched: list[str] = []
        self.trees: list[tuple[Path, str]] = []
        #: Worktrees removed when the activation that used them ended.
        self.removed: list[Path] = []
        self.wips: dict[str, str] = {}
        #: Files at trunk's head, by path, for `show`.
        self.files: dict[str, str] = {}
        #: Commits known to descend from others: (ancestor, descendant). Anything else shares no history.
        self.descends: set[tuple[str, str]] = set()
        self.merge_checks: dict[tuple[str, str], bool | None] = {}

    def merges_cleanly(self, base_sha: str, head_sha: str) -> bool | None:
        return self.merge_checks.get(
            (base_sha, head_sha),
            next(
                (
                    pr.mergeable
                    for pr in self.forgejo.pulls.values()
                    if (pr.base_sha, pr.head_sha) == (base_sha, head_sha)
                ),
                None,
            ),
        )

    def pull_merges_cleanly(
        self, pr: int, base_ref: str, trusted_ref: str, *,
        base_sha: str, expected_head_sha: str, head_ref: str | None = None,
    ) -> bool | None:
        return self.merges_cleanly(base_sha, expected_head_sha)

    def fetch_pull_head(self, pr: int, *, head_ref: str | None = None, expected_head_sha: str | None = None) -> str:
        return self.forgejo.pulls[pr].head_sha

    def fetch(
        self, pr: int, base_ref: str, trusted_ref: str, *,
        head_ref: str | None = None, expected_head_sha: str | None = None,
    ) -> Fetched:
        current = self.forgejo.pulls[pr]
        return Fetched(head_sha=current.head_sha, base_sha=current.base_sha, trusted_sha=TRUNK, merge_base="e" * 40)

    def local_pull(self, head_sha: str, base_sha: str) -> Fetched | None:
        return Fetched(head_sha, base_sha, TRUNK, self.merge_base(head_sha, base_sha) or "e" * 40)

    def fork_point(self, fetched: Fetched, tips: set[str]) -> str:
        return next(
            (
                tip
                for tip in sorted(tips)
                if tip != fetched.merge_base and self.merge_base(tip, fetched.head_sha) == tip
            ),
            fetched.merge_base,
        )

    def merge_base(self, left: str, right: str) -> str | None:
        """As git answers: the common ancestor's full name, however abbreviated it was asked about."""
        if left == right:
            return left
        for older, newer in self.descends:
            if older.startswith(left) and newer.startswith(right) or older.startswith(right) and newer.startswith(left):
                return older
        return None

    def has_stable_ancestry(self) -> bool:
        return True

    def merge_bases(self, left: str, right: str) -> tuple[str, ...] | None:
        base = self.merge_base(left, right)
        return (base,) if base else None

    def review_patches_match(self, original: tuple[str, str], current: tuple[str, str]) -> bool:
        raise CheckoutError("synthetic commits have no patch objects")

    def prepare_slot(self, index: int, sha: str) -> Path:
        self.prepared.append((index, sha))
        return self.root / "slots" / str(index)

    def fetch_ref(self, ref: str) -> str:
        self.fetched.append(ref)
        return TRUNK

    def fetch_tracked(self, ref: str) -> str:
        return self.forgejo.branches[ref]

    def slot(self, index: int) -> Path:
        return self.root / "slots" / str(index)

    def wip_sha(self, ref: str) -> str | None:
        return self.wips.get(ref)

    def save_wip(self, _path: Path, _trunk_sha: str, ref: str) -> str | None:
        return self.wips.get(ref)

    def clear_wip(self, ref: str) -> None:
        self.wips.pop(ref, None)

    def remove_worktree(self, path: Path) -> None:
        self.removed.append(path)

    def checkout_session(self, path: Path, branch: str, sha: str, *, owned: tuple[str, ...] = ()) -> Path:
        path.mkdir(parents=True, exist_ok=True)
        self.trees.append((path, sha))
        self.checked_out_branch = branch
        return path

    def session_branch(self, _path: Path) -> str:
        return self.checked_out_branch

    def resume_checkout(self, path: Path) -> ResumeCheckout:
        sha = next(sha for tree, sha in reversed(self.trees) if tree == path)
        return ResumeCheckout(str(path), str(path / ".git"), (0, 0), (0, 0), self.session_branch(path), sha)

    def checkout_at(self, path: Path, sha: str) -> Path:
        path.mkdir(parents=True, exist_ok=True)
        self.trees.append((path, sha))
        return path

    def detached_head(self, path: Path) -> str:
        return next(sha for tree, sha in reversed(self.trees) if tree == path)

    def verify_detached_head(self, path: Path, sha: str) -> None:
        assert self.detached_head(path) == sha

    def remote_branch(self, name: str) -> str | None:
        return next((pr.head_sha for pr in self.forgejo.pulls.values() if pr.head_ref == name), None)

    def import_wip_once(self, source: Path, namespace: str) -> None:
        pass

    def drop_branch(self, name: str) -> None:
        self.dropped.append(name)

    def review_diff(self, old: str, new: str, option: str) -> CompletedProcess[str]:
        return CompletedProcess(option, 0, "", "")

    def review_doc(self, sha: str, path: str) -> str:
        return self.show(sha, path)

    def has_blob(self, sha: str, path: str) -> bool:
        return path in self.files

    def show(self, sha: str, path: str) -> str:
        if path not in self.files:
            raise CheckoutError(f"git show failed: fatal: path '{path}' does not exist in '{sha}'")
        return self.files[path]


class Runners:
    """The launcher and every runner's driver socket, as one in-memory fake."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.launched: list[dict] = []
        self.prompts: dict[str, str] = {}
        self.stopped: list[str] = []
        self.suspended: set[str] = set()
        self.interrupted: list[str] = []
        self.summaries: dict[str, dict] = {}
        #: Refuse a stop until the agent has settled, as a real runner does. Off by default.
        self.refuse_until_settled = False
        self.refused: list[str] = []
        #: Messages sent into a live session, by activation: (command id, text).
        self.messages: dict[str, list[tuple[str, str]]] = {}
        #: What the director attached to an activation's first prompt.
        self.attachments: dict[str, list[dict]] = {}

    def launch(self, **kwargs) -> SimpleNamespace:
        root = kwargs.get("worker_session_root")
        if root and root in self.summaries:
            # As the activation manager refuses to hand a live session to a second runner.
            raise ValueError("previous worker session is still running")
        self.launched.append(kwargs)
        self.summaries[kwargs["activation_id"]] = {
            "agent_phase": "running",
            "is_streaming": True,
            "last_sequence": 0,
            "last_compaction_sequence": 0,
            "budget": {"state": "within"},
            "read_only_head": None,
        }
        if kwargs.get("start_idle"):
            self.summaries[kwargs["activation_id"]].update(
                phase="running", agent_phase="idle", is_streaming=False, activation_started=True,
                initial_status="accepted", start_idle=True,
            )
        driver = self.root / "driver" / kwargs["activation_id"] / "driver.sock"
        if driver.with_name(CHECKOUT_PIN).is_file():
            self.summaries[kwargs["activation_id"]].update(
                phase="running", read_only_head=checkout_identity(kwargs["cwd"]),
            )
        return SimpleNamespace(driver_socket=driver)

    def pause_activation(self, activation_id: str) -> bool:
        if activation_id in self.summaries:
            self.suspended.add(activation_id)
        return True

    def resume_activation(self, activation_id: str) -> bool:
        self.suspended.discard(activation_id)
        return True

    def driver(self, socket: Path) -> "Runners.Client":
        return Runners.Client(self, socket.parent.name)

    def messenger(self, activation_id: str) -> "Runners.Client":
        return Runners.Client(self, activation_id)

    class Client:
        def __init__(self, runners: "Runners", activation_id: str) -> None:
            self.runners, self.activation_id = runners, activation_id

        async def summary(self) -> dict:
            if self.activation_id not in self.runners.summaries:
                raise ConnectionRefusedError("no runner")
            return self.runners.summaries[self.activation_id]

        async def snapshot(self) -> dict:
            return await self.summary()

        async def start_activation(
            self, *, activation_id, role, task_ref, task_revision, message, attachments=None
        ) -> dict:
            assert (
                role in ("critic", "mender", "supervisor", "watchdog", "implementer", "search")
                and task_revision is None
            )
            self.runners.prompts[activation_id] = message
            if attachments:
                self.runners.attachments[activation_id] = attachments
            return {"status": "accepted"}

        async def send_message(self, command_id: str, message: str, attachments=None) -> dict:
            if self.activation_id not in self.runners.summaries:
                raise ConnectionRefusedError("no runner")
            self.runners.messages.setdefault(self.activation_id, []).append((command_id, message))
            return {"status": "accepted"}

        async def send_notice(
            self,
            command_id: str,
            message: str,
            *,
            expected_compaction_sequence: int | None = None,
            compaction_context: str | None = None,
        ) -> dict:
            summary = self.runners.summaries.get(self.activation_id, {})
            if expected_compaction_sequence is not None and expected_compaction_sequence != summary.get(
                "last_compaction_sequence"
            ):
                return {"status": "compaction_changed"}
            return await self.send_message(command_id, message)

        async def interrupt_activation(self, *, activation_id, outcome, role, task_ref, task_revision) -> dict:
            launch = next(row for row in self.runners.launched if row["activation_id"] == activation_id)
            assert self.activation_id == activation_id and outcome == "cancelled"
            assert launch["role"] == role and launch["task_ref"] == task_ref and task_revision is None
            self.runners.interrupted.append(activation_id)
            self.runners.summaries[activation_id].update(agent_phase="settled", is_streaming=False)
            return {"status": "confirmed"}

        async def initial_status(self) -> dict:
            fallback = "accepted" if self.activation_id in self.runners.prompts else "absent"
            summary = self.runners.summaries.get(self.activation_id, {})
            return {"status": "absent" if summary.get("start_idle") else summary.get("initial_status", fallback)}

        async def stop_after_settled(
            self, activation_id: str, *, hibernate_at: int | None = None, finish_handback: bool = False,
            reload_at: int | None = None,
        ) -> dict:
            if activation_id not in self.runners.summaries:
                raise ConnectionRefusedError("no runner")
            summary = self.runners.summaries[activation_id]
            if self.runners.refuse_until_settled and summary["agent_phase"] != "settled":
                # As a real runner does while the agent is still finishing its turn.
                self.runners.refused.append(activation_id)
                raise RuntimeError("Pi turn is not settled")
            if hibernate_at is not None:
                assert summary["agent_phase"] == "settled" and summary["settled_sequence"] == hibernate_at
                if summary.get("settled_model_error_sequence") and not finish_handback:
                    raise RuntimeError("Pi model turn failed; cannot hibernate")
            if reload_at is not None:
                assert reload_at == summary["settled_sequence"]
                assert not summary.get("is_streaming")
            driver = self.runners.root / "driver" / activation_id
            driver.mkdir(parents=True, exist_ok=True)
            prefix = "stop" if hibernate_at is None else "hibernate"
            (driver / "exit.json").write_text(
                json.dumps({"activation_id": activation_id, "stop_command_id": f"{prefix}:{activation_id}"})
            )
            self.runners.stopped.append(activation_id)
            del self.runners.summaries[activation_id]
            return {"status": "accepted"}

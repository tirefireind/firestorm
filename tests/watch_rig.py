"""The forge, the clone and the runners a watch talks to, as in-memory fakes shared by its tests."""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

from firestorm.watch.checkout import CheckoutError, Fetched
from firestorm.watch.forgejo import ForgejoError, PullRequest, Review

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
        #: Reviews by anyone else, by pull request.
        self.others: dict[int, list[Review]] = {}
        self.labelled: list[tuple[str, int, str]] = []
        #: Branches by name and where they point; and what was merged, at which head.
        self.branches: dict[str, str] = {"trunk": TRUNK}
        self.merged: list[tuple[int, str]] = []
        #: The repository's default merge style, and how many merges to refuse first.
        self.merge_style = "squash"
        self.refuse_merges = 0
        self.merge_styles: list[str] = []
        self.comments: list[tuple[int, str]] = []

    def whoami(self) -> str:
        return self.login

    def pull_paths(self, number: int) -> set[str]:
        return getattr(self, "changed_paths", {}).get(number, set())

    def open_pulls(self) -> list[PullRequest]:
        return [pr for pr in self.pulls.values() if pr.state == "open"]

    def pull(self, number: int) -> PullRequest:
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

    def add_label(self, number: int, name: str) -> None:
        self.labelled.append(("add", number, name))
        pr = self.pulls[number]
        self.pulls[number] = replace(pr, labels=tuple(sorted({*pr.labels, name})))

    def remove_label(self, number: int, name: str) -> None:
        self.labelled.append(("remove", number, name))
        pr = self.pulls[number]
        self.pulls[number] = replace(pr, labels=tuple(label for label in pr.labels if label != name))

    def branch_head(self, name: str) -> str | None:
        return self.branches.get(name)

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

    def merge(self, number: int, *, head_sha: str, message: str, style: str) -> None:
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
        self.pulls[number] = replace(pr, state="closed", merged=True, closed_at=NOW)

    def ci(self, sha: str) -> tuple[str, list[dict]]:
        state = self.ci_states.get(sha, "success")
        return state, [] if state == "none" else [{"context": "test", "status": state, "target_url": ""}]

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

    def pull_merges_cleanly(self, pr: PullRequest, trusted_ref: str) -> bool | None:
        return self.merges_cleanly(pr.base_sha, pr.head_sha)

    def fetch(self, pr: int, base_ref: str, trusted_ref: str) -> Fetched:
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

    def checkout_session(self, path: Path, branch: str, sha: str) -> Path:
        path.mkdir(parents=True, exist_ok=True)
        self.trees.append((path, sha))
        return path

    def checkout_at(self, path: Path, sha: str) -> Path:
        self.trees.append((path, sha))
        return path

    def remote_branch(self, name: str) -> str | None:
        return next((pr.head_sha for pr in self.forgejo.pulls.values() if pr.head_ref == name), None)

    def drop_branch(self, name: str) -> None:
        self.dropped.append(name)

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
            "budget": {"state": "within"},
        }
        return SimpleNamespace(driver_socket=self.root / "driver" / kwargs["activation_id"] / "driver.sock")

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

        async def start_activation(self, *, activation_id, role, task_ref, task_revision, message) -> dict:
            assert (
                role in ("critic", "mender", "supervisor", "watchdog", "implementer", "search")
                and task_revision is None
            )
            self.runners.prompts[activation_id] = message
            return {"status": "accepted"}

        async def send_message(self, command_id: str, message: str, attachments=None) -> dict:
            if self.activation_id not in self.runners.summaries:
                raise ConnectionRefusedError("no runner")
            self.runners.messages.setdefault(self.activation_id, []).append((command_id, message))
            return {"status": "accepted"}

        async def send_notice(self, command_id: str, message: str) -> dict:
            return await self.send_message(command_id, message)

        async def interrupt_activation(self, *, activation_id, outcome, role, task_ref, task_revision) -> dict:
            launch = next(row for row in self.runners.launched if row["activation_id"] == activation_id)
            assert self.activation_id == activation_id and outcome == "cancelled"
            assert launch["role"] == role and launch["task_ref"] == task_ref and task_revision is None
            self.runners.interrupted.append(activation_id)
            self.runners.summaries[activation_id].update(agent_phase="settled", is_streaming=False)
            return {"status": "confirmed"}

        async def stop_after_settled(self, activation_id: str) -> dict:
            if activation_id not in self.runners.summaries:
                raise ConnectionRefusedError("no runner")
            summary = self.runners.summaries[activation_id]
            if self.runners.refuse_until_settled and summary["agent_phase"] != "settled":
                # As a real runner does while the agent is still finishing its turn.
                self.runners.refused.append(activation_id)
                raise RuntimeError("Pi turn is not settled")
            self.runners.stopped.append(activation_id)
            del self.runners.summaries[activation_id]
            return {"status": "accepted"}

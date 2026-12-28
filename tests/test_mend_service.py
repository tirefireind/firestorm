"""A mending watch reads midden's flake spans, starts a mender at trunk head, and believes the forge."""

from __future__ import annotations

import asyncio
import json
import shutil
from dataclasses import replace
from datetime import datetime, timedelta
from pathlib import Path

import pytest
from job_fixtures import mend_graph, seed_graph_job
from test_watch_service import Rig as ReviewRig
from test_watch_service import chart as review_chart
from watch_rig import NOW, TRUNK, FakeCheckout, FakeForgejo, Runners, pull

from firestorm.bundles.personas import default_actor_profile
from firestorm.driver.main import _source_jobs
from firestorm.driver.scheduler import DispatchStore
from firestorm.plugins.agent import profile_for
from firestorm.plugins.forgejo import ForgejoError
from firestorm.plugins.git import CheckoutError, Fetched, GitRebase, ReviewCheckout, merge_sinbin
from firestorm.plugins.midden import MiddenError, Span
from firestorm.statechart import StateChart
from firestorm.store import Store
from firestorm.watch import commands
from firestorm.watch.cases import read_packet, read_watch_status
from firestorm.watch.mend import PLAN_CONTINUATION_PROMPT, PLAN_PHASE_PREFIX, PREWALK_CONTINUATION_PROMPT
from firestorm.watch.pull_checkout import pull_merges_cleanly
from firestorm.watch.scheduler import Scheduler
from firestorm.watch.service import WatchService

OPTIONS = dict(
    midden="https://midden",
    midden_credential="env:MIDDEN",
    forge="https://forge",
    repo="o/r",
    clone="ssh://forge/o/r.git",
    login="claude",
    credential="env:AUTHOR",
    role="mender",
    repair={"branch_prefix": "bot/flake-"},
)
DOCK, CLOCK, ROLL = (
    "//packages/clients/player/game:test_dock_jitter",
    "//tools/wall_clock:repository_wall_clock_gate",
    "//packages/sim:eva_roll_timing_test",
)


def span(number: int, label: str, **changes) -> Span:
    base = Span(
        id=number,
        label=label,
        open_sha=f"{number:040x}",
        opened_at=NOW - timedelta(days=2),
        opened_by="midden-ci",
        active=True,
        reason="TESTS_FAILED on trunk; absorbed, untriaged",
        absorbed={"sha": f"{number:040x}", "status": "TESTS_FAILED", "run_url": f"https://forge/runs/{number}"},
    )
    return replace(base, **changes)


def chart(**options) -> str:
    """A mending graph workflow, its source declared for the test midden and forge."""
    call = 'source("flakes", "midden_flake_spans", "Flake spans in effect", %s)\n' % ", ".join(
        f"{key} = {value!r}"
        for key, value in {**OPTIONS, **options, "repair": {**OPTIONS["repair"], **options.get("repair", {})}}.items()
    )
    return mend_graph(call)


class FakeMidden:
    """Midden as a mending watch reads it. It has no way to write a span, as the real client has none."""

    def __init__(self, spans: list[Span]) -> None:
        self.spans = {item.id: item for item in spans}
        self.signals: dict[str, dict] = {}
        self.asked: list[str] = []
        self.down = False

    def open_spans(self, rev: str) -> tuple[str, list[Span]]:
        self.asked.append(rev)
        if self.down:
            raise MiddenError("GET /spans -> 502")
        return TRUNK, sorted(self.spans.values(), key=lambda item: item.id)

    def signal(self, rev: str, label: str) -> dict | None:
        if self.down:
            raise MiddenError("GET /nearest -> 502")
        value = self.signals.get(label)
        return {"sha": "d" * 40, "distance": 3, "value": value} if value else None

    def commit_url(self, sha: str) -> str:
        return f"https://midden/ui/tirefire/o/r/commits/{sha}"


class Rig:
    """A mending job as the dispatcher runs one: nothing is configured but its workflow."""

    def __init__(self, tmp_path: Path, spans: list[Span], **options) -> None:
        self.web = Store(tmp_path / "web.sqlite3")
        self.dispatch = DispatchStore(tmp_path / "dispatch.sqlite3")
        self.forgejo = FakeForgejo([])
        self.forgejo.login = "claude"
        self.midden = FakeMidden(spans)
        self.checkout = FakeCheckout(self.forgejo, tmp_path)
        self.runners = Runners(tmp_path)
        self.tokens: list[tuple[str, str]] = []
        # Revision 1 is the job's baseline graph; revision 2 is the one each test saves.
        seed_graph_job(self.web, "cl-mend", "Mend", "midden:o/r", chart())
        self.save(**options)
        self.service = WatchService(
            "cl-mend",
            store=self.dispatch.watches,
            web_store=self.web,
            manager=self.runners,
            instance_root=tmp_path,
            environ={"AUTHOR": "author-secret", "MIDDEN": "midden-secret"},
            forge=lambda _config, token: self._client("forge", token, self.forgejo),
            midden=lambda _config, token: self._client("midden", token, self.midden),
            checkout=lambda _config, _root: self.checkout,
            driver=self.runners.driver,
            runner_ready_timeout=1,
        )
        self.tmp_path = tmp_path

    def _client(self, name: str, token: str, client):
        self.tokens.append((name, token))
        return client

    def save(self, **options) -> int:
        current = self.web.graph_bundle("cl-mend")
        return self.web.add_graph_bundle(
            "cl-mend",
            expected_revision=current.revision,
            source=chart(**options),
            actor_refs=current.actor_refs,
            note="test midden",
        )["graph_revision"]

    def tick(self, after: float = 0) -> dict:
        return asyncio.run(self.service.run_once(now=NOW + timedelta(seconds=after)))

    def sweep(self, after: float) -> dict:
        """Ask for a sweep instead of waiting out the interval."""
        self.web.submit_watch_trigger("cl-mend", source="test")
        return self.tick(after)

    def submit(self, activation_id: str, outcome: str = "pull_request", **changes) -> dict:
        fields = {
            "span": int(activation_id.split("-")[1]),
            "outcome": outcome,
            "summary": "The dock timer was read before it was armed.",
            "root_cause": "The test polled a timer the scene arms one frame later.",
            "evidence": ["bazel test //x:y --runs_per_test=20 -> 3 of 20 failed before, 0 of 20 after"],
        }
        return self.web.record_repair(
            command_id=f"tool-{activation_id}", activation_id=activation_id, **{**fields, **changes}
        )

    def open_pull(self, number: int, head_ref: str, **changes) -> None:
        self.forgejo.pulls[number] = pull(number, head_ref=head_ref, author="claude", **changes)

    def turns(self) -> dict[int, tuple[str, str]]:
        return {row["span"]: (row["turn"], row["reason"]) for row in self.dispatch.watches.status("cl-mend")["spans"]}

    def cases(self) -> dict[str, dict]:
        return {row["activation_id"]: row for row in self.dispatch.watches.status("cl-mend")["repairs"]}

    def last_error(self) -> str | None:
        return read_watch_status(self.tmp_path / "dispatch.sqlite3", "cl-mend")["watch"]["last_error"]


@pytest.mark.parametrize(
    ("failure", "detail"),
    [
        ({"startup_error": "Pi did not open the selected saved transcript"},
         "Pi did not open the selected saved transcript"),
        ({"pi_returncode": 2}, "Pi exited with code 2"),
    ],
)
def test_launch_reports_failure_marker_without_waiting_for_driver_socket(tmp_path, monkeypatch, failure, detail):
    rig = Rig(tmp_path, [])
    assert rig.service.refresh(NOW) is None
    rig.service.runner_ready_timeout = 30
    launch = rig.runners.launch

    def crashing_runner(**kwargs):
        activation = launch(**kwargs)
        activation_id = kwargs["activation_id"]
        rig.runners.summaries.pop(activation_id)  # the socket never binds
        marker = activation.driver_socket.with_name("failure.json")
        marker.parent.mkdir(parents=True, exist_ok=True)
        # Publish after the first connection attempt, while readiness is polling.
        asyncio.get_running_loop().call_soon(marker.write_text, json.dumps({"activation_id": activation_id, **failure}))
        return activation

    monkeypatch.setattr(rig.runners, "launch", crashing_runner)

    async def exercise():
        return await asyncio.wait_for(
            rig.service.launch(
                activation_id="failed-start", task_ref="span:1", tasking="Test startup failure",
                worktree=tmp_path, context={}, record=lambda **_: None, forge=None, now=NOW,
                prompt_override="Never sent",
            ),
            timeout=3,
        )

    assert asyncio.run(exercise()) == f"launch failed: runner failed during startup: {detail}"
    assert "failed-start" not in rig.runners.prompts


def test_restack_uses_the_nearest_recorded_ancestor_and_keeps_only_the_pr_net_changes(tmp_path: Path) -> None:
    checkout = ReviewCheckout(tmp_path, "")
    checkout.repo.mkdir()
    git = GitRebase(checkout.repo, {"name": "Test", "email": "test@example.invalid"})
    git.run("init", "-q", "-b", "trunk")

    def update(name: str, value: str) -> str:
        (checkout.repo / name).write_text(value)
        git.run("add", "--", name)
        git.run("commit", "-qm", name)
        return git.run("rev-parse", "HEAD").strip()

    common = update("shared", "trunk\n")
    git.run("switch", "-qc", "old-working")
    earlier = update("shared", "past stack\n")
    git.run("switch", "-qc", "task")
    update("contribution", "task only\n")
    git.run("switch", "-q", "old-working")
    fork = update("prerequisite", "past only\n")
    git.run("switch", "-q", "task")
    git.run("merge", "--no-edit", "--no-ff", "old-working")
    head = git.run("rev-parse", "HEAD").strip()
    git.run("switch", "-q", "trunk")
    base = update("shared", "new stack\n")
    observed = checkout.local_pull(head, base)
    assert observed is not None and observed.merge_base == common
    assert checkout.fork_point(observed, {earlier, fork, base, "f" * 40}) == fork

    git.run("checkout", "--detach", head)
    fetched = Fetched(head, base, base, common, fork)
    assert git.prepare(fetched, ()) == [] and git.net_tree
    candidate = git.candidate(fetched)
    assert candidate is not None and git.paths(f"{base}..{candidate}") == {"contribution"}
    assert git.patch_equivalent(fetched, candidate, ())
    assert checkout.review_patches_match((fork, head), (base, candidate))
    assert not checkout.review_patches_match((common, head), (base, candidate))
    assert (checkout.repo / "shared").read_text() == "new stack\n"
    assert not (checkout.repo / "prerequisite").exists()

    git.run("switch", "-q", "trunk")
    absorbed = update("contribution", "task only\n")
    git.run("checkout", "--detach", head)
    fetched = Fetched(head, absorbed, absorbed, common, fork)
    assert git.prepare(fetched, ()) == []
    assert git.candidate(fetched) is None


def test_merge_tree_uses_exact_commits_in_the_mirror(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    source = tmp_path / "source"
    source.mkdir()
    git = GitRebase(source, {"name": "Test", "email": "test@example.invalid"})
    git.run("init", "-q", "-b", "trunk")

    def commit(path: str, content: str) -> str:
        (source / path).write_text(content)
        git.run("add", path)
        git.run("commit", "-qm", content)
        return git.run("rev-parse", "HEAD").strip()

    origin = commit("shared", "original\n")
    checkout = ReviewCheckout(tmp_path / "mirror", str(source))
    checkout.ensure_clone()
    git.run("switch", "-qc", "feature")
    head = commit("shared", "feature\n")
    git.run("update-ref", "refs/pull/1501/head", origin)  # The API sees the new head but the pull ref is stale.
    git.run("switch", "-q", "trunk")
    clean_base = commit("sibling", "already landed\n")
    request = pull(1501, head_ref="feature", base_sha=clean_base, head_sha=head, mergeable=False)
    assert checkout.merges_cleanly(clean_base, head) is None
    assert pull_merges_cleanly(checkout, request, "trunk") is True

    original_git = checkout._git_process
    monkeypatch.setattr(
        checkout,
        "_git_process",
        lambda command, *args, **kwargs: (
            pytest.fail(command) if command == "merge-tree" else original_git(command, *args, **kwargs)
        ),
    )
    assert pull_merges_cleanly(checkout, request, "trunk") is True
    monkeypatch.setattr(checkout, "_git_process", original_git)

    assert git.run("merge-base", origin, clean_base).strip() == origin
    conflict_base = commit("shared", "different work\n")
    branch = replace(request, base_sha=conflict_base)
    assert pull_merges_cleanly(checkout, branch, "trunk") is False
    assert checkout.merges_cleanly(clean_base, head) is True


def test_restack_applies_a_linear_prs_net_changes_when_an_intermediate_commit_conflicts(tmp_path: Path) -> None:
    git = GitRebase(tmp_path, {"name": "Test", "email": "test@example.invalid"})
    git.run("init", "-q", "-b", "trunk")

    def update(content: str) -> str:
        (tmp_path / "shared").write_text(content)
        git.run("add", ".")
        git.run("commit", "-qm", "update")
        return git.run("rev-parse", "HEAD").strip()

    common = update("original\n")
    git.run("switch", "-qc", "task")
    update("intermediate\n")
    (tmp_path / "contribution").write_text("task only\n")
    head = update("original\n")
    git.run("switch", "-q", "trunk")
    base = update("new base\n")
    git.run("checkout", "--detach", head)

    fetched = Fetched(head, base, base, common)
    assert git.prepare(fetched, ()) == [] and git.net_tree
    assert git.candidate(fetched) is not None
    assert git.paths(f"{base}..HEAD") == {"contribution"}


def test_git_rebase_combines_ledger_tightening_without_a_model(tmp_path: Path) -> None:
    path = tmp_path / "ledger.sinbin"
    header = "# REMOVE-ONLY.\n"
    git = GitRebase(tmp_path, {"name": "Test", "email": "test@example.invalid"})
    git.run("init", "-q", "-b", "trunk")
    git.run("config", "user.name", "Test")
    git.run("config", "user.email", "test@example.invalid")

    def commit(content: str) -> str:
        path.write_text(content)
        git.run("add", path.name)
        git.run("commit", "-qm", "Update ledger")
        return git.run("rev-parse", "HEAD").strip()

    common = commit(header + "3 a\n2 b\n1 c\n")
    git.run("switch", "-qc", "pr")
    head = commit(header + "2 a\n2 b\n1 c\n")
    git.run("switch", "-q", "trunk")
    base = commit(header + "1 a\n1 c\n")
    git.run("switch", "-q", "--detach", head)
    # Preserve a second change in the PR so that tightening already in the new
    # base doesn't leave an empty first commit.
    path.write_text(header + "2 a\n2 b\n")
    git.run("add", path.name)
    git.run("commit", "--amend", "-qm", "Tighten ledger")
    head = git.run("rev-parse", "HEAD").strip()
    fetched = Fetched(head, base, base, common)
    assert not git.prepare(fetched, (path.name,))
    assert git.candidate(fetched) != head
    assert path.read_text() == header + "1 a\n"
    assert git.patch_equivalent(fetched, git.candidate(fetched), (path.name,))
    assert merge_sinbin(header + "1 a\n", header + "2 a\n", header) is None
    assert merge_sinbin(header + "1 a\n", header + "1 a\n1 new\n", header) is None


def test_git_rebase_combines_plain_remove_only_inventories(tmp_path: Path) -> None:
    git = GitRebase(tmp_path, {"name": "Test", "email": "test@example.invalid"})
    git.run("init", "-q", "-b", "trunk")
    git.run("config", "user.name", "Test")
    git.run("config", "user.email", "test@example.invalid")
    path = tmp_path / "tools/godot/state/fields.txt"
    path.parent.mkdir(parents=True)

    def commit(contents: str) -> str:
        path.write_text(contents)
        git.run("add", str(path))
        git.run("commit", "-qm", "Edit inventory")
        return git.run("rev-parse", "HEAD").strip()

    common = commit("old_field\nnew_field\nkeep_field\n")
    git.run("switch", "-qc", "pr")
    head = commit("new_field\nkeep_field\n")
    git.run("switch", "-q", "trunk")
    base = commit("old_field\nkeep_field\n")
    git.run("switch", "-q", "--detach", head)
    fetched = Fetched(head, base, base, common)
    assert git.prepare(fetched, ()) == []
    assert path.read_text() == "keep_field\n"
    assert git.candidate(fetched)

    build = path.with_name("BUILD.bazel")
    ledger = tmp_path / "other.sinbin"
    build.write_text('filegroup(name = "inventory")\n')
    ledger.write_text("# REMOVE-ONLY\n")
    git.run("add", ".")
    git.run("commit", "--amend", "--no-edit")
    assert git.candidate(fetched, (ledger.name,))
    with pytest.raises(CheckoutError, match="outside the original PR"):
        git.candidate(fetched)


@pytest.mark.skipif(shutil.which("bwrap") is None, reason="rebase helpers require bubblewrap")
def test_git_rebase_uses_the_base_checkout_tools_and_stages_only_clean_results(tmp_path: Path) -> None:
    tree = tmp_path / "checkout"
    tree.mkdir()
    cache = tmp_path / "cache"
    git = GitRebase(tree, {"name": "Test", "email": "test@example.invalid"}, cache_root=cache)
    git.run("init", "-q", "-b", "trunk")
    git.run("config", "user.name", "Test")
    git.run("config", "user.email", "test@example.invalid")
    tools = tree / "bin"
    tools.mkdir()
    merger = tools / "mergiraf"
    merger.write_text(
        '#!/bin/sh\ntest "$1" = solve && test "$2" = --stdout || exit 2\n'
        'case "$4" in *.rs) printf "const BOTH: u32 = 3;\\n";; '
        '*) printf "<<<<<<< unresolved\\n";; esac\n'
    )
    gazelle = tools / "gazelle-rust"
    gazelle.write_text(
        '#!/bin/sh\ntest "$1" = update && test "$2" = -mode=print || exit 2\n'
        """printf 'rust_library(name = "both")\\n'\n"""
    )
    for tool in (merger, gazelle):
        tool.chmod(0o755)
    package = tree / "space"
    package.mkdir()
    (package / "Cargo.toml").write_text("[package]\nname = 'part'\n")
    source, build = package / "lib.rs", package / "BUILD.bazel"

    def commit(suffix: str) -> str:
        source.write_text(f"const {suffix}: u32 = 1;\n")
        build.write_text(f'rust_library(name = "{suffix.lower()}")\n')
        git.run("add", ".")
        git.run("commit", "-qm", suffix)
        return git.run("rev-parse", "HEAD").strip()

    common = commit("START")
    git.run("switch", "-qc", "pr")
    head = commit("LEFT")
    git.run("switch", "-q", "trunk")
    base = commit("RIGHT")
    git.run("switch", "-q", "--detach", head)
    fetched = Fetched(head, base, base, common)
    assert not git.prepare(fetched, ())
    assert git.candidate(fetched) != head
    assert "const BOTH" in source.read_text()
    assert 'name = "both"' in build.read_text()
    assert (cache / "dotslash").is_dir()
    assert not git.patch_equivalent(fetched, git.candidate(fetched), ())


def test_git_patch_equivalence_keeps_whitespace_and_ignores_line_offsets(tmp_path: Path) -> None:
    git = GitRebase(tmp_path, {"name": "Test", "email": "test@example.invalid"})
    git.run("init", "-q", "-b", "trunk")
    git.run("config", "user.name", "Test")
    git.run("config", "user.email", "test@example.invalid")
    code = tmp_path / "work.py"

    def commit(text, *args):
        code.write_text(text)
        git.run("add", "work.py")
        git.run("commit", "-qm", "Change", *args)
        return git.run("rev-parse", "HEAD").strip()

    common = commit("a = 1\nb = 2\nc = 3\nd = 4\ne = 5\n")
    git.run("switch", "-qc", "repair")
    head = commit("a = 1\nb = 2\nc = 3\nd = 4\ne = 6\n")
    git.run("switch", "-q", "trunk")
    base = commit("# New header\na = 1\nb = 2\nc = 3\nd = 4\ne = 5\n")
    git.run("switch", "-q", "--detach", head)
    fetched = Fetched(head, base, base, common)
    assert git.prepare(fetched, ()) == []
    assert git.patch_equivalent(fetched, git.candidate(fetched), ())
    changed = commit(code.read_text().replace("e = 6", "e  = 6"), "--amend")
    assert not git.patch_equivalent(fetched, changed, ())


def test_equivalent_rebase_edges_are_transitive_and_bound_to_the_same_repository(tmp_path: Path) -> None:
    store = DispatchStore(tmp_path / "dispatch.sqlite3").watches
    old, middle, head, other = ("a" * 40, "b" * 40, "c" * 40, "d" * 40)
    repo = "https://forge.example/contact-light/source"
    for watch, previous, current, equivalent, repository in (
        ("sv-first", old, middle, True, repo),
        ("sv-second", middle, head, True, repo),
        ("sv-other", other, head, True, repo + "-fork"),
        ("sv-unverified", other, middle, False, repo),
    ):
        store.ensure(watch)
        key = dict(watch_id=watch, pr=1301, head_sha=previous, base_sha=TRUNK)
        store.q.remember_rebase(**key, span=1, updated_at=NOW.isoformat())
        store.q.finish_rebase(**key, state="published", detail="pushed", updated_at=NOW.isoformat(), activation_id=None)
        store.q.record_rebase_publication(
            **key, repo_key=repository, new_head_sha=current, patch_equivalent=int(equivalent)
        )
    assert store.equivalent_heads(repo, 1301, head) == {old, middle}
    assert store.equivalent_heads(repo, 1302, head) == set()


def test_automatic_rebase_hands_off_once_and_rechecks_base_before_publication(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rig = Rig(tmp_path, [span(41, DOCK)], rebase={"automatic": True})
    rig.open_pull(1501, "bot/flake-41-test_dock_jitter", mergeable=False, base_sha=TRUNK)
    monkeypatch.setattr(GitRebase, "prepare", lambda *_: ["code.py"])
    rig.tick()
    [launch] = rig.runners.launched
    aid = launch["activation_id"]
    settings = launch["model_config"]
    assert (settings["provider"], settings["model"], settings["thinking"]) == ("openai", "gpt-6.1-terra", "high")
    assert "worker_pi_session_id" not in launch
    assert launch["forge_file"] is None and "code.py" in rig.runners.prompts[aid]
    assert rig.dispatch.watches.status("cl-mend")["rebases"][0]["state"] == "running"
    rig.sweep(1)
    assert len(rig.runners.launched) == 1

    monkeypatch.setattr(GitRebase, "candidate", lambda *_: "b" * 40)
    monkeypatch.setattr(
        GitRebase,
        "run",
        lambda _self, op, *_args, **_kw: (
            "e" * 40 if op == "merge-base" else pytest.fail("stale rebase attempted a push")
        ),
    )
    rig.forgejo.branches["trunk"] = "d" * 40
    rig.submit(aid, pr=1501, summary="Resolver diagnostic with a scratch credential")
    rig.sweep(2)
    [collect] = [
        row for row in rig.dispatch.watches.q.replay_decision_observations(since=NOW.isoformat()) if row.phase == "collect"
    ]
    receipt = json.loads(collect.observation_json)
    assert receipt["facts"] == {"stage": "collect", "candidate": True, "detail": ""}
    assert "scratch credential" not in collect.observation_json
    assert receipt["outcome"] == {"result": "publish", "effects": ["publish"]}
    status = rig.dispatch.watches.status("cl-mend")
    assert status["rebases"][0]["state"] == "escalated"
    assert "head or base moved" in status["rebases"][0]["detail"]
    assert next(case for case in status["repairs"] if case["activation_id"] == aid)["state"] == "no_change"


def test_forgejo_checking_does_not_rebase_or_start_a_conflict_followup(tmp_path: Path) -> None:
    rig = Rig(tmp_path, [span(41, DOCK)], rebase={"automatic": True})
    rig.open_pull(1501, "bot/flake-41-test_dock_jitter", mergeable=False, base_sha=TRUNK)
    pr = rig.forgejo.pulls[1501]
    rig.checkout.merge_checks[pr.base_sha, pr.head_sha] = True
    assert rig.tick()["sweep"]["dispatched"] == []
    assert rig.dispatch.watches.status("cl-mend")["rebases"] == []
    assert not rig.runners.launched


def test_a_queued_automatic_rebase_rechecks_git_before_touching_a_slot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    rig = Rig(tmp_path, [span(41, DOCK)], rebase={"automatic": True})
    rig.open_pull(1501, "bot/flake-41-test_dock_jitter", mergeable=False, base_sha=TRUNK)
    pr = rig.forgejo.pulls[1501]
    rig.checkout.merge_checks[pr.base_sha, pr.head_sha] = True
    rig.dispatch.watches.q.remember_rebase(
        watch_id="cl-mend",
        span=41,
        pr=pr.number,
        head_sha=pr.head_sha,
        base_sha=pr.base_sha,
        updated_at=NOW.isoformat(),
    )
    monkeypatch.setattr(GitRebase, "prepare", lambda *_: pytest.fail("clean automatic restack reached a worktree"))
    rig.tick()
    [row] = rig.dispatch.watches.status("cl-mend")["rebases"]
    assert row["state"] == "current"
    assert row["detail"] == "branch merges cleanly with its base"
    assert not rig.runners.launched


@pytest.mark.parametrize("active", [True, None])
def test_mend_sweep_persists_passed_and_closed_scope_checks(tmp_path: Path, active) -> None:
    rig = Rig(tmp_path, [span(41, DOCK, active=active)])
    assert rig.tick()["sweep"]["error"] is None
    rows = rig.dispatch.watches.q.replay_decision_observations(since=NOW.isoformat()).fetchall()
    gates = [row for row in rows if row.phase == "scope"]
    assert len(gates) == 1
    observation = json.loads(gates[0].observation_json)
    assert observation["facts"]["scope_only"] is True
    assert observation["decision_slot"] == "turn"
    if active:
        assert observation["outcome"]["action"] == "observe"
        assert any(row.phase == "settled" for row in rows)
    else:
        assert observation["outcome"]["turn"] == "out_of_scope"
        assert len(rows) == 1  # The same gate isn't recorded again as a full turn.


def test_a_sweep_starts_one_mender_at_trunk_head_for_the_oldest_span_that_is_its_turn(tmp_path: Path) -> None:
    rig = Rig(tmp_path, [span(41, DOCK), span(14, CLOCK), span(52, ROLL, active=None)])
    rig.midden.signals[CLOCK] = {"passes": 31, "fails": 4, "timeouts": 3, "timing_dependent": True}
    result = rig.tick()
    assert (result["sweep"]["reason"], result["sweep"]["open"]) == ("startup", 3)
    # Midden is asked about the trusted branch, and both tokens went only where they belong.
    assert rig.midden.asked == ["trunk"]
    assert rig.tokens == [("forge", "author-secret"), ("midden", "midden-secret")]
    [activation_id] = result["sweep"]["dispatched"]
    assert activation_id.startswith("mn") and activation_id.endswith(f"-14-{TRUNK[:10]}-1")
    assert rig.turns() == {
        14: ("mender", "repair started in slot 0"),
        41: ("mender", "ready for repair; waiting for a free slot"),
        52: ("out_of_scope", "midden cannot tell whether this span is in effect"),
    }
    # The slot was put at trunk's head, and a branch an earlier attempt left was cleared.
    assert rig.checkout.prepared == [(0, TRUNK)]
    assert rig.checkout.dropped == ["bot/flake-14-repository-wall-clock-gate"]
    launch = rig.runners.launched[0]
    assert (launch["role"], launch["task_ref"], launch["cwd"].name) == ("mender", f"span:14@{TRUNK}", "0")
    actor = {**default_actor_profile("mender").config, "tool_timeouts": {"default": 1800, "bash": 3600}}
    assert launch["model_config"] == actor
    # The mender opens its own pull request, so it is handed the author's account and identity.
    assert json.loads(launch["forge_file"].read_text()) == {
        "token": "author-secret",
        "host": "https://forge",
        "repo": "o/r",
        "user": "claude",
        "name": "claude",
        "email": "claude@claude.ai",
    }
    assert launch["forge_file"].stat().st_mode & 0o777 == 0o600
    prompt = rig.runners.prompts[activation_id]
    assert f"Test: {CLOCK}" in prompt and "Flake span 14: opened at" in prompt
    assert "Your branch: bot/flake-14-repository-wall-clock-gate" in prompt
    assert f"git show {TRUNK}:.claude/skills/test-repair/SKILL.md" in prompt
    assert "That run: https://forge/runs/14" in prompt
    assert '"timing_dependent": true' in prompt and f"at {'d' * 40}" in prompt
    assert "git push https://forge/o/r.git HEAD:refs/heads/bot/flake-14-repository-wall-clock-gate" in prompt
    assert "author-secret" not in prompt and "midden-secret" not in prompt
    assert "midden-secret" not in launch["forge_file"].read_text()
    # What it was launched with is on record, and it is a session of the job.
    assert read_packet(tmp_path / "dispatch.sqlite3", activation_id) == {
        "activation_id": activation_id,
        "graph_revision": 2,
        "actor_profile_revision": 1,
        "actor": actor,
        "prompt": prompt,
    }
    session = rig.web.console_session(activation_id)
    assert (session["session_class"], session["job_id"], session["tasking"]) == (
        "mender",
        "cl-mend",
        f"Repair {CLOCK} (flake span 14)",
    )
    [case] = rig.cases().values()
    assert (case["span"], case["label"], case["branch"], case["trunk_sha"], case["state"]) == (
        14,
        CLOCK,
        "bot/flake-14-repository-wall-clock-gate",
        TRUNK,
        "running",
    )


def test_a_span_the_detector_has_not_measured_is_still_repaired(tmp_path: Path) -> None:
    rig = Rig(tmp_path, [span(41, DOCK, absorbed=None, reason="")])
    [activation_id] = rig.tick()["sweep"]["dispatched"]
    prompt = rig.runners.prompts[activation_id]
    assert "The flake detector has measured nothing for this test" in prompt
    assert "Reason recorded on the span: none" in prompt and "was absorbed" not in prompt


def test_a_reported_pull_request_is_believed_once_the_forge_shows_it_and_the_span_moves_on(tmp_path: Path) -> None:
    rig = Rig(tmp_path, [span(14, CLOCK), span(41, DOCK)])
    [first] = rig.tick()["sweep"]["dispatched"]
    source = rig.service.work.repair_source
    item = rig.midden.spans[14]
    assert source.items is rig.midden and source.test_policy(item) == "open"
    assert not source.wake_on_director_turn and source.assignment_of(item.id).origin_task is None
    assert source.new_offer_limit(replace(rig.service.config.policy, max_open_pull_requests=1)) == 1
    rig.open_pull(1301, "bot/flake-14-repository-wall-clock-gate")
    assert rig.submit(first, pr=1301) == {"command_id": f"tool-{first}", "outcome": "pull_request", "duplicate": False}
    done = rig.tick(10)
    assert [(row["state"], row["pr"], row["pr_url"]) for row in done["collected"]] == [
        ("opened", 1301, "https://forge/o/r/pulls/1301")
    ]
    assert rig.runners.stopped == [first] and rig.web.console_session(first)["status"] == "archived"
    assert not (tmp_path / "activations" / first / "forge.json").exists()
    # The slot it freed went to the next span at once, not at the next interval.
    assert done["sweep"]["reason"] == "slot_freed"
    [second] = done["sweep"]["dispatched"]
    assert rig.runners.launched[-1]["task_ref"] == f"span:41@{TRUNK}"
    assert rig.turns() == {14: ("review", "#1301 waits for a review"), 41: ("mender", "repair started in slot 0")}
    # A bound prime can read the topic without a review watch observing the merge.
    commands.create_supervisor(
        rig.web,
        name="reader",
        title="Topic reader",
        goal="Read repair topics",
        project={"name": OPTIONS["repo"], "forge": OPTIONS["forge"], "clone": OPTIONS["clone"], "trusted_ref": "trunk"},
    )
    assert rig.web.topics.digest("sv-reader", NOW + timedelta(seconds=10)) == []

    # Merged: the span is burn-in's until it closes, and then it is nobody's.
    merged_at = NOW + timedelta(hours=1)
    rig.forgejo.pulls[1301] = replace(rig.forgejo.pulls[1301], state="closed", merged=True, closed_at=merged_at)
    rig.sweep(7200)
    assert rig.turns()[14] == ("burnin", "repaired by #1301; the span closes when burn-in passes on trunk")
    rig.sweep(7250)  # repeated observation of the same merge
    [event] = rig.web.topics.digest("sv-reader", NOW + timedelta(seconds=7250))
    assert (event["kind"], event["event_key"]) == ("pr_merged", "1301")
    assert datetime.fromisoformat(event["at"]) == merged_at
    del rig.midden.spans[14]
    rig.sweep(7300)
    assert set(rig.turns()) == {41}
    assert [post for post in rig.forgejo.posted] == []
    assert len(rig.runners.launched) == 2 and second in rig.cases()


def test_a_merged_repair_whose_span_stays_open_is_handed_to_the_director(tmp_path: Path) -> None:
    rig = Rig(tmp_path, [span(14, CLOCK)], repair={"burnin_days": 2})
    [first] = rig.tick()["sweep"]["dispatched"]
    rig.open_pull(1301, "bot/flake-14-repository-wall-clock-gate")
    rig.submit(first, pr=1301)
    rig.tick(10)
    rig.forgejo.pulls[1301] = replace(rig.forgejo.pulls[1301], state="closed", merged=True, closed_at=NOW)
    rig.sweep(3 * 86400)
    turn, reason = rig.turns()[14]
    assert turn == "director" and reason.startswith("#1301 merged 3d ago and the span is still open")
    assert len(rig.runners.launched) == 1


def test_a_pull_request_that_is_not_the_repair_is_not_believed(tmp_path: Path) -> None:
    rig = Rig(tmp_path, [span(14, CLOCK)])
    [first] = rig.tick()["sweep"]["dispatched"]
    # Someone else's pull request, named by a mender that never opened its own.
    rig.forgejo.pulls[1280] = pull(1280, author="arrdem", head_ref="arrdem/other")
    rig.submit(first, pr=1280)
    [failed] = rig.tick(10)["collected"]
    assert (failed["state"], failed["detail"]) == ("failed", "#1280 is not this repair: it was opened by arrdem")
    rig.sweep(20)
    assert rig.turns()[14] == ("mender", "attempt 1 failed; retry after 1800s")
    # It is tried again after the backoff, as attempt 2, from trunk's head again.
    [second] = rig.sweep(1900)["sweep"]["dispatched"]
    assert second.endswith("-2") and "- attempt 1 failed: #1280 is not this repair" in rig.runners.prompts[second]
    rig.open_pull(1302, "bot/flake-14-repository-wall-clock-gate", base_ref="release")
    rig.submit(second, pr=1302)
    assert rig.tick(1910)["collected"][0]["detail"] == "#1302 is not this repair: it targets release"


def test_a_forge_outage_keeps_the_outcome_and_asks_again(tmp_path: Path) -> None:
    rig = Rig(tmp_path, [span(14, CLOCK)])
    [first] = rig.tick()["sweep"]["dispatched"]
    rig.open_pull(1301, "bot/flake-14-repository-wall-clock-gate")
    rig.submit(first, pr=1301)
    working = rig.forgejo.pull
    rig.forgejo.pull = lambda _number: (_ for _ in ()).throw(ForgejoError("GET pulls/1301 -> 502"))
    assert rig.tick(10)["collected"][0]["state"] == "running"
    rig.forgejo.pull = working
    assert rig.tick(20)["collected"][0]["state"] == "opened"


@pytest.mark.parametrize("driver_outcome", ["model_failure", "disconnected"])
def test_repair_result_reported_during_the_driver_read_takes_precedence(
    tmp_path: Path, monkeypatch, driver_outcome: str,
) -> None:
    rig = Rig(tmp_path, [span(14, CLOCK)])
    [sid] = rig.tick()["sweep"]["dispatched"]
    summary = Runners.Client.summary
    result = "The recorded failure was an RBE eviction; no patch is needed."

    async def finish_during_read(client):
        if client.activation_id == sid and not rig.service.work.result(sid):
            rig.submit(sid, "no_fix", summary=result)
            if driver_outcome == "disconnected":
                raise ConnectionRefusedError("runner exited")
            rig.runners.summaries[sid].update(
                agent_phase="settled", is_streaming=False, last_sequence=2, settled_model_error_sequence=1,
            )
        return await summary(client)

    monkeypatch.setattr(Runners.Client, "summary", finish_during_read)
    [done] = rig.tick(100)["collected"]
    assert (done["state"], done["detail"]) == ("no_fix", result)


def test_finding_nothing_to_repair_stops_the_span_until_an_operator_retries_it(tmp_path: Path) -> None:
    rig = Rig(tmp_path, [span(14, CLOCK), span(41, DOCK)], slots=2)
    clock, dock = rig.tick()["sweep"]["dispatched"]
    rig.submit(clock, "no_fix", summary="Passes 200 of 200 fresh runs; the recorded failure was an RBE eviction.")
    [done] = rig.tick(10)["collected"]
    assert (done["state"], rig.cases()[clock]["pr"]) == ("no_fix", None)
    rig.sweep(20)
    assert rig.turns()[14] == (
        "director",
        "mender found nothing to repair: Passes 200 of 200 fresh runs; the recorded failure was an RBE eviction.",
    )
    assert rig.sweep(86400)["sweep"]["dispatched"] == []
    # Both are named; only the one the watch had given up on is tried again.
    rig.web.submit_watch_trigger("cl-mend", source="api", reason="burn-in reopened it", retry=[14, 41])
    [again] = rig.tick(86500)["sweep"]["dispatched"]
    assert again.endswith(f"-14-{TRUNK[:10]}-2")
    assert (rig.cases()[clock]["state"], rig.cases()[dock]["state"]) == ("retired", "running")


def test_the_forge_is_believed_over_a_mender_that_stopped_without_saying_so(tmp_path: Path) -> None:
    rig = Rig(tmp_path, [span(14, CLOCK), span(41, DOCK)], slots=2)
    clock, dock = rig.tick()["sweep"]["dispatched"]
    # Both runners die. One had pushed and opened its pull request first.
    rig.open_pull(1301, "bot/flake-14-repository-wall-clock-gate")
    del rig.runners.summaries[clock], rig.runners.summaries[dock]
    assert rig.tick(30)["collected"] == []
    collected = {row["activation_id"]: row for row in rig.tick(120)["collected"]}
    assert (collected[clock]["state"], collected[clock]["pr"]) == ("opened", 1301)
    assert collected[clock]["detail"] == "pull request found on the forge; runner is gone without an outcome"
    assert (collected[dock]["state"], collected[dock]["detail"]) == ("failed", "runner is gone without an outcome")


def test_an_open_pull_request_on_a_spans_branch_is_its_repair_whoever_started_it(tmp_path: Path) -> None:
    rig = Rig(tmp_path, [span(14, CLOCK), span(41, DOCK)], slots=2)
    # Opened by an earlier dispatcher whose tables are gone, or by hand under the same account.
    rig.open_pull(1295, "bot/flake-14-by-hand")
    # The same branch name under another account, or against another base, claims nothing.
    rig.forgejo.pulls[1296] = pull(1296, author="arrdem", head_ref="bot/flake-41-test-dock-jitter")
    rig.open_pull(1297, "bot/flake-41-test-dock-jitter", base_ref="release")
    [only] = rig.tick()["sweep"]["dispatched"]
    assert rig.runners.launched[0]["task_ref"] == f"span:41@{TRUNK}" and only in rig.cases()
    assert rig.turns()[14] == ("review", "#1295 waits for a review")


def test_a_closed_repair_is_attempted_again_and_then_given_to_the_director(tmp_path: Path) -> None:
    rig = Rig(tmp_path, [span(14, CLOCK)], repair={"max_pull_requests": 2})
    for round_, number in enumerate((1301, 1310)):
        [activation_id] = rig.sweep(round_ * 100)["sweep"]["dispatched"]
        rig.open_pull(number, "bot/flake-14-repository-wall-clock-gate")
        rig.submit(activation_id, pr=number)
        rig.tick(round_ * 100 + 10)
        # The reviewer's change requests went unanswered and the pull request was closed.
        rig.forgejo.pulls[number] = replace(rig.forgejo.pulls[number], state="closed")
    assert rig.sweep(300)["sweep"]["dispatched"] == []
    assert rig.turns()[14] == ("director", "2 repair pull requests were closed unmerged, last #1310")
    assert "(pull request #1301)" in rig.runners.prompts[rig.runners.launched[1]["activation_id"]]


def test_scope_is_the_workflows_and_a_saved_revision_changes_it_on_the_next_tick(tmp_path: Path) -> None:
    rig = Rig(
        tmp_path,
        [span(14, CLOCK), span(41, DOCK), span(52, ROLL)],
        scope={"labels": ["//packages/*"], "exclude_labels": ["//packages/sim:*"], "min_age_hours": 72},
    )
    assert rig.tick()["sweep"]["dispatched"] == []
    assert rig.turns() == {
        14: ("out_of_scope", "not a label this source mends"),
        41: ("settling", "opened less than 72h ago; burn-in may close it"),
        52: ("out_of_scope", "excluded by //packages/sim:*"),
    }
    # In the console: confine it to one span while a prompt is tried out.
    rig.save(scope={"only_spans": [52]})
    [activation_id] = rig.sweep(10)["sweep"]["dispatched"]
    assert rig.runners.launched[0]["task_ref"] == f"span:52@{TRUNK}"
    assert rig.dispatch.watches.packet(activation_id)["graph_revision"] == 3
    # The same accounts and the same midden: no client was rebuilt for a change of scope.
    assert len(rig.tokens) == 2


def test_midden_being_down_fails_the_sweep_and_loses_nothing(tmp_path: Path) -> None:
    rig = Rig(tmp_path, [span(14, CLOCK), span(41, DOCK)])
    [first] = rig.tick()["sweep"]["dispatched"]
    rig.midden.down = True
    assert rig.sweep(10)["sweep"]["error"] == "GET /spans -> 502"
    assert rig.last_error() == "GET /spans -> 502"
    assert [case.activation_id for case in rig.dispatch.watches.mends.running("cl-mend")] == [first]
    # The turns shown are the last ones read, not an empty table.
    assert set(rig.turns()) == {14, 41}
    rig.midden.down = False
    rig.midden.spans.clear()
    rig.save(trusted_ref="integration")
    assert rig.sweep(20)["sweep"] == {"reason": "trigger:test", "open": 0, "dispatched": [], "error": None}
    assert rig.turns() == {} and rig.last_error() is None
    assert rig.midden.asked == ["trunk", "trunk", "integration"]
    assert len(rig.tokens) == 2  # A new ref is a poll input, not a new client.


def test_a_missing_midden_credential_or_the_wrong_account_runs_nothing_and_says_so(tmp_path: Path) -> None:
    rig = Rig(tmp_path, [span(14, CLOCK)])
    rig.service.environ = {"AUTHOR": "author-secret"}
    fault = "workflow revision cannot run: environment variable MIDDEN is empty"
    assert rig.tick() == {"collected": [], "sweep": None, "fault": fault}
    assert (rig.runners.launched, rig.last_error(), rig.midden.asked) == ([], fault, [])
    rig.service.environ = {"AUTHOR": "author-secret", "MIDDEN": "midden-secret"}
    rig.forgejo.login = "claude-reviewer"
    assert rig.tick(60)["fault"] == (
        "workflow revision cannot run: the credential authenticates as 'claude-reviewer', not 'claude'"
    )
    rig.forgejo.login = "claude"
    assert len(rig.tick(120)["sweep"]["dispatched"]) == 1


def test_an_outcome_must_be_for_the_assigned_span_and_is_given_once(tmp_path: Path) -> None:
    rig = Rig(tmp_path, [span(14, CLOCK)])
    [first] = rig.tick()["sweep"]["dispatched"]
    with pytest.raises(ValueError, match="does not match the assigned flake span"):
        rig.submit(first, span=41, pr=1301)
    with pytest.raises(ValueError, match="a pull_request outcome names its pull request, and no_fix names none"):
        rig.submit(first)
    with pytest.raises(ValueError, match="a pull_request outcome names its pull request, and no_fix names none"):
        rig.submit(first, "no_fix", pr=1301)
    with pytest.raises(ValueError, match="invalid repair outcome"):
        rig.submit(first, "merged", pr=1301)
    assert rig.submit(first, pr=1301)["duplicate"] is False
    assert rig.submit(first, pr=1301)["duplicate"] is True
    with pytest.raises(ValueError, match="reused with different content"):
        rig.submit(first, pr=1302)
    with pytest.raises(ValueError, match="already submitted"):
        rig.web.record_repair(
            command_id="another-call",
            activation_id=first,
            span=14,
            outcome="no_fix",
            summary="s",
            root_cause="r",
            evidence=[],
        )
    assert rig.web.activation_result(first, "mender") == {
        "state": "pull_request",
        "summary": "The dock timer was read before it was armed.",
        "detail": {"span": 14, "pr": 1301},
    }


def test_the_dispatcher_drives_a_mending_job_beside_a_review_job(tmp_path: Path) -> None:
    web = Store(tmp_path / "web.sqlite3")
    seed_graph_job(web, "cl-review", "Review", "forgejo:o/r", review_chart())
    assert seed_graph_job(web, "cl-mend", "Mend", "midden:o/r", chart()) == 1
    assert (web.job("cl-mend")["tracker"], web.graph_bundle("cl-mend").actor_refs) == ("midden:o/r", {"mender": 1})
    assert _source_jobs(web) == ["cl-mend", "cl-review"]
    # Each kind of job takes only its own persona.
    with pytest.raises(ValueError, match="graph needs one versioned pointer per persona"):
        web.add_graph_bundle(
            "cl-mend", expected_revision=1, actor_refs={"critic": 1}, note="wrong role", source=chart()
        )


PI_SESSION = "01a20654-b5c7-70fb-a9c0-a4bad425cb25"
BRANCH = "bot/flake-14-repository-wall-clock-gate"


def opened(rig: Rig, *, transcript: bool = True) -> str:
    """Run a repair through to an open pull request, #1301 at its first head."""
    [first] = rig.sweep(0)["sweep"]["dispatched"]
    if transcript:
        saved = rig.tmp_path / "activations" / first / "pi-session"
        saved.mkdir(parents=True, exist_ok=True)
        (saved / f"2026-11-23T02-55-44-584Z_{PI_SESSION}.jsonl").write_text("{}\n")
    rig.open_pull(1301, BRANCH)
    rig.submit(first, pr=1301)
    assert rig.tick(10)["collected"][0]["state"] == "opened"
    return first


@pytest.mark.parametrize(
    "strategy, has_finisher, has_planner",
    [
        ("heavy", False, False),
        ("heavy", True, False),
        ("prewalk_light", True, False),
        ("plan_light", True, False),
        ("plan_light", True, True),
    ],
)
def test_repair_and_follow_up_route_to_their_bound_actors(
    tmp_path: Path, strategy: str, has_finisher: bool, has_planner: bool,
) -> None:
    rig = Rig(tmp_path, [span(14, CLOCK)])
    assert rig.service.refresh(NOW) is None
    bound = rig.service.bound
    if strategy != "heavy":
        rig.service.bound = bound = replace(bound, mend_strategy=strategy)
    mender = bound.actors["mender"]
    skill = Path("docs/finish.md")
    if has_finisher:
        rig.service.bound = replace(
            bound,
            actors={**bound.actors, "finisher": {**mender, "model": "gpt-6.1-terra", "thinking": "high"}},
            templates={**bound.templates, "finisher": bound.templates["mender"].environment.from_string(
                "Finisher: {{ follow_up.pr }}"
            )},
            inputs={**bound.inputs, "finisher": bound.inputs["mender"]},
            skills={**bound.skills, "finisher": (skill,)},
        )
    if has_planner:
        bound = rig.service.bound
        rig.service.bound = replace(
            bound,
            actors={**bound.actors, "planner": {**mender, "model": "gpt-6-luna"}},
            templates={
                **bound.templates,
                "planner": bound.templates["mender"].environment.from_string("Plan repair {{ span }}."),
            },
            inputs={**bound.inputs, "planner": bound.inputs["mender"]},
        )
    first = opened(rig)
    first_launch = rig.runners.launched[0]
    assert rig.cases()[first]["kind"] == "repair"
    assert first_launch["model_config"]["model"] == ("gpt-6-luna" if has_planner else mender["model"])
    assert first_launch["role"] == "mender"
    assert first_launch.get("skill_paths") != (skill,)
    handoff = first_launch.get("phase_handoff")
    if strategy == "heavy":
        assert handoff is None
    else:
        finisher = rig.service.bound.actors["finisher"]
        assert (handoff.target_provider, handoff.target_model, handoff.target_thinking) == (
            finisher["provider"], finisher["model"], finisher["thinking"],
        )
        if strategy == "prewalk_light":
            assert handoff.mode == "first_write"
            assert handoff.continuation_prompt == PREWALK_CONTINUATION_PROMPT
            assert handoff.phase1_tools is handoff.rewrite_opening_user is None
            assert not handoff.phase1_readonly_workspace
        else:
            assert handoff.mode == "plan"
            assert handoff.continuation_prompt == PLAN_CONTINUATION_PROMPT
            assert handoff.phase1_readonly_workspace
            assert handoff.phase1_tools == tuple(
                tool for tool in profile_for("mender").tools if tool not in {"edit", "write"}
            )
            prompt = rig.runners.prompts[first]
            assert prompt.startswith(PLAN_PHASE_PREFIX)
            assert handoff.rewrite_opening_user == prompt.removeprefix(PLAN_PHASE_PREFIX)
            if has_planner:
                assert handoff.rewrite_opening_user.endswith("Plan repair 14.")
            else:
                assert CLOCK in handoff.rewrite_opening_user

    head = rig.forgejo.pulls[1301].head_sha
    rig.forgejo.review(1301, "arrdem", "REQUEST_CHANGES", head)
    [follow_up] = rig.sweep(600)["sweep"]["dispatched"]
    launch = rig.runners.launched[-1]
    assert (rig.cases()[follow_up]["kind"], rig.cases()[follow_up]["pr"]) == ("follow_up", 1301)
    assert launch.get("phase_handoff") is None
    assert launch["role"] == "mender"
    assert launch["worker_session_root"] == first
    if has_finisher:
        assert (launch["model_config"]["model"], launch["model_config"]["thinking"]) == ("gpt-6.1-terra", "high")
        assert rig.runners.prompts[follow_up] == "Finisher: 1301"
        assert launch["skill_paths"] == (skill,)
    else:
        assert launch["model_config"] == first_launch["model_config"]
        assert rig.runners.prompts[follow_up].startswith("This continues your earlier session")


def push(rig: Rig, head: str) -> None:
    rig.forgejo.pulls[1301] = replace(rig.forgejo.pulls[1301], head_sha=head, updated_at=NOW + timedelta(hours=1))


def test_pinned_mend_routes_the_same_conflict_to_restack_or_a_mender_with_a_visible_hold(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    standard = StateChart.from_defs("mend_turn.star")
    alternate = json.loads(standard.definition)
    alternate["source"] = alternate["source"].replace(
        'return step.classical(turn = "mender", reason = f.reason, action = "start_restack")',
        'return step.dispatch(turn = "mender", reason = f.reason, action = "start_follow_up", visible_hold = True)',
    )
    changed = StateChart.from_source(chart_name="mend_turn", **alternate)
    monkeypatch.setattr(GitRebase, "prepare", lambda *_: ["code.py"])

    inputs = []
    for pin in (standard, changed):
        root = tmp_path / pin.digest[:10]
        root.mkdir()
        rig = Rig(root, [span(14, CLOCK)], rebase={"automatic": True})
        opened(rig, transcript=False)
        pr = replace(rig.forgejo.pulls[1301], mergeable=False, base_sha=TRUNK)
        rig.forgejo.pulls[1301] = pr
        rig.service.bound = replace(rig.service.bound, turn_chart=pin)
        [activation] = rig.sweep(600)["sweep"]["dispatched"]
        [route] = [
            row for row in rig.dispatch.watches.q.replay_decision_observations(since=NOW.isoformat())
            if row.phase == "execute_follow_up"
        ]
        receipt = json.loads(route.observation_json)
        inputs.append((receipt["facts"], receipt["prior_state"]))
        assert receipt["facts"]["execution"]["admitted"] is True
        assert pin.decide(*inputs[-1], start=receipt["start"]) == receipt["outcome"]
        if pin is standard:
            assert rig.cases()[activation]["kind"] == "rebase"
            assert rig.forgejo.labelled == []
        else:
            assert rig.cases()[activation]["kind"] == "follow_up"
            assert rig.forgejo.labelled == [("add", 1301, "wip")]
            assert rig.service.store.pull_held(rig.service.config.repo_key, 1301)
    assert inputs[0] == inputs[1]


@pytest.mark.parametrize(("change", "reason"), [
    ({"head_sha": "9" * 40}, "head moved during the sweep"),
    ({"head_repo": "foreign/fork"}, "pull request is outside this mender's write scope"),
])
def test_follow_up_refuses_a_moved_or_foreign_pull(tmp_path: Path, change: dict, reason: str) -> None:
    rig = Rig(tmp_path, [span(14, CLOCK)])
    opened(rig, transcript=False)
    pr = rig.forgejo.pulls[1301]
    rig.forgejo.review(1301, "arrdem", "REQUEST_CHANGES", pr.head_sha)
    # The listing that drives the turn still shows the original pull; the preflight GET does not.
    rig.forgejo.pull = lambda _number: replace(pr, **change)
    assert rig.sweep(600)["sweep"]["dispatched"] == []
    assert rig.turns()[14] == ("mender", reason)
    assert len(rig.runners.launched) == 1
    assert not rig.service.store.pull_held(rig.service.config.repo_key, 1301)


@pytest.mark.parametrize("claim_update", [False, True])
def test_pinned_follow_up_needs_a_new_open_head_to_settle_as_updated(tmp_path: Path, claim_update: bool) -> None:
    rig = Rig(tmp_path, [span(14, CLOCK)])
    opened(rig, transcript=False)
    pr = rig.forgejo.pulls[1301]
    rig.forgejo.review(1301, "arrdem", "REQUEST_CHANGES", pr.head_sha)
    [activation] = rig.sweep(600)["sweep"]["dispatched"]
    rig.submit(activation, pr=1301)

    standard = StateChart.from_defs("mend_turn.star")
    alternate = json.loads(standard.definition)
    alternate["source"] = alternate["source"].replace(
        'return step.done(turn = "failed", reason = reason, action = "close_follow_up")',
        'return step.done(turn = "updated", reason = reason, action = "close_follow_up")'
        if claim_update
        else 'return step.wait(turn = "running", reason = "waiting for the reported push to appear")',
    )
    rig.service.bound = replace(rig.service.bound, turn_chart=StateChart.from_source(chart_name="mend_turn", **alternate))
    if claim_update:
        with pytest.raises(ValueError, match="cannot record an update without a new open head"):
            rig.tick(700)
    else:
        assert rig.tick(700)["collected"][0]["state"] == "running"
    assert rig.service.store.pull_held(rig.service.config.repo_key, 1301)
    rig.service.bound = replace(rig.service.bound, turn_chart=standard)
    assert rig.tick(701)["collected"][0]["state"] == "failed"
    assert not rig.service.store.pull_held(rig.service.config.repo_key, 1301)

    receipts = [
        json.loads(row.observation_json)
        for row in rig.dispatch.watches.q.replay_decision_observations(since=NOW.isoformat())
        if row.phase == "follow_up_result"
    ]
    if claim_update:
        [settled] = receipts
        assert settled["outcome"]["turn"] == "failed"
    else:
        first, second = receipts
        assert first["facts"] == second["facts"]
        assert first["prior_state"] == second["prior_state"]


def test_a_change_request_brings_the_same_mender_back_to_its_branch_until_the_reviewer_approves(tmp_path: Path) -> None:
    rig = Rig(tmp_path, [span(14, CLOCK)])
    first = opened(rig)
    head = rig.forgejo.pulls[1301].head_sha
    rig.forgejo.review(
        1301,
        "claude-reviewer",
        "REQUEST_CHANGES",
        head,
        "Blocking: `tools/wall_clock/gate_test.py:40` still sleeps for the clock.",
    )
    [again] = rig.sweep(600)["sweep"]["dispatched"]
    assert rig.turns()[14] == ("mender", "follow-up on #1301 started in slot 0, continuing its repair session")
    # It continues the Pi session that opened the pull request, in a checkout at the pull request's head.
    launch = rig.runners.launched[-1]
    assert (launch["worker_session_root"], launch["worker_pi_session_id"]) == (first, PI_SESSION)
    assert (launch["role"], launch["task_ref"], launch["cwd"].name) == ("mender", f"span:14@{head}", "0")
    assert rig.checkout.prepared[-1] == (0, head) and rig.checkout.dropped[-1] == BRANCH
    prompt = rig.runners.prompts[again]
    assert prompt.startswith("This continues your earlier session on flake span 14.")
    assert "- A reviewer requested changes at its head." in prompt
    assert "Blocking: `tools/wall_clock/gate_test.py:40` still sleeps for the clock." in prompt
    assert f"git push --force-with-lease=refs/heads/{BRANCH}:{head} https://forge/o/r.git" in prompt
    assert "fj pr comment 1301" in prompt and "with pr 1301 once you have pushed" in prompt
    # Reviewers are held off locally via PULL_HOLD without mutating Forgejo labels.
    assert "only a local hold for this turn" in prompt
    assert rig.forgejo.labelled == []
    assert rig.service.store.pull_held(rig.service.config.repo_key, 1301)
    case = rig.cases()[again]
    assert (case["kind"], case["pr"], case["head_sha"], case["needs"], case["session_root"]) == (
        "follow_up",
        1301,
        head,
        "changes_requested",
        first,
    )
    assert rig.sweep(700)["sweep"]["dispatched"] == []
    assert rig.turns()[14] == ("mender", "follow-up on #1301 in flight")
    # It pushes and says so: the forge agrees, the local hold is released and the reviewer goes again.
    push(rig, "9" * 40)
    rig.submit(again, pr=1301, summary="The gate now waits on the armed timer.")
    [done] = rig.tick(800)["collected"]
    assert (done["state"], done["detail"]) == ("updated", "The gate now waits on the armed timer.")
    assert rig.forgejo.labelled == [] and not rig.service.store.pull_held(rig.service.config.repo_key, 1301)
    assert rig.runners.stopped[-1] == again
    rig.sweep(900)
    assert rig.turns()[14] == ("review", "#1301 waits for a review")
    rig.forgejo.review(1301, "claude-reviewer", "APPROVED", "9" * 40)
    rig.sweep(1000)
    assert rig.turns()[14] == ("director", "#1301 approved at its head by claude-reviewer; ready for the merge queue")
    assert len(rig.runners.launched) == 2


def test_a_conflict_or_red_ci_is_followed_up_too_and_in_a_fresh_session_when_none_was_kept(tmp_path: Path) -> None:
    rig = Rig(tmp_path, [span(14, CLOCK)])
    opened(rig, transcript=False)
    head = rig.forgejo.pulls[1301].head_sha
    rig.forgejo.pulls[1301] = replace(rig.forgejo.pulls[1301], mergeable=False)
    rig.forgejo.ci_states[head] = "failure"
    # Red CI alone waits for the reviewer; the conflict does not.
    [again] = rig.sweep(600)["sweep"]["dispatched"]
    assert "worker_session_root" not in rig.runners.launched[-1]
    prompt = rig.runners.prompts[again]
    assert prompt.startswith("You are taking over the repair of one test for o/r")
    assert "- It conflicts with trunk." in prompt and "CI at its head is" not in prompt
    assert rig.cases()[again]["needs"] == "conflict"


def test_a_follow_up_is_believed_only_as_far_as_the_head_moved(tmp_path: Path) -> None:
    rig = Rig(tmp_path, [span(14, CLOCK)])
    opened(rig)
    head = rig.forgejo.pulls[1301].head_sha
    # A person's change request is answered the same way as the reviewer agent's.
    rig.forgejo.review(1301, "arrdem", "REQUEST_CHANGES", head, "Use the scene's readiness signal.")
    [again] = rig.sweep(600)["sweep"]["dispatched"]
    # Says it pushed; it did not.
    rig.submit(again, pr=1301)
    [failed] = rig.tick(700)["collected"]
    assert (failed["state"], failed["detail"]) == ("failed", f"reported a push, but #1301 is still at {head[:10]}")
    assert rig.forgejo.labelled == [] and not rig.service.store.pull_held(rig.service.config.repo_key, 1301)
    # Retried after the backoff; this time it declines the finding and pushes nothing.
    [third] = rig.sweep(2600)["sweep"]["dispatched"]
    rig.submit(third, "no_fix", summary="The readiness signal is emitted after the timer is read.")
    assert rig.tick(2700)["collected"][0]["state"] == "no_change"
    rig.sweep(2800)
    assert rig.turns()[14] == (
        "director",
        "follow-up on #1301 at this head pushed nothing: The readiness signal is emitted after the timer is read.",
    )


def test_a_follow_up_that_stops_without_an_outcome_is_judged_by_the_head(tmp_path: Path) -> None:
    rig = Rig(tmp_path, [span(14, CLOCK)])
    opened(rig)
    head = rig.forgejo.pulls[1301].head_sha
    rig.forgejo.review(1301, "claude-reviewer", "REQUEST_CHANGES", head, "x")
    [again] = rig.sweep(600)["sweep"]["dispatched"]
    push(rig, "9" * 40)
    del rig.runners.summaries[again]
    [done] = rig.tick(800)["collected"]
    assert (done["state"], done["detail"]) == ("updated", "#1301 moved on the forge; runner is gone without an outcome")
    # And a reported number that is not its pull request fails it.
    rig.forgejo.review(1301, "claude-reviewer", "REQUEST_CHANGES", "9" * 40, "y")
    [later] = rig.sweep(900)["sweep"]["dispatched"]
    rig.open_pull(1310, "bot/flake-14-again")
    rig.submit(later, pr=1310)
    assert rig.tick(1000)["collected"][0]["detail"] == "a follow-up on #1301 reported #1310"


def test_closing_out_a_repair_goes_ahead_of_starting_a_new_one(tmp_path: Path) -> None:
    rig = Rig(tmp_path, [span(14, CLOCK)])
    opened(rig)
    # A span midden lists first, because it is older, still waits behind the follow-up.
    rig.midden.spans[5] = span(5, DOCK)
    rig.forgejo.review(1301, "claude-reviewer", "REQUEST_CHANGES", rig.forgejo.pulls[1301].head_sha, "x")
    [only] = rig.sweep(600)["sweep"]["dispatched"]
    assert rig.cases()[only]["kind"] == "follow_up"
    assert rig.turns()[5] == ("mender", "ready for repair; waiting for a free slot")


def test_a_repair_after_a_closed_pull_request_replaces_the_branch_it_left(tmp_path: Path) -> None:
    rig = Rig(tmp_path, [span(14, CLOCK)])
    opened(rig)
    left = rig.forgejo.pulls[1301].head_sha
    rig.forgejo.pulls[1301] = replace(rig.forgejo.pulls[1301], state="closed")
    [again] = rig.sweep(600)["sweep"]["dispatched"]
    prompt = rig.runners.prompts[again]
    assert f"An earlier attempt left {BRANCH} on the forge at {left}" in prompt
    assert f"git push --force-with-lease=refs/heads/{BRANCH}:{left} https://forge/o/r.git" in prompt
    assert rig.cases()[again]["kind"] == "repair"


def settle(rig: Rig, activation_id: str) -> None:
    """The agent finishes the turn in which it handed in its answer."""
    rig.runners.summaries[activation_id].update(agent_phase="settled", is_streaming=False)


def test_a_runner_that_refuses_to_stop_while_it_finishes_its_turn_is_asked_again_until_it_does(tmp_path: Path) -> None:
    rig = Rig(tmp_path, [span(14, CLOCK)])
    rig.runners.refuse_until_settled = True
    first = opened(rig)
    # The outcome arrived while the agent was still finishing its turn: the stop was refused.
    assert rig.runners.refused == [first] and first in rig.runners.summaries
    assert first in rig.service.stopping
    # A change request lands before it has settled: the follow-up waits; nothing fails.
    head = rig.forgejo.pulls[1301].head_sha
    rig.forgejo.review(1301, "claude-reviewer", "REQUEST_CHANGES", head, "Blocking: x")
    assert rig.sweep(600)["sweep"]["dispatched"] == []
    assert rig.service.free_slots() == []
    assert rig.turns()[14] == ("mender", "#1301 has changes requested; waiting for a free slot")
    assert [case["kind"] for case in rig.cases().values()] == ["repair"]
    assert rig.forgejo.labelled == []
    # It settles; the next tick's repeated request is accepted, and the follow-up resumes its session.
    settle(rig, first)
    freed = rig.tick(610)
    assert freed["stopped"] == [first] and first not in rig.service.stopping
    [again] = freed["started"]
    assert rig.runners.launched[-1]["worker_session_root"] == first
    assert rig.cases()[again]["kind"] == "follow_up"


def test_a_restarted_dispatcher_reaps_the_runners_an_earlier_one_left_running(tmp_path: Path) -> None:
    rig = Rig(tmp_path, [span(14, CLOCK)])
    rig.runners.refuse_until_settled = True
    first = opened(rig)
    settle(rig, first)
    # A new dispatcher process: nothing in memory, the same tables.
    rig.service = WatchService(
        "cl-mend",
        store=rig.dispatch.watches,
        web_store=rig.web,
        manager=rig.runners,
        instance_root=tmp_path,
        environ={"AUTHOR": "author-secret", "MIDDEN": "midden-secret"},
        forge=lambda _config, _token: rig.forgejo,
        midden=lambda _config, _token: rig.midden,
        checkout=lambda _config, _root: rig.checkout,
        driver=rig.runners.driver,
        runner_ready_timeout=1,
    )
    assert first in rig.service.stopping
    assert rig.tick(30)["stopped"] == [first] and rig.runners.stopped == [first]
    # A runner already gone counts as stopped and is not asked again.
    assert "stopped" not in rig.tick(40)


def test_a_reviewers_change_request_is_answered_before_a_conflict_or_red_ci(tmp_path: Path) -> None:
    rig = Rig(tmp_path, [span(14, CLOCK), span(41, DOCK)], slots=2)
    [clock, dock] = rig.sweep(0)["sweep"]["dispatched"]
    rig.open_pull(1301, BRANCH)
    rig.open_pull(1302, "bot/flake-41-test-dock-jitter")
    rig.submit(clock, pr=1301)
    rig.submit(dock, pr=1302)
    rig.tick(10)
    rig.save(slots=1)
    # Span 14 comes first by id, but only span 41's pull request has a reviewer waiting on it.
    rig.forgejo.pulls[1301] = replace(rig.forgejo.pulls[1301], mergeable=False)
    rig.forgejo.review(1302, "claude-reviewer", "REQUEST_CHANGES", rig.forgejo.pulls[1302].head_sha, "x")
    [first] = rig.sweep(600)["sweep"]["dispatched"]
    assert rig.cases()[first]["pr"] == 1302
    assert rig.turns()[14] == ("mender", "#1301 has conflict; waiting for a free slot")


def test_new_repairs_wait_while_too_many_repair_pull_requests_are_open_but_follow_ups_do_not(tmp_path: Path) -> None:
    rig = Rig(tmp_path, [span(14, CLOCK), span(41, DOCK), span(52, ROLL)], slots=3, repair={"max_open": 2})
    # Three repairs start; two open their pull requests and the third finds nothing.
    [clock, dock, roll] = sorted(rig.sweep(0)["sweep"]["dispatched"], key=lambda a: int(a.split("-")[1]))
    rig.open_pull(1301, BRANCH)
    rig.open_pull(1302, "bot/flake-41-test-dock-jitter")
    rig.submit(clock, pr=1301)
    rig.submit(dock, pr=1302)
    rig.submit(roll, "no_fix", summary="passes 100 of 100")
    rig.tick(10)
    rig.web.submit_watch_trigger("cl-mend", source="api", retry=[52])
    assert rig.tick(20)["sweep"]["dispatched"] == []
    assert rig.turns()[52] == (
        "mender",
        "ready for repair; held: 2 repair pull requests are open, and new repairs wait below 2",
    )
    # Answering a reviewer on one of them is not new work.
    rig.forgejo.review(1302, "claude-reviewer", "REQUEST_CHANGES", rig.forgejo.pulls[1302].head_sha, "x")
    [answer] = rig.sweep(600)["sweep"]["dispatched"]
    assert rig.cases()[answer]["pr"] == 1302
    # One merges: below the limit, the waiting repair starts.
    rig.forgejo.pulls[1301] = replace(rig.forgejo.pulls[1301], state="closed", merged=True, closed_at=NOW)
    assert [rig.cases()[a]["span"] for a in rig.sweep(1200)["sweep"]["dispatched"]] == [52]


def test_one_scheduler_answers_a_reviewer_before_it_starts_a_review_or_a_repair(tmp_path: Path) -> None:

    mend = Rig(tmp_path / "mend", [span(14, CLOCK)])
    opened(mend)
    mend.midden.spans[41] = span(41, DOCK)  # a new span, after #1301 opened
    review = ReviewRig(tmp_path / "review", [pull(20)])
    policy = [1, "capacity(slots = 1, compute = 2)\ncost('critic', compute = 1)\ncost('mender', compute = 2)\n"]
    shared = Scheduler(policy_source=lambda: tuple(policy))
    for service in (mend.service, review.service):
        service.scheduler, service.own_scheduler = shared, False
    mend.forgejo.review(1301, "claude-reviewer", "REQUEST_CHANGES", mend.forgejo.pulls[1301].head_sha, "x")
    # Both sweep and offer; nothing starts until the dispatcher admits.
    mend.sweep(600)
    review.tick(600)
    assert sorted(shared.waiting) == [("cl-mend", "span:14"), ("cl-mend", "span:41"), ("cl-review", "pr:20")]
    services = {"cl-mend": mend.service, "cl-review": review.service}
    [first] = asyncio.run(shared.grant(services, NOW + timedelta(seconds=601)))
    assert (first["job"], first["key"], first["class"]) == ("cl-mend", "span:14", "unblock")
    assert mend.turns()[14][1].startswith("follow-up on #1301 started in slot 0")
    assert review.turns()[20] == (
        "reviewer",
        "ready for review; waiting: the instance has 0 of 2 compute free; this needs 1",
    )
    # The mending job's own single slot is taken first: that is what holds its repair.
    assert mend.turns()[41] == ("mender", "ready for repair; waiting for a free slot")
    # The follow-up finishes; the review goes before the new repair.
    mend.submit(first["activation_id"], "no_fix", summary="the finding is wrong")
    mend.tick(700)
    [second] = asyncio.run(shared.grant(services, NOW + timedelta(seconds=701)))
    assert (second["job"], second["key"], second["class"]) == ("cl-review", "pr:20", "review")

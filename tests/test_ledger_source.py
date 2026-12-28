"""A sinbin ledger as a work list: each entry repaired by one pull request, done when it leaves the ledger."""

from __future__ import annotations

import asyncio
from dataclasses import replace
from datetime import timedelta
from pathlib import Path

import pytest
from job_fixtures import ledger_graph, seed_graph_job
from watch_rig import NOW, TRUNK, FakeCheckout, FakeForgejo, Runners, pull

from firestorm.bundles import prompt_fragments
from firestorm.bundles.personas import default_actor_profile
from firestorm.driver.scheduler import DispatchStore
from firestorm.plugins.ledger import LedgerItems, item_id, parse_ledger
from firestorm.store import Store
from firestorm.watch.config import validate_source
from firestorm.watch.service import WatchService
from firestorm.workflow import SavedGraph

LEDGER = "tools/ci/isolated/isolated-tests.sinbin"
INVENTORY = "tools/ci/isolated/isolated_tests.txt"
ROLL, DOCK = "//packages/sim:eva_roll_timing_test", "//packages/clients/player/game:test_dock_jitter"
OPTIONS = dict(
    ledger=LEDGER,
    forge="https://forge",
    repo="o/r",
    clone="ssh://forge/o/r.git",
    login="claude",
    credential="env:AUTHOR",
    role="mender",
    repair={"branch_prefix": "bot/ledger-"},
)


def ledger(*labels: str) -> str:
    return (
        "\n".join(
            [
                "# sinbin ledger: survivors of rule `isolated-tests` (isolated-tests.toml).",
                "# REMOVE-ONLY. Fix a violation, then lower its line with `sinbin tighten`.",
                "# rebaseline 2026-11-24 (+110 -0): baseline",
                *(f"1 {INVENTORY} :: {label}" for label in sorted(labels)),
            ]
        )
        + "\n"
    )


def test_a_ledger_reads_as_one_item_per_entry_with_a_number_that_never_changes():
    items = parse_ledger(ledger(ROLL, DOCK) + "\n2 src/no_key.py\n", path=LEDGER, sha=TRUNK)
    assert sorted(item.label for item in items) == sorted([ROLL, DOCK, "src/no_key.py"])
    roll = next(item for item in items if item.label == ROLL)
    assert (roll.id, roll.open_sha, roll.active, roll.absorbed) == (item_id(ROLL), TRUNK, True, None)
    assert roll.reason == f"tolerated by {LEDGER} at {INVENTORY}"
    # The number is the entry's, whatever else the ledger holds.
    assert parse_ledger(ledger(ROLL), path=LEDGER, sha="a" * 40)[0].id == roll.id
    assert parse_ledger("# only comments\n\n", path=LEDGER, sha=TRUNK) == []


def test_a_ledger_that_is_gone_is_nothing_left_to_do(tmp_path: Path):
    checkout = FakeCheckout(FakeForgejo([]), tmp_path)
    items = LedgerItems(checkout, LEDGER, "https://forge/", "o/r")
    assert items.open_spans("trunk") == (TRUNK, [])
    checkout.files[LEDGER] = ledger(ROLL)
    assert [item.label for item in items.open_spans("trunk")[1]] == [ROLL]
    assert items.commit_url(TRUNK) == f"https://forge/o/r/src/commit/{TRUNK}/{LEDGER}"
    assert items.signal(TRUNK, ROLL) is None


@pytest.mark.parametrize(
    "change,complaint",
    [
        ({"ledger": "../elsewhere/x.sinbin"}, "ledger must be a repository path to a .sinbin ledger"),
        ({"ledger": "/abs/x.sinbin"}, "ledger must be a repository path"),
        ({"ledger": "tools/../../outside.sinbin"}, "ledger must be a repository path"),
        ({"ledger": "tools/ci/isolated/isolated_tests.txt"}, "ledger must be a repository path"),
        ({"role": "critic"}, "a sinbin_ledger source feeds the mender role"),
        ({"midden": "https://midden"}, "unknown settings \\['midden'\\]"),
        ({"scope": {"min_age_hours": 3}}, "scope takes only"),
    ],
)
def test_a_ledger_source_is_checked_by_name_and_by_value(change: dict, complaint: str):
    with pytest.raises(ValueError, match=complaint):
        validate_source("isolated", "sinbin_ledger", {**OPTIONS, **change})
    settings = validate_source("isolated", "sinbin_ledger", OPTIONS)
    assert (settings.kind, settings.role, settings.ledger_path, settings.policy.branch_prefix, settings.midden_url) == (
        "sinbin_ledger",
        "mender",
        LEDGER,
        "bot/ledger-",
        "",
    )


def test_a_ledger_workflow_starts_its_mender_from_its_own_prompt():
    workflow = SavedGraph()
    workflow.load(source=chart())
    [(name, entry)] = workflow.sources.items()
    assert (workflow.name, name, entry["kind"], entry["settings"].ledger_path) == (
        "cl-isolated",
        "isolated",
        "sinbin_ledger",
        LEDGER,
    )
    profile = default_actor_profile("mender", "prompts/isolated.md.j2")
    assert list(workflow.actors) == ["mender"]
    assert workflow.actors["mender"].profile == profile
    assert profile.config["template"] == "prompts/isolated.md.j2"
    assert "from its isolated CI worker" in profile.template_source
    with pytest.raises(ValueError, match="no packaged persona template prompts/absent.md.j2"):
        default_actor_profile("mender", "prompts/absent.md.j2")


def chart(**options) -> str:
    call = 'source("isolated", "sinbin_ledger", "Isolated ledger", %s)\n' % ", ".join(
        f"{key} = {value!r}" for key, value in {**OPTIONS, **options}.items()
    )
    return ledger_graph(call)


class Rig:
    def __init__(self, tmp_path: Path, labels: list[str], **options) -> None:
        self.web = Store(tmp_path / "web.sqlite3")
        self.dispatch = DispatchStore(tmp_path / "dispatch.sqlite3")
        self.forgejo = FakeForgejo([])
        self.forgejo.login = "claude"
        self.checkout = FakeCheckout(self.forgejo, tmp_path)
        self.checkout.files[LEDGER] = ledger(*labels)
        self.runners = Runners(tmp_path)
        seed_graph_job(self.web, "cl-isolated", "Isolated", "sinbin:o/r", chart())
        current = self.web.graph_bundle("cl-isolated")
        self.web.add_graph_bundle(
            "cl-isolated",
            expected_revision=current.revision,
            source=chart(**options),
            actor_refs=current.actor_refs,
            note="test forge",
        )
        self.service = WatchService(
            "cl-isolated",
            store=self.dispatch.watches,
            web_store=self.web,
            manager=self.runners,
            instance_root=tmp_path,
            environ={"AUTHOR": "author-secret"},
            forge=lambda _config, _token: self.forgejo,
            midden=lambda _config, _token: pytest.fail("a ledger source reads no midden"),
            checkout=lambda _config, _root: self.checkout,
            driver=self.runners.driver,
            runner_ready_timeout=1,
        )

    def sweep(self, after: float) -> dict:
        self.web.submit_watch_trigger("cl-isolated", source="test")
        return asyncio.run(self.service.run_once(now=NOW + timedelta(seconds=after)))

    def turns(self) -> dict[str, tuple[str, str]]:
        return {
            row["label"]: (row["turn"], row["reason"]) for row in self.dispatch.watches.status("cl-isolated")["spans"]
        }


def test_each_entry_is_repaired_by_one_pull_request_and_is_done_when_it_leaves_the_ledger(tmp_path: Path):
    rig = Rig(tmp_path, [ROLL, DOCK], slots=1, repair={"branch_prefix": "bot/ledger-", "max_open": 1})
    # The job's mender was seeded from the workflow's own prompt.
    assert rig.web.actor_revision("cl-isolated", "mender").config["template"] == "prompts/isolated.md.j2"
    [first] = rig.sweep(0)["sweep"]["dispatched"]
    source = rig.service.work.repair_source
    _, items = source.items.open_spans("trunk")
    item = items[0]
    assert source.test_policy(item) == "existing_first"
    assert source.test_policy(replace(item, allow_new_tests=True)) == "open"
    assert source.test_policy(replace(item, reason="Add a regression test.")) == "open"
    assert source.test_policy(replace(item, reason="Do not add a regression test.")) == "existing_first"
    assert source.new_offer_limit(replace(rig.service.config.policy, max_open_pull_requests=1)) == 1
    assert not source.wake_on_director_turn and source.assignment_of(item.id).origin_task is None
    launch = rig.runners.launched[0]
    label = DOCK if launch["task_ref"] == f"span:{item_id(DOCK)}@{TRUNK}" else ROLL
    branch = f"bot/ledger-{item_id(label)}-{label.rpartition(':')[2].replace('_', '-')}"
    prompt = rig.runners.prompts[first]
    assert prompt.startswith("You are freeing one test for o/r from its isolated CI worker.")
    assert f"Test: {label}" in prompt and f"Your branch: {branch}" in prompt
    assert f"Ledger: {LEDGER} at {TRUNK} (https://forge/o/r/src/commit/{TRUNK}/{LEDGER})" in prompt
    assert f"bazel test {label} --config=forgejo --runs_per_test=20" in prompt
    assert "tools/ci/prerun.d/32-isolated-tests.sh" in prompt and "flake span" not in prompt
    other = ROLL if label == DOCK else DOCK
    assert rig.turns()[other] == ("mender", "ready for repair; waiting for a free slot")
    # The repair opens its pull request, which lowers the ledger itself; it merges.
    rig.forgejo.pulls[1401] = pull(1401, head_ref=branch, author="claude")
    rig.web.record_repair(
        command_id="c1",
        activation_id=first,
        span=item_id(label),
        outcome="pull_request",
        pr=1401,
        summary="readiness signal",
        root_cause="watchdog",
        evidence=["20/20"],
    )
    result = asyncio.run(rig.service.run_once(now=NOW + timedelta(seconds=10)))
    assert [row["state"] for row in result["collected"]] == ["opened"]
    assert result["sweep"]["dispatched"] == []
    assert "held: 1 repair pull requests are open" in rig.turns()[other][1]
    rig.forgejo.pulls[1401] = replace(rig.forgejo.pulls[1401], state="closed", merged=True, closed_at=NOW)
    rig.checkout.files[LEDGER] = ledger(other)
    rig.sweep(600)
    assert set(rig.turns()) == {other}
    # A retired ledger is an empty successful reading, not the last nonempty one.
    del rig.checkout.files[LEDGER]
    assert rig.sweep(601)["sweep"] == {"reason": "trigger:test", "open": 0, "dispatched": [], "error": None}
    assert rig.turns() == {}


def test_saved_ledger_actor_replays_after_the_installed_fragment_changes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    rig = Rig(tmp_path, [ROLL])
    watch = rig.service
    assert watch.refresh(NOW) is None
    assert watch.bound.bundle is None
    revision = watch.bound.actor_profile_revisions["mender"]
    _, (item,) = watch.work.repair_source.items.open_spans("trunk")
    context = watch.work._context(
        item,
        "bot/ledger-repair",
        TRUNK,
        TRUNK,
        follow_up={
            "pr": 1401,
            "url": "https://forge/o/r/pulls/1401",
            "title": "Free the worker",
            "head_sha": "a" * 40,
            "base_sha": TRUNK,
            "merge_base": TRUNK,
            "needs": ["changes_requested"],
            "ci_state": "success",
            "ci_contexts": [],
            "reviews": [],
        },
    )
    before = watch.bound.render_prompt("mender", context)
    installed = prompt_fragments.packaged_fragments()
    updated = installed["repair_follow_up"].replace("CI at the head:", "New stock CI text:")
    monkeypatch.setattr(prompt_fragments, "packaged_fragments", lambda: {**installed, "repair_follow_up": updated})
    assert "New stock CI text:" in default_actor_profile("mender", "prompts/isolated.md.j2").template_source
    monkeypatch.setattr(
        prompt_fragments, "packaged_fragments", lambda: pytest.fail("saved actor replay consulted installed fragments")
    )

    watch.bound = None  # Rebind from SQLite as a new watcher would; do not reuse its compiled template.
    assert watch.refresh(NOW) is None
    assert watch.bound.actor_profile_revisions["mender"] == revision
    assert watch.bound.render_prompt("mender", context) == before


def test_a_reviewers_change_request_brings_the_same_session_back_with_this_workflows_prompt(tmp_path: Path):
    rig = Rig(tmp_path, [ROLL])
    [first] = rig.sweep(0)["sweep"]["dispatched"]
    branch = f"bot/ledger-{item_id(ROLL)}-eva-roll-timing-test"
    rig.forgejo.pulls[1401] = pull(1401, head_ref=branch, author="claude")
    rig.web.record_repair(
        command_id="c1",
        activation_id=first,
        span=item_id(ROLL),
        outcome="pull_request",
        pr=1401,
        summary="readiness signal",
        root_cause="watchdog",
        evidence=["20/20"],
    )
    asyncio.run(rig.service.run_once(now=NOW + timedelta(seconds=10)))
    rig.forgejo.review(
        1401,
        "claude-reviewer",
        "REQUEST_CHANGES",
        rig.forgejo.pulls[1401].head_sha,
        "Blocking: the new wait still polls the clock.",
    )
    [again] = rig.sweep(600)["sweep"]["dispatched"]
    prompt = rig.runners.prompts[again]
    assert "that frees //packages/sim:eva_roll_timing_test from its isolated CI worker needs you again" in prompt
    assert "Blocking: the new wait still polls the clock." in prompt and f"Test: {ROLL}, listed in {LEDGER}" in prompt
    assert rig.service.store.pull_held(rig.service.config.repo_key, 1401) and rig.forgejo.labelled == []

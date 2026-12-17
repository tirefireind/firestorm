"""chit's dispatch frontier as a source: read from the shared chit tree, by chit itself."""

from __future__ import annotations

import asyncio
import json
import os
import re
import stat
from datetime import timedelta
from pathlib import Path

import pytest
from watch_rig import NOW, TRUNK, Runners

from firestorm.driver.scheduler import DispatchStore
from firestorm.store import Store
from firestorm.watch.chit import ChitCli, ChitError, parse_frontier
from firestorm.watch.config import validate_source
from firestorm.watch.service import WatchService
from firestorm.workflow import OrchestrationWorkflow, packaged_chart

TREE = "/home/someone/project/chit"
OPTIONS = dict(repo="o/r", root=TREE)


def ticket(tid: str, status: str = "impl", **extra) -> dict:
    return {
        "id": tid,
        "title": f"title of {tid}",
        "milestone": "M0",
        "kind": "work",
        "status": status,
        "components": ["netcode"],
        "claim": None,
        "hold": None,
        "charter": None,
        "unblocks": 0,
        **extra,
    }


def test_the_frontier_reads_in_chits_own_order_with_why_each_ticket_is_where_it_is():
    ready = parse_frontier(json.dumps([ticket("M0-b", "impl-review", unblocks=3), ticket("M0-a", "open")]), "ready")
    assert [(item.id, item.turn, item.status) for item in ready] == [
        ("M0-b", "ready", "impl-review"),
        ("M0-a", "ready", "open"),
    ]
    assert ready[0].reason == "impl-review; unblocks 3; netcode"
    assert ready[1].reason == "open; netcode"
    [held] = parse_frontier(
        json.dumps([ticket("M0-149", "open", hold={"by": "claude", "reason": "overlaps M0-050"})]), "held"
    )
    assert (held.turn, held.reason) == ("held", "held by claude: overlaps M0-050")
    [blocked] = parse_frontier(json.dumps([ticket("M0-9", "open", charter="CH-24")]), "blocked")
    assert (blocked.turn, blocked.reason) == ("blocked", "its charter CH-24 is not locked")
    assert parse_frontier("[]", "ready") == []


@pytest.mark.parametrize("text", ["", "not json", "{}", '[{"title": "no id"}]', '[{"id": 7, "title": "x"}]'])
def test_output_chit_did_not_mean_is_refused_rather_than_read_as_an_empty_frontier(text: str):
    with pytest.raises(ChitError, match="chit ready"):
        parse_frontier(text, "ready")


@pytest.mark.parametrize(
    "change,complaint",
    [
        ({"role": "owner"}, "a chit_frontier source starts no agent"),
        ({"slots": 2}, "unknown settings \\['slots'\\]"),
        ({"credential": "env:X"}, "unknown settings \\['credential'\\]"),
        # The shared tree is read where it is: never a branch fetched into a clone of the source's own.
        ({"clone": "ssh://forge/o/r.git"}, "unknown settings \\['clone'\\]"),
        ({"tree": "chit"}, "unknown settings \\['tree'\\]"),
        ({"root": "chit"}, "root is the shared chit tree's absolute path"),
        ({"scope": {"milestones": "M0"}}, "scope.milestones must be a list of milestone ids"),
        ({"scope": {"labels": []}}, "scope takes only \\['milestones'\\]"),
    ],
)
def test_a_frontier_source_is_checked_by_name_and_by_value(change: dict, complaint: str):
    with pytest.raises(ValueError, match=complaint):
        validate_source("frontier", "chit_frontier", {**OPTIONS, **change})
    for missing in OPTIONS:
        with pytest.raises(ValueError, match=f"{missing} is required"):
            validate_source("frontier", "chit_frontier", {k: v for k, v in OPTIONS.items() if k != missing})
    settings = validate_source("frontier", "chit_frontier", {**OPTIONS, "scope": {"milestones": ["M0", "triage"]}})
    assert (settings.kind, settings.role, str(settings.chit_root), settings.policy.milestones, settings.login) == (
        "chit_frontier",
        None,
        TREE,
        ("M0", "triage"),
        "",
    )
    assert str(validate_source("frontier", "chit_frontier", {**OPTIONS, "root": "~/chit"}).chit_root) == str(
        Path("~/chit").expanduser()
    )


def test_the_packaged_workflow_reads_the_frontier_and_binds_no_persona(tmp_path: Path):
    workflow = OrchestrationWorkflow()
    workflow.load(source=packaged_chart("deliver"))
    [(name, entry)] = workflow.sources.items()
    assert (workflow.name, name, entry["kind"], entry["settings"].chit_root) == (
        "cl-deliver",
        "frontier",
        "chit_frontier",
        Path("~/Documents/hobby/contact-light/chit").expanduser(),
    )
    assert workflow.roles == () and workflow.actors == {}
    web = Store(tmp_path / "web.sqlite3")
    assert web.create_source_job("deliver")["job_id"] == "cl-deliver"
    assert web.job("cl-deliver")["tracker"] == "chit:contact-light/source"
    assert web.graph_bundle("cl-deliver")["persona_refs"] == {}


class FakeChit:
    """chit's answers by argv, and every call it was asked."""

    def __init__(self) -> None:
        self.answers: dict[tuple[str, ...], list[dict]] = {}
        self.calls: list[tuple[Path, tuple[str, ...]]] = []
        self.fail: str | None = None
        self.at = TRUNK

    def head(self, root: Path) -> str:
        return self.at

    def run(self, root: Path, *args: str) -> str:
        self.calls.append((root, args))
        if self.fail:
            raise ChitError(self.fail)
        return json.dumps(self.answers.get(args, []))


def chart(**options) -> str:
    call = 'source("frontier", "chit_frontier", "Ready tickets", %s)\n' % ", ".join(
        f"{key} = {value!r}" for key, value in {**OPTIONS, **options}.items()
    )
    text, replaced = re.subn(r"(?ms)^source\(.*?^\)\n", lambda _match: call, packaged_chart("deliver"), count=1)
    assert replaced == 1
    return text


class Rig:
    def __init__(self, tmp_path: Path, **options) -> None:
        self.web = Store(tmp_path / "web.sqlite3")
        self.dispatch = DispatchStore(tmp_path / "dispatch.sqlite3")
        self.chit = FakeChit()
        self.runners = Runners(tmp_path)
        assert self.web.create_source_job("deliver")["job_id"] == "cl-deliver"
        current = self.web.graph_bundle("cl-deliver")
        self.web.add_graph_bundle(
            "cl-deliver",
            expected_revision=current["revision"],
            source=chart(**options),
            persona_refs=current["persona_refs"],
            note="test tree",
        )
        self.service = WatchService(
            "cl-deliver",
            store=self.dispatch.watches,
            web_store=self.web,
            manager=self.runners,
            instance_root=tmp_path,
            environ={},
            forge=lambda _config, _token: pytest.fail("a frontier source uses no forge"),
            midden=lambda _config, _token: pytest.fail("a frontier source reads no midden"),
            checkout=lambda _config, _root: pytest.fail("the shared tree is read in place"),
            chit=lambda _config: self.chit,
            driver=self.runners.driver,
            runner_ready_timeout=1,
        )

    def sweep(self, after: float) -> dict:
        self.web.submit_watch_trigger("cl-deliver", source="test")
        return asyncio.run(self.service.run_once(now=NOW + timedelta(seconds=after)))

    def rows(self) -> list[tuple[str, str, str]]:
        return [
            (row["ticket"], row["turn"], row["status"]) for row in self.dispatch.watches.status("cl-deliver")["tickets"]
        ]


def test_each_sweep_asks_chit_about_the_shared_tree_and_starts_nothing(tmp_path: Path):
    rig = Rig(tmp_path)
    rig.chit.answers[("ready", "--json")] = [ticket("M0-b", "impl-review", unblocks=2), ticket("M0-a", "open")]
    rig.chit.answers[("ready", "--json", "--held")] = [ticket("M0-149", "open", hold={"by": "claude", "reason": "x"})]
    result = rig.sweep(0)
    assert result["sweep"] == {"reason": "trigger:test", "open": 2, "dispatched": [], "error": None}
    assert rig.runners.launched == [] and rig.service.scheduler.waiting == {}
    # chit is asked about the shared tree, where it keeps its record; nothing is cloned or checked out.
    tree = Path(TREE)
    assert not (tmp_path / "watch" / "cl-deliver").exists()
    assert [call for call in rig.chit.calls] == [
        (tree, ("ready", "--json")),
        (tree, ("ready", "--json", "--held")),
        (tree, ("ready", "--json", "--blocked")),
    ]
    # chit's own ranking is kept: the ready frontier first, then what is withheld.
    assert rig.rows() == [("M0-b", "ready", "impl-review"), ("M0-a", "ready", "open"), ("M0-149", "held", "open")]
    [first] = [row for row in rig.dispatch.watches.status("cl-deliver")["tickets"] if row["ticket"] == "M0-b"]
    assert (first["title"], first["reason"], first["tree_sha"], first["unblocks"]) == (
        "title of M0-b",
        "impl-review; unblocks 2; netcode",
        TRUNK,
        2,
    )


def test_a_ticket_keeps_its_since_until_its_turn_or_status_moves(tmp_path: Path):
    rig = Rig(tmp_path)
    rig.chit.answers[("ready", "--json")] = [ticket("M0-a", "open"), ticket("M0-b", "impl")]
    rig.sweep(0)
    rig.chit.answers[("ready", "--json")] = [ticket("M0-a", "impl"), ticket("M0-b", "impl")]
    rig.sweep(600)
    since = {row["ticket"]: row["since"] for row in rig.dispatch.watches.status("cl-deliver")["tickets"]}
    assert since["M0-b"] == NOW.isoformat()
    assert since["M0-a"] == (NOW + timedelta(seconds=600)).isoformat()
    # A ticket taken off the frontier leaves the reading.
    rig.chit.answers[("ready", "--json")] = [ticket("M0-b", "impl")]
    rig.sweep(1200)
    assert rig.rows() == [("M0-b", "ready", "impl")]


def test_a_scoped_source_asks_for_each_milestone_and_reads_a_ticket_once(tmp_path: Path):
    rig = Rig(tmp_path, scope={"milestones": ["M0", "triage"]})
    rig.chit.answers[("ready", "--json", "-m", "M0")] = [ticket("M0-a")]
    # A ticket two answers name is read once, as the first named it.
    rig.chit.answers[("ready", "--json", "-m", "triage")] = [ticket("BUG-1", "open"), ticket("M0-a", "design")]
    rig.sweep(0)
    assert [args for _root, args in rig.chit.calls][:2] == [
        ("ready", "--json", "-m", "M0"),
        ("ready", "--json", "-m", "triage"),
    ]
    assert rig.rows() == [("M0-a", "ready", "impl"), ("BUG-1", "ready", "open")]


def test_a_failed_read_is_the_sweeps_error_and_the_last_reading_stands(tmp_path: Path):
    rig = Rig(tmp_path)
    rig.chit.answers[("ready", "--json")] = [ticket("M0-a")]
    rig.sweep(0)
    rig.chit.fail = "chit ready exited 2: no chits.toml"
    assert rig.sweep(600)["sweep"]["error"] == "chit ready exited 2: no chits.toml"
    assert rig.dispatch.watches.status("cl-deliver")["watch"]["last_error"] == "chit ready exited 2: no chits.toml"
    assert rig.rows() == [("M0-a", "ready", "impl")]
    # A later query in the same reading can fail after ready tickets were read.
    # Neither the partial new frontier nor an empty reading should be published.
    rig.chit.fail = None
    rig.chit.answers[("ready", "--json")] = [ticket("M0-b")]
    rig.chit.answers[("ready", "--json", "--blocked")] = [{"id": ""}]
    assert rig.sweep(601)["sweep"]["error"] == "chit ready answered something other than a list of tickets"
    assert rig.rows() == [("M0-a", "ready", "impl")]
    rig.chit.answers.clear()
    assert rig.sweep(602)["sweep"] == {"reason": "trigger:test", "open": 0, "dispatched": [], "error": None}
    assert rig.rows() == []


def test_chit_is_run_on_the_named_tree_whatever_root_its_environment_names(tmp_path: Path):
    fake = tmp_path / "bin" / "chit"
    fake.parent.mkdir()
    fake.write_text(
        '#!/bin/sh\nprintf \'{"argv": "%s", "url": "%s", "root": "%s"}\' '
        '"$*" "${CHIT_URL-unset}" "${CHIT_ROOT-unset}"\n'
    )
    fake.chmod(fake.stat().st_mode | stat.S_IXUSR)
    # How the tree is served (by chitd or not) is chit's to say; which tree is the source's.
    cli = ChitCli(executable=str(fake), environ={**os.environ, "CHIT_URL": "http://chitd", "CHIT_ROOT": "/elsewhere"})
    assert json.loads(cli.run(tmp_path, "ready", "--json")) == {
        "argv": f"--root {tmp_path} ready --json",
        "url": "http://chitd",
        "root": "unset",
    }
    fake.write_text("#!/bin/sh\necho 'no chits.toml here' >&2\nexit 2\n")
    with pytest.raises(ChitError, match="chit ready exited 2: no chits.toml here"):
        cli.run(tmp_path, "ready", "--json")
    with pytest.raises(ChitError, match="chit ready could not run"):
        ChitCli(executable=str(tmp_path / "absent")).run(tmp_path, "ready")

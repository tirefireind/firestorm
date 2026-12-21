"""Replay exact shipped policies through the dispatcher, with no live transports."""

import asyncio
import hmac
import json
import os
import subprocess
from copy import copy
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from shutil import copyfile
from types import SimpleNamespace

import pytest
from firestorm.testing.scenario_log import assert_effects
from starlette.applications import Starlette
from starlette.testclient import TestClient
from watch_rig import NOW, TRUNK, FakeCheckout, FakeForgejo, Runners, pull

from firestorm.bundles.manifest import build_stormfile, digest, install, read_pin, validate_current
from firestorm.bundles.reconcile import reconcile_project_stormfile
from firestorm.bundles.rule_graph import RuleGraph
from firestorm.driver.scheduler import DispatchStore
from firestorm.plugins.forgejo import ForgejoError
from firestorm.plugins.git import CheckoutError
from firestorm.store import Store
from firestorm.watch import commands, supervise
from firestorm.watch.rebase import GitRebase
from firestorm.watch.review_publication import PUBLICATION
from firestorm.watch.service import WatchService
from firestorm.watch.web import watch_routes
from firestorm.watch.webhook_service import WebhookService

HEAD, BASE, NEXT, FORK = (digit * 40 for digit in "abce")
PR = 17
ACCOUNTS = {
    "FIRESTORM_AUTHOR_TOKEN": "claude",
    "FIRESTORM_REVIEWER_TOKEN": "claude-reviewer",
    "WIDGET_AUTHOR_TOKEN": "widget-bot",
    "WIDGET_REVIEWER_TOKEN": "widget-reviewer",
}
SECRETS = {ref: f"scenario-token-for-{login}" for ref, login in ACCOUNTS.items()}
LOGINS = {SECRETS[ref]: login for ref, login in ACCOUNTS.items()}


@pytest.fixture
def runfiles():
    return Path(os.environ["TEST_SRCDIR"]) / os.environ["TEST_WORKSPACE"]


class DispatchReplay:
    def __init__(self, root):
        self.root = root
        self.web = Store(root / "web.sqlite3", seed_demo=False)
        self.dispatch = DispatchStore(root / "dispatch.sqlite3")
        self.forge = FakeForgejo([])
        self.forge.writable_branch_head = self.forge.unprotected_branch_head
        self.checkout = FakeCheckout(self.forge, root)
        self.runners = Runners(root)

    def forge_client(self, _config, token):
        # Share one forge's data across author and reviewer credentials.
        login = LOGINS[token]
        if login == self.forge.login:
            return self.forge
        client = copy(self.forge)
        client.whoami = lambda: login
        return client

    def service(self, job):
        return WatchService(
            job,
            store=self.dispatch.watches,
            web_store=self.web,
            manager=self.runners,
            instance_root=self.root,
            environ=SECRETS,
            forge=self.forge_client,
            checkout=lambda *_: self.checkout,
            midden=lambda *_: pytest.fail("unexpected Midden access"),
            driver=self.runners.driver,
            messenger=self.runners.messenger,
            runner_ready_timeout=1,
        )

    def client(self):
        runtime = SimpleNamespace(store=self.web, driver_path=self.root / "dispatch.sqlite3")
        return TestClient(Starlette(routes=watch_routes(lambda: runtime, None, None)))

    def review(self, job, *, project, forge):
        self.web.register_bundle_job(job, job, f"forgejo:{project}", project=project, forge=forge)
        return self.service(job)

    def prime(self, name, template, project):
        job = commands.create_supervisor(
            self.web,
            name=name,
            title="Replay shipped storm",
            goal="Follow this task pull.",
            project=project,
            template=template,
            instance_root=self.root,
        )["job_id"]
        return self.service(job)

    def tick(self, service, seconds, *, no_actor_receipts=()):
        result = asyncio.run(service.run_once(now=NOW + timedelta(seconds=seconds)))
        assert not result.get("fault"), result
        assert tuple(row["reason"] for row in result.get("admission_failed", ())) == no_actor_receipts, result
        if result["sweep"] is not None:
            assert result["sweep"]["error"] is None, result
        return result

    def decision(self, service, chart, phase, entity=f"pr:{PR}"):
        return self.dispatch.watches.q.latest_decision_trace(
            watch_id=service.job_id,
            chart=chart,
            phase=phase,
            entity_key=entity,
        )

    def report(self, activation, head=HEAD):
        [launch] = [row for row in self.runners.launched if row["activation_id"] == activation]
        assert (launch["role"], launch["task_ref"]) == ("critic", f"pr:{PR}@{head}")
        self.web.record_pr_review(
            command_id=f"report-{activation}",
            activation_id=activation,
            pr=PR,
            head_sha=head,
            verdict="approve",
            body="No blocking findings.",
            summary="Approved.",
            checks=[],
        )

    def assert_post(self, service, activation, manifest, head=HEAD, *, previous_heads=()):
        assert_effects(
            [[(r["pr"], r["event"], r["commit_id"]) for r in self.forge.posted]],
            [[(PR, "APPROVED", commit) for commit in (*previous_heads, head)]],
        )
        entity = f"publication:{activation}"
        write = self.decision(service, PUBLICATION, "write", entity)
        settle = self.decision(service, PUBLICATION, "settle", entity)
        assert write.revision == settle.revision == manifest
        assert json.loads(write.observation_json)["facts"]["head"] == head
        facts = json.loads(settle.observation_json)["facts"]
        assert (facts["outcome"], facts["review_id"], facts["receipt_live"]) == (
            "posted",
            len(previous_heads) + 1,
            True,
        )

    def request_refresh(self, activation, branch, *, command_id="refresh"):
        commands.submit(
            self.web,
            dispatch_path=self.root / "dispatch.sqlite3",
            command_id=command_id,
            activation_id=activation,
            action="refresh_trusted_ref",
            payload={"branch": branch},
        )


def git(path, *args):
    return subprocess.run(
        [
            "git",
            "-C",
            str(path),
            "-c",
            "user.name=Replay",
            "-c",
            "user.email=replay@example.test",
            "-c",
            "commit.gpgSign=false",
            "-c",
            "core.hooksPath=/dev/null",
            *args,
        ],
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()


def signed(body, secret):
    return {"X-Forgejo-Event": "pull_request", "X-Forgejo-Signature": hmac.digest(secret, body, "sha256").hex()}


def test_source_capacity_overrides_bind_to_their_consumers(tmp_path, runfiles):
    log = DispatchReplay(tmp_path)
    bundle = build_stormfile(runfiles / ".firestorm/Stormfile")
    install(bundle, tmp_path, environ=SECRETS, now=NOW)
    project = {"forge": "https://git.tirefireind.us", "name": "arrdem/source", "trusted_ref": "trunk"}
    review = log.review("source-review", project=project["name"], forge=project["forge"])
    prime = log.prime("tuned", "logic-audit-prime", project)

    def settings(job):
        return commands.job_settings(log.web, job.job_id, instance_root=tmp_path)

    defaults = settings(prime)
    for job, values in (
        (review, {"review-slots": 7}),
        (prime, {"task-slots": 4, "task-max-open": 8}),
    ):
        log.web.set_tunable_overrides(
            job.job_id, bundle.manifest.get("params", {}), values, updated_by="operator", reason="Capacity test"
        )

    assert settings(review).slots == 7
    tuned = settings(prime)
    assert (tuned.slots, tuned.policy.max_open_pull_requests) == (4, 8)
    assert tuned.allocation == defaults.allocation


@pytest.fixture(params=["source", "full", "saved-without-offer-slots"])
def prime_offers(request, tmp_path, runfiles, monkeypatch):
    log = DispatchReplay(tmp_path)
    if request.param == "full":
        stormfile, template = "projects/firestorm/storms/full.Stormfile", "widget-prime"
        project = {"forge": "https://forge.example.com", "name": "example/widget", "trusted_ref": "main"}
    else:
        stormfile, template = ".firestorm/Stormfile", "logic-audit-prime"
        project = {"forge": "https://git.tirefireind.us", "name": "arrdem/source", "trusted_ref": "trunk"}
    bundle = build_stormfile(runfiles / stormfile)
    if request.param == "saved-without-offer-slots":
        # Save a template with the old slot shape. With no module in its pin,
        # the host must use the installed graphs rather than a pinned export.
        [target] = bundle.named_targets(template)
        for slot in ("head_offer", "task_offer"):
            del target["attr"][slot]
        layer = bundle.manifest["modules"].pop("@firestorm//defs:offers.star")
        bundle.manifest["layers"].remove(layer)
        del bundle.layers[layer]
    else:
        monkeypatch.setattr(supervise, "_default_offer_graph", lambda slot: pytest.fail(f"unpinned {slot}"))
    decisions = {"head_offer": [], "task_offer": []}
    evaluate = RuleGraph.evaluate

    def evaluate_offer(graph, args, records, **kwargs):
        result, path = evaluate(graph, args, records, **kwargs)
        if graph.name in decisions:
            decisions[graph.name].append((args, result))
        return result, path

    monkeypatch.setattr(RuleGraph, "evaluate", evaluate_offer)
    install(bundle, tmp_path, environ=SECRETS, now=NOW)
    log.forge.branches[project["trusted_ref"]] = BASE
    prime = log.prime("offers", template, project)
    log.tick(prime, 0)
    assert prime.bound.manifest_id == bundle.manifest_id
    return log, prime, decisions


def test_prime_head_offer_dispatch(prime_offers):
    log, prime, observed = prime_offers
    decisions = observed["head_offer"]
    [head] = log.runners.launched
    origin = head["activation_id"]
    assert_effects(decisions, [(["", False, False, ""], "offer")])
    decisions.clear()
    log.web.submit_watch_trigger(prime.job_id, source="scenario")
    assert log.tick(prime, 1)["sweep"]["dispatched"] == []
    assert not decisions  # Running heads are refused before policy evaluation.

    timer = log.web.schedule_agent_wake(origin, "timer", 10, "Check back", now=NOW)
    asyncio.run(prime.close(origin, "finished", NOW + timedelta(seconds=2), detail="waiting"))
    log.web.set_job_state(prime.job_id, "done")
    log.web.submit_watch_trigger(prime.job_id, source="scenario")
    assert log.tick(prime, 9)["sweep"]["dispatched"] == []
    assert_effects(decisions, [(["finished", False, False, ""], "settle")])
    assert log.web.q.agent_wake(id=timer["wake_id"]).state == "pending"
    decisions.clear()

    sweep = log.tick(prime, 10)["sweep"]
    assert sweep["reason"] == "scheduled_wake"
    [receiver] = sweep["dispatched"]
    assert receiver != origin
    assert_effects(decisions, [(["finished", False, True, ""], "offer")])
    assert log.tick(prime, 11)["agent_wakes_fired"] == 1
    [message] = log.web.pending_session_messages(receiver)
    assert message.message == "[Scheduled wake] Check back"
    assert log.web.q.agent_wake(id=timer["wake_id"]).state == "fired"
    assert log.web.claim_agent_wake_message(message.idempotency_key, receiver)
    assert log.web.finish_session_message_delivery(message.idempotency_key, "accepted", session_id=receiver)
    assert not log.tick(prime, 12).get("agent_wakes_fired")

    asyncio.run(prime.close(receiver, "finished", NOW + timedelta(seconds=13), detail="done"))
    log.web.set_job_state(prime.job_id, "done")
    prime.work.records.event(prime.job_id, "An operator asked for more work", NOW + timedelta(seconds=14))
    log.web.submit_watch_trigger(prime.job_id, source="scenario")
    decisions.clear()
    [receiver] = log.tick(prime, 15)["sweep"]["dispatched"]
    assert_effects(decisions, [(["finished", False, False, "event"], "reopen")])
    assert log.web.job(prime.job_id)["state"] == "running"

    # A second exact wake cannot reuse the workspace while the retiring runner refuses to stop.
    timer = log.web.schedule_agent_wake(receiver, "retiring", 20, "Wait for release", now=NOW)
    log.runners.refuse_until_settled = True
    asyncio.run(prime.close(receiver, "finished", NOW + timedelta(seconds=16), detail="retiring"))
    assert receiver in prime.stopping
    decisions.clear()
    assert log.tick(prime, 20)["sweep"]["dispatched"] == []
    assert not decisions
    assert log.web.q.agent_wake(id=timer["wake_id"]).state == "pending"


@pytest.mark.parametrize(
    ("debt", "focus", "order", "rank"),
    [
        ({"alpha": ["1", "2"], "zeta": ["1"]}, ["alpha"], [2, 1], {"ledger": "zeta", "priority": -10}),
        ({"alpha": ["1"], "zeta": ["1"]}, ["zeta"], [2, 1], {"ledger": "zeta", "priority": -10}),
        ({"zeta": ["1"], "alpha": ["1"]}, [], [1, 2], {"ledger": "alpha", "priority": -10}),
        ({"alpha": [], "zeta": []}, ["zeta"], [1, 2], None),
    ],
    ids=["smaller-before-focus", "focus-breaks-tie", "name-breaks-tie", "no-debt"],
)
def test_prime_task_offer_dispatch(prime_offers, monkeypatch, debt, focus, order, rank):
    log, prime, observed = prime_offers
    decisions = observed["task_offer"]
    records = prime.work.records
    base = f"{prime.config.policy.branch_prefix}working"
    records.add_branch(prime.job_id, base, prime.config.trusted_ref, BASE, NOW)
    log.forge.branches[base] = BASE
    for name in ("alpha", "zeta"):
        records.add_task(prime.job_id, title=f"Work on {name}", brief="Continue the burndown.", base=base, now=NOW)
    records.put_goal_loop(prime.job_id, {"grade": "B", "summary": "Work remains", "focus_ledgers": focus}, NOW)
    monkeypatch.setattr(prime.work.ledgers, "debt_rows", lambda *_: debt)
    decisions.clear()
    log.web.submit_watch_trigger(prime.job_id, source="scenario")
    dispatched = log.tick(prime, 1)["sweep"]["dispatched"]
    assert len(dispatched) == 2
    assert_effects(
        [(row["role"], row["task_ref"]) for row in log.runners.launched[1:]],
        [("mender", f"span:{task}@{TRUNK}") for task in order],
    )
    assert_effects(decisions, [([{name: len(rows) for name, rows in debt.items()}, focus[0] if focus else ""], rank)])


def _revised_source(runfiles, edits):
    """Change pinned policy bytes without changing their slot references or the worker binding."""
    revised = build_stormfile(runfiles / ".firestorm/Stormfile")
    for module, substitutions in edits.items():
        label = f"@firestorm//defs:{module}"
        old = revised.manifest["modules"][label]
        source = revised.layers.pop(old)
        for before, after in substitutions.items():
            assert source.count(before) == 1
            source = source.replace(before, after)
        new = digest(source)
        revised.manifest["modules"][label] = new
        revised.layers[new] = source
    revised.manifest["layers"] = sorted(revised.layers)
    validate_current(revised)
    return revised


@pytest.mark.parametrize("prime_offers", ["source", "saved-without-offer-slots"], indirect=True)
def test_live_prime_offer_repin(prime_offers, runfiles, tmp_path, monkeypatch):
    log, prime, observed = prime_offers
    work, initial_bound = prime.work, prime.bound
    [head] = log.runners.launched
    origin = head["activation_id"]
    base = f"{prime.config.policy.branch_prefix}working"
    work.records.add_branch(prime.job_id, base, prime.config.trusted_ref, TRUNK, NOW)
    log.forge.branches[base] = TRUNK
    debt = {"alpha": ["1"], "zeta": ["1", "2"]}
    monkeypatch.setattr(work.ledgers, "debt_rows", lambda *_: debt)
    assert work.smallest_debt_ledger(debt) == "alpha"
    current = f"{base} already contains {prime.config.trusted_ref} at {TRUNK[:10]}"
    assert work.refreshes.request(base) == current

    revised = _revised_source(
        runfiles,
        {
            "offers.star": {
                '    if conversation or state != "finished" or wake:': (
                    '    if wake:\n        return "wait"\n    if conversation or state != "finished":'
                ),
                "key = (count,": "key = (-count,",
            },
            "trusted_ref_refresh.star": {'return "pending" if f.pending else "inspect"': 'return "wait"'},
        },
    )
    assert revised.manifest_id != initial_bound.manifest_id

    timer = log.web.schedule_agent_wake(origin, "repin", 10, "Use the new policy", now=NOW)
    asyncio.run(prime.close(origin, "finished", NOW + timedelta(seconds=2), detail="waiting"))
    log.web.set_job_state(prime.job_id, "done")
    for name in ("alpha", "zeta"):
        work.records.add_task(prime.job_id, title=f"Work on {name}", brief="Continue burndown.", base=base, now=NOW)
    install(revised, tmp_path, environ=SECRETS, now=NOW + timedelta(seconds=10))
    observed["head_offer"].clear()
    dispatched = log.tick(prime, 10)["sweep"]["dispatched"]
    assert prime.work is work and prime.bound is not initial_bound
    assert prime.bound.manifest_id == revised.manifest_id
    assert_effects(observed["head_offer"], [(["finished", False, True, ""], "wait")])
    assert log.web.q.agent_wake(id=timer["wake_id"]).state == "pending"
    assert_effects(
        [(row["role"], row["task_ref"]) for row in log.runners.launched[1:]],
        [("mender", f"span:{task}@{TRUNK}") for task in (2, 1)],
    )
    assert len(dispatched) == 2
    assert work.smallest_debt_ledger(debt) == "zeta"
    assert work.refreshes.request(base) == f"trusted-ref refresh deferred for {base}"

    # Reapply the original pin: the same wake is now allowed, and absent slots
    # (in the saved case) go back to the installed default rather than staying on B.
    install(read_pin(tmp_path, initial_bound.manifest_id), tmp_path, environ=SECRETS, now=NOW + timedelta(seconds=11))
    observed["head_offer"].clear()
    [receiver] = log.tick(prime, 11)["sweep"]["dispatched"]
    assert receiver != origin and prime.work is work
    assert prime.bound.manifest_id == initial_bound.manifest_id
    assert_effects(observed["head_offer"], [(["finished", False, True, ""], "offer")])
    assert work.smallest_debt_ledger(debt) == "alpha"
    assert work.refreshes.request(base) == current
    assert log.tick(prime, 12)["agent_wakes_fired"] == 1


@pytest.mark.parametrize("prime_offers", ["source"], indirect=True)
def test_failed_prime_repin_sweep_withdraws_old_offers(prime_offers, runfiles, tmp_path, monkeypatch):
    log, prime, _ = prime_offers
    log.web.set_tunable_overrides(
        prime.job_id, prime.bound.bundle.manifest["params"], {"task-slots": 1}, updated_by="operator", reason="One slot"
    )
    assert prime.refresh(NOW) is None and prime.config.slots == 1
    work = prime.work
    base = f"{prime.config.policy.branch_prefix}working"
    work.records.add_branch(prime.job_id, base, prime.config.trusted_ref, TRUNK, NOW)
    log.forge.branches[base] = TRUNK
    monkeypatch.setattr(work.ledgers, "debt_rows", lambda *_: {"alpha": ["1"], "zeta": ["1", "2"]})

    def add_task(name):
        return work.records.add_task(prime.job_id, title=name, brief="Continue burndown.", base=base, now=NOW)

    occupied = add_task("occupy the slot")
    log.web.submit_watch_trigger(prime.job_id, source="scenario")
    [blocker] = log.tick(prime, 1)["sweep"]["dispatched"]
    alpha, zeta = add_task("alpha"), add_task("zeta")
    log.web.submit_watch_trigger(prime.job_id, source="scenario")
    assert log.tick(prime, 2)["sweep"]["dispatched"] == []
    assert prime.free_slots() == []
    assert {r.key: r.priority for r in prime.scheduler.waiting.values()} == {f"span:{alpha}": -10, f"span:{zeta}": 0}

    revised = _revised_source(runfiles, {"offers.star": {"key = (count,": "key = (-count,"}})
    now = NOW + timedelta(seconds=3)
    install(revised, tmp_path, environ=SECRETS, now=now)
    work.records.close_task(prime.job_id, occupied, "no_change", "slot freed", now)
    asyncio.run(prime.close(blocker, "no_change", now, detail="slot freed"))
    assert len(prime.free_slots()) == 1

    def unavailable():
        raise ForgejoError("forge temporarily unavailable", status=503)

    with monkeypatch.context() as failed_poll:
        failed_poll.setattr(work.forgejo, "open_pulls", unavailable)
        result = asyncio.run(prime.run_once(now=now))
    assert prime.work is work and prime.bound.manifest_id == revised.manifest_id
    assert result["sweep"]["reason"] == "bundle_changed"
    assert result["sweep"]["error"] == "forge temporarily unavailable"
    assert result["sweep"]["dispatched"] == []
    assert not prime.scheduler.waiting and len(prime.free_slots()) == 1

    log.web.submit_watch_trigger(prime.job_id, source="scenario")
    [started] = log.tick(prime, 4)["sweep"]["dispatched"]
    assert log.runners.launched[-1]["activation_id"] == started
    assert log.runners.launched[-1]["task_ref"] == f"span:{zeta}@{TRUNK}"
    assert set(prime.scheduler.waiting) == {(prime.job_id, f"span:{alpha}")}


@pytest.mark.parametrize(
    ("stormfile", "template", "forge", "repo", "trusted_ref", "missing_slot"),
    [
        (".firestorm/Stormfile", "logic-audit-prime", "https://git.tirefireind.us", "arrdem/source", "trunk", False),
        (
            "projects/firestorm/storms/full.Stormfile",
            "widget-prime",
            "https://forge.example.com",
            "example/widget",
            "main",
            False,
        ),
        (".firestorm/Stormfile", "logic-audit-prime", "https://git.tirefireind.us", "arrdem/source", "trunk", True),
    ],
    ids=["source", "full", "saved-without-refresh-slot"],
)
def test_trusted_ref_refresh_dispatch(
    tmp_path, runfiles, monkeypatch, stormfile, template, forge, repo, trusted_ref, missing_slot
):
    log = DispatchReplay(tmp_path)
    bundle = build_stormfile(runfiles / stormfile)
    slot = "trusted_ref_refresh"
    label = "@firestorm//defs:trusted_ref_refresh.star"
    if missing_slot:
        # Round-trip the old shape: neither a slot nor a layer to resolve.
        [target] = bundle.named_targets(template)
        del target["attr"][slot]
        layer = bundle.manifest["modules"].pop(label)
        bundle.manifest["layers"].remove(layer)
        del bundle.layers[layer]
    install(bundle, tmp_path, environ=SECRETS, now=NOW)
    prime = log.prime("refresh", template, {"forge": forge, "name": repo, "trusted_ref": trusted_ref})
    log.forge.branches[trusted_ref] = BASE
    monkeypatch.setattr(log.checkout, "fetch_ref", log.checkout.fetch_tracked)
    log.tick(prime, 0)
    assert prime.bound.manifest_id == bundle.manifest_id
    [head] = log.runners.launched
    activation = head["activation_id"]

    policy = prime.bound.attr_graph(slot)
    if missing_slot:
        assert policy is None
        assert slot not in prime.bound.target["attr"] and label not in prime.bound.bundle.manifest["modules"]
    else:
        assert prime.bound.target["attr"][slot] == {"kind": "graph_ref", "label": label, "name": slot}
        assert policy is not None

    decisions = []
    evaluate = RuleGraph.evaluate

    def evaluate_refresh(graph, args, records, **kwargs):
        result, path = evaluate(graph, args, records, **kwargs)
        if graph.name == slot:
            assert graph is policy  # Dispatch must use this binding, not a graph loaded from ambient code.
            decisions.append((args[0], result))
        return result, path

    monkeypatch.setattr(RuleGraph, "evaluate", evaluate_refresh)
    working = f"{prime.config.policy.branch_prefix}working"
    denied = f"{prime.config.policy.branch_prefix}not-owned"
    log.forge.branches.update({working: BASE, denied: HEAD})
    prime.work.records.add_branch(prime.job_id, working, trusted_ref, BASE, NOW)
    candidate, second_candidate = "f" * 40, "1" * 40
    conflict = False
    move_during_prepare = {}
    attempts, pushes = [], []

    def replay(_git, trusted):
        attempts.append(trusted)
        if conflict:
            raise CheckoutError("conflict")
        log.forge.branches.update(move_during_prepare)
        return candidate if trusted == BASE else second_candidate

    def git_transport(_git, *args, **kwargs):
        if args[0] == "push":
            _, _, lease, url, refspec = args
            branch = f"refs/heads/{working}"
            expected_head = log.forge.branches[working]
            assert lease == f"--force-with-lease={branch}:{expected_head}"
            assert url == f"{forge}/{repo}.git"
            assert kwargs["credentials"]["repo"] == repo
            sha, destination = refspec.split(":", 1)
            assert destination == branch
            pushes.append((sha, expected_head, log.forge.branches[trusted_ref]))
            log.forge.branches[working] = sha
            raise CheckoutError("response lost after push")
        assert args[0] in {"update-ref", "rev-list"}
        return ""

    checkout_at = log.checkout.checkout_at

    def checkout(path, sha, *, skip_lfs):
        assert skip_lfs
        return checkout_at(path, sha)

    monkeypatch.setattr(log.checkout, "checkout_at", checkout)
    monkeypatch.setattr(GitRebase, "run", git_transport)
    monkeypatch.setattr(GitRebase, "linear_candidate", replay)
    monkeypatch.setattr(GitRebase, "paths", lambda *_: {"widget.py"})

    def ask(id_, branch=working):
        log.request_refresh(activation, branch, command_id=id_)

    def assert_decisions(expected, *, tail=False):
        if missing_slot:
            assert decisions == []
        else:
            assert_effects(decisions[-len(expected) :] if tail else decisions, expected)

    def row():
        return log.dispatch.watches.q.working_ref_rebase(watch_id=prime.job_id, target=working)

    ask("not-owned", denied)
    ask("trusted-ref", trusted_ref)
    ask("current")
    log.tick(prime, 10)
    assert row() is None
    assert_decisions([("admit", "inspect"), ("request", "current")])

    log.forge.branches[working] = HEAD
    ask("unrelated")
    log.tick(prime, 20)
    assert row() is None
    assert_decisions([("request", "unrelated")], tail=True)

    decisions.clear()
    # The fake reports a common ancestor, unless the working branch has been replaced with unrelated history.
    unrelated_head = "2" * 40

    def merge_base(left, right):
        if left == right:
            return left
        return None if unrelated_head in (left, right) else FORK

    monkeypatch.setattr(log.checkout, "merge_base", merge_base)
    conflict = True
    ask("diverged")
    ask("already-pending")
    log.tick(prime, 30)
    assert (row().state, row().base_sha, row().trusted_sha) == ("blocked", HEAD, BASE)
    assert "conflicts in widget.py" in row().detail
    assert_decisions(
        [
            ("admit", "inspect"),
            ("request", "queue"),
            ("admit", "pending"),
            ("observe", "pinned"),
            ("advance", "prepare"),
        ]
    )
    assert pushes == []

    decisions.clear()
    conflict = False
    move_during_prepare[trusted_ref] = NEXT
    ask("race-trusted-ref")
    log.tick(prime, 40)
    assert (row().state, row().trusted_sha, row().candidate) == ("prepared", BASE, candidate)
    assert pushes == []  # The graph requested publish, but the final ref check vetoed it.
    assert_decisions([("advance", "publish")], tail=True)
    move_during_prepare.clear()
    interval = prime.config.interval_seconds
    assert interval > 0
    log.tick(prime, 40 + interval)
    assert (row().state, row().trusted_sha, row().candidate) == ("prepared", NEXT, second_candidate)
    assert_decisions(
        [("observe", "repin"), ("repinned", "queue"), ("advance", "prepare"), ("advance", "publish")], tail=True
    )
    assert_effects([attempts, pushes], [[BASE, BASE, NEXT], [(second_candidate, HEAD, NEXT)]])

    log.tick(prime, 40 + 2 * interval)
    assert row().state == "landed"
    assert_decisions([("observe", "landed")], tail=True)
    assert pushes == [(second_candidate, HEAD, NEXT)]

    # A ref may also move to unrelated history; retain the verified pins in the blocked record.
    log.forge.branches[working] = HEAD
    move_during_prepare[working] = unrelated_head
    ask("race-working-ref")
    log.tick(prime, 50 + 2 * interval)
    assert row().state == "prepared"
    log.tick(prime, 50 + 3 * interval)
    assert (row().state, row().base_sha, row().trusted_sha) == ("blocked", HEAD, NEXT)
    assert_decisions([("observe", "repin"), ("repinned", "unrelated")], tail=True)
    assert pushes == [(second_candidate, HEAD, NEXT)]


@pytest.mark.parametrize("case", ["opted-in", "unlisted", "moved-head"])
def test_source_catch_up_dispatch(tmp_path, runfiles, monkeypatch, case):
    log = DispatchReplay(tmp_path)
    bundle = build_stormfile(runfiles / ".firestorm/Stormfile")
    install(bundle, tmp_path, environ=SECRETS, now=NOW)
    project = {"forge": "https://git.tirefireind.us", "name": "arrdem/source", "trusted_ref": "trunk"}
    name = "unlisted" if case == "unlisted" else "andromalius-97a5"
    prime = log.prime(name, "logic-audit-prime", project)
    if case == "unlisted":
        # Give both invocations the same linked minions, but do not edit the pin's allowlist.
        commands.attach_minion(log.web, prime.job_id, "rebase", note="Replay", instance_root=tmp_path)
    log.tick(prime, 0)
    assert prime.bound.manifest_id == bundle.manifest_id
    assert {"mend", "rebase"} <= set(prime.config.minions)

    branch = prime.config.policy.branch_prefix + "1-topic"
    remote = tmp_path / "remote"
    remote.mkdir()
    git(remote, "init", "-b", "trunk")
    git(remote, "commit", "--allow-empty", "-m", "Common fork")
    fork = git(remote, "rev-parse", "HEAD")
    git(remote, "switch", "-c", branch)
    (remote / "topic").write_text("a task change\n")
    git(remote, "add", "topic")
    git(remote, "commit", "-m", "Topic change")
    head = git(remote, "rev-parse", "HEAD")
    git(remote, "switch", "trunk")  # Only the topic is writable by this operation.
    git(remote, "commit", "--allow-empty", "-m", "Advance trusted base")
    base = git(remote, "rev-parse", "HEAD")
    topic = pull(
        PR,
        author="claude",
        head_ref=branch,
        head_sha=head,
        head_repo=project["name"],
        base_ref="trunk",
        base_sha=base,
        base_repo=project["name"],
        merge_base=fork,
        mergeable=True,
    )
    log.forge.pulls[PR] = topic
    log.forge.branches.update({branch: head, "trunk": base})
    log.forge.review(PR, "claude-reviewer", "APPROVED", head)
    log.forge.ci_states[head] = "failure"
    records = prime.work.records
    records.add_task(prime.job_id, title="Retry red CI", brief="Refresh on trunk", base="trunk", now=NOW, pr=PR)
    records.close_task(prime.job_id, 1, "no_change", "CI failed on the old base", NOW)
    log.web.register_pr_ownership(prime.config.repo_key, topic, prime.job_id)

    if case == "opted-in":
        review = log.review("source-review", project=project["name"], forge=project["forge"])
        assert log.tick(review, 0)["sweep"]["dispatched"] == []
        assert review.bound.manifest_id == bundle.manifest_id
        [observed] = log.dispatch.watches.status(review.job_id)["pulls"]
        assert observed["reason"] == "approved at head"

    url = f"{project['forge']}/{project['name']}.git"
    traffic = []
    run = GitRebase.run

    def local_transport(self, verb, *args, **kwargs):
        if verb not in ("fetch", "push"):
            return run(self, verb, *args, **kwargs)
        assert url in args, (verb, args)
        traffic.append(verb)
        if verb == "push":
            assert f"--force-with-lease=refs/heads/{branch}:{head}" in args
            assert args[-1].endswith(f":refs/heads/{branch}")
            assert log.forge.pulls[PR].labels == ("firestorm:catch-up",)
        return run(self, verb, *(str(remote) if arg == url else arg for arg in args))

    replay = GitRebase.replay_detached

    def move_after_prepare(self, *args, **kwargs):
        candidate = replay(self, *args, **kwargs)
        git(remote, "update-ref", f"refs/heads/{branch}", base, head)
        log.forge.branches[branch] = base
        log.forge.pulls[PR] = replace(topic, head_sha=base)
        return candidate

    monkeypatch.setattr(GitRebase, "run", local_transport)
    if case == "moved-head":
        monkeypatch.setattr(GitRebase, "replay_detached", move_after_prepare)
    log.web.submit_watch_trigger(prime.job_id, source="scenario")
    log.tick(prime, 1)

    chart = "catch_up_v2"
    phases = ["scope", "settled", "publication", "result"]
    expected = {
        "opted-in": ["observe", "rebase", "publish", "next_sweep"],
        "unlisted": ["follow", None, None, None],
        "moved-head": ["observe", "rebase", None, "follow"],
    }[case]
    receipts = [log.decision(prime, chart, phase) for phase in phases]
    assert_effects([[row.effect if row else None for row in receipts]], [expected])
    scope = json.loads(receipts[0].observation_json)["facts"]
    assert scope["catch_up_jobs"] == ["sv-andromalius-97a5"]
    assert all(row.revision == head for row in receipts if row)
    assert log.forge.merged == [] and git(remote, "rev-parse", "trunk") == base
    current = git(remote, "rev-parse", branch)
    if case == "opted-in":
        assert traffic == ["fetch", "push"] and current not in (head, base)
        assert git(remote, "rev-parse", f"{current}^") == base
        assert git(remote, "show", f"{current}:topic") == "a task change"
        effect = json.loads(receipts[-1].observation_json)["facts"]["effect"]
        assert (effect["outcome"], effect["head_sha"]) == ("rebased", current)
        assert log.forge.labelled == [(op, PR, "firestorm:catch-up") for op in ("add", "remove")]

        # Forgejo observes the leased Git push, but its review still names the old head.
        log.forge.branches[branch] = current
        log.forge.pulls[PR] = replace(
            log.forge.pull(PR), head_sha=current, merge_base=base, updated_at=NOW + timedelta(seconds=1)
        )
        log.forge.ci_states[current] = "success"
        assert [(r.state, r.commit_id) for r in log.forge.reviews(PR)] == [("APPROVED", head)]
        interval = review.config.interval_seconds
        fresh = log.tick(review, interval)["sweep"]
        assert fresh["reason"] == "interval"
        [activation] = fresh["dispatched"]
        log.report(activation, current)
        collected = log.tick(review, interval + 1)["collected"]
        assert [(row["activation_id"], row["state"]) for row in collected] == [(activation, "posted")]
        log.assert_post(review, activation, bundle.manifest_id, current)
        assert [(r.state, r.commit_id) for r in log.forge.reviews(PR)] == [("APPROVED", head), ("APPROVED", current)]
        assert log.tick(review, 2 * interval)["sweep"]["dispatched"] == []
        [observed] = log.dispatch.watches.status(review.job_id)["pulls"]
        assert observed["reason"] == "approved at head"
        assert not log.forge.merged
    elif case == "moved-head":
        assert traffic == ["fetch"] and current == base and not log.forge.labelled
        effect = json.loads(receipts[-1].observation_json)["facts"]["effect"]
        assert effect == {"outcome": "refused", "detail": "the pull pins changed during topic replay", "head_sha": None}
    else:
        assert traffic == [] and current == head and not log.forge.labelled
        assert "has not opted in" in json.loads(receipts[0].observation_json)["outcome"]["reason"]


def test_review_timer_and_event_share_one_critic_post(tmp_path, runfiles, monkeypatch):
    log = DispatchReplay(tmp_path)
    bundle = build_stormfile(runfiles / "projects/firestorm/storms/review.Stormfile")
    install(bundle, tmp_path, environ=SECRETS, now=NOW)
    project, forge = "example/widget", "https://forge.example.com"
    review = log.review("widget-review", project=project, forge=forge)
    log.forge.login = "widget-reviewer"
    log.tick(review, 0)
    log.forge.pulls[PR] = pull(
        PR,
        head_sha=HEAD,
        base_sha=BASE,
        head_repo=project,
        base_repo=project,
        base_ref="main",
        mergeable=True,
        updated_at=NOW + timedelta(seconds=300),
    )
    timed = log.tick(review, 300)["sweep"]
    assert timed["reason"] == "interval" and timed["dispatched"] == []
    assert review.bound.manifest_id == bundle.manifest_id
    assert log.dispatch.watches.status(review.job_id)["pulls"][0]["reason"] == "head changed recently"

    secret = b"review-trigger-test-only"
    monkeypatch.setenv("FIRESTORM_WATCH_SECRET", secret.decode())
    with log.client() as client:
        body = b"{}"
        path = "/api/watches/widget-review/trigger"
        assert client.post(path, content=body, headers=signed(body, secret)).status_code == 202
        event = log.tick(review, 420)["sweep"]  # Before the next five-minute poll.
        assert event["reason"] == "trigger:webhook:pull_request"
        [activation] = event["dispatched"]
        log.report(activation)
        assert client.post(path, content=body, headers=signed(body, secret)).status_code == 202
    # Simulate a committed Forgejo write whose response is lost, then restart the watch.
    post = log.forge.post_review

    def lose_response(*args, **kwargs):
        post(*args, **kwargs)
        raise ForgejoError("response lost after commit", status=502)

    monkeypatch.setattr(log.forge, "post_review", lose_response)
    log.tick(review, 421)
    assert len(log.forge.posted) == 1
    review = log.service(review.job_id)
    result = log.tick(review, 721)
    assert [(row["activation_id"], row["state"]) for row in result["collected"]] == [(activation, "posted")]
    assert [row["activation_id"] for row in log.runners.launched] == [activation]
    log.assert_post(review, activation, bundle.manifest_id)
    plan = log.decision(review, PUBLICATION, "plan", f"publication:{activation}")
    assert json.loads(plan.observation_json)["outcome"]["action"] == "recover"


def test_full_refresh_restacks_and_reviews_child_at_new_head(tmp_path, runfiles, monkeypatch):
    log = DispatchReplay(tmp_path)
    checkout = tmp_path / "widget"
    checkout.mkdir()
    copyfile(runfiles / "projects/firestorm/storms/full.Stormfile", checkout / "full.Stormfile")
    git(checkout, "init", "-b", "main")
    git(checkout, "remote", "add", "origin", "https://forge.example.com/example/widget.git")
    git(checkout, "add", "full.Stormfile")
    git(checkout, "commit", "-m", "Shipped widget Stormfile")
    git(checkout, "update-ref", "refs/remotes/origin/main", "HEAD")
    git(checkout, "symbolic-ref", "refs/remotes/origin/HEAD", "refs/remotes/origin/main")
    project = log.web.add_project(path=str(checkout), stormfile_path="full.Stormfile")
    applied = reconcile_project_stormfile(project, tmp_path, web_store=log.web, environ=SECRETS, now=NOW)
    assert applied["status"] == "installed", applied
    pin = applied["manifest_id"]
    bundle = read_pin(tmp_path, pin)

    review = log.review("widget-review", project=project["name"], forge=project["forge"])
    prime = log.prime("replay", "widget-prime", project)
    commands.attach_minion(log.web, prime.job_id, "rebase", note="Replay", instance_root=tmp_path)
    [director] = log.tick(prime, 0)["sweep"]["dispatched"]
    assert [(row["activation_id"], row["role"]) for row in log.runners.launched] == [(director, "supervisor")]
    assert prime.bound.manifest_id == pin
    assert {key: prime.bound.target["attr"][key]["ref"] for key in ("review_ref", "rebase_ref")} == {
        "review_ref": review.job_id,
        "rebase_ref": "widget-rebase",
    }
    assert prime.config.merge_mode == "director"
    base_ref = "widget-bot/replay-working"
    branch = prime.config.policy.branch_prefix + "1-topic"
    topic = pull(
        PR,
        author=prime.config.login,
        head_sha=HEAD,
        base_sha=FORK,
        merge_base=FORK,
        head_ref=branch,
        base_ref=base_ref,
        head_repo=project["name"],
        base_repo=project["name"],
        mergeable=True,
        updated_at=NOW - timedelta(minutes=10),
    )
    records = prime.work.records
    records.add_branch(prime.job_id, base_ref, "main", FORK, NOW)
    records.add_task(prime.job_id, title="Recover topic", brief="Preserve the task", base=base_ref, now=NOW, pr=PR)
    log.web.register_pr_ownership(prime.config.repo_key, topic, prime.job_id)
    log.forge.pulls[PR] = topic
    log.forge.branches.update({"main": TRUNK, base_ref: FORK, branch: HEAD})
    log.forge.login = "widget-reviewer"

    secret = b"widget-ingress-test-only"
    monkeypatch.setenv("WIDGET_WEBHOOK_SECRET", secret.decode())
    path = "/api/webhooks/example/widget/forgejo"
    body = json.dumps(
        {
            "action": "opened",
            "number": PR,
            "pull_request": {"number": PR},
            "repository": {"full_name": project["name"], "html_url": f"{project['forge']}/{project['name']}"},
        }
    ).encode()
    with log.client() as client:
        response = client.post(path, content=body, headers=signed(body, secret))
    assert response.status_code == 202, response.text
    ingress = WebhookService(log.web, tmp_path)
    assert not log.web.watch_triggers(review.job_id)  # HTTP only commits the receipt.
    [completion] = ingress.run_once()
    assert completion["status"] == "completed" and ingress.run_once() == []
    [receipt] = log.web.q.ingress_events_after(
        project=project["name"],
        forge=project["forge"],
        source="forgejo",
        after_id=0,
        batch_size=10,
    ).fetchall()
    assert (receipt.id, receipt.manifest_id, receipt.payload) == (completion["ingress_event"], pin, body)
    assert json.loads(receipt.result_json) == {"event": "pull_request", "pr": PR, "wake": None}
    [trigger] = log.web.watch_triggers(review.job_id)
    assert (trigger["source"], trigger["retry"]) == ("ingress:forgejo", [PR])
    swept = log.tick(review, 1)["sweep"]
    assert swept["reason"] == "trigger:ingress:forgejo"
    [activation] = swept["dispatched"]
    assert review.bound.manifest_id == pin
    log.report(activation)
    log.tick(review, 2)
    log.assert_post(review, activation, pin)
    interval = prime.config.interval_seconds
    log.tick(prime, interval)
    before = log.decision(prime, "supervisor_follow", "landing")
    assert before.revision == HEAD and json.loads(before.observation_json)["facts"]["approved"] is True
    assert log.forge.merged == []  # Even a fresh approval is not authority to auto-land in director mode.

    # Move the managed base through the director's real refresh command. The
    # fake Git transport moves only the ref; Forgejo's PR snapshot still lags it.
    pushes = []
    merge_base = log.checkout.merge_base

    def common_ancestor(left, right):
        return "d" * 40 if {left, right} == {FORK, TRUNK} else merge_base(left, right)

    def refresh_candidate(_git, trusted):
        assert trusted == TRUNK
        assert log.checkout.trees[-1][1] == FORK
        return BASE

    def refresh_transport(_git, verb, *args, **kwargs):
        if verb != "push":
            assert verb in {"update-ref", "rev-list"}
            return ""
        assert args == (
            "--no-verify",
            f"--force-with-lease=refs/heads/{base_ref}:{FORK}",
            "https://forge.example.com/example/widget.git",
            f"{BASE}:refs/heads/{base_ref}",
        )
        assert kwargs["credentials"]["user"] == prime.config.login
        assert log.forge.branches[base_ref] == FORK and log.forge.branches["main"] == TRUNK
        pushes.append((base_ref, FORK, BASE))
        log.forge.branches[base_ref] = BASE

    checkout_at = log.checkout.checkout_at

    def detached_checkout(path, sha, *, skip_lfs=False):
        return checkout_at(path, sha)

    monkeypatch.setattr(log.checkout, "checkout_at", detached_checkout)
    monkeypatch.setattr(log.checkout, "merge_base", common_ancestor)
    monkeypatch.setattr(log.checkout, "fetch_ref", log.checkout.fetch_tracked)
    monkeypatch.setattr(GitRebase, "linear_candidate", refresh_candidate)
    monkeypatch.setattr(GitRebase, "run", refresh_transport)
    log.request_refresh(director, base_ref)
    log.tick(prime, 2 * interval)
    cases = log.dispatch.watches
    refresh = cases.q.working_ref_rebase(watch_id=prime.job_id, target=base_ref)
    assert (refresh.state, refresh.base_sha, refresh.trusted_sha, refresh.candidate) == ("landed", FORK, TRUNK, BASE)
    assert pushes == [(base_ref, FORK, BASE)]
    assert (log.forge.pull(PR).base_sha, log.forge.pull(PR).head_sha) == (FORK, HEAD)

    # Forgejo catches up to the refreshed base. The child has diverged, and Git
    # cannot prove that its restack preserves the reviewed patch.
    log.forge.pulls[PR] = replace(topic, base_sha=log.forge.branches[base_ref], mergeable=False)

    class RestackGit:
        clean_rebase = False

        def __init__(self, _worktree, account, **_):
            assert account["user"] == prime.config.login

        def prepare(self, fetched, _ledgers):
            assert (fetched.head_sha, fetched.base_sha) == (HEAD, BASE)
            return []

        def candidate(self, _fetched, _ledgers):
            return NEXT

        def patch_equivalent(self, _fetched, _candidate, _ledgers):
            return False

        def run(self, verb, *args, **_):
            assert verb == "push"
            assert args == (
                "--no-verify",
                f"--force-with-lease=refs/heads/{branch}:{HEAD}",
                "https://forge.example.com/example/widget.git",
                f"{NEXT}:refs/heads/{branch}",
            )
            pushes.append((branch, HEAD, NEXT))
            log.forge.branches[branch] = NEXT
            log.forge.pulls[PR] = replace(
                log.forge.pulls[PR],
                head_sha=NEXT,
                merge_base=BASE,
                mergeable=True,
                updated_at=NOW + timedelta(seconds=3 * interval),
            )

    monkeypatch.setattr("firestorm.watch.rebase.GitRebase", RestackGit)
    log.tick(
        prime,
        3 * interval,
        no_actor_receipts=(f"Rebase of #{PR} at {HEAD[:10]} onto {BASE[:10]}: Git published {NEXT}",),
    )
    log.tick(prime, 4 * interval)  # Observe the publication on a fresh sweep.
    assert_effects(pushes, [(base_ref, FORK, BASE), (branch, HEAD, NEXT)])
    row = cases.q.rebase_at_head(watch_id=prime.job_id, pr=PR, head_sha=HEAD, base_sha=BASE)
    assert row.state == "published"
    assert not cases.equivalent_heads(prime.config.repo_key, PR, NEXT)
    follow = prime.bound.target["decisions"]["follow"]
    for phase, revision, handoff in (
        ("fetched", HEAD, "follow_prepare"),
        ("prepared", HEAD, "follow_publish"),
        ("landing", NEXT, "follow_retarget"),
    ):
        decision = log.decision(prime, "supervisor_follow", phase)
        assert decision.revision == revision
        observed = json.loads(decision.observation_json)
        [call] = observed["calls"]
        assert call["policy"] == {
            "manifest_id": pin,
            "ref": follow,
            "layer": bundle.manifest["modules"][follow["label"]],
        }
        assert call["handoffs"] == [handoff]
        if phase == "landing":
            assert (observed["facts"]["mode"], observed["facts"]["approved"], observed["facts"]["ci"]) == (
                "director",
                False,
                "success",
            )
    assert [(r.commit_id, r.state) for r in log.forge.reviews(PR)] == [(HEAD, "APPROVED")]
    [notice] = [e for e in records.events(prime.job_id) if f"at {NEXT[:10]}" in e.text]
    # Managed status updates enter the director's journal without interrupting its turn.
    assert notice.ambient and "no verdict at head yet" in notice.text

    after_quiet = max(4 * interval, 3 * interval + review.config.policy.debounce_seconds)
    log.web.submit_watch_trigger(review.job_id, source="scenario:restacked-head")
    [fresh] = log.tick(review, after_quiet)["sweep"]["dispatched"]
    assert fresh != activation and review.bound.manifest_id == pin
    log.report(fresh, NEXT)  # The activation must name the actual published child head.
    log.tick(review, after_quiet + 1)
    log.assert_post(review, fresh, pin, NEXT, previous_heads=(HEAD,))
    assert not log.forge.merged and log.forge.branches[base_ref] == BASE

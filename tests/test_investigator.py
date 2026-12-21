"""Exercise the pinned investigator and its dispatcher-only reporting resource."""

import asyncio
import hashlib
import json
import os
import subprocess
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace as NS

import pytest
from saved_fixture import build_saved_fixture

from firestorm.bundles.actions import target_actions
from firestorm.bundles.execution import PinnedRules
from firestorm.bundles.manifest import read, write
from firestorm.bundles.runtime import record
from firestorm.plugins.forgejo import Forgejo, ForgejoError
from firestorm.plugins.git import ReviewCheckout
from firestorm.plugins.midden import Midden, MiddenError
from firestorm.watch import investigator, investigator_resource, supervise, trunk_probe
from firestorm.watch.investigator import Investigators
from firestorm.watch.investigator_resource import ReportingResource
from firestorm.watch.supervise import Supervising

FIXTURE = Path(__file__).parent / "fixtures" / "stormfile" / "contact_light" / "Stormfile"
NOW = datetime(2026, 12, 17, tzinfo=UTC)
REPO = "https://forge.test/org/source"
SHA = "b" * 40
LABEL = "//test:case"

DEFAULT_POLICY = """
def investigator(obs):
    if obs.job != "sv-checks":
        return {"action": "finish", "reason": "different job"}
    if obs.report != None:
        action = "retry" if obs.report["status"] in ("unconfirmed", "interrupted") else "finish"
        return {"action": action, "reason": "Midden disposition: " + obs.report["status"]}
    if any([attempt["status"] == "inconclusive" for attempt in obs.attempts]):
        return {"action": "retry", "reason": "incomplete measurement"}
    if len(obs.attempts) < 5:
        return {"action": "run", "reason": "measure five times"}
    for i, attempt in enumerate(obs.attempts):
        if attempt["status"] == "failed":
            return {"action": "report", "evidence": i + 1, "reason": "reproduced on trunk"}
    return {"action": "finish", "reason": "all measurements passed"}
"""


def evidence(status, sha=SHA, label=LABEL, ordinal=1):
    return {
        "status": status,
        "sha": sha,
        "label": label,
        "detail": f"measurement {ordinal}: {status}",
        "bep_sha256": "a" * 64,
        "log_sha256": "b" * 64,
    }


async def complete(worker):
    row = json.loads(worker.pending.read_text())
    worker.advance(NOW)
    await worker.future
    worker.advance(NOW)
    assert not worker.pending.exists()
    return json.loads((worker.root / row["key"] / "receipt.json").read_text())


def transcript(worker, receipt):
    directory = worker.root / receipt["key"] / receipt["attempt"]
    return [json.loads(path.read_text()) for path in sorted(directory.glob("decision-*.json"))]


@pytest.fixture
def rig(tmp_path, monkeypatch):
    storm = tmp_path / "Stormfile"
    storm.write_text(
        FIXTURE.read_text().replace(
            "cl_prime = prime(",
            """cl_prime = prime(
    investigator = storm.function(":witness.star", "investigator"),
    investigator_abi = "v2",
    midden_resource = "checks",
    actions = [storm.action(storm.function(":witness.star", "start"), name = "investigate_failure",
        args = {"pr": attr.int(mandatory = True), "label": attr.string(mandatory = True)})],""",
        )
    )

    def binding(policy, *, legacy=False):
        (tmp_path / "witness.star").write_text(
            """
def start(ctx, pr, label):
    ctx.incidents.investigate(pr = pr, label = label)
"""
            + policy
        )
        bundle = build_saved_fixture(storm)
        target = next(t for t in bundle.manifest["flowsets"][0]["flows"] if t["name"] == "cl-prime")
        if legacy:
            # Model a manifest built before the ABI selector existed.
            del target["attr"]["investigator_abi"]
        bundle = read(write(bundle, tmp_path / "store"))
        target = next(t for t in bundle.manifest["flowsets"][0]["flows"] if t["name"] == "cl-prime")
        return NS(bundle=bundle, target=target)

    bound = binding(DEFAULT_POLICY)
    bundle, target = bound.bundle, bound.target
    effects = target_actions(bundle, target).effects("investigate_failure", {"pr": 1, "label": LABEL})
    assert effects == [("incidents.investigate", {"pr": 1, "label": LABEL})]
    config = NS(
        id="sv-checks",
        repo_key=REPO,
        repo="org/source",
        enabled=True,
        dry_run=False,
        interactive=False,
        trusted_ref="trunk",
        template="cl-prime",
        forgejo_url="https://forge.test",
    )
    grant = tmp_path / "resources/midden/checks.json"
    grant.parent.mkdir(parents=True)
    grant.write_text(
        json.dumps(
            {
                "repo": REPO,
                "job": config.id,
                "trusted_ref": "trunk",
                "url": "https://midden.test",
                "forge": "test",
                "token": "op://vault/item/field",
                "account": "dispatcher-op",
            }
        )
    )
    owner = NS(owner_job_id=config.id, state="open", head_ref="topic", base_ref="trunk")
    pr = NS(
        head_sha="a" * 40,
        base_sha=SHA,
        state="open",
        head_ref="topic",
        base_ref="trunk",
        head_repo=config.repo,
        base_repo=config.repo,
        merged=False,
        wip=False,
    )
    web = NS(
        job=lambda job: {"state": "running"}, q=NS(pr_owner=lambda **kwargs: owner), fork_metadata=lambda job: None
    )
    service = NS(job_id=config.id, instance_root=tmp_path, bound=bound, conversation=None, web_store=web, environ={})
    forge = NS(
        pull=lambda number: pr,
        branch_head=lambda ref: SHA,
        ci=lambda sha: ("failure", [{"context": "test", "status": "failure"}]),
    )
    events, reports = [], []
    work = NS(
        config=config,
        service=service,
        forgejo=forge,
        checkout=NS(fetch_tracked=lambda ref: SHA),
        records=NS(event=lambda job, message, now: events.append(message)),
        _own_branches=lambda: set(),
        _bound=lambda *args, **kwargs: Supervising._bound(work, *args, **kwargs),
    )
    service.work = work
    monkeypatch.setattr(investigator, "_prepare", lambda checkout, sha: None)
    monkeypatch.setattr(
        supervise, "for_job", lambda *args, **kwargs: target_actions(service.bound.bundle, service.bound.target)
    )
    return NS(
        work=work,
        pr=pr,
        owner=owner,
        events=events,
        grant=grant,
        reports=reports,
        payload=effects[0][1],
        binding=binding,
    )


def test_ci_attribution_keeps_using_the_scoped_midden_grant(rig, monkeypatch):
    def client(resource, environ):
        assert (resource.repo, resource.job, resource.trusted_ref) == (REPO, "sv-checks", "trunk")
        assert environ is rig.work.service.environ
        return resource

    monkeypatch.setattr(ReportingResource, "client", client)
    worker = Investigators(rig.work)
    assert worker.ci_midden().url == "https://midden.test"
    rig.grant.unlink()
    with pytest.raises(ValueError):
        worker.ci_midden()


@pytest.mark.parametrize("status", ["passed", "failed", "inconclusive", "moved", "revoked", "wrong-label", "wrong-sha"])
def test_pinned_investigator(rig, monkeypatch, status):
    def probe(checkout, sha, label, output):
        if status in ("moved", "revoked") and output.name != "run-5":
            return evidence("passed", sha, label)
        if status == "moved":
            rig.pr.head_sha = "c" * 40
        if status == "revoked":
            rig.grant.unlink()
        if status == "wrong-label":
            label = "//another:target"
        if status == "wrong-sha":
            sha = "c" * 40
        return evidence(status if status in ("passed", "inconclusive") else "failed", sha, label)

    monkeypatch.setattr(investigator, "_probe", probe)
    monkeypatch.setattr(
        investigator, "_report", lambda *args: rig.reports.append(args) or {"status": "reported", "span_id": 7}
    )

    async def exercise():
        assert "queued" in Investigators(rig.work).request(rig.payload, NOW)
        worker = Investigators(rig.work)  # dispatcher restart
        with pytest.raises(ValueError, match="busy"):
            worker.request(rig.payload, NOW)
        receipt = await complete(worker)
        assert len(rig.events) == 1
        if status == "inconclusive":
            assert receipt["decision"]["action"] == "retry"
            assert "incomplete measurement" in rig.events[0]
            assert "queued" in worker.request(rig.payload, NOW)
        if status == "failed":
            assert "span 7" in rig.events[0] and "5/5" in rig.events[0]
            assert worker.request(rig.payload, NOW) == rig.events[0]
        if status.startswith("wrong-"):
            assert "mismatched probe evidence" in receipt["message"]
        assert len(rig.reports) == int(status == "failed")

    asyncio.run(exercise())


@pytest.mark.parametrize("continue_after_incomplete", [False, True], ids=["stop", "continue"])
def test_pinned_policy_can_stop_or_report_after_the_same_incomplete_probe(rig, monkeypatch, continue_after_incomplete):
    if continue_after_incomplete:
        rig.work.service.bound = rig.binding("""
def investigator(obs):
    if obs.report != None:
        return {"action": "finish", "reason": "leave the unconfirmed report with the operator"}
    if len(obs.attempts) < 3:
        return {"action": "run", "reason": "collect more evidence"}
    return {"action": "report", "evidence": 3, "reason": "use the latest reproduced failure"}
""")

    def probe(checkout, sha, label, output):
        ordinal = int(output.name.removeprefix("run-"))
        return evidence("inconclusive" if ordinal == 2 else "failed", sha, label, ordinal=ordinal)

    def report(resource, environ, packet, reason, before_post):
        assert before_post()[0] == packet
        rig.reports.append(packet)
        return {"status": "unconfirmed"}

    monkeypatch.setattr(investigator, "_probe", probe)
    monkeypatch.setattr(investigator, "_report", report)

    async def exercise():
        assert "queued" in await request_action(rig, Investigators(rig.work))
        worker = Investigators(rig.work)
        receipt = await complete(worker)
        history = transcript(worker, receipt)
        assert [[p["status"] for p in row["observation"]["attempts"]] for row in history[:3]] == [
            [],
            ["failed"],
            ["failed", "inconclusive"],
        ]
        actions = [row["decision"]["action"] for row in history]
        if continue_after_incomplete:
            # The selecting decision is reauthorized before POST, not sent twice.
            assert actions == ["run", "run", "run", "report", "report", "finish"]
            assert rig.reports == [evidence("failed", ordinal=3)]
            assert history[-1]["observation"]["report"]["status"] == "unconfirmed"
        else:
            assert actions == ["run", "run", "retry"]
            assert not rig.reports and receipt["decision"]["action"] == "retry"

    asyncio.run(exercise())


async def request_action(rig, worker):
    rig.work.investigators = worker
    return await Supervising._carry_out(rig.work, "investigate_failure", rig.payload, NOW)


# The documented ABI before checks and structured decisions were introduced.
LEGACY_POLICY = """
def investigator(obs):
    if "Bazel Test / Test (pull_request)" not in obs.failures:
        return "finish"
    if len(obs.attempts) < 5:
        return "run"
    return "report" if "failed" in obs.attempts else "finish"
"""


@pytest.fixture
def legacy(rig):
    rig.work.service.bound = rig.binding(LEGACY_POLICY, legacy=True)
    rig.work.forgejo.ci = lambda sha: (
        "failure",
        [{"context": "Bazel Test / Test (pull_request)", "status": "failure"}],
    )
    return rig


@pytest.mark.parametrize("revoke", [None, "queued", "publication"])
def test_documented_legacy_pin_through_dispatcher(legacy, monkeypatch, revoke):
    probes, reports = [], []

    def probe(checkout, sha, label, output):
        probes.append(output.name)
        return evidence("failed" if len(probes) == 2 else "passed", sha, label, ordinal=len(probes))

    def report(resource, environ, packet, reason, before_post):
        if revoke == "publication":
            legacy.grant.unlink()
        selected, _ = before_post()
        assert selected == packet == evidence("failed", ordinal=2)
        reports.append(packet)
        return {"status": "reported", "span_id": 7}

    monkeypatch.setattr(investigator, "_probe", probe)
    monkeypatch.setattr(investigator, "_report", report)

    async def exercise():
        worker = Investigators(legacy.work)
        assert "queued" in await request_action(legacy, worker)
        if revoke == "queued":
            legacy.grant.unlink()
        receipt = await complete(Investigators(legacy.work))
        if revoke:
            assert receipt["stale_authority"] and not reports
            assert len(probes) == (0 if revoke == "queued" else 5)
        else:
            assert len(probes) == 5 and len(reports) == 1
            assert receipt["report"] == {"status": "reported", "span_id": 7}
            ci, checks = legacy.work.forgejo.ci(legacy.pr.head_sha)
            legacy.work.forgejo.ci = lambda sha: (ci, [dict(checks[0], id="reposted-status")])
            assert await request_action(legacy, worker) == receipt["message"]
            assert not worker.pending.exists()

    asyncio.run(exercise())


def test_documented_legacy_pin_stops_at_inconclusive_probe(legacy, monkeypatch):
    probes, reports = [], []

    def probe(checkout, sha, label, output):
        probes.append(output.name)
        status = {1: "failed", 2: "inconclusive"}.get(len(probes), "passed")
        return evidence(status, sha, label)

    def report(resource, environ, packet, reason, before_post):
        reports.append(before_post())
        return {"status": "reported", "span_id": 7}

    monkeypatch.setattr(investigator, "_probe", probe)
    monkeypatch.setattr(investigator, "_report", report)

    async def exercise():
        worker = Investigators(legacy.work)
        assert "queued" in await request_action(legacy, worker)
        stopped = await complete(worker)
        assert probes == ["run-1", "run-2"] and not reports
        assert stopped["retryable"] and stopped["report"] is None
        assert "inconclusive probe, no report" in stopped["message"]
        assert [packet["status"] for packet in stopped["attempts"]] == ["failed", "inconclusive"]
        assert [row["observation"]["attempts"] for row in transcript(worker, stopped)] == [[], ["failed"]]

        assert "queued" in await request_action(legacy, worker)
        fresh = await complete(worker)
        assert fresh["key"] == stopped["key"] and fresh["attempt"] != stopped["attempt"]
        assert probes[2:] == [f"run-{ordinal}" for ordinal in range(1, 6)]
        assert fresh["decision"]["action"] == "finish" and not reports

    asyncio.run(exercise())


@pytest.mark.parametrize(("abi", "failure"), [("v1", "provision"), ("v1", "lookup"), ("v2", "provision")])
def test_midden_retry_distinguishes_pre_post_failures(rig, request, tmp_path, monkeypatch, abi, failure):
    if abi == "v1":
        request.getfixturevalue("legacy")
    probes, calls, provisions = [], [], []
    secret = "private credential diagnostics"
    (tmp_path / "dispatcher-op").write_text("test-account")
    rig.work.service.environ["CREDENTIALS_DIRECTORY"] = str(tmp_path)

    def provision(argv, **kwargs):
        provisions.append(argv)
        if failure == "provision" and len(provisions) == 1:
            raise subprocess.TimeoutExpired(argv, kwargs["timeout"], stderr=secret)
        return NS(returncode=0, stdout="test-token\n")

    span = {"id": 7, "kind": "ci/flake", "key": LABEL, "open": SHA, "active": True, "new": True}

    def probe(checkout, sha, label, output):
        probes.append(output.name)
        return evidence("failed", sha, label)

    def spans(self, sha, *, label=None, value=None):
        assert sha == SHA
        if label is not None:
            assert label == LABEL and value["probe"] == evidence("failed")
            calls.append("POST")
            return span
        calls.append("GET")
        if calls == ["GET"] and failure == "lookup":
            raise MiddenError(secret)
        return {"rev": SHA, "spans": [span] if "POST" in calls else []}

    monkeypatch.setattr(investigator, "_probe", probe)
    monkeypatch.setattr(Midden, "_probe_spans", spans)
    monkeypatch.setattr(
        investigator_resource, "subprocess", NS(run=provision, TimeoutExpired=subprocess.TimeoutExpired)
    )

    async def exercise():
        worker = Investigators(rig.work)
        assert "queued" in await request_action(rig, worker)
        first = await complete(worker)
        assert secret not in json.dumps(first)
        worker = Investigators(rig.work)
        worker.advance(NOW)
        assert len(probes) == 5 and len(provisions) == 1 and not worker.pending.exists()
        first_calls = {"provision": [], "lookup": ["GET"]}[failure]
        assert calls == first_calls
        if abi == "v2":
            assert first["report"] == {"status": "unconfirmed"}
            assert first["decision"] == {"action": "retry", "reason": "Midden disposition: unconfirmed"}
            return
        assert "queued" in await request_action(rig, worker)
        status = {"provision": "provision_failed", "lookup": "lookup_failed"}[failure]
        assert first["retryable"] and first["report"] == {"status": status}
        second = await complete(worker)
        assert second["key"] == first["key"] and second["attempt"] != first["attempt"]
        assert second["report"] == {"status": "reported", "span_id": 7, "sha": SHA, "label": LABEL}
        assert calls == first_calls + ["GET", "POST", "GET"] and len(probes) == 10 and len(provisions) == 2
        assert await request_action(rig, worker) == second["message"]

    asyncio.run(exercise())


@pytest.mark.parametrize("failure", ["rejected", "readback", "interrupted", "restart-revoked", "lookup", "revoked"])
def test_legacy_reconciles_uncertain_midden_report(legacy, tmp_path, monkeypatch, failure):
    probes, calls = [], []
    (tmp_path / "dispatcher-op").write_text("test-account")
    legacy.work.service.environ["CREDENTIALS_DIRECTORY"] = str(tmp_path)
    monkeypatch.setattr(
        investigator_resource,
        "subprocess",
        NS(
            run=lambda *args, **kwargs: NS(returncode=0, stdout="test-token\n"),
            TimeoutExpired=subprocess.TimeoutExpired,
        ),
    )
    grant = legacy.grant.read_text()
    span = None

    def probe(checkout, sha, label, output):
        probes.append(output.name)
        return evidence("failed", sha, label)

    def spans(self, sha, *, label=None, value=None):
        nonlocal span
        assert sha == SHA
        if label is not None:
            assert label == LABEL and value["probe"] == evidence("failed")
            calls.append("POST")
            if failure == "rejected" and calls.count("POST") == 1:
                raise MiddenError("POST rejected")
            span = {"id": 7, "kind": "ci/flake", "key": label, "open": sha, "active": True, "value": value}
            return dict(span, new=True)
        calls.append("GET")
        if len(calls) == 3 and span:
            if failure in ("interrupted", "restart-revoked"):
                raise asyncio.CancelledError
            raise MiddenError("readback failed")
        if failure == "lookup" and len(calls) in (4, 5):
            raise MiddenError("lookup still unavailable")
        if failure == "revoked" and len(calls) == 4:
            legacy.grant.unlink()
        return {"rev": sha, "spans": [span] if span else []}

    monkeypatch.setattr(investigator, "_probe", probe)
    monkeypatch.setattr(Midden, "_probe_spans", spans)

    async def exercise():
        worker = Investigators(legacy.work)
        assert "queued" in await request_action(legacy, worker)
        if failure in ("interrupted", "restart-revoked"):
            worker.advance(NOW)
            with pytest.raises(asyncio.CancelledError):
                await worker.future
            if failure == "restart-revoked":
                legacy.grant.unlink()
            worker = Investigators(legacy.work)
        first = await complete(worker)
        if failure == "restart-revoked":
            assert first["stale_authority"]
            legacy.grant.write_text(grant)
        else:
            assert first["report"]["status"] == ("interrupted" if failure == "interrupted" else "unconfirmed")
        worker = Investigators(legacy.work)
        worker.advance(NOW)
        assert calls == ["GET", "POST", "GET"] and len(probes) == 5

        if failure in ("lookup", "revoked"):
            failures = 2 if failure == "lookup" else 1
            for count in range(failures):
                assert "queued" in await request_action(legacy, worker)
                failed = await complete(worker)
                assert failed["stale_authority"] == (failure == "revoked")
                assert not failed["attempts"] and len(probes) == 5
                assert calls == ["GET", "POST", "GET"] + ["GET"] * (count + 1)
            if failure == "revoked":
                with pytest.raises(ValueError):
                    await request_action(legacy, worker)
                legacy.grant.write_text(grant)

        assert "queued" in await request_action(legacy, worker)
        recovered = await complete(Investigators(legacy.work))
        assert recovered["key"] == first["key"] and recovered["attempt"] != first["attempt"]
        status = "reported" if failure == "rejected" else "existing"
        assert recovered["report"] == {"status": status, "span_id": 7, "sha": SHA, "label": LABEL}
        trace = transcript(worker, recovered)
        if failure == "rejected":
            assert len(probes) == 10 and calls == ["GET", "POST", "GET", "GET", "GET", "POST", "GET"]
            assert trace[0]["observation"]["attempts"] == [] and trace[0]["decision"]["action"] == "run"
            assert recovered["decision"]["action"] == "report"
        else:
            extra_reads = {"lookup": 2, "revoked": 1}.get(failure, 0)
            assert calls == ["GET", "POST", "GET"] + ["GET"] * (1 + extra_reads)
            assert len(probes) == 5 and not recovered["attempts"] and not trace
        assert await request_action(legacy, worker) == recovered["message"]
        assert not worker.pending.exists()

    asyncio.run(exercise())


@pytest.mark.parametrize("state", ["queued", "interrupted", "completed", "ambiguous-report", "retryable-probe"])
def test_pre_upgrade_receipts(legacy, monkeypatch, state):
    def unexpected(*args):
        pytest.fail("an old pending file must not start a new probe or POST")

    monkeypatch.setattr(investigator, "_probe", unexpected)
    monkeypatch.setattr(investigator, "_report", unexpected)
    worker = Investigators(legacy.work)
    facts = {
        "manifest": legacy.work.service.bound.bundle.manifest_id,
        "job": legacy.work.config.id,
        "repo": REPO,
        "trusted_ref": "trunk",
        "pr": 1,
        "head": legacy.pr.head_sha,
        "sha": SHA,
        "label": LABEL,
        "failures": ["Bazel Test / Test (pull_request)"],
    }
    key = hashlib.sha256(json.dumps(facts, sort_keys=True).encode()).hexdigest()
    pending = {"key": key, "facts": facts, "attempt": "a" * 32, "requested": NOW.isoformat()}
    run = worker.root / key / pending["attempt"]
    run.mkdir(parents=True)
    packet = run / "evidence-1.json"
    original_evidence = evidence("inconclusive" if state == "retryable-probe" else "failed")
    if state != "queued":
        packet.write_text(json.dumps(original_evidence))
    receipt = run.parent / "receipt.json"
    prefix = f"Investigator #1 {LABEL} on {SHA}: "
    if state in ("queued", "interrupted", "completed"):
        worker.pending.write_text(json.dumps(pending))
    if state == "completed":
        receipt.write_text(
            json.dumps(
                {
                    **pending,
                    "attempts": ["failed"],
                    "action": "report",
                    "message": "already reported",
                    "report": {"status": "reported", "span_id": 7, "sha": SHA, "label": LABEL},
                }
            )
        )
    elif state == "ambiguous-report":
        # Exact old writer shape after a POST and a failed confirmation GET:
        # no grant fingerprint, report field, or report.json marker.
        receipt.write_text(
            json.dumps(
                {
                    **pending,
                    "attempts": ["failed"],
                    "action": "report",
                    "retryable": True,
                    "message": prefix + "inconclusive (MiddenError); check receipt before retry",
                }
            )
        )
    elif state == "retryable-probe":
        receipt.write_text(
            json.dumps(
                {
                    **pending,
                    "attempts": ["inconclusive"],
                    "retryable": True,
                    "message": prefix + "inconclusive probe, no report",
                }
            )
        )
    original = receipt.read_bytes() if state == "completed" else None

    lookups = []

    def spans(self, sha, *, label=None, value=None):
        assert (sha, label, value) == (SHA, None, None)
        lookups.append(sha)
        return {"rev": sha, "spans": [{"id": 7, "kind": "ci/flake", "key": LABEL, "open": SHA, "active": True}]}

    monkeypatch.setattr(
        ReportingResource, "client", lambda *_: Midden("https://midden.test", "test", "org/source", "fake")
    )
    monkeypatch.setattr(Midden, "_probe_spans", spans)

    async def exercise():
        if state == "completed":
            worker.advance(NOW)
            assert legacy.events == ["already reported"]
            assert await request_action(legacy, worker) == "already reported"
            assert not worker.pending.exists()
            assert receipt.read_bytes() == original
            assert not lookups
        else:
            if state in ("queued", "interrupted"):
                stopped = await complete(worker)
                assert stopped["attempt"] == pending["attempt"] and stopped["facts"] == facts
                assert "before authority was pinned" in stopped["refusal"]
                assert not lookups
            assert "queued" in await request_action(legacy, worker)
            fresh = json.loads(worker.pending.read_text())
            assert fresh["key"] == key and fresh["attempt"] != pending["attempt"] and fresh["authority"]
            if state in ("ambiguous-report", "interrupted"):
                recovered = await complete(Investigators(legacy.work))
                assert recovered["report"] == {"status": "existing", "span_id": 7, "sha": SHA, "label": LABEL}
                assert not recovered["attempts"] and not transcript(worker, recovered)
                assert await request_action(legacy, worker) == recovered["message"]
                assert lookups == [SHA]
            else:
                assert fresh["start"]["action"] == "run" and not lookups
        if state != "queued":
            assert json.loads(packet.read_text()) == original_evidence

    asyncio.run(exercise())


def test_same_incomplete_observation_can_retry_or_continue_and_report(rig, monkeypatch):
    effects = []

    def probe(checkout, sha, label, output):
        ordinal = int(output.name.split("-")[1])
        effects.append(("probe", ordinal))
        return evidence("inconclusive" if ordinal == 1 else "failed", sha, label, ordinal)

    def report(resource, environ, packet, reason, authorize):
        effects.append(("report", packet, reason))
        return {"status": "reported", "span_id": 7}

    monkeypatch.setattr(investigator, "_probe", probe)
    monkeypatch.setattr(investigator, "_report", report)
    alternate = rig.binding("""
def investigator(obs):
    if obs.report != None:
        return {"action": "finish", "reason": "Midden confirmed the failure"}
    if obs.phase == "request" or len(obs.attempts) < 3:
        return {"action": "run", "reason": "continue despite incomplete evidence"}
    return {"action": "report", "reason": "use the latest reproduced failure", "evidence": 3}
""")

    async def exercise():
        worker = Investigators(rig.work)
        assert "queued" in await request_action(rig, worker)
        receipt = await complete(worker)
        trace = transcript(worker, receipt)
        assert effects == [("probe", 1)]
        assert trace[-1]["decision"] == {"action": "retry", "reason": "incomplete measurement"}
        # Replay the exact captured input against both bundles, including the original manifest fact.
        for bound, action in [(rig.work.service.bound, "retry"), (alternate, "run")]:
            decision = PinnedRules(bound.bundle).policy(bound.target["attr"]["investigator"])(record(**trace[-1]["observation"]))
            assert decision["action"] == action

        rig.work.service.bound = alternate
        effects.clear()
        assert "queued" in await request_action(rig, worker)
        alternate_trace = transcript(worker, await complete(worker))
        assert (
            dict(alternate_trace[1]["observation"], manifest=trace[-1]["observation"]["manifest"])
            == (trace[-1]["observation"])
        )
        assert [row["decision"]["action"] for row in alternate_trace] == ["run", "run", "run", "report", "finish"]
        assert effects == [
            ("probe", 1),
            ("probe", 2),
            ("probe", 3),
            ("report", evidence("failed", ordinal=3), "use the latest reproduced failure"),
        ]

    asyncio.run(exercise())


def test_same_intake_facts_can_decline_or_run(rig, monkeypatch):
    policy = """
def investigator(obs):
    if obs.phase == "outcome":
        return {"action": "finish", "reason": "one measurement is enough"}
    if obs.wip and obs.ci == "success" and obs.checks == [
        {"context": "build", "status": "success", "id": ""}, {"context": "test", "status": "success", "id": ""},
    ]:
        return {"action": ACTION, "reason": "green draft pull request observed"}
    fail("unexpected intake facts")
"""
    rig.pr.wip = True
    rig.work.forgejo.ci = lambda sha: (
        "success",
        [{"context": "test", "status": "success"}, {"context": "build", "status": "success"}],
    )
    calls = []
    monkeypatch.setattr(investigator, "_probe", lambda *args: calls.append("probe") or evidence("passed"))

    async def exercise():
        worker = Investigators(rig.work)
        rig.work.service.bound = rig.binding(policy.replace("ACTION", '"finish"'))
        assert await request_action(rig, worker) == "investigator declined: green draft pull request observed"
        assert not worker.pending.exists() and calls == []

        rig.work.service.bound = rig.binding(policy.replace("ACTION", '"run"'))
        assert "queued" in await request_action(rig, worker)
        assert (await complete(worker))["decision"]["action"] == "finish"
        assert calls == ["probe"]

    asyncio.run(exercise())


def test_same_failures_can_select_different_evidence_and_dispose_of_unconfirmed_report(rig, monkeypatch):
    policy = """
def investigator(obs):
    if obs.report != None:
        return {"action": TERMINAL, "reason": obs.report["status"]}
    if len(obs.attempts) < 5:
        return {"action": "run", "reason": "measure five times"}
    return {"action": "report", "evidence": ORDINAL, "reason": "reproduced"}
"""
    calls = []

    def probe(checkout, sha, label, output):
        ordinal = int(output.name.split("-")[1])
        calls.append(("probe", ordinal))
        return evidence("failed" if ordinal in (2, 5) else "passed", sha, label, ordinal)

    def report(resource, environ, packet, reason, authorize):
        calls.append(("report", packet["detail"], reason))
        return {"status": "unconfirmed"}

    monkeypatch.setattr(investigator, "_probe", probe)
    monkeypatch.setattr(investigator, "_report", report)

    async def exercise():
        worker = Investigators(rig.work)
        traces = []
        for terminal, ordinal in [("retry", 2), ("finish", 5)]:
            rig.work.service.bound = rig.binding(
                policy.replace("TERMINAL", json.dumps(terminal)).replace("ORDINAL", str(ordinal))
            )
            assert "queued" in await request_action(rig, worker)
            receipt = await complete(worker)
            traces.append(transcript(worker, receipt))
            assert calls == [("probe", i) for i in range(1, 6)] + [
                ("report", f"measurement {ordinal}: failed", "reproduced")
            ]
            assert [row["decision"]["action"] for row in traces[-1]] == ["run"] * 5 + ["report", terminal]
            calls.clear()
        for first, second in zip(*traces, strict=True):
            assert first["observation"] == dict(second["observation"], manifest=first["observation"]["manifest"])
        assert await request_action(rig, worker) == receipt["message"]  # finish, not another request

    asyncio.run(exercise())


def test_interrupted_probe_and_prior_receipt_reach_policy(rig, monkeypatch):
    rig.work.service.bound = rig.binding("""
def investigator(obs):
    if obs.phase == "request":
        if obs.ci == "success" and obs.previous and obs.previous["attempts"][0]["detail"] == "probe interrupted before evidence was recorded":
            return {"action": "finish", "reason": "operator should inspect the interrupted run"}
        return {"action": "run", "reason": "take one measurement"}
    return {"action": "retry", "reason": obs.attempts[0]["detail"]}
""")
    probes = []
    monkeypatch.setattr(investigator, "_probe", lambda *args: probes.append(args))

    async def exercise():
        worker = Investigators(rig.work)
        assert "queued" in worker.request(rig.payload, NOW)
        row = json.loads(worker.pending.read_text())
        (worker.root / row["key"] / row["attempt"] / "run-1").mkdir(parents=True)
        receipt = await complete(Investigators(rig.work))
        assert not probes
        assert receipt["decision"] == {"action": "retry", "reason": "probe interrupted before evidence was recorded"}
        rig.work.forgejo.ci = lambda sha: ("success", [{"context": "test", "status": "success"}])
        assert worker.request(rig.payload, NOW) == "investigator declined: operator should inspect the interrupted run"
        (decline,) = [
            path for path in (worker.root / row["key"]).glob("*/decision-0.json") if path.parent.name != row["attempt"]
        ]
        denied = json.loads(decline.read_text())
        assert denied["observation"]["previous"]["attempts"] == receipt["attempts"]
        assert not worker.pending.exists()

    asyncio.run(exercise())


@pytest.mark.parametrize(
    ("status", "directive", "probes", "refusal"),
    [
        ("failed", '{"action": "run", "reason": "keep running"}', 5, "probe attempt ceiling"),
        ("passed", '{"action": "report", "reason": "report a pass", "evidence": 1}', 1, "verified failure"),
        (
            "inconclusive",
            '{"action": "report", "reason": "report missing evidence", "evidence": 1}',
            1,
            "verified failure",
        ),
        ("failed", '{"action": "report", "reason": "invent prior evidence", "evidence": 2}', 1, "from this request"),
        (
            "bad-digest",
            '{"action": "report", "reason": "report invalid evidence", "evidence": 1}',
            1,
            "verified failure",
        ),
    ],
)
def test_policy_cannot_exceed_host_authority(rig, monkeypatch, status, directive, probes, refusal):
    rig.work.service.bound = rig.binding(f"""
def investigator(obs):
    if obs.phase == "request":
        return {{"action": "run", "reason": "take a measurement"}}
    return {directive}
""")
    calls = []
    packet = dict(evidence("failed"), bep_sha256="") if status == "bad-digest" else evidence(status)
    monkeypatch.setattr(investigator, "_probe", lambda *args: calls.append(args) or packet)
    monkeypatch.setattr(investigator, "_report", lambda *args: rig.reports.append(args))

    async def exercise():
        worker = Investigators(rig.work)
        worker.request(rig.payload, NOW)
        receipt = await complete(worker)
        assert refusal in receipt["message"]
        assert not rig.reports and len(calls) == probes
        assert worker.request(rig.payload, NOW) == receipt["message"]

    asyncio.run(exercise())


def test_policy_cannot_request_a_second_report(rig, monkeypatch):
    rig.work.service.bound = rig.binding("""
def investigator(obs):
    if obs.phase == "request":
        return {"action": "run", "reason": "take a measurement"}
    return {"action": "report", "reason": "report regardless of receipt", "evidence": 1}
""")
    monkeypatch.setattr(investigator, "_probe", lambda *args: evidence("failed"))
    monkeypatch.setattr(investigator, "_report", lambda *args: rig.reports.append(args) or {"status": "unconfirmed"})

    async def exercise():
        worker = Investigators(rig.work)
        worker.request(rig.payload, NOW)
        receipt = await complete(worker)
        assert "report attempt ceiling reached" in receipt["message"]
        assert len(rig.reports) == 1

    asyncio.run(exercise())


def test_restart_does_not_repeat_unconfirmed_report(rig, monkeypatch):
    def report(*args):
        rig.reports.append(args)
        raise asyncio.CancelledError

    monkeypatch.setattr(investigator, "_report", report)
    monkeypatch.setattr(investigator, "_probe", lambda *args: evidence("failed"))

    async def exercise():
        worker = Investigators(rig.work)
        worker.request(rig.payload, NOW)
        worker.advance(NOW)
        with pytest.raises(asyncio.CancelledError):
            await worker.future
        rig.work.forgejo.ci = lambda sha: ("success", [{"context": "test", "status": "success"}])
        restarted = Investigators(rig.work)
        receipt = await complete(restarted)
        assert len(rig.reports) == 1
        assert receipt["report"] == {"status": "interrupted"}
        assert receipt["decision"] == {"action": "retry", "reason": "Midden disposition: interrupted"}
        trace = transcript(restarted, receipt)
        assert [entry["observation"]["ci"] for entry in trace] == ["failure"] * 6 + ["success"]

    asyncio.run(exercise())


@pytest.mark.parametrize("change", ["bundle", "grant", "grant-restored", "trusted-tip", "pull", "branch_head"])
def test_changes_invalidate_pending_probe(rig, monkeypatch, change):
    unavailable = change in ("pull", "branch_head")
    after_unavailable = "finish" if change == "branch_head" else "run"
    refusal = "could not verify investigation authority" if unavailable else "investigation pins or authority changed"
    policy = """
def investigator(obs):
    if obs.phase == "outcome":
        return {"action": "finish", "reason": "one measurement is enough"}
    if obs.previous != None:
        if (obs.previous["refusal"] != EXPECTED_REFUSAL or
            obs.previous["decision"] != None or obs.previous["attempts"] != [] or
            obs.previous["report"] != None or obs.previous["intake"]["ci"] != "failure"):
            fail("expected refusal before the first measurement")
        if obs.previous["refusal"] == "could not verify investigation authority":
            if obs.previous["authority_changed"] or obs.checks != obs.previous["intake"]["checks"]:
                fail("expected unchanged authority and CI")
            return {"action": AFTER_UNAVAILABLE, "reason": "reconsidered after the authority read failed"}
        if obs.ci == "success":
            return {"action": "finish", "reason": "CI recovered while the grant was unavailable"}
    return {"action": "run", "reason": "take a measurement under the current grant"}
"""
    policy = policy.replace("EXPECTED_REFUSAL", json.dumps(refusal)).replace(
        "AFTER_UNAVAILABLE", json.dumps(after_unavailable)
    )
    rig.work.service.bound = rig.binding(policy)
    probes = []
    monkeypatch.setattr(investigator, "_probe", lambda *args: probes.append(args) or evidence("passed"))

    async def exercise():
        worker = Investigators(rig.work)
        assert "queued" in await request_action(rig, worker)
        grant = rig.grant.read_text()
        if change == "bundle":
            rig.work.service.bound = rig.binding(policy.replace("take a measurement", "probe"))
        elif change == "grant":
            rig.grant.write_text(json.dumps(dict(json.loads(grant), url="https://other-midden.test")))
        elif change == "grant-restored":
            rig.grant.unlink()
        elif unavailable:
            read = getattr(rig.work.forgejo, change)

            def fail_once(*args):
                monkeypatch.setattr(rig.work.forgejo, change, read)
                raise ForgejoError("timeout with private transport details")

            monkeypatch.setattr(rig.work.forgejo, change, fail_once)
        else:
            rig.work.forgejo.branch_head = lambda ref: "d" * 40
        receipt = await complete(worker)
        assert not probes and not rig.reports
        assert "private transport details" not in json.dumps(receipt)
        assert "private transport details" not in rig.events[-1]
        assert len(transcript(worker, receipt)) == 1
        if not unavailable:
            assert receipt["refusal"] == refusal

        if unavailable or change.startswith("grant"):
            if change == "grant-restored":
                rig.grant.write_text(grant)
            elif change == "grant":
                rig.work.forgejo.ci = lambda sha: ("success", [{"context": "test", "status": "success"}])
                assert await request_action(rig, worker) == (
                    "investigator declined: CI recovered while the grant was unavailable"
                )
                assert not worker.pending.exists() and not probes
                rig.work.forgejo.ci = lambda sha: ("failure", [{"context": "test", "status": "failure"}])
            result = await request_action(rig, worker)
            if unavailable and after_unavailable == "finish":
                assert result == "investigator declined: reconsidered after the authority read failed"
                assert not worker.pending.exists() and not probes and not rig.reports
                return
            assert "queued" in result
            fresh = await complete(worker)
            assert transcript(worker, fresh)[0]["observation"]["previous"]["refusal"] == refusal
            assert fresh["facts"] == receipt["facts"] and fresh["key"] == receipt["key"]
            assert fresh["attempt"] != receipt["attempt"]
            assert (fresh["authority"] == receipt["authority"]) == (change != "grant")
            assert fresh["intake"] == receipt["intake"]
            assert len(probes) == 1
            assert await request_action(rig, worker) == fresh["message"]
            assert not worker.pending.exists()

    asyncio.run(exercise())


def test_new_ci_status_reaches_policy_even_if_verdict_is_unchanged(rig, monkeypatch):
    rig.work.service.bound = rig.binding("""
def investigator(obs):
    if obs.phase == "outcome":
        return {"action": "finish", "reason": "one measurement is enough"}
    if obs.previous != None:
        prior = obs.previous
        if (prior["decision"]["action"] != "finish" or prior["attempts"][0]["status"] != "passed" or
            prior["intake"]["checks"][0]["id"] != "11" or obs.checks[0]["id"] != "12" or obs.ci != "failure"):
            fail("expected a new red status after a completed investigation")
        return {"action": "finish", "reason": "do not retest after this rerun"}
    return {"action": "run", "reason": "take one measurement"}
""")
    status = {"id": 11, "context": "test", "status": "failure"}
    forge = NS(_repo="repo", _pages=lambda *args, **kwargs: [status])
    rig.work.forgejo.ci = lambda sha: Forgejo.ci(forge, sha)
    probes = []
    monkeypatch.setattr(investigator, "_probe", lambda *args: probes.append(args) or evidence("passed"))

    async def exercise():
        worker = Investigators(rig.work)
        assert "queued" in await request_action(rig, worker)
        receipt = await complete(worker)
        assert await request_action(rig, worker) == receipt["message"]
        status["id"] = 12
        assert await request_action(rig, worker) == "investigator declined: do not retest after this rerun"
        assert not worker.pending.exists() and len(probes) == 1

    asyncio.run(exercise())


@pytest.mark.parametrize(
    "race", ["none", "head", "base", "grant", "unavailable", "existing", "lookup", "unconfirmed", "ci", "wip"]
)
def test_real_adapters_revalidate_after_midden_lookup(rig, tmp_path, monkeypatch, race):
    # Replace the external commands and HTTP transport, not the probe or reporter.
    checkout = rig.work.checkout
    checkout.repo = tmp_path
    monkeypatch.setattr(trunk_probe, "_checkout", lambda repo, sha, work, log, deadline: work.mkdir())

    def run(args, cwd, env, log, deadline):
        assert args[-1] == LABEL
        test = {"label": LABEL, "configuration": {"id": "cfg"}}
        events = [
            {"id": {"started": {}}, "started": {"command": "test"}},
            {"id": {"pattern": {"pattern": [LABEL]}}, "expanded": {}},
            {
                "id": {"testResult": dict(test, run=1, shard=1, attempt=1)},
                "testResult": {"status": "FAILED", "executionInfo": {"strategy": "remote"}},
            },
            {"id": {"testSummary": test}, "testSummary": {"overallStatus": "FAILED", "totalRunCount": 1}},
            {"id": {"buildFinished": {}}, "finished": {"exitCode": {"name": "TESTS_FAILED", "code": 3}}},
            {"id": {"buildToolLogs": {}}, "buildToolLogs": {}, "lastMessage": True},
        ]
        (cwd / "evidence/bep.jsonl").write_text("".join(json.dumps(e) + "\n" for e in events))
        log.write(f"{cwd.parent.name}: failed test".encode())
        return 3, None

    monkeypatch.setattr(trunk_probe, "_run", run)
    monkeypatch.setattr(trunk_probe, "_sandbox", lambda w, e, label: ["bazel", "test", label])
    span = {"id": 7, "kind": "ci/flake", "key": LABEL, "open": SHA, "active": True, "new": True}
    calls = []
    ci = "failure"
    published = None

    def branch_unavailable(ref):
        raise ForgejoError("timeout with private transport details")

    def spans(sha, *, label=None, value=None):
        nonlocal ci, published
        assert sha == SHA
        if label is not None:
            calls.append("POST")
            assert label == LABEL and value["probe"]["status"] == "failed"
            if race in {"ci", "wip"}:
                # A lost write receipt must be confirmed against the revised payload.
                published = value
                return None
            assert value["reason"] == "reproduced on trunk"
            return span
        calls.append("GET")
        if len(calls) == 1:
            if race == "head":
                rig.pr.head_sha = "d" * 40
            elif race == "base":
                rig.work.forgejo.branch_head = lambda ref: "d" * 40
            elif race == "grant":
                rig.grant.unlink()
            elif race == "unavailable":
                rig.work.forgejo.branch_head = branch_unavailable
            elif race == "lookup":
                raise MiddenError("private transport details")
            elif race == "ci":
                ci = "success"
            elif race == "wip":
                rig.pr.wip = True
        if published is not None:
            return {"rev": SHA, "spans": [dict(span, value=published)]}
        confirmed = race == "existing" or (race == "none" and "POST" in calls)
        return {"rev": SHA, "spans": [span] if confirmed else []}

    monkeypatch.setattr(ReportingResource, "client", lambda *args: NS(_probe_spans=spans))

    async def exercise():
        worker = Investigators(rig.work)
        worker.request(rig.payload, NOW)
        receipt = await complete(worker)
        return receipt, transcript(worker, receipt)

    if race in {"ci", "wip"}:
        rig.work.forgejo.ci = lambda sha: (ci, [{"context": "test", "status": ci, "id": ci}])
        before_post = """
    if obs.phase == "publication":
        if (obs.ci != EXPECTED_CI or obs.wip != EXPECTED_WIP or obs.checks[0]["id"] != EXPECTED_CI or
            obs.proposed_report["evidence"] != 1):
            fail("expected refreshed CI and WIP and the nominated packet")
        return DECISION
"""
        before_post = before_post.replace("EXPECTED_CI", '"success"' if race == "ci" else '"failure"')
        before_post = before_post.replace("EXPECTED_WIP", "True" if race == "wip" else "False")
        base = DEFAULT_POLICY.replace("    if obs.job", before_post + "    if obs.job", 1)
        observations = []
        withdrawal = {"action": "finish" if race == "ci" else "retry", "reason": "outside the campaign now"}
        for decision, status, expected_calls in (
            (withdrawal, "withdrawn", ["GET"]),
            (
                {"action": "report", "evidence": 5, "reason": "trusted-base failures still matter"},
                "reported",
                ["GET", "POST", "GET"],
            ),
        ):
            ci = "failure"
            rig.pr.wip = False
            calls.clear()
            rig.work.service.bound = rig.binding(base.replace("DECISION", json.dumps(decision)))
            receipt, trace = asyncio.run(exercise())
            assert calls == expected_calls
            assert receipt["report"]["status"] == status
            if status == "withdrawn":
                assert receipt["decision"] == receipt["report"]["decision"] == withdrawal
            else:
                assert trace[-1]["observation"]["ci"] == ci and trace[-1]["observation"]["wip"] == rig.pr.wip
            (latest,) = [entry for entry in trace if entry["observation"]["phase"] == "publication"]
            assert latest["decision"] == decision
            assert trace[0]["observation"]["ci"] == "failure" and not trace[0]["observation"]["wip"]
            observations.append({k: v for k, v in latest["observation"].items() if k != "manifest"})
        assert observations[0] == observations[1]
        assert published["reason"] == "trusted-base failures still matter"
        assert published["probe"] == observations[1]["attempts"][4]
        assert published["probe"] != observations[1]["attempts"][0]
        return

    receipt, _ = asyncio.run(exercise())
    assert calls == (["GET", "POST", "GET"] if race in {"none", "unconfirmed"} else ["GET"]), rig.events
    if race in {"head", "base", "grant"}:
        assert "authority changed" in receipt["message"]
        assert "decision" not in receipt
    elif race == "unavailable":
        assert receipt["refusal"] == "could not verify investigation authority"
        assert "private transport details" not in json.dumps(receipt)
        assert "decision" not in receipt
    else:
        status = {"none": "reported", "existing": "existing", "lookup": "unconfirmed", "unconfirmed": "unconfirmed"}[
            race
        ]
        assert receipt["report"]["status"] == status
        assert receipt["decision"] == {
            "action": "retry" if status == "unconfirmed" else "finish",
            "reason": f"Midden disposition: {status}",
        }


@pytest.mark.skipif(not os.access("/usr/bin/git-lfs", os.X_OK), reason="needs git-lfs")
def test_cold_lfs_input(tmp_path):
    origin = tmp_path / "origin"
    origin.mkdir()
    env = {"PATH": "/usr/bin:/bin", "HOME": str(tmp_path), "GIT_CONFIG_NOSYSTEM": "1"}

    def git(*args):
        return subprocess.check_output(["git", *args], cwd=origin, env=env, text=True).strip()

    git("init", "-q", "--template=")
    data = b"new asset on the trusted branch"
    oid = hashlib.sha256(data).hexdigest()
    (origin / "asset").write_text(f"version https://git-lfs.github.com/spec/v1\noid sha256:{oid}\nsize {len(data)}\n")
    git("add", "asset")
    git("-c", "user.name=test", "-c", "user.email=test@example.org", "commit", "-qm", "new asset")
    sha = git("rev-parse", "HEAD")
    obj = Path("lfs/objects") / oid[:2] / oid[2:4] / oid
    source = origin / ".git" / obj
    source.parent.mkdir(parents=True)
    source.write_bytes(data)
    checkout = ReviewCheckout(tmp_path / "mirror", str(origin))
    checkout.ensure_clone()
    assert not (checkout.repo / obj).exists()
    investigator._prepare(checkout, sha)
    assert (checkout.repo / obj).read_bytes() == data


def test_intake_refuses_unowned_pull_request_and_missing_resource_before_policy(rig, monkeypatch):
    calls = []
    monkeypatch.setattr(investigator, "_decide", lambda *args: calls.append(args))
    worker = Investigators(rig.work)
    rig.owner.owner_job_id = "different-job"
    with pytest.raises(ValueError, match="owned open pull request"):
        worker.request(rig.payload, NOW)
    rig.owner.owner_job_id = rig.work.config.id
    rig.grant.unlink()
    with pytest.raises(ValueError, match="no matching Midden resource"):
        worker.request(rig.payload, NOW)
    assert not calls and not worker.pending.exists()


def test_resource_scope(rig, tmp_path, monkeypatch):
    worker = Investigators(rig.work)
    with pytest.raises(ValueError, match="exact"):
        worker.request(dict(rig.payload, label="//..."), NOW)
    with pytest.raises(ValueError, match="matching"):
        ReportingResource.load(tmp_path, "checks", repo=REPO, job="other", trusted_ref="trunk")
    (tmp_path / "dispatcher-op").write_text("account-secret")

    def run(argv, **kwargs):
        assert argv == ["op", "read", "op://vault/item/field"]
        assert kwargs["env"]["OP_SERVICE_ACCOUNT_TOKEN"] == "account-secret"
        assert "FORGEJO_TOKEN" not in kwargs["env"]
        return NS(returncode=0, stdout="midden-secret\n")

    monkeypatch.setattr(investigator_resource.subprocess, "run", run)
    resource, _, _ = worker._resource()
    client = resource.client({"CREDENTIALS_DIRECTORY": str(tmp_path), "FORGEJO_TOKEN": "unrelated"})
    assert client.repo == "org/source" and client._token == "midden-secret"
    assert "midden-secret" not in repr(client)
    rig.work.config.dry_run = True
    with pytest.raises(ValueError, match="authorized"):
        worker.request(rig.payload, NOW)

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

from firestorm.bundles.actions import target_actions
from firestorm.bundles.manifest import build_stormfile, read, write
from firestorm.watch import investigator, investigator_resource, trunk_probe
from firestorm.watch.checkout import ReviewCheckout
from firestorm.watch.investigator import Investigators
from firestorm.watch.investigator_resource import ReportingResource

FIXTURE = Path(__file__).parent / "fixtures" / "stormfile" / "contact_light" / "Stormfile"
NOW = datetime(2026, 12, 17, tzinfo=UTC)
REPO = "https://forge.test/org/source"
SHA = "b" * 40
LABEL = "//test:case"


@pytest.fixture
def rig(tmp_path, monkeypatch):
    storm = tmp_path / "Stormfile"
    storm.write_text(FIXTURE.read_text().replace("cl_prime = prime(", """cl_prime = prime(
    investigator = storm.function(":witness.star", "investigator"),
    midden_resource = "checks",
    actions = [storm.action(storm.function(":witness.star", "start"), name = "investigate_failure",
        args = {"pr": attr.int(mandatory = True), "label": attr.string(mandatory = True)})],"""))
    (tmp_path / "witness.star").write_text("""
def start(ctx, pr, label):
    ctx.incidents.investigate(pr = pr, label = label)

def investigator(obs):
    if obs.job != "sv-checks":
        return "stop"
    if len(obs.attempts) < 5:
        return "run"
    return "report" if "failed" in obs.attempts else "finish"
""")
    bundle = read(write(build_stormfile(storm), tmp_path / "store"))
    target = next(t for t in bundle.manifest["flowsets"][0]["flows"] if t["name"] == "cl-prime")
    effects = target_actions(bundle, target).effects("investigate_failure", {"pr": 1, "label": LABEL})
    assert effects == [("incidents.investigate", {"pr": 1, "label": LABEL})]
    config = NS(id="sv-checks", repo_key=REPO, repo="org/source", enabled=True, dry_run=False,
                interactive=False, trusted_ref="trunk")
    grant = tmp_path / "resources/midden/checks.json"
    grant.parent.mkdir(parents=True)
    grant.write_text(json.dumps(dict(repo=REPO, job=config.id, trusted_ref="trunk", url="https://midden.test",
                                     forge="test", token="op://vault/item/field", account="dispatcher-op")))
    owner = NS(owner_job_id=config.id, state="open", head_ref="topic", base_ref="trunk")
    pr = NS(head_sha="a" * 40, base_sha=SHA, state="open", head_ref="topic", base_ref="trunk",
            head_repo=config.repo, base_repo=config.repo, merged=False, wip=False)
    web = NS(job=lambda job: {"state": "running"}, q=NS(pr_owner=lambda **kwargs: owner), fork_metadata=lambda job: None)
    service = NS(job_id=config.id, instance_root=tmp_path, bound=NS(bundle=bundle, target=target), conversation=None,
                 web_store=web, environ={})
    forge = NS(pull=lambda number: pr, branch_head=lambda ref: SHA,
               ci=lambda sha: ("failure", [{"context": "test", "status": "failure"}]))
    events, reports = [], []
    work = NS(config=config, service=service, forgejo=forge, checkout=NS(fetch_tracked=lambda ref: SHA),
              records=NS(event=lambda job, message, now: events.append(message)))
    service.work = work
    monkeypatch.setattr(investigator, "_prepare", lambda checkout, sha: None)
    return NS(work=work, pr=pr, events=events, grant=grant, reports=reports, payload=effects[0][1])


@pytest.mark.parametrize("status", ["passed", "failed", "inconclusive", "moved", "revoked", "wrong-label"])
def test_pinned_investigator(rig, monkeypatch, status):
    def probe(checkout, sha, label, output):
        if status in ("moved", "revoked") and output.name != "run-5":
            return dict(status="passed", sha=sha, label=label)
        if status == "moved":
            rig.pr.head_sha = "c" * 40
        if status == "revoked":
            rig.grant.unlink()
        if status == "wrong-label":
            label = "//another:target"
        return dict(status=status if status in ("passed", "inconclusive") else "failed", sha=sha, label=label)

    monkeypatch.setattr(investigator, "_probe", probe)
    monkeypatch.setattr(investigator, "_report", lambda *args: rig.reports.append(args) or dict(status="reported", span_id=7))

    async def exercise():
        assert "queued" in Investigators(rig.work).request(rig.payload, NOW)
        worker = Investigators(rig.work)  # dispatcher restart
        with pytest.raises(ValueError, match="busy"):
            worker.request(rig.payload, NOW)
        worker.advance(NOW)
        await worker.future
        worker.advance(NOW)
        assert not worker.pending.exists()
        assert len(rig.events) == 1
        if status == "failed":
            assert "span 7" in rig.events[0] and "5/5" in rig.events[0]
            assert worker.request(rig.payload, NOW) == rig.events[0]
        assert len(rig.reports) == int(status == "failed")

    asyncio.run(exercise())


@pytest.mark.parametrize("race", ["none", "head", "grant"])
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
            {"id": {"testResult": dict(test, run=1, shard=1, attempt=1)},
             "testResult": {"status": "FAILED", "executionInfo": {"strategy": "remote"}}},
            {"id": {"testSummary": test}, "testSummary": {"overallStatus": "FAILED", "totalRunCount": 1}},
            {"id": {"buildFinished": {}}, "finished": {"exitCode": {"name": "TESTS_FAILED", "code": 3}}},
            {"id": {"buildToolLogs": {}}, "buildToolLogs": {}, "lastMessage": True},
        ]
        (cwd / "evidence/bep.jsonl").write_text("".join(json.dumps(e) + "\n" for e in events))
        log.write(b"failed test")
        return 3, None

    monkeypatch.setattr(trunk_probe, "_run", run)
    monkeypatch.setattr(trunk_probe, "_sandbox", lambda w, e, label: ["bazel", "test", label])
    span = dict(id=7, kind="ci/flake", key=LABEL, open=SHA, active=True, new=True)
    calls = []

    def spans(sha, *, label=None, value=None):
        assert sha == SHA
        if label is not None:
            calls.append("POST")
            assert label == LABEL and value["probe"]["status"] == "failed"
            return span
        calls.append("GET")
        if len(calls) == 1:
            if race == "head":
                rig.pr.head_sha = "d" * 40
            elif race == "grant":
                rig.grant.unlink()
        return {"rev": SHA, "spans": [span] if "POST" in calls else []}

    monkeypatch.setattr(ReportingResource, "client", lambda *args: NS(_probe_spans=spans))

    async def exercise():
        worker = Investigators(rig.work)
        worker.request(rig.payload, NOW)
        worker.advance(NOW)
        await worker.future
        worker.advance(NOW)

    asyncio.run(exercise())
    assert calls == (["GET", "POST", "GET"] if race == "none" else ["GET"]), rig.events
    assert ("span 7" in rig.events[0]) == (race == "none")


@pytest.mark.skipif(not os.access("/usr/bin/git-lfs", os.X_OK), reason="needs git-lfs")
def test_cold_lfs_input(tmp_path):
    origin = tmp_path / "origin"
    origin.mkdir()
    env = dict(PATH="/usr/bin:/bin", HOME=str(tmp_path), GIT_CONFIG_NOSYSTEM="1")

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
    resource, _ = worker._resource()
    client = resource.client({"CREDENTIALS_DIRECTORY": str(tmp_path), "FORGEJO_TOKEN": "unrelated"})
    assert client.repo == "org/source" and client._token == "midden-secret"
    assert "midden-secret" not in repr(client)
    rig.work.config.dry_run = True
    with pytest.raises(ValueError, match="authorized"):
        worker.request(rig.payload, NOW)

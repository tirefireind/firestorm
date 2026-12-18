"""A prime's single-slot classical investigator. Only the dispatcher can publish a finding."""

from __future__ import annotations

import asyncio
import hashlib
import json
import re
from datetime import datetime
from pathlib import Path
from typing import Any
from uuid import uuid4

from firestorm.bundles.runtime import FlowHost, record
from firestorm.watch.investigator_resource import ReportingResource
from firestorm.watch.midden import Midden
from firestorm.watch.midden_report import report_failure
from firestorm.watch.trunk_probe import run_probe as _probe


def _prepare(checkout, sha):
    # The sandbox verifies the digest and size independently, without network credentials.
    checkout._git("lfs", "fetch", "--include=", "--exclude=", "origin", sha)


def _report(resource, environ, evidence, reason, before_post):
    client = resource.client(environ)

    class AuthorizedSpans:
        """Read back freely, but check the actual POST, not merely the start of a report."""

        def _probe_spans(self, rev, *, label=None, value=None):
            if label is not None:
                before_post()
            return client._probe_spans(rev, label=label, value=value)

    return report_failure(AuthorizedSpans(), evidence, reason=reason)


def _write(path: Path, data: dict) -> None:
    temp = path.with_suffix(".new")
    temp.write_text(json.dumps(data, sort_keys=True))
    temp.replace(path)


class Investigators:
    """The pending file is the restart point. No worker or user can supply a BEP or token."""

    def __init__(self, work):
        self.work = work
        self.root = work.service.instance_root / "investigations" / work.service.job_id
        self.pending = self.root / "pending.json"
        self.future: asyncio.Task | None = None

    def _resource(self) -> tuple[ReportingResource, dict]:
        w = self.work
        c, service = w.config, w.service
        attrs = (service.bound.target or {}).get("attr", {})
        spec = attrs.get("investigator")
        if (
            service.work is not w or service.web_store.job(c.id)["state"] not in ("running", "needs_owner")
            or not c.enabled or c.dry_run or c.interactive or service.conversation
            or not isinstance(spec, dict) or not attrs.get("midden_resource") or not service.bound.bundle
            or service.web_store.fork_metadata(c.id)
        ):
            raise ValueError("no authorized trusted-ref investigator")
        return ReportingResource.load(
            service.instance_root, attrs["midden_resource"], repo=c.repo_key, job=c.id, trusted_ref=c.trusted_ref,
        ), spec

    def ci_midden(self) -> Midden:
        """Reuse the job's authorized, repo-scoped Midden resource for reading CI samples."""
        resource, _ = self._resource()
        return resource.client(self.work.service.environ)

    def _pins(self, number: int) -> dict:
        w = self.work
        c = w.config
        owner = w.service.web_store.q.pr_owner(repo=c.repo_key, pr_number=number)
        if not owner or owner.owner_job_id != c.id or owner.state != "open":
            raise ValueError("investigation needs an owned open pull request")
        pr = w.forgejo.pull(number)
        if (
            pr.state != "open" or pr.merged or pr.wip or pr.head_ref != owner.head_ref
            or pr.base_ref != owner.base_ref or pr.base_ref != c.trusted_ref
            or pr.head_repo != c.repo or pr.base_repo != c.repo
            or not re.fullmatch("[0-9a-f]{40}", pr.base_sha)
            or w.forgejo.branch_head(c.trusted_ref) != pr.base_sha
        ):
            raise ValueError("investigation needs a current same-repository trusted base")
        ci, checks = w.forgejo.ci(pr.head_sha)
        if ci != "failure":
            raise ValueError("investigation needs failing CI at the current head")
        return dict(
            manifest=w.service.bound.bundle.manifest_id, job=c.id, repo=c.repo_key, trusted_ref=c.trusted_ref,
            pr=number, head=pr.head_sha, sha=pr.base_sha,
            failures=sorted(row["context"] for row in checks if row["status"] == "failure"),
        )

    def _decide(self, spec, facts, statuses):
        observation = record(**facts, attempts=list(statuses))
        return FlowHost(self.work.service.bound.bundle).call(spec, observation)

    def request(self, payload: dict, now: datetime) -> str:
        _, spec = self._resource()
        label, number = payload.get("label"), payload.get("pr")
        if type(number) is not int or not isinstance(label, str) or not re.fullmatch(
            r"//[\w./+-]*:[\w.+-]+", label, re.ASCII
        ) or ".." in label or label.split(":")[1] in {"all", "all-targets"}:
            raise ValueError("name one PR and one exact Bazel test label")
        facts = dict(self._pins(number), label=label)
        if self._decide(spec, facts, []) != "run":
            raise ValueError("investigator declined this observation")
        key = hashlib.sha256(json.dumps(facts, sort_keys=True).encode()).hexdigest()
        self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
        receipt = self.root / key / "receipt.json"
        if receipt.exists():
            last = json.loads(receipt.read_text())
            if not last.get("retryable"):
                return last["message"]
        if self.pending.exists():
            raise ValueError("investigator busy; wait for its result before requesting another test")
        _write(self.pending, dict(key=key, facts=facts, requested=now.isoformat(), attempt=uuid4().hex))
        return f"investigator {key[:12]} queued {label} on {facts['sha']} for #{number}"

    def advance(self, now: datetime) -> None:
        if not self.pending.exists() or (self.future and not self.future.done()):
            return
        row = json.loads(self.pending.read_text())
        path = self.root / row["key"]
        facts = row["facts"]
        path.mkdir(mode=0o700, exist_ok=True)
        receipt = path / "receipt.json"
        if receipt.exists() and (saved := json.loads(receipt.read_text()))["attempt"] == row["attempt"]:
            result = saved
        elif not self.future:
            run = path / row["attempt"]
            run.mkdir(mode=0o700, exist_ok=True)
            self.future = asyncio.create_task(self._run(facts, run))
            return
        else:
            result = self.future.result()
            _write(receipt, {**row, **result})
        self.work.records.event(self.work.config.id, result["message"], now)
        self.pending.unlink()
        self.future = None

    async def _run(self, facts: dict, path: Path) -> dict[str, Any]:
        w = self.work
        prefix = f"Investigator #{facts['pr']} {facts['label']} on {facts['sha']}: "
        result = {}
        try:
            resource, spec = self._resource()
            if dict(self._pins(facts["pr"]), label=facts["label"]) != facts:
                return {"message": prefix + "stale before execution"}
            prepared = False
            attempts = []
            failures = []
            action = self._decide(spec, facts, attempts)
            while action == "run" and len(attempts) < 5:
                number = len(attempts) + 1
                evidence_file = path / f"evidence-{number}.json"
                if not evidence_file.exists():
                    output = path / f"run-{number}"
                    if output.exists():
                        return {"message": prefix + "interrupted probe, no report", "retryable": True}
                    if self._resource() != (resource, spec) or w.service.bound.bundle.manifest_id != facts["manifest"]:
                        return {"message": prefix + "investigation authority changed"}
                    sha = await asyncio.to_thread(w.checkout.fetch_tracked, facts["trusted_ref"])
                    if sha != facts["sha"]:
                        return {"message": prefix + "trusted ref changed"}
                    if not prepared:
                        await asyncio.to_thread(_prepare, w.checkout, sha)
                        prepared = True
                    evidence = await asyncio.to_thread(_probe, w.checkout, sha, facts["label"], output)
                    _write(evidence_file, evidence)
                evidence = json.loads(evidence_file.read_text())
                if (evidence["sha"], evidence["label"]) != (facts["sha"], facts["label"]):
                    raise ValueError("mismatched evidence")
                status = evidence["status"]
                attempts.append(status)
                if status == "failed":
                    failures.append(evidence)
                if status not in {"passed", "failed"}:
                    return {"message": prefix + "inconclusive probe, no report", "attempts": attempts, "retryable": True}
                action = self._decide(spec, facts, attempts)
            result.update(attempts=attempts, action=action)
            measurement = f"{len(failures)}/{len(attempts)}"
            message = prefix + f"base measurement {measurement} failures"
            if action == "report" and failures:
                if self._resource() != (resource, spec) or dict(self._pins(facts["pr"]), label=facts["label"]) != facts:
                    return {**result, "message": prefix + "stale before publication, no report"}
                reason = (
                    f"Firestorm {facts['job']} #{facts['pr']} at {facts['head']}: "
                    f"fresh {facts['trusted_ref']} base measurement {measurement} failures"
                )
                loop = asyncio.get_running_loop()
                task = asyncio.current_task()

                async def authorize():
                    # Use the dispatcher thread for its SQLite handles. Read the
                    # grant last, after all potentially slow Forgejo checks.
                    if (
                        task is None or task.done() or task.cancelling()
                        or dict(self._pins(facts["pr"]), label=facts["label"]) != facts
                        or self._resource() != (resource, spec)
                    ):
                        raise ValueError("authorization changed during report preparation")

                def before_post():
                    asyncio.run_coroutine_threadsafe(authorize(), loop).result(timeout=60)

                report = await asyncio.to_thread(_report, resource, w.service.environ, failures[0], reason, before_post)
                result["report"] = report
                message += f"; Midden {report['status']} span {report['span_id']}"
            else:
                message += "; no report"
            return {**result, "message": message}
        except Exception as exc:
            # Never forward credentials, process output or remote error bodies.
            return {**result, "message": prefix + f"inconclusive ({type(exc).__name__}); check receipt before retry",
                    "retryable": True}

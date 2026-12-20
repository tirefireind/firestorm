"""A prime's single-slot classical investigator. Only the dispatcher can publish a finding."""

from __future__ import annotations

import asyncio
import hashlib
import json
import re
from dataclasses import asdict
from datetime import datetime
from functools import partial
from pathlib import Path
from typing import Any
from uuid import uuid4

from firestorm.bundles.execution import PinnedRules
from firestorm.bundles.runtime import record
from firestorm.plugins.forgejo import ForgejoError
from firestorm.plugins.git import CheckoutError
from firestorm.plugins.midden import Midden, MiddenError
from firestorm.watch.investigator_resource import ReportingResource, ResourceProvisionError
from firestorm.watch.midden_report import ReportLookupError, lookup_report, report_failure, validate_failure
from firestorm.watch.trunk_probe import _valid_label
from firestorm.watch.trunk_probe import run_probe as _probe

_MAX_ATTEMPTS = 5


class _Refused(ValueError):
    """A fixed, safe explanation of a host refusal (not a policy disposition)."""


class _StaleAuthority(_Refused):
    """This queued effect lost its authority; a fresh request must pin it anew."""


class _UnavailableAuthority(_Refused):
    """This queued effect could not verify its authority and must not execute."""


class _WithdrawnPublication(Exception):
    """The pinned policy ended the run before the report POST."""

    def __init__(self, decision: dict):
        super().__init__()
        self.decision = decision


def _prepare(checkout, sha):
    # The sandbox verifies the digest and size independently, without network credentials.
    checkout._git("lfs", "fetch", "--include=", "--exclude=", "origin", sha)


def _lookup(resource, environ, sha, label):
    return lookup_report(resource.client(environ), sha, label)


def _report(resource, environ, evidence, reason, before_post):
    return report_failure(resource.client(environ), evidence, reason=reason, before_post=before_post)


def _incomplete(facts: dict, detail: str) -> dict:
    return {
        "status": "inconclusive",
        "sha": facts["sha"],
        "label": facts["label"],
        "detail": detail,
        "bep_sha256": "",
        "log_sha256": "",
    }


def _decide(rules: PinnedRules, spec: dict, observation: dict, trace: Path) -> dict:
    # Retain observations even when policy does not return a valid decision.
    _write(trace, {"observation": observation})
    # Use the same map ordering during live evaluation and receipt replay.
    decision = rules.policy(spec)(record(**json.loads(json.dumps(observation, sort_keys=True))))
    if not isinstance(decision, dict) or decision.get("action") not in ("run", "finish", "retry", "report"):
        raise _Refused("invalid investigator action")
    reason = decision.get("reason")
    if (
        not isinstance(reason, str)
        or not 0 < len(reason) <= 600
        or not reason.isprintable()
        or reason != reason.strip()
    ):
        raise _Refused("investigator decision needs a short printable reason")
    keys = {"action", "reason", "evidence"} if decision["action"] == "report" else {"action", "reason"}
    if decision.keys() != keys or (decision["action"] == "report" and type(decision["evidence"]) is not int):
        raise _Refused("invalid investigator decision fields")
    _write(trace, {"observation": observation, "decision": decision})
    return decision


def _legacy_facts(pins: dict, intake: dict) -> dict:
    # These gates were part of the v1 effect contract. The v1 function cannot
    # see draft status or aggregate CI, so do not broaden its authority.
    if intake["wip"] or intake["ci"] != "failure":
        raise _Refused("legacy investigator needs a non-draft PR with failing CI")
    return {
        **{key: value for key, value in pins.items() if key != "policy"},
        "failures": [row["context"] for row in intake["checks"] if row["status"] == "failure"],
    }


def _legacy_decide(rules: PinnedRules, spec: dict, facts: dict, attempts: list, trace: Path) -> dict:
    observation = dict(facts, attempts=[packet["status"] for packet in attempts])
    saved = {"abi": "v1", "policy": spec, "observation": observation}
    _write(trace, saved)
    action = rules.policy(spec)(record(**json.loads(json.dumps(observation, sort_keys=True))))
    if action not in ("run", "finish", "report"):
        raise _Refused("invalid legacy investigator action")
    decision = {"action": action, "reason": f"Legacy investigator returned {action}"}
    if action == "report":
        # V1's report implicitly named the first failing packet. The ordinary
        # effect handler still validates the ordinal and the evidence.
        failed = [i for i, packet in enumerate(attempts, 1) if packet["status"] == "failed"]
        if not failed:
            raise _Refused("report requires verified failure evidence")
        decision.update(
            evidence=failed[0],
            reason=(
                f"Firestorm {facts['job']} #{facts['pr']} at {facts['head']}: "
                f"fresh {facts['trusted_ref']} base measurement {len(failed)}/{len(attempts)} failures"
            ),
        )
    _write(trace, {**saved, "decision": decision})
    return decision


def _digest(data: dict) -> str:
    return hashlib.sha256(json.dumps(data, sort_keys=True).encode()).hexdigest()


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

    def _resource(self) -> tuple[ReportingResource, dict, str]:
        w = self.work
        c, service = w.config, w.service
        attrs = (service.bound.target or {}).get("attr", {})
        spec = attrs.get("investigator")
        abi = attrs.get("investigator_abi", "v1")
        if (
            service.work is not w
            or service.web_store.job(c.id)["state"] not in ("running", "needs_owner")
            or not c.enabled
            or c.dry_run
            or c.interactive
            or service.conversation
            or not isinstance(spec, dict)
            or abi not in ("v1", "v2")
            or not attrs.get("midden_resource")
            or not service.bound.bundle
            or service.web_store.fork_metadata(c.id)
        ):
            raise ValueError("no authorized trusted-ref investigator")
        return (
            ReportingResource.load(
                service.instance_root,
                attrs["midden_resource"],
                repo=c.repo_key,
                job=c.id,
                trusted_ref=c.trusted_ref,
            ),
            spec,
            abi,
        )

    def ci_midden(self) -> Midden:
        """Reuse the job's authorized, repo-scoped Midden resource for reading CI samples."""
        resource, _, _ = self._resource()
        return resource.client(self.work.service.environ)

    def _pins(self, number: int) -> tuple[dict, bool]:
        w = self.work
        c = w.config
        owner = w.service.web_store.q.pr_owner(repo=c.repo_key, pr_number=number)
        if not owner or owner.owner_job_id != c.id or owner.state != "open":
            raise ValueError("investigation needs an owned open pull request")
        pr = w.forgejo.pull(number)
        if (
            pr.state != "open"
            or pr.merged
            or pr.head_ref != owner.head_ref
            or pr.base_ref != owner.base_ref
            or pr.base_ref != c.trusted_ref
            or pr.head_repo != c.repo
            or pr.base_repo != c.repo
            or not re.fullmatch("[0-9a-f]{40}", pr.head_sha)
            or not re.fullmatch("[0-9a-f]{40}", pr.base_sha)
            or w.forgejo.branch_head(c.trusted_ref) != pr.base_sha
        ):
            raise ValueError("investigation needs a current same-repository trusted base")
        return {
            "manifest": w.service.bound.bundle.manifest_id,
            "policy": w.service.bound.target["attr"]["investigator"],
            "job": c.id,
            "repo": c.repo_key,
            "trusted_ref": c.trusted_ref,
            "pr": number,
            "head": pr.head_sha,
            "sha": pr.base_sha,
        }, pr.wip

    def _ci_observation(self, head: str, wip: bool) -> dict:
        ci, checks = self.work.forgejo.ci(head)
        return {
            "wip": wip,
            "ci": ci,
            "checks": [
                {"context": row["context"], "status": row["status"], "id": row.get("id", "")}
                for row in sorted(checks, key=lambda row: row["context"])
            ],
        }

    def request(self, payload: dict, now: datetime) -> str:
        resource, spec, abi = self._resource()
        authority = _digest(asdict(resource))
        label, number = payload.get("label"), payload.get("pr")
        if type(number) is not int or not isinstance(label, str) or not _valid_label(label):
            raise ValueError("name one PR and one exact Bazel test label")
        pins, wip = self._pins(number)
        if self.pending.exists():
            raise ValueError("investigator busy; wait for its result before requesting another test")
        intake = self._ci_observation(pins["head"], wip)
        pins = dict(pins, label=label)
        if abi == "v1":
            pins = _legacy_facts(pins, intake)
        key = _digest(pins)
        self.root.mkdir(mode=0o700, parents=True, exist_ok=True)
        receipt = self.root / key / "receipt.json"
        previous = None
        reconcile = False
        if receipt.exists():
            last = json.loads(receipt.read_text())
            if abi == "v1":
                if last.get("report") is None:
                    if "authority" not in last and last.get("action") == "report" and last.get("retryable"):
                        # The old writer recorded the action before publishing,
                        # but only populated `report` after successful readback.
                        last["report"] = {"status": "unconfirmed"}
                    elif (receipt.parent / last["attempt"] / "report.json").exists():
                        # A restart can lose authority before reading the report marker.
                        last["report"] = {"status": "interrupted"}
                reconcile = (last.get("report") or {}).get("status") in ("unconfirmed", "interrupted")
                # A completed old invocation has no grant hash. Returning its
                # message executes nothing; an unresolved report needs a read.
                if "authority" not in last and not (reconcile or last.get("retryable") or last.get("stale_authority")):
                    return last["message"]
            authority_changed = last.get("authority") != authority
            # The v1 key already covers its entire intake; reposted check IDs
            # cannot make a new invocation. V2 observes the entire snapshot.
            # A fresh request may run after a retry or authority refusal, but
            # it never resumes the refused attempt.
            if (
                not reconcile
                and not authority_changed
                and (abi == "v1" or last["intake"] == intake)
                and not last.get("retryable")
                and not last.get("stale_authority")
                and not last.get("authority_unavailable")
                and last.get("decision", {}).get("action") != "retry"
            ):
                return last["message"]
            previous = {field: last.get(field) for field in ("intake", "attempts", "report", "decision", "refusal")}
            previous["authority_changed"] = authority_changed
        attempt = uuid4().hex
        path = receipt.parent / attempt
        path.mkdir(mode=0o700, parents=True)
        # A fresh v1 request must reconcile an uncertain write before asking
        # the pin to start a new measurement. A restart is not a fresh request.
        decision = None
        if not reconcile:
            rules = PinnedRules(self.work.service.bound.bundle)
            trace = path / "decision-0.json"
            if abi == "v1":
                decision = _legacy_decide(rules, spec, pins, [], trace)
            else:
                observation = dict(pins, **intake, phase="request", attempts=[], previous=previous, report=None)
                decision = _decide(rules, spec, observation, trace)
            if decision["action"] == "finish":
                return f"investigator declined: {decision['reason']}"
            if decision["action"] != "run":
                raise _Refused("investigator request must run or finish")
        _write(
            self.pending,
            {
                "key": key,
                "facts": pins,
                "authority": authority,
                "requested": now.isoformat(),
                "attempt": attempt,
                "intake": intake,
                "previous": previous,
                "start": decision,
            },
        )
        return f"investigator {key[:12]} queued {label} on {pins['sha']} for #{number}"

    def advance(self, now: datetime) -> None:
        if not self.pending.exists() or (self.future and not self.future.done()):
            return
        row = json.loads(self.pending.read_text())
        path = self.root / row["key"]
        path.mkdir(mode=0o700, exist_ok=True)
        receipt = path / "receipt.json"
        if receipt.exists() and (saved := json.loads(receipt.read_text()))["attempt"] == row["attempt"]:
            result = saved
        elif not self.future:
            run = path / row["attempt"]
            run.mkdir(mode=0o700, exist_ok=True)
            self.future = asyncio.create_task(self._run(row, run))
            return
        else:
            result = self.future.result()
            _write(receipt, {**row, **result})
        self.work.records.event(self.work.config.id, result["message"], now)
        self.pending.unlink()
        self.future = None

    async def _run(self, row: dict, path: Path) -> dict[str, Any]:
        w = self.work
        facts = row["facts"]
        prefix = f"Investigator #{facts['pr']} {facts['label']} on {facts['sha']}: "
        attempts = []
        decision = row.get("start")
        # Keep the earlier uncertainty if authority or the read fails again.
        report = (row.get("previous") or {}).get("report") if decision is None else None
        try:
            # Old pending rows did not record the grant, or whether a POST had
            # started. Retain their evidence but never resume side effects on
            # the strength of a grant we cannot compare with the original.
            if "authority" not in row:
                # The old writer always saved probe evidence before publishing.
                # Any such receipt is enough to preserve uncertainty, without
                # replaying that pin or trusting its evidence to resume a POST.
                if any(path.glob("evidence-*.json")):
                    report = {"status": "interrupted"}
                raise _StaleAuthority("queued before authority was pinned; check evidence before requesting again")
            bundle = w.service.bound.bundle
            try:
                resource, spec, abi = self._resource()
            except ValueError:
                raise _StaleAuthority("investigation pins or authority changed") from None
            if _digest(asdict(resource)) != row.get("authority"):
                raise _StaleAuthority("investigation pins or authority changed")

            def authorize(*, observe=False):
                # Read the grant last, after all potentially slow Forgejo checks.
                try:
                    current, wip = self._pins(facts["pr"])
                    current["label"] = facts["label"]
                    ci = None
                    if abi == "v1":
                        ci = self._ci_observation(current["head"], wip)
                        current = _legacy_facts(current, ci)
                    if current == facts:
                        if abi == "v2" and observe:
                            ci = self._ci_observation(current["head"], wip)
                        if self._resource() == (resource, spec, abi):
                            return ci
                except ForgejoError:
                    raise _UnavailableAuthority("could not verify investigation authority") from None
                except ValueError:
                    pass
                raise _StaleAuthority("investigation pins or authority changed")

            authorize()
            rules = PinnedRules(bundle)

            def observe(phase, trace, **extra):
                intake = authorize(observe=True)
                if abi == "v1":
                    return _legacy_decide(rules, spec, facts, attempts, trace)
                return _decide(
                    rules,
                    spec,
                    dict(
                        facts,
                        **intake,
                        **extra,
                        phase=phase,
                        attempts=attempts,
                        previous=row["previous"],
                        report=report,
                    ),
                    trace,
                )

            def report_evidence(choice):
                ordinal = choice["evidence"]
                if not 1 <= ordinal <= len(attempts):
                    raise _Refused("report requires evidence from this request")
                evidence = attempts[ordinal - 1]
                try:
                    validate_failure(evidence)
                except MiddenError:
                    raise _Refused("report requires verified failure evidence") from None
                return evidence

            def choose_publication(trace, proposed):
                choice = observe("publication", trace, proposed_report=proposed)
                if choice["action"] in ("finish", "retry"):
                    raise _WithdrawnPublication(choice)
                if choice["action"] != "report":
                    raise _Refused("publication decision must report, finish or retry")
                return report_evidence(choice), choice["reason"]

            if decision is None:
                reconciliation = path / "reconciliation.json"
                if reconciliation.exists():
                    resolved = json.loads(reconciliation.read_text())["report"]
                else:
                    try:
                        resolved = await asyncio.to_thread(
                            _lookup, resource, w.service.environ, facts["sha"], facts["label"]
                        )
                    except (ReportLookupError, ResourceProvisionError):
                        raise _Refused("could not look up the previous Midden report") from None
                    authorize()
                    _write(reconciliation, {"report": resolved})
                report = resolved
                if report is not None:
                    return {
                        "attempts": attempts,
                        "report": report,
                        "message": prefix + f"Midden existing span {report['span_id']}; reconciled without a POST",
                    }
                trace = path / "decision-0.json"
                saved = json.loads(trace.read_text()).get("decision") if trace.exists() else None
                decision = saved if saved is not None else observe("request", trace)
                if decision["action"] not in ("run", "finish"):
                    raise _Refused("investigator request must run or finish")

            prepared = False
            # Each nonterminal decision adds a probe or report observation.
            for step in range(1, _MAX_ATTEMPTS + 3):
                action, reason = decision["action"], decision["reason"]
                if action == "run":
                    if len(attempts) == _MAX_ATTEMPTS:
                        raise _Refused("probe attempt ceiling reached")
                    number = len(attempts) + 1
                    evidence_file = path / f"evidence-{number}.json"
                    if not evidence_file.exists():
                        output = path / f"run-{number}"
                        if output.exists():
                            evidence = _incomplete(facts, "probe interrupted before evidence was recorded")
                        else:
                            authorize()
                            try:
                                sha = await asyncio.to_thread(w.checkout.fetch_tracked, facts["trusted_ref"])
                                if sha != facts["sha"]:
                                    raise _StaleAuthority("trusted ref changed")
                                if not prepared:
                                    await asyncio.to_thread(_prepare, w.checkout, sha)
                                    prepared = True
                            except (CheckoutError, OSError):
                                evidence = _incomplete(facts, "trusted checkout unavailable")
                            else:
                                authorize()
                                evidence = await asyncio.to_thread(_probe, w.checkout, sha, facts["label"], output)
                        _write(evidence_file, evidence)
                    evidence = json.loads(evidence_file.read_text())
                    if (evidence["sha"], evidence["label"]) != (facts["sha"], facts["label"]):
                        raise _Refused("mismatched probe evidence")
                    if evidence["status"] not in ("passed", "failed", "inconclusive"):
                        raise _Refused("invalid probe status")
                    attempts.append(evidence)
                    if abi == "v1" and evidence["status"] == "inconclusive":
                        # V1 never called the pin after an inconclusive probe.
                        return {
                            "attempts": attempts,
                            "report": None,
                            "message": prefix + "inconclusive probe, no report",
                            "retryable": True,
                        }
                elif action == "report":
                    if report is not None:
                        raise _Refused("report attempt ceiling reached")
                    evidence = report_evidence(decision)
                    authorize()
                    report_file = path / "report.json"
                    if report_file.exists():
                        report = json.loads(report_file.read_text())
                    else:
                        # A restart exposes uncertainty instead of blindly repeating
                        # a possible write. Starlark can allow a later explicit retry.
                        _write(report_file, {"status": "interrupted"})
                        before_post = partial(choose_publication, path / f"decision-{step}-publish.json", decision)
                        try:
                            report = await self._publish(resource, evidence, reason, before_post)
                        except (ReportLookupError, ResourceProvisionError) as exc:
                            # Persist the pre-POST failure so v1 can explicitly retry, even
                            # across a restart. Preserve the v2 observation contract.
                            status = "lookup_failed" if isinstance(exc, ReportLookupError) else "provision_failed"
                            report = {"status": status if abi == "v1" else "unconfirmed"}
                        except _WithdrawnPublication as exc:
                            report = {"status": "withdrawn", "decision": exc.decision}
                        _write(report_file, report)
                    if report["status"] == "withdrawn":
                        decision = report["decision"]
                        continue
                if action in ("finish", "retry") or (abi == "v1" and report is not None):
                    count = sum(evidence["status"] == "failed" for evidence in attempts)
                    message = prefix + f"base measurement {count}/{len(attempts)} failures"
                    if report and "span_id" in report:
                        message += f"; Midden {report['status']} span {report['span_id']}"
                    elif report:
                        message += f"; Midden {report['status']}"
                    else:
                        message += "; no report"
                    result = {
                        "attempts": attempts,
                        "report": report,
                        "decision": decision,
                        "message": f"{message}; {reason}",
                    }
                    if abi == "v1" and report and report["status"] in ("lookup_failed", "provision_failed"):
                        result["retryable"] = True
                    return result
                trace = path / f"decision-{step}.json"
                # Keep completed decisions on restart; refresh observations for new decisions only.
                saved = json.loads(trace.read_text()).get("decision") if trace.exists() else None
                decision = saved if saved is not None else observe("outcome", trace)
            raise _Refused("investigator effect ceiling reached")
        except _Refused as exc:
            return {
                "attempts": attempts,
                "report": report,
                "message": prefix + f"refused: {exc}",
                "refusal": str(exc),
                "stale_authority": isinstance(exc, _StaleAuthority),
                "authority_unavailable": isinstance(exc, _UnavailableAuthority),
            }
        except Exception as exc:  # noqa: BLE001 - keep dispatcher alive without leaking secrets
            # Never forward credentials, process output or remote error bodies.
            message = prefix + f"inconclusive ({type(exc).__name__}); check receipt"
        return {"attempts": attempts, "report": report, "message": message}

    async def _publish(self, resource, evidence, reason, choose):
        loop = asyncio.get_running_loop()
        task = asyncio.current_task()

        async def recheck():
            # Use the dispatcher thread for its SQLite handles.
            if task is None or task.done() or task.cancelling():
                raise _Refused("investigation cancelled during report preparation")
            return choose()

        def before_post():
            return asyncio.run_coroutine_threadsafe(recheck(), loop).result(timeout=60)

        try:
            return await asyncio.to_thread(_report, resource, self.work.service.environ, evidence, reason, before_post)
        except (_Refused, ReportLookupError, ResourceProvisionError):
            raise
        except (MiddenError, ValueError, OSError):
            # No remote body or exception text crosses the policy boundary.
            return {"status": "unconfirmed"}

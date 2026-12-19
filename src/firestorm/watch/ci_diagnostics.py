"""Read lifecycle evidence for Forgejo jobs from a configured CI runner pool."""

from __future__ import annotations

import json
import re
import subprocess
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, Mapping
from urllib.parse import urlencode, urlparse

from firestorm.plugins.forgejo import Forgejo

_DNS_LABEL = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")
_ACCEPTED = re.compile(r'^([\d:T.+Z-]{20,40}) time="[^"]+" level=info msg="task (\d{1,19}) repo is ([^ ]+) ')


class RunnerDiagnostics:
    def __init__(
        self,
        forge: Forgejo,
        *,
        namespace: str,
        pods: list[str],
        container: str,
        context: str,
        reader: str,
        runner_label: str,
    ) -> None:
        if (
            not isinstance(pods, list)
            or not 1 <= len(pods) <= 8
            or any(
                not isinstance(name, str) or not _DNS_LABEL.fullmatch(name) for name in (namespace, container, *pods)
            )
            or len(set(pods)) != len(pods)
        ):
            raise ValueError("CI diagnostics requires a namespace, container and up to eight fixed runner pod names")
        if not all(isinstance(value, str) and value for value in (context, reader, runner_label)):
            raise ValueError(
                "CI diagnostics requires a Kubernetes context, read-only identity and Forgejo runner label"
            )
        self.forge = forge
        self.namespace = namespace
        self.pods = tuple(pods)
        self.container = container
        self.context = context
        self.reader = reader
        self.runner_label = runner_label

    @staticmethod
    def _config(environ: Mapping[str, str]) -> dict[str, Any] | None:
        if not (path := environ.get("FIRESTORM_CI_DIAGNOSTICS_CONFIG")):
            return None
        config = json.loads(Path(path).read_text())
        forge = urlparse(config["forge"])
        if forge.scheme != "https" or not forge.hostname:
            raise ValueError("CI diagnostics requires an HTTPS Forgejo URL")
        return config

    @classmethod
    def configured_for(cls, environ: Mapping[str, str], forge: str, repo: str) -> bool:
        """Select the tool for the configured repository without loading the bridge's credentials."""
        config = cls._config(environ)
        return config is not None and (config["forge"].rstrip("/"), config["repo"]) == (forge.rstrip("/"), repo)

    @classmethod
    def from_environment(cls, environ: Mapping[str, str]) -> RunnerDiagnostics | None:
        if (config := cls._config(environ)) is None:
            return None
        forge = config.pop("forge")
        credentials = Path(environ["CREDENTIALS_DIRECTORY"])
        token = (credentials / "forgejo-reviewer").read_text().strip()
        return cls(Forgejo(forge, config.pop("repo"), token, timeout=8), **config)

    def _read_log(self, pod: str) -> tuple[str, str | None]:
        query = urlencode({"container": self.container, "timestamps": "true", "tailLines": 2000, "limitBytes": 262144})
        path = f"/api/v1/namespaces/{self.namespace}/pods/{pod}/log?{query}"
        try:
            log = subprocess.run(
                [
                    "/usr/bin/kubectl",
                    "--context",
                    self.context,
                    "--as",
                    self.reader,
                    "--request-timeout=6s",
                    "get",
                    "--raw",
                    path,
                ],
                capture_output=True,
                text=True,
                errors="replace",
                timeout=8,
                check=True,
            ).stdout
        except (OSError, subprocess.SubprocessError):
            log = None
        return pod, log

    def run(self, run: int) -> dict[str, Any]:
        """Correlate repository-scoped Forgejo tasks with retained runner assignment records."""
        if type(run) is not int or not 0 < run <= 2**63 - 1:
            raise ValueError("run must be a positive Forgejo run number")
        jobs = self.forge.actions_jobs(run)
        results = []
        configured_tasks = set()
        for job in jobs[:32]:
            labels = job.get("runs_on")
            configured = isinstance(labels, list) and self.runner_label in labels
            task_id = job.get("task_id")
            if type(task_id) is not int or task_id <= 0:
                task_id = None
            if task_id and configured:
                configured_tasks.add(task_id)
            results.append(
                {
                    "job_id": job.get("id"),
                    "status": job.get("status"),
                    "task_id": task_id,
                    "runner_pool": "configured" if configured else "other",
                    "assignments": [],
                }
            )
        workers = {}
        unavailable = []
        if configured_tasks:
            with ThreadPoolExecutor(max_workers=len(self.pods)) as executor:
                for pod, log in executor.map(self._read_log, self.pods):
                    if log is None:
                        unavailable.append(pod)
                        continue
                    for line in log.splitlines():
                        if not (match := _ACCEPTED.match(line)):
                            continue
                        timestamp, task, repo = match.groups()
                        if repo == self.forge.repo and (task_id := int(task)) in configured_tasks:
                            workers.setdefault(task_id, set()).add((pod, timestamp))
        for job in results:
            if job["runner_pool"] == "configured":
                job["assignments"] = [
                    {"pod": pod, "recorded_at": timestamp} for pod, timestamp in sorted(workers.get(job["task_id"], ()))
                ]
        return {
            "repository": self.forge.repo,
            "run": run,
            "namespace": self.namespace,
            "unavailable_pods": unavailable,
            "jobs": results,
            "jobs_truncated": len(jobs) > 32,
        }

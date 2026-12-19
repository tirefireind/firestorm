"""Operator-owned reporting resource. A storm can name one, never choose its endpoint or secret."""

from __future__ import annotations

import json
import os
import re
import subprocess
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit

from firestorm.plugins.midden import Midden


class ResourceProvisionError(ValueError):
    """The dispatcher could not obtain credentials before constructing a Midden client."""


@dataclass(frozen=True)
class ReportingResource:
    repo: str
    job: str
    trusted_ref: str
    url: str
    forge: str
    token: str
    account: str

    @classmethod
    def load(cls, root: Path, name: str, *, repo: str, job: str, trusted_ref: str) -> ReportingResource:
        if not isinstance(name, str) or not re.fullmatch(r"[a-z][a-z0-9-]{0,63}", name):
            raise ValueError("invalid investigator resource name")
        path = root / "resources" / "midden" / f"{name}.json"
        try:
            resource = cls(**json.loads(path.read_text()))
            url = urlsplit(resource.url)
            if (
                (resource.repo, resource.job, resource.trusted_ref) != (repo, job, trusted_ref)
                or url.scheme != "https" or not url.hostname or url.username is not None
                or url.query or url.fragment or url.path not in ("", "/")
                or not re.fullmatch(r"[a-zA-Z0-9_-]+", resource.forge)
                or not re.fullmatch(r"op://[^/\r\n]+/[^/\r\n]+/[^/\r\n]+", resource.token)
                or not re.fullmatch(r"[a-zA-Z0-9_-]+", resource.account)
            ):
                raise ValueError
        except (OSError, TypeError, ValueError, AttributeError):
            raise ValueError("no matching Midden resource for this job, repository and trusted ref") from None
        return resource

    def client(self, environ: Mapping[str, str]) -> Midden:
        """Resolve at use time. No global OP environment, token file, or credentials in the probe."""
        try:
            directory = Path(environ["CREDENTIALS_DIRECTORY"])
            account = (directory / self.account).read_text().strip()
            if not account or not directory.is_absolute():
                raise ValueError
            result = subprocess.run(
                ["op", "read", self.token],
                capture_output=True, text=True, timeout=30, check=False,
                env={"HOME": str(Path.home()), "PATH": os.defpath, "OP_SERVICE_ACCOUNT_TOKEN": account},
            )
            token = result.stdout.strip()
            if result.returncode or not token:
                raise ValueError
        except (KeyError, ValueError, OSError, subprocess.TimeoutExpired):
            raise ResourceProvisionError("dispatcher could not provision the Midden resource from 1Password") from None
        repo = urlsplit(self.repo).path.strip("/")
        return Midden(self.url, self.forge, repo, token)

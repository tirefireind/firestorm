"""Sample every subscription quota and balance Pi holds credentials for, on a timer.

Worker responses already carry some providers' quota headers (`rate_limit_sample`), but only while
a worker is calling that provider, and only for providers that send them. This reads them on a
schedule instead: a headless Pi loads only `pi/src/usage-sampler.ts`, which runs pi-usage's
readers against Pi's own credentials (refreshing OAuth logins as Pi does) and prints one
`firestorm_usage_sample` entry. No prompt reaches a model.

pi-usage is third-party code holding every credential Pi has, so the child gets a curated
environment: none of the dispatcher's own secrets, no discovered extensions, skills or context
files, and a private working directory.
"""

from __future__ import annotations

import json
import logging
import os
import shutil
import subprocess
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path
from threading import Event
from time import monotonic
from typing import Any

from firestorm.store import Store

_LOG = logging.getLogger(__name__)

SAMPLE_COMMAND = "/firestorm-usage-sample"
SAMPLE_ENTRY = "firestorm_usage_sample"
DEFAULT_INTERVAL = 600.0
MIN_INTERVAL = 60.0
SAMPLE_TIMEOUT = 120.0
# Keep the runfiles path while finding the tree: resolving the Python module's
# symlink would leave Bazel's runfiles and look in the unbuilt source checkout.
SAMPLER = Path(__file__).absolute().parents[3] / "pi" / "quota" / "src" / "usage-sampler.ts"

# Runtime settings and locations used by Pi and the pinned quota readers.
_PASSED = {
    "HOME",
    "PATH",
    "USER",
    "LOGNAME",
    "LANG",
    "LC_ALL",
    "TZ",
    "TMPDIR",
    "XDG_CONFIG_HOME",
    "XDG_DATA_HOME",
    "XDG_CACHE_HOME",
    "XDG_RUNTIME_DIR",
    "HTTPS_PROXY",
    "HTTP_PROXY",
    "NO_PROXY",
    "https_proxy",
    "http_proxy",
    "no_proxy",
    "PI_CODING_AGENT_DIR",
    "AGY_BIN",
    "CLAUDE_CONFIG_DIR",
    "PI_CLAUDE_CODE_CONFIG_DIR",
    "GROK_HOME",
    # Pi's environment credentials used by the pinned readers, including Claude
    # setup tokens and xAI billing credentials. Pi can also use its stored OAuth
    # logins. Do not match suffixes: dispatcher services have unrelated API keys.
    "AI_GATEWAY_API_KEY",
    "ANTHROPIC_AUTH_TOKEN",
    "ANTHROPIC_OAUTH_TOKEN",
    "COPILOT_GITHUB_TOKEN",
    "DEEPSEEK_API_KEY",
    "KIMI_API_KEY",
    "MINIMAX_API_KEY",
    "MINIMAX_CN_API_KEY",
    "MOONSHOT_API_KEY",
    "OPENCODE_API_KEY",
    "OPENROUTER_API_KEY",
    "RADIUS_API_KEY",
    "XAI_API_KEY",
    "XAI_MANAGEMENT_API_KEY",
    "XAI_TEAM_ID",
    "XIAOMI_API_KEY",
    "XIAOMI_TOKEN_PLAN_AMS_API_KEY",
    "XIAOMI_TOKEN_PLAN_CN_API_KEY",
    "XIAOMI_TOKEN_PLAN_SGP_API_KEY",
    "ZAI_API_KEY",
    "ZAI_CODING_CN_API_KEY",
}


class QuotaSampleError(RuntimeError):
    """The headless Pi did not produce a sample."""


def sample_interval(config: dict[str, Any]) -> float:
    """Seconds between samples from the dispatch configuration; 0 turns sampling off."""
    value = config.get("quota_sample_seconds", DEFAULT_INTERVAL)
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise ValueError("quota_sample_seconds must be a number of seconds")
    if value != 0 and value < MIN_INTERVAL:
        raise ValueError(f"quota_sample_seconds must be 0 (off) or at least {MIN_INTERVAL:g}")
    return float(value)


def sampler_available(entry: Path = SAMPLER) -> bool:
    """Whether the sampler and the pi-usage readers it imports are both present.

    The readers come from the monorepo's Bazel build; a checkout without them samples nothing."""
    return entry.is_file() and (entry.parent.parent / "vendor/pi-usage/src/providers/index.ts").is_file()


def _executable(pi: str) -> str:
    # The host's `pi` may be an agent-wrapper launcher; use the system CLI, as workers do.
    found = shutil.which("/usr/bin/pi" if pi == "pi" else pi)
    if not found:
        raise QuotaSampleError(f"Pi executable is unavailable: {pi}")
    return found


def _environment(source: dict[str, str]) -> dict[str, str]:
    return {name: value for name, value in source.items() if name in _PASSED}


def take_sample(
    pi: str,
    cwd: Path,
    *,
    entry: Path = SAMPLER,
    stop: Event | None = None,
    timeout: float = SAMPLE_TIMEOUT,
    environ: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Run one headless Pi and return its sample: `sampled_at` and one record per provider."""
    cwd.mkdir(parents=True, exist_ok=True, mode=0o700)
    command = [
        _executable(pi),
        "--mode",
        "json",
        "--no-session",
        # Offline skips startup package installs, not the extension's HTTP or Pi's OAuth refresh.
        "--offline",
        "--no-extensions",
        "--no-mcp",
        "--no-approve",
        "--no-skills",
        "--no-prompt-templates",
        "--no-context-files",
        "--no-tools",
        "--extension",
        str(entry),
        SAMPLE_COMMAND,
    ]
    process = subprocess.Popen(
        command,
        cwd=cwd,
        env=_environment(dict(os.environ) if environ is None else environ),
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    started = monotonic()
    while True:
        try:
            stdout, stderr = process.communicate(timeout=1)
            break
        except subprocess.TimeoutExpired:
            if (stop is not None and stop.is_set()) or monotonic() - started > timeout:
                process.kill()
                process.communicate()
                raise QuotaSampleError("the quota sampler was stopped or timed out") from None
    if process.returncode != 0:
        raise QuotaSampleError(f"the quota sampler exited {process.returncode}: {stderr.strip()[-500:]}")
    for line in stdout.splitlines():
        try:
            event = json.loads(line)
        except ValueError:
            continue
        found = event.get("entry") if isinstance(event, dict) and event.get("type") == "entry_appended" else None
        if isinstance(found, dict) and found.get("customType") == SAMPLE_ENTRY and isinstance(found.get("data"), dict):
            data = found["data"]
            if not isinstance(data.get("providers"), list):
                raise QuotaSampleError("the quota sample has no providers")
            return data
    raise QuotaSampleError(f"the quota sampler printed no sample: {stderr.strip()[-500:]}")


def sample_once(web_state: Path, pi: str, cwd: Path, *, stop: Event | None = None) -> dict[str, Any]:
    """Take one sample and record it; returns what was recorded, for the dispatcher's log."""
    data = take_sample(pi, cwd, stop=stop)
    sampled_at = data.get("sampled_at") if isinstance(data.get("sampled_at"), str) else None
    providers = [item for item in data["providers"] if isinstance(item, dict) and item.get("provider")]
    store = Store(web_state, seed_demo=False, migrate=False)
    with closing(store.db):
        store.record_quota_samples(sampled_at or datetime.now(UTC).isoformat(), providers)
    return {
        "providers": sorted(str(item["provider"]) for item in providers),
        "errors": {str(item["provider"]): item["error"] for item in providers if item.get("error")},
    }


def maintain_quota_samples(web_state: Path, instance_root: Path, stop: Event, *, interval: float, pi: str) -> None:
    """Sample quotas every `interval` seconds until stopped, off the dispatch loop."""
    if interval <= 0:
        return
    if not sampler_available():
        _LOG.warning("pi-usage readers are not in this build; quota sampling is off")
        return
    cwd = instance_root / "quota-sampler"
    while not stop.is_set():
        try:
            print(json.dumps({"quota_sample": sample_once(web_state, pi, cwd, stop=stop)}), flush=True)
        except Exception:  # noqa: BLE001 - A failed sample is retried next interval, not at dispatch's expense.
            _LOG.exception("Quota sample failed")
        stop.wait(interval)

"""The dispatcher's quota sampler: a headless Pi loading only the sampler extension, with none of the
dispatcher's secrets, whose one sample lands in the web DB and in the console's usage answer."""

from __future__ import annotations

import asyncio
import json
import os
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path
from threading import Event
from time import monotonic

import pytest
from starlette.requests import Request

from firestorm import app as app_module
from firestorm.app import Runtime
from firestorm.driver import quota
from firestorm.store import Store

GOOGLE = {
    "provider": "google-ai-ultra",
    "family": "google-ai-ultra",
    "account": "f" * 64,
    "plan": "AI Ultra",
    "error": None,
    "windows": [
        {
            "id": "monthly",
            "label": "Monthly limit",
            "group": None,
            "used_percent": 14.8,
            "resets_at": "2027-01-01T08:00:00.000Z",
        }
    ],
    "balances": [],
    "details": [{"label": "Usage share (gemini-4-neon)", "value": "100%"}],
}
CODEX = {
    "provider": "openai-codex",
    "family": "openai-codex",
    "account": None,
    "plan": None,
    "error": "Rate-limited (HTTP 429)",
    "windows": [],
    "balances": [],
    "details": [],
}
OPENROUTER = {
    "provider": "openrouter",
    "family": "openrouter",
    "account": "a" * 64,
    "plan": None,
    "error": None,
    "windows": [],
    "balances": [{"label": "Credits", "amount": 28.53, "currency": "USD"}],
    "details": [],
}


def _fake_pi(tmp_path: Path, *, providers: list[dict] | None = None, exit_code: int = 0, sleep: float = 0) -> Path:
    """A stand-in for Pi's JSON mode: records how it was run, then prints a session header and the
    sampler's entry, as `pi --mode json` does for an extension command."""
    record = tmp_path / "pi-run.json"
    script = tmp_path / "fake_pi.py"
    sample = {"sampled_at": "2026-12-21T02:14:00.943Z", "providers": providers}
    script.write_text(
        f"""
import json, os, sys, time
with open({str(record)!r}, "w") as out:
    json.dump({{"argv": sys.argv[1:], "env": dict(os.environ), "cwd": os.getcwd()}}, out)
time.sleep({sleep!r})
print(json.dumps({{"type": "session", "version": 3}}))
print("not json")
if {providers is not None!r}:
    entry = {{"type": "custom", "customType": "firestorm_usage_sample", "data": {sample!r}}}
    print(json.dumps({{"type": "entry_appended", "entry": entry}}))
print("sampler said no", file=sys.stderr)
sys.exit({exit_code!r})
"""
    )
    launcher = tmp_path / "pi"
    launcher.write_text(f"#!/bin/sh\nexec '{sys.executable}' '{script}' \"$@\"\n")
    launcher.chmod(0o755)
    return launcher


def _usage(runtime: Runtime) -> dict:
    page = asyncio.run(
        app_module.usage_json(
            Request(
                {
                    "type": "http",
                    "method": "GET",
                    "scheme": "http",
                    "path": "/api/usage",
                    "query_string": b"",
                    "headers": [],
                    "path_params": {},
                }
            )
        )
    )
    return json.loads(page.body)


@pytest.mark.parametrize("claude_env", ["ANTHROPIC_OAUTH_TOKEN", "ANTHROPIC_AUTH_TOKEN"])
def test_the_sampler_runs_only_its_extension_without_the_dispatchers_secrets(tmp_path: Path, claude_env: str) -> None:
    pi = _fake_pi(tmp_path, providers=[GOOGLE])
    entry = tmp_path / "usage-sampler.ts"
    data = quota.take_sample(
        str(pi),
        tmp_path / "quota-sampler",
        entry=entry,
        environ={
            "HOME": "/home/firestorm",
            "PATH": "/usr/bin:/bin",
            "OPENROUTER_API_KEY": "sk-or",
            claude_env: "sk-ant-oat-test",
            "FIRESTORM_EMBEDDING_API_KEY": "embedding-only",
            "UNRELATED_SERVICE_API_KEY": "service-only",
            "OP_SERVICE_ACCOUNT_TOKEN": "ops",
            "FIRESTORM_FORGEJO_TOKEN": "forge",
            "FIRESTORM_TTSR_RULES": "[]",
        },
    )
    assert data["providers"] == [GOOGLE]
    run = json.loads((tmp_path / "pi-run.json").read_text())
    # Pi's discovery is off, so the only code it loads is the sampler; the command never reaches a model.
    for flag in (
        "--offline",
        "--no-session",
        "--no-extensions",
        "--no-mcp",
        "--no-approve",
        "--no-skills",
        "--no-prompt-templates",
        "--no-context-files",
        "--no-tools",
    ):
        assert flag in run["argv"]
    assert run["argv"][:2] == ["--mode", "json"]
    assert run["argv"][-3:] == ["--extension", str(entry), "/firestorm-usage-sample"]
    assert run["cwd"] == str(tmp_path / "quota-sampler")
    assert run["env"]["HOME"] == "/home/firestorm"
    assert run["env"]["OPENROUTER_API_KEY"] == "sk-or"
    assert run["env"][claude_env] == "sk-ant-oat-test"
    assert not {
        "FIRESTORM_EMBEDDING_API_KEY",
        "UNRELATED_SERVICE_API_KEY",
        "OP_SERVICE_ACCOUNT_TOKEN",
        "FIRESTORM_FORGEJO_TOKEN",
        "FIRESTORM_TTSR_RULES",
    } & run["env"].keys()


@pytest.mark.parametrize(
    ("providers", "exit_code", "message"),
    [
        ([GOOGLE], 1, "exited 1: sampler said no"),
        (None, 0, "printed no sample: sampler said no"),
    ],
)
def test_a_sampler_that_fails_or_prints_nothing_is_an_error(
    tmp_path: Path, providers: list[dict] | None, exit_code: int, message: str
) -> None:
    pi = _fake_pi(tmp_path, providers=providers, exit_code=exit_code)
    with pytest.raises(quota.QuotaSampleError, match=message):
        quota.take_sample(str(pi), tmp_path / "cwd", entry=tmp_path / "usage-sampler.ts", environ={})


def test_stopping_the_dispatcher_kills_a_sample_in_flight(tmp_path: Path) -> None:
    pi = _fake_pi(tmp_path, providers=[GOOGLE], sleep=60)
    stop = Event()
    stop.set()
    started = monotonic()
    with pytest.raises(quota.QuotaSampleError, match="stopped or timed out"):
        quota.take_sample(str(pi), tmp_path / "cwd", entry=tmp_path / "usage-sampler.ts", stop=stop, environ={})
    assert monotonic() - started < 10


def test_samples_are_recorded_per_provider_and_the_console_answers_the_latest(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    state = tmp_path / "state.sqlite3"
    monkeypatch.setenv("FIRESTORM_STATE", str(state))
    runtime = Runtime()
    monkeypatch.setattr(app_module, "runtime", runtime, raising=False)
    try:
        older = {**GOOGLE, "windows": [{**GOOGLE["windows"][0], "used_percent": 2.0}]}
        runtime.store.record_quota_samples("2026-12-21T01:00:00Z", [older, OPENROUTER])
        recorded = quota.sample_once(state, str(_fake_pi(tmp_path, providers=[GOOGLE, CODEX])), tmp_path / "cwd")
        assert recorded == {
            "providers": ["google-ai-ultra", "openai-codex"],
            "errors": {"openai-codex": "Rate-limited (HTTP 429)"},
        }
        plans = {row["provider"]: row for row in _usage(runtime)["plans"]}
        assert plans.keys() == {"google-ai-ultra", "openai-codex", "openrouter"}
        google = plans["google-ai-ultra"]
        assert (google["sampled_at"], google["plan"], google["account"]) == (
            "2026-12-21T02:14:00.943Z",
            "AI Ultra",
            "f" * 64,
        )
        assert google["windows"] == GOOGLE["windows"]
        assert google["details"] == GOOGLE["details"]
        # A failed reading is kept, so a lapsed login shows as an error rather than a gap.
        assert (plans["openai-codex"]["error"], plans["openai-codex"]["windows"]) == ("Rate-limited (HTTP 429)", [])
        assert plans["openrouter"]["balances"] == OPENROUTER["balances"]
    finally:
        runtime.store.db.close()


def test_the_sample_history_is_kept(tmp_path: Path) -> None:
    store = Store(tmp_path / "state.sqlite3")
    try:
        store.record_quota_samples("2026-12-21T01:00:00Z", [GOOGLE])
        store.record_quota_samples("2026-12-21T01:10:00Z", [GOOGLE])
        rows = store.db.execute(
            "SELECT s.sampled_at, w.used_percent FROM quota_sample AS s "
            "JOIN quota_window_sample AS w USING (sample_id) ORDER BY s.sample_id"
        ).fetchall()
        assert [tuple(row) for row in rows] == [("2026-12-21T01:00:00Z", 14.8), ("2026-12-21T01:10:00Z", 14.8)]
    finally:
        store.db.close()


def test_latest_quota_reads_large_history_without_rescanning_per_row(tmp_path: Path) -> None:
    store = Store(tmp_path / "state.sqlite3")
    try:
        providers = [GOOGLE, CODEX, OPENROUTER]
        start = datetime(2026, 6, 1, tzinfo=UTC)
        timestamps = ((start + timedelta(minutes=10 * i)).isoformat() for i in range(180 * 24 * 6))
        store.db.executemany(
            "INSERT INTO quota_sample (sampled_at, provider, family) VALUES (?, ?, ?)",
            ((at, p["provider"], p["family"]) for at in timestamps for p in providers),
        )
        store.db.commit()
        # The newest committed reading wins even after a clock correction or a provider error.
        last_at = "2026-06-01T00:00:00+00:00"
        store.record_quota_samples(last_at, providers)

        # Bound SQLite work, not wall-clock time. A scan of ~78k rows plus three
        # primary-key lookups is comfortably below this budget; a correlated scan isn't.
        remaining = 5000

        def interrupt_after_budget() -> bool:
            nonlocal remaining
            remaining -= 1
            return remaining <= 0

        store.db.set_progress_handler(interrupt_after_budget, 1000)
        try:
            latest = store.latest_quota_samples()
        finally:
            store.db.set_progress_handler(None, 0)
        assert [row["provider"] for row in latest] == [p["provider"] for p in providers]
        assert all(row["sampled_at"] == last_at for row in latest)
        assert latest[0]["windows"] == GOOGLE["windows"]
        assert latest[1]["error"] == CODEX["error"]
        assert latest[2]["balances"] == OPENROUTER["balances"]
    finally:
        store.db.close()


@pytest.mark.parametrize(
    ("config", "expected"), [({}, 600.0), ({"quota_sample_seconds": 3600}, 3600.0), ({"quota_sample_seconds": 0}, 0.0)]
)
def test_the_interval_defaults_to_ten_minutes_and_zero_turns_it_off(config: dict, expected: float) -> None:
    assert quota.sample_interval(config) == expected


@pytest.mark.parametrize("value", [30, -1, "600", True])
def test_an_interval_too_short_or_not_a_number_is_refused(value: object) -> None:
    with pytest.raises(ValueError, match="quota_sample_seconds"):
        quota.sample_interval({"quota_sample_seconds": value})


def test_a_build_without_the_pi_usage_readers_samples_nothing(tmp_path: Path) -> None:
    entry = tmp_path / "src" / "usage-sampler.ts"
    entry.parent.mkdir()
    entry.write_text("")
    assert not quota.sampler_available(entry)
    readers = tmp_path / "vendor/pi-usage/src/providers/index.ts"
    readers.parent.mkdir(parents=True)
    readers.write_text("")
    assert quota.sampler_available(entry)


@pytest.mark.skipif("TEST_SRCDIR" not in os.environ, reason="the MIT export omits the Bazel-only readers")
def test_this_build_carries_the_sampler_and_its_readers() -> None:
    assert quota.sampler_available()
    # Pi's loader follows the entry symlink. Readers must be adjacent in the real tree too.
    assert quota.sampler_available(quota.SAMPLER.resolve())


@pytest.mark.skipif("FIRESTORM_TEST_PI" not in os.environ, reason="requires the host Pi CLI")
def test_pi_startup_does_not_install_a_missing_configured_package(tmp_path: Path) -> None:
    """Run with bazel test //projects/firestorm:test_quota_sample_live."""
    agent = tmp_path / "agent"
    agent.mkdir()
    (agent / "settings.json").write_text(json.dumps({"packages": ["npm:firestorm-missing-test-package@0.0.0"]}))
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    npm = bin_dir / "npm"
    # Pi may ask npm for its global root; never let it install anything or reach a registry.
    attempted = tmp_path / "install-attempted"
    npm.write_text(f'#!/bin/sh\nif [ "$1" = install ]; then touch "{attempted}"; fi\nexit 1\n')
    npm.chmod(0o755)
    home = tmp_path / "home"
    home.mkdir()
    data = quota.take_sample(
        os.environ["FIRESTORM_TEST_PI"],
        tmp_path / "cwd",
        environ={"HOME": str(home), "PI_CODING_AGENT_DIR": str(agent), "PATH": f"{bin_dir}:/usr/bin:/bin"},
    )
    assert not attempted.exists(), "Pi attempted a startup npm install"
    assert data["providers"] == []

"""Run one host-owned Bazel test on an already fetched trusted commit."""

from __future__ import annotations

import hashlib
import json
import os
import re
import signal
import stat
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic
from typing import BinaryIO

from firestorm.watch.checkout import ReviewCheckout

_SHA = re.compile(r"(?:[0-9a-f]{40}|[0-9a-f]{64})")
# Deliberately narrower than Bazel's general label grammar. In particular, no
# repository names, shorthand, escaping, patterns, or leading option characters.
_LABEL = re.compile(r"//(?P<package>[A-Za-z0-9_./+-]*):(?P<target>[A-Za-z0-9_./+-]+)")
_TIMEOUT = 900
_MAX_BEP = 16 * 1024 * 1024
_PATH = "/usr/bin:/bin"


class _Unavailable(Exception):
    """A fixed, safe explanation of why the result cannot be used."""


def _valid_label(label: str) -> bool:
    match = _LABEL.fullmatch(label) if len(label) <= 512 else None
    if match is None:
        return False
    package, target = match.groups()
    if target in {"all", "all-targets"}:
        return False
    return all(
        part and part not in {".", "..", "..."} for path in (package, target) if path for part in path.split("/")
    )


def _remaining(deadline: float) -> float:
    if (remaining := deadline - monotonic()) <= 0:
        raise _Unavailable("probe timed out")
    return remaining


def _run(
    args: list[str], cwd: Path, env: dict[str, str], log: BinaryIO, deadline: float, *, capture: bool = False
) -> tuple[int, bytes | None]:
    timeout = _remaining(deadline)
    with subprocess.Popen(
        args,
        cwd=cwd,
        env=env,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE if capture else log,
        stderr=log if capture else subprocess.STDOUT,
        start_new_session=True,
    ) as proc:
        try:
            stdout, _ = proc.communicate(timeout=timeout)
        except subprocess.TimeoutExpired:
            # Git may have spawned a pack process. Bubblewrap also tears down its
            # private PID namespace when its parent dies, including any Bazel children.
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            proc.communicate()
            raise _Unavailable("probe timed out") from None
        return proc.returncode, stdout


def _open_regular(path: Path) -> BinaryIO:
    # Do not follow a sandbox-created symlink into the host after unmounting.
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise OSError("expected a regular file")
        return os.fdopen(fd, "rb")
    except BaseException:
        os.close(fd)
        raise


def _checkout(repo: Path, sha: str, work: Path, log: BinaryIO, deadline: float) -> None:
    env = {
        "PATH": _PATH,
        "HOME": str(work.parent),
        "LANG": "C.UTF-8",
        "GIT_CONFIG_GLOBAL": "/dev/null",
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_TERMINAL_PROMPT": "0",
        "GIT_NO_REPLACE_OBJECTS": "1",
        "GIT_NO_LAZY_FETCH": "1",
    }

    def git(*args: str, capture: bool = False) -> bytes:
        code, stdout = _run(["/usr/bin/git", *args], work, env, log, deadline, capture=capture)
        if code:
            raise _Unavailable("pinned checkout could not be prepared")
        return stdout or b""

    work.mkdir()
    git("init", "--quiet", "--template=", "--object-format=" + ("sha1" if len(sha) == 40 else "sha256"))
    # A local pack transfer by object ID: no origin access, shared index,
    # alternates, worktree metadata, or copied Git config/remotes.
    git(
        "-c",
        "protocol.allow=never",
        "-c",
        "protocol.file.allow=always",
        "fetch",
        "--quiet",
        "--no-tags",
        "--depth=1",
        "--no-write-fetch-head",
        str(repo),
        sha,
    )
    if git("cat-file", "-t", sha, capture=True).strip() != b"commit":
        raise _Unavailable("pinned object is not a commit")
    git("checkout", "--quiet", "--detach", sha)

    # LFS pointer stubs aren't the normal source tree (Godot can import them as
    # empty meshes). Hydrate only from already available, content-verified local
    # objects. Never invoke a smudge hook, ask for credentials, or fetch LFS here.
    files = json.loads(git("lfs", "ls-files", "--json", sha, capture=True))["files"]
    for item in files or ():
        name, oid, size = item["name"], item["oid"], item["size"]
        path = work / name
        if not re.fullmatch(r"[0-9a-f]{64}", oid) or not path.is_relative_to(work) or path.resolve() != path:
            raise _Unavailable("invalid pinned LFS path or object")
        source = repo / "lfs" / "objects" / oid[:2] / oid[2:4] / oid
        if source.resolve() != source:
            raise _Unavailable("pinned LFS objects are unavailable locally")
        digest = hashlib.sha256()
        try:
            with _open_regular(source) as content, path.open("wb") as dest:
                if os.fstat(content.fileno()).st_size != size:
                    raise _Unavailable("pinned LFS object size did not match")
                for block in iter(lambda: content.read(1024 * 1024), b""):
                    _remaining(deadline)
                    digest.update(block)
                    dest.write(block)
        except FileNotFoundError:
            raise _Unavailable("pinned LFS objects are unavailable locally") from None
        if digest.hexdigest() != oid:
            raise _Unavailable("pinned LFS object hash did not match")


def _sandbox(work: Path, evidence: Path, label: str) -> list[str]:
    # Same mount/PID/IPC isolation as the control roles, but no whole /etc,
    # provider config, agent tools, shared cache, or host home. Network is needed
    # for the direct Buildbarn endpoint and normal dependency fetching.
    args = [
        "/usr/bin/bwrap",
        "--die-with-parent",
        "--new-session",
        "--unshare-pid",
        "--unshare-ipc",
        "--clearenv",
        "--ro-bind",
        "/usr",
        "/usr",
        "--symlink",
        "usr/bin",
        "/bin",
        "--symlink",
        "usr/lib",
        "/lib",
        "--symlink",
        "usr/lib",
        "/lib64",
        "--dev",
        "/dev",
        "--proc",
        "/proc",
        "--tmpfs",
        "/tmp",
        "--dir",
        "/tmp/home",
        "--bind",
        str(work),
        "/workspace",
        "--bind",
        str(evidence),
        "/evidence",
    ]
    for name in ("resolv.conf", "hosts", "nsswitch.conf", "ld.so.cache", "localtime"):
        path = Path("/etc") / name
        if path.is_file():
            args.extend(("--ro-bind", str(path.resolve()), str(path)))
    ca = Path("/etc/ssl/certs/ca-certificates.crt")
    if ca.is_file():
        args.extend(("--ro-bind", str(ca.resolve()), str(ca)))
    for key, value in {
        "HOME": "/tmp/home",
        "USER": "firestorm-probe",
        "PATH": _PATH,
        "LANG": "C.UTF-8",
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_TERMINAL_PROMPT": "0",
        "BAZEL_REMOTE": "1",
        "BAZEL_RBE_PROXY": "0",
    }.items():
        args.extend(("--setenv", key, value))
    # Bazelisk invokes the pinned checkout's tools/bazel with BAZEL_REAL set.
    # No test filters, timeouts, retries, clock changes or execution overrides.
    return args + [
        "--chdir",
        "/workspace",
        "--",
        "/usr/bin/bazelisk",
        "--batch",
        "--nosystem_rc",
        "--nohome_rc",
        "test",
        "--nocache_test_results",
        "--build_event_json_file=/evidence/bep.jsonl",
        "--",
        label,
    ]


def _verdict(bep: bytes, code: int, label: str) -> tuple[str, str]:
    """Accept only a closed Bazel event graph and one matching remote attempt."""
    incomplete = ("inconclusive", "missing, malformed or incomplete Bazel events")
    try:
        events = [json.loads(line) for line in bep.splitlines()]
        if not events or not bep.endswith(b"\n") or events[-1].get("lastMessage") is not True:
            return incomplete
        seen, announced = set(), set()
        by_kind = {}
        for index, event in enumerate(events):
            event_id = event["id"]
            (kind,) = event_id
            key = json.dumps(event_id, sort_keys=True)
            if index < len(events) - 1 and event.get("lastMessage", False) is not False:
                return incomplete
            # Bazel can report the same dependency fetch more than once. The
            # outcome-bearing IDs are checked for cardinality separately below.
            seen.add(key)
            announced.update(json.dumps(child, sort_keys=True) for child in event.get("children", []))
            if "aborted" in event:
                return "inconclusive", "Bazel reported an aborted event"
            by_kind.setdefault(kind, []).append(event)
        if not announced.issubset(seen):
            return incomplete
        # During cold startup Bazel can post progress and fetch events before
        # BuildStarted. Require that event, but do not require line one.
        (started,) = by_kind["started"]
        if started["started"]["command"] != "test":
            return incomplete
        (pattern,) = by_kind["pattern"]
        (result,) = by_kind["testResult"]
        (summary,) = by_kind["testSummary"]
        (finished,) = by_kind["buildFinished"]
        result_id = result["id"]["testResult"]
        summary_id = summary["id"]["testSummary"]
        run = result["testResult"]
        totals = summary["testSummary"]
        execution = run["executionInfo"]
        finish = finished["finished"]["exitCode"]
        if (
            pattern["id"]["pattern"]["pattern"] != [label]
            or "patternSkipped" in by_kind
            or result_id["label"] != label
            or summary_id != {"label": label, "configuration": result_id["configuration"]}
            or not result_id["configuration"]["id"]
            or result_id["run"] != 1
            or result_id["shard"] != 1
            or result_id["attempt"] != 1
            or totals["totalRunCount"] != 1
            or totals.get("totalNumCached", 0) != 0
            or run.get("cachedLocally", False) is not False
            or execution.get("cachedRemotely", False) is not False
            or execution["strategy"] != "remote"
        ):
            return "inconclusive", "not one uncached remote attempt for the requested test"
        if run["status"] == totals["overallStatus"]:
            if run["status"] == "FAILED" and code == finish["code"] == 3 and finish["name"] == "TESTS_FAILED":
                return "failed", "one uncached remote test attempt failed"
            if run["status"] == "PASSED" and code == finish.get("code", 0) == 0 and finish["name"] == "SUCCESS":
                return "passed", "one uncached remote test attempt passed"
    except (AttributeError, KeyError, RecursionError, TypeError, ValueError):
        return incomplete
    return "inconclusive", "Bazel did not complete with a matching test verdict"


def _retain_bep(source: Path, output: Path) -> bytes:
    try:
        with _open_regular(source) as stream:
            bep = stream.read(_MAX_BEP + 1)
    except FileNotFoundError:
        return b""
    with (output / "bep.jsonl").open("xb") as dest:
        dest.write(bep)
    if len(bep) > _MAX_BEP:
        raise _Unavailable("Bazel event file exceeded the evidence limit")
    return bep


def run_probe(checkout: ReviewCheckout, sha: str, label: str, output: Path) -> dict:
    """Run a probe synchronously; the host caller pins fresh trunk before calling.

    The caller supplies one explicit label and a nonexistent output path under
    a host-owned private parent. The label limits the request, not Bazel's
    execution: a suite, sharded test, or retry can produce multiple results.
    Normal selection and retries are unchanged; multi-result runs are inconclusive.

    `bep.jsonl` and `bazel.log` are retained there if produced. An empty digest
    string means the artifact is absent. No forge/Midden state is changed.
    """
    valid_sha = _SHA.fullmatch(sha) is not None
    valid_label = _valid_label(label)
    result = {
        "status": "inconclusive",
        "sha": sha if valid_sha else "",
        "label": label if valid_label else "",
        "detail": "invalid commit ID or single canonical test label",
        "bep_sha256": "",
        "log_sha256": "",
    }
    if not (valid_sha and valid_label):
        return result
    try:
        output.mkdir(mode=0o700)
    except OSError:
        result["detail"] = "private probe output could not be created"
        return result
    deadline = monotonic() + _TIMEOUT
    try:
        with (output / "bazel.log").open("xb") as log, TemporaryDirectory(dir=output) as staging:
            root = Path(staging)
            work, evidence = root / "checkout", root / "evidence"
            evidence.mkdir()
            _checkout(checkout.repo.resolve(strict=True), sha, work, log, deadline)
            try:
                code, _ = _run(_sandbox(work, evidence, label), root, {"PATH": _PATH}, log, deadline)
            finally:
                bep = _retain_bep(evidence / "bep.jsonl", output)
            result["status"], result["detail"] = _verdict(bep, code, label)
    except _Unavailable as exc:
        result.update(status="inconclusive", detail=str(exc))
    except (OSError, ValueError, TypeError, KeyError):
        result.update(status="inconclusive", detail="probe sandbox, checkout or evidence unavailable")
    for field, name in (("bep_sha256", "bep.jsonl"), ("log_sha256", "bazel.log")):
        try:
            with (output / name).open("rb") as stream:
                result[field] = hashlib.file_digest(stream, "sha256").hexdigest()
        except FileNotFoundError:
            pass
        except OSError:
            result.update(status="inconclusive", detail="probe evidence could not be hashed")
    return result

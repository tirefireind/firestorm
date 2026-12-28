"""What a workflow's `source(...)` declares, checked and made usable.

A workflow names where its work comes from with `source(...)` in its Starlark. This
module is that declaration's schema: `validate_source` runs when a workflow is
loaded, so a graph revision that cannot be driven is refused when it is saved, and
its result is the settings the watch runs on. Nothing about a watch is configured
anywhere else.

`forgejo_pull_requests` hands open pull requests to a `critic`. `midden_flake_spans`
hands the flake spans still in effect on a branch to a `mender`, and `sinbin_ledger`
the entries of a remove-only ledger. `chit_frontier` reads chit's dispatch frontier
from the shared chit tree and starts no agent. `supervisor` starts a head
agent that works toward a goal it was given by asking for implementers, on tasks it
writes, and for supervisors under it. The saved source policy orders each agent roster.
"""

from __future__ import annotations

import re
import subprocess
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, TypedDict

from firestorm.chat_models import validate_chat_model
from firestorm.plugins.agent import ASSIGNMENT_POLICY
from firestorm.plugins.attachment_policy import ATTACHMENT_POLICY
from firestorm.plugins.saved import source_kinds, source_sessions
from firestorm.runtime.attachments import attachment_refs
from firestorm.titles import MAX_JOB_TITLE
from firestorm.watch.efficacy import Thresholds
from firestorm.watch.mend_policy import MendPolicy
from firestorm.watch.policy import Policy

REVIEW, MEND, LEDGER, CHIT = "forgejo_pull_requests", "midden_flake_spans", "sinbin_ledger", "chit_frontier"
SUPERVISE = "supervisor"
DEFAULT_MERGE_MODE = "auto"
LANDING_TOKEN_ENV = "FIRESTORM_LANDING_TOKEN"
DIRECTOR_MCP_OWNER = "director:apex-mcp"
AUTO_MERGE_METHODS = ("squash", "merge", "rebase", "rebase-merge", "fast-forward-only")


def human_gated_ref(ref: str, trusted_ref: str) -> bool:
    return ref.removeprefix("refs/heads/") in {"trunk", trusted_ref.removeprefix("refs/heads/")}


def validate_auto_merge_bases(bases: tuple[str, ...] | list[str], trusted_ref: str) -> None:
    if not isinstance(bases, (list, tuple)) or not all(isinstance(base, str) and base for base in bases):
        raise ValueError("auto_merge_bases must be a list of branch names")  # noqa: TRY004
    for base in bases:
        if human_gated_ref(base, trusted_ref):
            raise ValueError(
                f"auto_merge_bases must not include human-gated branch {base!r} (trusted_ref: {trusted_ref!r})"
            )


def validate_auto_rebase_bases(bases: list[str] | tuple[str, ...], merge_bases: list[str] | tuple[str, ...]) -> None:
    if not isinstance(bases, (list, tuple)):
        raise ValueError("auto_rebase_bases must be a list or tuple")  # noqa: TRY004
    if not all(isinstance(base, str) and base for base in bases):
        raise ValueError("auto_rebase_bases entries must be nonempty branch names")
    if not set(bases).issubset(merge_bases):
        raise ValueError("auto_rebase_bases must be a subset of auto_merge_bases")


TRACKER_BY_KIND = {REVIEW: "forgejo", MEND: "midden", LEDGER: "sinbin", CHIT: "chit", SUPERVISE: "goal"}
INGRESS_TRIGGER_PREFIX = "ingress:"
#: Kinds whose items are repaired one pull request at a time, and followed up until they land.
REPAIRING = (MEND, LEDGER, SUPERVISE)
WATCHDOG_AUTHORITIES = ("advise", "steer", "redrive")


@dataclass(frozen=True)
class _SourceShape:
    # Required fields and groups are checked in declaration order, not the caller's order.
    required: tuple[str, ...]
    optional: Mapping[str, Any]
    groups: Mapping[str, Mapping[str, Any]]
    decode: Callable[[_SourceInput], WatchConfig]


@dataclass(frozen=True)
class _SourceOptions:
    """Read defaults at the point of validation, without filling in the saved options."""

    raw: Mapping[str, Any]
    defaults: Mapping[str, Any]
    where: str

    def get(self, key: str) -> Any:
        if key in self.raw:
            return self.raw[key]
        default = self.defaults[key]
        return default.copy() if isinstance(default, (dict, list)) else default

    def whole(self, key: str, *, low: int = 0) -> int | None:
        return _whole(self.raw, key, self.defaults[key], low=low, where=self.where)


@dataclass(frozen=True)
class _SourceInput:
    name: str
    kind: str
    sessions: tuple[str, ...]
    source: _SourceOptions
    groups: Mapping[str, _SourceOptions]
    readable_paths: tuple[Path, ...]


_FORGE_REQUIRED = ("forge", "repo", "clone", "login", "credential", "role")
_POLL_OPTIONS = {"every_seconds": 300, "enabled": True}
_AGENT_OPTIONS = {
    **_POLL_OPTIONS,
    "slots": 1,
    "trusted_ref": "trunk",
    "skill": "",
    "readable": [],
    "agent_credential": True,
    "runner_secrets": {},
}
_RETRY = {"after_seconds": 1800, "cap_seconds": 21600, "attempts": 3, "nudges": 2}
_REPAIR_SCOPE = {"labels": [], "exclude_labels": [], "only_spans": []}
_REQUIRED = object()
_DELEGATED = object()
_REPAIR_GROUPS = {
    "repair": {
        "branch_prefix": _REQUIRED,
        "author_name": lambda login: login,
        "author_email": lambda login: f"{login}@claude.ai",
        "max_pull_requests": 2,
        "burnin_days": 3,
        "max_open": 6,
    },
    "follow_up": {"max_rounds": 3, "hold_label": "wip", "hold_hours": 12, "verdict_wait_hours": 4},
    "retry": _RETRY,
}
_REBASE_GROUP = {"rebase": {"automatic": True, "sinbin_ledgers": []}}
_REPAIR_OPTIONS = {**_AGENT_OPTIONS, "skill": ".claude/skills/test-repair/SKILL.md"}

_REVIEW_OPTIONS = {**_AGENT_OPTIONS, "slots": 2, "skill": ".claude/skills/pr-review/SKILL.md"}

#: Machine callers can submit untrusted text without granting model tools.
TEXT_ONLY_MODE = "text-only"
#: A prime's numbered subgoals: acceptance criteria or guardrails the director adds to its goal.
MAX_SUBGOALS, MAX_SUBGOAL = 20, 500
#: The longest goal a supervisor is given: it is part of its workflow revision.
MAX_GOAL = 32768
MAX_SUPERVISOR_TITLE = MAX_JOB_TITLE
_CREDENTIAL = r"env:[A-Z][A-Z0-9_]*|op://\S.*"


@dataclass(frozen=True)
class FrontierPolicy:
    """Which of chit's tickets a frontier source reads. No milestones: chit's own focus."""

    milestones: tuple[str, ...] = ()


@dataclass(frozen=True)
class AssignmentOccupancy:
    """Assignment tokens in use, independent of runner slots and compute charges."""

    by_bucket: Mapping[str, int]

    @property
    def total(self) -> int:
        return sum(self.by_bucket.values())

    @property
    def child(self) -> int:
        return self.by_bucket[ASSIGNMENT_POLICY.child_bucket]


@dataclass(frozen=True)
class AssignmentAllocation:
    tokens: int
    limits: dict[str, int]

    def reserves_last_token(self, occupancy: AssignmentOccupancy) -> bool:
        beneficiary = ASSIGNMENT_POLICY.last_token.key
        return self.tokens > 1 and self.limits[beneficiary] > 0 and occupancy.by_bucket[beneficiary] == 0

    def hold_reason(self, bucket: str, occupancy: AssignmentOccupancy) -> str | None:
        used = occupancy.total
        bucket_used = occupancy.by_bucket[bucket]
        if bucket_used >= self.limits[bucket] or used >= self.tokens:
            label = ASSIGNMENT_POLICY.label(bucket)
            return (
                f"no {label} token available ({bucket_used}/{self.limits[bucket]} in that bucket, "
                f"{used}/{self.tokens} total). Finish or stop an existing assignment, or wait for a pending request."
            )
        if (
            bucket != ASSIGNMENT_POLICY.last_token.key
            and used == self.tokens - 1
            and self.reserves_last_token(occupancy)
        ):
            beneficiary = ASSIGNMENT_POLICY.last_token_recipient
            if purpose := ASSIGNMENT_POLICY.last_token.reservation_purpose:
                beneficiary += f" {purpose}"
            return f"the last free token is reserved for {beneficiary}"
        return None


@dataclass(frozen=True)
class WatchConfig:
    id: str
    forgejo_url: str
    repo: str
    clone_url: str
    credential: str
    kind: str = REVIEW
    role: str | None = field(default_factory=lambda: source_sessions(REVIEW)[0])
    policy: Policy | MendPolicy | FrontierPolicy = field(default_factory=lambda: Policy(reviewer_login=""))
    enabled: bool = True
    trusted_ref: str = "trunk"
    skill: str = _REVIEW_OPTIONS["skill"]
    interval_seconds: int = _POLL_OPTIONS["every_seconds"]
    slots: int = _REVIEW_OPTIONS["slots"]
    max_nudges: int = 2
    dry_run: bool = False
    sign_reviews: bool = True
    max_repairs: int | None = None
    auto_merge_bases: tuple[str, ...] = ()
    auto_rebase_bases: tuple[str, ...] = ()
    auto_merge_method: str = "squash"
    trigger_bound: bool = False
    webhook_events: tuple[str, ...] = ()
    agent_token: bool = True
    readable_paths: tuple[Path, ...] = ()
    runner_secrets: dict[str, dict[str, str]] = field(default_factory=dict)
    # A mending source also reads a midden, a ledger source a ledger file; both commit as someone.
    ledger_path: str = ""
    midden_url: str = ""
    midden_forge: str = ""
    midden_credential: str = ""
    author_name: str = ""
    author_email: str = ""
    # A frontier source asks chit about this shared tree, where chit keeps its tickets and record.
    chit_root: Path | None = None
    # A supervisor's goal, the job it answers to, if any, and every role its source starts.
    goal: str = ""
    parent: str = ""
    #: The director's own apex session (a summit started from the console): the only prime that may act on or
    #: create other storms. A prime keeps to its own domain and crosses over only through structured requests.
    apex: bool = False
    initial_prompt: str | None = None
    interactive: bool = False
    text_only: bool = False
    template: str | None = None
    chat_model: dict[str, str] | None = None
    #: Firestorm's Pi extension compacts the head past this many tokens; None leaves it to Pi.
    compact_at_tokens: int | None = None
    #: What the director attached to the opening message, handed to a fresh head with its first prompt.
    attachments: tuple[dict[str, Any], ...] = ()
    title: str = ""
    other_roles: tuple[str, ...] = ()
    allocation: AssignmentAllocation | None = None
    rebase: RebasePolicy | None = None
    #: The minions a prime has attached; a prime revision that names none has the ones it configures.
    minions: tuple[str, ...] = ()
    #: The director's numbered acceptance criteria and guardrails, told with the goal on every wake.
    subgoals: tuple[str, ...] = ()
    #: How far a prime's model auditor may act on an alarm; none starts no auditor.
    watchdog_authority: str = ""
    watchdog_every_seconds: int = 900
    watchdog_thresholds: Thresholds = field(default_factory=Thresholds)
    merge_mode: str = DEFAULT_MERGE_MODE

    def __post_init__(self) -> None:
        validate_auto_merge_bases(self.auto_merge_bases, self.trusted_ref)
        validate_auto_rebase_bases(self.auto_rebase_bases, self.auto_merge_bases)
        if self.auto_merge_method not in AUTO_MERGE_METHODS:
            raise ValueError(f"auto_merge_method must be one of {', '.join(AUTO_MERGE_METHODS)}")

    @property
    def roles(self) -> tuple[str, ...]:
        """Every role this source starts, its first role first."""
        return ((self.role,) if self.role else ()) + self.other_roles

    @property
    def repo_key(self) -> str:
        return f"{self.forgejo_url.rstrip('/')}/{self.repo}"

    @property
    def login(self) -> str:
        """The forge account this source acts as; none for one that only reads."""
        if isinstance(self.policy, FrontierPolicy):
            return ""
        return self.policy.reviewer_login if isinstance(self.policy, Policy) else self.policy.author_login

    @property
    def review_repair_limit(self) -> int:
        assert isinstance(self.policy, Policy)
        return self.policy.max_change_requests if self.max_repairs is None else self.max_repairs

    @property
    def binding(self) -> tuple[str, ...]:
        """What the clients and the clone are built from; a change rebuilds them."""
        return (
            self.kind,
            self.forgejo_url,
            self.repo,
            self.clone_url,
            self.credential,
            self.login,
            self.midden_url,
            self.midden_forge,
            self.midden_credential,
            self.ledger_path,
            self.chit_root,
            self.goal,
            str(self.interactive),
        )


@dataclass(frozen=True)
class RebasePolicy:
    automatic: bool
    sinbin_ledgers: tuple[str, ...]
    resolve_seconds: int = 1200


def _minions(source: _SourceOptions, where: str) -> tuple[str, ...]:
    """The minions a prime has attached. A revision written before minions could be attached has
    implementers, and the rebase operation if it configures one."""
    named = source.get("minions")
    if named is None:
        return ATTACHMENT_POLICY.defaults(source.raw)
    saved = ATTACHMENT_POLICY.saved
    if not isinstance(named, list) or any(name not in saved for name in named):
        raise ValueError(f"{where}minions is a list of {', '.join(saved)}")
    return tuple(key for key in saved if key in named)


def _rebase(options: _SourceOptions, where: str) -> RebasePolicy:
    automatic = options.get("automatic")
    paths = options.get("sinbin_ledgers")
    if type(automatic) is not bool or not isinstance(paths, list) or len(paths) > 32:
        raise ValueError(f"{where}rebase expects an automatic flag and a list of ledger paths")
    if any(
        not isinstance(path, str)
        or not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_./-]*\.sinbin", path)
        or any(part in {"", ".", "..", ".git"} for part in path.split("/"))
        for path in paths
    ):
        raise ValueError(f"{where}rebase ledger paths must name repository .sinbin files")
    return RebasePolicy(automatic, tuple(paths))


def _whole(options: Mapping[str, Any], key: str, default: int | None, *, low: int = 0, where: str) -> int | None:
    value = options.get(key, default)
    if value is None and default is None:
        return None
    if type(value) is not int or value < low:
        raise ValueError(f"{where}{key} must be an integer of at least {low}")
    return value


def _strings(value: Any, where: str, what: str = "label names") -> tuple[str, ...]:
    if not isinstance(value, list) or not all(isinstance(item, str) and item for item in value):
        raise ValueError(f"{where} must be a list of {what}")
    return tuple(value)


def _numbers(value: Any, where: str, what: str) -> tuple[int, ...]:
    if not isinstance(value, list) or not all(type(number) is int and number > 0 for number in value):
        raise ValueError(f"{where} must be a list of {what}")
    return tuple(value)


def _runner_secrets(value: Any, roles: tuple[str, ...], where: str) -> dict[str, dict[str, str]]:
    if not isinstance(value, dict) or set(value) - set(roles):
        raise ValueError(f"{where}runner_secrets takes only these roles: {', '.join(roles)}")
    for secrets in value.values():
        if not isinstance(secrets, dict) or any(
            not isinstance(name, str)
            or not re.fullmatch(r"[A-Z][A-Z0-9_]*", name)
            or not isinstance(secret, str)
            or not re.fullmatch(r"[a-z0-9][a-z0-9_-]*", secret)
            for name, secret in secrets.items()
        ):
            raise ValueError(f"{where}runner_secrets maps environment variable names to provisioned secret names")
    return value


def validate_source(name: str, kind: str, options: Mapping[str, Any]) -> WatchConfig:
    """Check one `source(...)` declaration. Raises ValueError naming what is wrong."""
    where = f"source {name}: "
    if kind not in source_kinds():
        raise ValueError(f"{where}unknown kind {kind!r}; the kinds are {sorted(source_kinds())}")
    sessions = source_sessions(kind)
    primary_role = sessions[0] if sessions else None
    if primary_role is None and "role" in options:
        raise ValueError(f"{where}a {kind} source starts no agent, so it names no role")
    shape = _SOURCE_SHAPES[kind]
    unknown = set(options) - {*shape.required, *shape.optional, *shape.groups}
    if unknown:
        raise ValueError(f"{where}unknown settings {sorted(unknown)}")
    for key in shape.required:
        if not isinstance(options.get(key), str) or not options[key]:
            raise ValueError(f"{where}{key} is required")
    if primary_role is not None and options["role"] != primary_role:
        raise ValueError(f"{where}a {kind} source feeds the {primary_role} role")
    if not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", options["repo"]):
        raise ValueError(f"{where}repo must be owner/name")
    for key in ("credential", "midden_credential"):
        if key in options and not re.fullmatch(_CREDENTIAL, options[key]):
            raise ValueError(f"{where}{key} names where the token is: env:NAME or an op:// reference")
    groups = {}
    for group, defaults in shape.groups.items():
        supplied = options.get(group, {})
        if not isinstance(supplied, dict) or set(supplied) - defaults.keys():
            raise ValueError(f"{where}{group} takes only {sorted(defaults)}")
        groups[group] = _SourceOptions(supplied, defaults, f"{where}{group}.")
    source = _SourceOptions(options, shape.optional, where)
    readable = source.get("readable") if "readable" in shape.optional else []
    if not isinstance(readable, list) or not all(isinstance(path, str) and path for path in readable):
        raise ValueError(f"{where}readable must be a list of paths")
    paths = tuple(Path(path).expanduser() for path in readable)
    if any(not path.is_absolute() for path in paths):
        raise ValueError(f"{where}readable paths must be absolute or start with ~")
    for flag in ("agent_credential", "enabled"):
        if flag in shape.optional and type(source.get(flag)) is not bool:
            raise ValueError(f"{where}{flag} must be True or False")
    return shape.decode(_SourceInput(name, kind, sessions, source, groups, paths))


def _agent_settings(admitted: _SourceInput) -> tuple[dict[str, Any], dict[str, int]]:
    source, groups, sessions = admitted.source, admitted.groups, admitted.sessions
    options, where = source.raw, source.where
    retry = groups["retry"]
    common = dict(
        id=admitted.name,
        forgejo_url=options["forge"],
        repo=options["repo"],
        clone_url=options["clone"],
        credential=options["credential"],
        kind=admitted.kind,
        role=sessions[0],
        other_roles=sessions[1:],
        enabled=source.get("enabled"),
        trusted_ref=str(source.get("trusted_ref")),
        skill=str(source.get("skill")),
        interval_seconds=source.whole("every_seconds", low=30),
        slots=source.whole("slots", low=1),
        max_nudges=retry.whole("nudges"),
        agent_token=source.get("agent_credential"),
        readable_paths=admitted.readable_paths,
        runner_secrets=_runner_secrets(source.get("runner_secrets"), sessions, where),
    )
    if "rebase" in options:
        common["rebase"] = _rebase(groups["rebase"], where)
    backoff = dict(
        redispatch_after_seconds=retry.whole("after_seconds", low=1),
        redispatch_backoff_cap_seconds=retry.whole("cap_seconds", low=1),
    )
    return common, backoff


def _decode_goal(admitted: _SourceInput) -> WatchConfig:
    source, groups = admitted.source, admitted.groups
    options, where = source.raw, source.where
    common, backoff = _agent_settings(admitted)
    common["minions"] = _minions(source, where)
    subgoals = source.get("subgoals")
    if (
        not isinstance(subgoals, list)
        or len(subgoals) > MAX_SUBGOALS
        or any(
            not isinstance(subgoal, str) or not re.fullmatch(rf"[^\n]{{1,{MAX_SUBGOAL}}}", subgoal.strip())
            for subgoal in subgoals
        )
    ):
        raise ValueError(f"{where}subgoals is a list of at most {MAX_SUBGOALS} one-line criteria")
    common["subgoals"] = tuple(subgoal.strip() for subgoal in subgoals)
    if "watchdog" in options:
        authority = groups["watchdog"].get("authority")
        if authority not in WATCHDOG_AUTHORITIES:
            raise ValueError(f"{where}watchdog.authority is one of {', '.join(WATCHDOG_AUTHORITIES)}")
        common["watchdog_authority"] = authority
    if "rebase" not in common["minions"]:
        common.pop("rebase", None)
    elif "rebase" not in common:
        common["rebase"] = _rebase(groups["rebase"], where)
    return WatchConfig(
        **common,
        **_repair_settings(admitted, backoff),
        **_supervise(where, source, groups["allocation"].raw, common["slots"]),
    )


def _decode_midden(admitted: _SourceInput) -> WatchConfig:
    common, backoff = _agent_settings(admitted)
    return WatchConfig(
        **common, **_repair_settings(admitted, backoff, credential=_repair_credential, midden=_midden_binding)
    )


def _decode_ledger(admitted: _SourceInput) -> WatchConfig:
    common, backoff = _agent_settings(admitted)
    return WatchConfig(
        **common, **_repair_settings(admitted, backoff, credential=_repair_credential, ledger=_ledger_path)
    )


def _decode_review(admitted: _SourceInput) -> WatchConfig:
    source, groups = admitted.source, admitted.groups
    where, retry = source.where, groups["retry"]
    common, backoff = _agent_settings(admitted)
    scope, hold, ready, verdict = (groups[group] for group in ("scope", "hold", "ready", "verdict"))
    exclude = _strings(scope.get("exclude_labels"), f"{where}scope.exclude_labels")
    held = _strings(hold.get("labels"), f"{where}hold.labels")
    if set(exclude) & set(held):
        raise ValueError(f"{where}a label cannot both exclude and hold a pull request")
    only = _numbers(scope.get("only_pulls"), f"{where}scope.only_pulls", "pull request numbers")
    age = scope.whole("max_age_hours", low=1)
    active = scope.whole("active_within_hours", low=1)
    lease = hold.get("expires_hours")
    if lease is not None and (type(lease) is not int or lease < 1):
        raise ValueError(f"{where}hold.expires_hours must be a positive integer or None")
    for flag in ("sign", "dry_run"):
        if type(verdict.get(flag)) is not bool:
            raise ValueError(f"{where}{flag} must be True or False")
    policy = Policy(
        reviewer_login=source.raw["login"],
        min_pr=scope.whole("min_pr"),
        only_pulls=only,
        max_age_seconds=age * 3600 if age is not None else None,
        active_within_seconds=active * 3600 if active is not None else None,
        exclude_labels=exclude,
        hold_labels=held,
        hold_expires_seconds=lease * 3600 if lease is not None else None,
        debounce_seconds=ready.whole("quiet_seconds"),
        max_change_requests=verdict.whole("max_change_requests", low=1),
        max_attempts=retry.whole("attempts", low=1),
        **backoff,
    )
    return WatchConfig(**common, policy=policy, dry_run=verdict.get("dry_run"), sign_reviews=verdict.get("sign"))


class _MiddenBinding(TypedDict):
    midden_url: str
    midden_forge: str
    midden_credential: str


def _repair_settings(
    admitted: _SourceInput,
    backoff: Mapping[str, int],
    *,
    credential: Callable[[_SourceOptions], None] | None = None,
    midden: Callable[[_SourceOptions], _MiddenBinding] | None = None,
    ledger: Callable[[_SourceOptions], str] | None = None,
) -> dict[str, Any]:
    source, groups = admitted.source, admitted.groups
    options, where = source.raw, source.where
    scope = groups.get("scope", _SourceOptions({}, _REPAIR_SCOPE, f"{where}scope."))
    repair, retry, later = groups["repair"], groups["retry"], groups["follow_up"]
    hold = later.get("hold_label")
    if not isinstance(hold, str) or not re.fullmatch(r"[^\n]{1,50}", hold):
        raise ValueError(f"{where}follow_up.hold_label must be a label name")
    # The prefix is how a repair's pull request is found again, so it must be one branch namespace,
    # and one the source names: there is no namespace to assume for someone else's branches.
    prefix = repair.get("branch_prefix")
    if prefix is _REQUIRED:
        raise ValueError(f"{where}repair.branch_prefix is required: the branch namespace its pull requests use")
    if not isinstance(prefix, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._/-]{2,60}[/-]", prefix):
        raise ValueError(f"{where}repair.branch_prefix must be a branch name prefix ending in / or -")
    login = options["login"]
    name = repair.raw.get("author_name", repair.defaults["author_name"](login))
    email = repair.raw.get("author_email", repair.defaults["author_email"](login))
    if (
        not isinstance(name, str)
        or not re.fullmatch(r"[^<>\n]{1,80}", name)
        or not isinstance(email, str)
        or not re.fullmatch(r"[^<>\s@]+@[^<>\s@]+", email)
    ):
        raise ValueError(f"{where}repair.author_name and repair.author_email must name a commit author")
    if credential is not None:
        credential(source)
    # The forge name is validated before scope; the ledger path is validated after the policy.
    midden_binding = midden(source) if midden is not None else None
    policy = MendPolicy(
        author_login=login,
        labels=_strings(scope.get("labels"), f"{where}scope.labels", "label patterns"),
        exclude_labels=_strings(scope.get("exclude_labels"), f"{where}scope.exclude_labels", "label patterns"),
        only_spans=_numbers(scope.get("only_spans"), f"{where}scope.only_spans", "span ids"),
        min_age_seconds=scope.whole("min_age_hours") * 3600 if midden is not None else 0,
        branch_prefix=prefix,
        max_pull_requests=repair.whole("max_pull_requests", low=1),
        max_open_pull_requests=repair.whole("max_open", low=1),
        burnin_seconds=repair.whole("burnin_days", low=1) * 86400,
        max_follow_ups=later.whole("max_rounds", low=1),
        hold_label=hold,
        hold_seconds=later.whole("hold_hours", low=1) * 3600,
        verdict_wait_seconds=later.whole("verdict_wait_hours") * 3600,
        max_attempts=retry.whole("attempts", low=1),
        **backoff,
    )
    settings: dict[str, Any] = {"policy": policy, "author_name": name, "author_email": email}
    if midden_binding is not None:
        settings.update(midden_binding)
    if ledger is not None:
        settings["ledger_path"] = ledger(source)
    return settings


def _repair_credential(source: _SourceOptions) -> None:
    if source.get("agent_credential") is False:
        raise ValueError(f"{source.where}a mender opens its own pull request, so it holds the forge credential")


def _midden_binding(source: _SourceOptions) -> _MiddenBinding:
    forge = source.get("midden_forge")
    if not isinstance(forge, str) or not re.fullmatch(r"[A-Za-z0-9_.-]+", forge):
        raise ValueError(f"{source.where}midden_forge is the midden's name for the forge")
    return _MiddenBinding(
        midden_url=source.raw["midden"], midden_forge=forge, midden_credential=source.raw["midden_credential"]
    )


def _ledger_path(source: _SourceOptions) -> str:
    # A path in the repository, read at the trusted branch's head: never absolute, never up.
    path = source.raw["ledger"]
    if not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_./-]*\.sinbin", path) or ".." in path.split("/"):
        raise ValueError(f"{source.where}ledger must be a repository path to a .sinbin ledger")
    return path


def _compact_at(tokens: object, where: str) -> int | None:
    if tokens is not None and (type(tokens) is not int or not 10_000 <= tokens <= 10_000_000):
        raise ValueError(f"{where}compact_at_tokens is 10,000 to 10,000,000 tokens")
    return tokens


def _supervise(where: str, source: _SourceOptions, allocation: Mapping[str, Any], slots: int) -> dict[str, Any]:
    goal = source.raw["goal"]
    if len(goal) > MAX_GOAL:
        raise ValueError(f"{where}goal must be at most {MAX_GOAL} characters")
    parent = source.get("parent")
    if not isinstance(parent, str) or (parent and not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,62}", parent)):
        raise ValueError(f"{where}parent names the job of the supervisor this one answers to")
    apex = source.get("apex")
    if not isinstance(apex, bool):
        raise ValueError(f"{where}apex is True or False")
    initial_prompt = source.get("initial_prompt")
    if initial_prompt is not None and (
        not apex or not isinstance(initial_prompt, str) or not initial_prompt.strip() or len(initial_prompt) > MAX_GOAL
    ):
        raise ValueError(f"{where}initial_prompt requires director access and a message of 1 to {MAX_GOAL} characters")
    interactive = source.get("interactive")
    if not isinstance(interactive, bool):
        raise ValueError(f"{where}interactive is True or False")
    if interactive and (parent or _minions(source, where)):
        raise ValueError(f"{where}an interactive chat session has no minions or parent")
    text_only = source.get("text_only")
    if not isinstance(text_only, bool):
        raise ValueError(f"{where}text_only is True or False")  # noqa: TRY004 -- invalid launch configuration
    if text_only and (apex or interactive or parent or _minions(source, where) or source.get("readable")):
        raise ValueError(f"{where}a text-only session has no tools, extra paths, minions, or parent")
    title = source.get("title")
    if not isinstance(title, str) or "\n" in title or len(title) > MAX_SUPERVISOR_TITLE:
        raise ValueError(f"{where}title is one line of at most {MAX_SUPERVISOR_TITLE} characters")
    template = source.get("template")
    if template is not None and (
        not isinstance(template, str) or not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,119}", template)
    ):
        raise ValueError(f"{where}template names an applied prime target")
    chat_model = source.get("chat_model")
    return dict(
        goal=goal,
        parent=parent,
        title=title,
        apex=apex,
        initial_prompt=initial_prompt,
        interactive=interactive,
        text_only=text_only,
        template=template,
        chat_model=validate_chat_model(chat_model) if "chat_model" in source.raw else chat_model,
        compact_at_tokens=_compact_at(source.get("compact_at_tokens"), where),
        attachments=tuple(attachment_refs(source.get("attachments"))),
        allocation=supervisor_allocation(allocation, slots, where=f"{where}allocation."),
    )


def supervisor_allocation(values: Mapping[str, Any], slots: int, *, where: str = "allocation.") -> AssignmentAllocation:
    tokens = _whole(values, "tokens", slots, where=where)
    defaults = ASSIGNMENT_POLICY.default_limits(tokens)
    limits = {bucket: _whole(values, bucket, default, where=where) for bucket, default in defaults.items()}
    for bucket, limit in limits.items():
        if limit > tokens:
            raise ValueError(f"{where}{bucket} cannot exceed tokens")
    return AssignmentAllocation(tokens, limits)


def _decode_frontier(admitted: _SourceInput) -> WatchConfig:
    source, scope = admitted.source, admitted.groups["scope"]
    where = source.where
    root = Path(source.raw["root"]).expanduser()
    if not root.is_absolute() or ".." in root.parts:
        raise ValueError(f"{where}root is the shared chit tree's absolute path")
    milestones = scope.get("milestones")
    if not isinstance(milestones, list) or not all(
        isinstance(item, str) and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,40}", item) for item in milestones
    ):
        raise ValueError(f"{where}scope.milestones must be a list of milestone ids")
    return WatchConfig(
        id=admitted.name,
        forgejo_url="",
        repo=source.raw["repo"],
        clone_url="",
        credential="",
        kind=admitted.kind,
        role=None,
        policy=FrontierPolicy(milestones=tuple(dict.fromkeys(milestones))),
        enabled=source.get("enabled"),
        chit_root=root,
        skill="",
        interval_seconds=source.whole("every_seconds", low=30),
        slots=1,
        agent_token=False,
    )


_SOURCE_SHAPES: Mapping[str, _SourceShape] = {
    REVIEW: _SourceShape(
        _FORGE_REQUIRED,
        _REVIEW_OPTIONS,
        {
            "scope": {
                "active_within_hours": None,
                "max_age_hours": None,
                "min_pr": 0,
                "only_pulls": [],
                "exclude_labels": [],
            },
            "hold": {"labels": [], "expires_hours": 12},
            "ready": {"quiet_seconds": 300},
            "verdict": {"max_change_requests": 3, "sign": True, "dry_run": False},
            "retry": {**_RETRY, "attempts": 4},
        },
        decode=_decode_review,
    ),
    MEND: _SourceShape(
        (*_FORGE_REQUIRED, "midden", "midden_credential"),
        {**_REPAIR_OPTIONS, "midden_forge": "tirefire"},
        {"scope": {**_REPAIR_SCOPE, "min_age_hours": 0}, **_REPAIR_GROUPS, **_REBASE_GROUP},
        decode=_decode_midden,
    ),
    LEDGER: _SourceShape(
        (*_FORGE_REQUIRED, "ledger"),
        _REPAIR_OPTIONS,
        {"scope": _REPAIR_SCOPE, **_REPAIR_GROUPS, **_REBASE_GROUP},
        decode=_decode_ledger,
    ),
    # A source that starts no agent has nothing to give one: no slots, skill, credential or paths.
    CHIT: _SourceShape(("repo", "root"), _POLL_OPTIONS, {"scope": {"milestones": []}}, decode=_decode_frontier),
    SUPERVISE: _SourceShape(
        (*_FORGE_REQUIRED, "goal"),
        {
            **_AGENT_OPTIONS,
            # A supervisor may name the supervisor it answers to, and a title for its job.
            "parent": "",
            "title": "",
            "minions": None,  # None asks the attachment policy for the effective list.
            "subgoals": [],
            "apex": False,
            "interactive": False,
            "template": None,
            "chat_model": None,
            "compact_at_tokens": None,
            "attachments": [],
            "initial_prompt": None,
            "text_only": False,
        },
        {
            **_REPAIR_GROUPS,
            # The allocation decoder derives tokens from slots and bucket limits from policy.
            "allocation": dict.fromkeys(("tokens", *ASSIGNMENT_POLICY.keys), _DELEGATED),
            # A prime whose source names a watchdog has a model auditor woken on each new efficacy alarm.
            "watchdog": {"authority": "advise"},
            **_REBASE_GROUP,
        },
        decode=_decode_goal,
    ),
}
if _SOURCE_SHAPES.keys() != set(source_kinds()):
    raise RuntimeError("saved source kinds and host admission shapes disagree")


def resolve_credential(reference: str, environ: Mapping[str, str]) -> str:
    """The token a declared credential points at. The workflow says where it is; only
    the dispatcher's environment or the password manager ever holds it."""
    if reference.startswith("env:"):
        if reference[4:] == LANDING_TOKEN_ENV:
            raise ValueError("the landing credential is only available to the protected landing effect")
        token = environ.get(reference[4:], "")
        if not token:
            raise ValueError(f"environment variable {reference[4:]} is empty")
        return token
    try:
        done = subprocess.run(["op", "read", reference], capture_output=True, text=True, timeout=30, check=False)
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise ValueError(f"could not read the credential: {exc}") from exc
    if done.returncode or not done.stdout.strip():
        raise ValueError("could not read the credential from the password manager")
    return done.stdout.strip()

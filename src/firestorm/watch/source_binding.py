"""Bind installed event sources to standing settings and the clients owned by a watch job."""

from __future__ import annotations

import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass, replace
from datetime import datetime
from typing import TYPE_CHECKING, Any, Literal, Protocol, cast

from firestorm.plugins.chit import ChitFrontier
from firestorm.plugins.forgejo import ForgejoPulls
from firestorm.plugins.git import ReviewCheckout
from firestorm.plugins.ledger import LedgerItems, SinbinEntries
from firestorm.plugins.midden import MiddenError, MiddenFlakes, Span, SpanReader
from firestorm.plugins.protocol import Effect, HostAccess
from firestorm.plugins.registry import PLUGINS
from firestorm.plugins.saved import source_sessions
from firestorm.watch.ci_triage import CiSample
from firestorm.watch.config import CHIT, LEDGER, MEND, REVIEW, WatchConfig, resolve_credential, validate_source
from firestorm.watch.mend_policy import MEND_BRANCH_PREFIX, MendPolicy
from firestorm.watch.policy import Policy
from firestorm.watch.sources import EventRecord, EventSource

if TYPE_CHECKING:
    from firestorm.watch.service import WatchService


@dataclass(frozen=True)
class RepairAssignment:
    """Durable launch and collection facts for a repair item."""

    root_id: str | None
    origin_task: int | None
    base_ref: str | None


class RepairItems(SpanReader, Protocol):
    def signal(self, sha: str, label: str, /) -> dict[str, Any] | None: ...

    def commit_url(self, sha: str, /) -> str: ...


_NEW_TEST = re.compile(
    r"\b(?:add|write|create|include|introduce)\s+(?:(?:a|an|one|new|focused|targeted)\s+)*"
    r"(?:regression|unit)\s+tests?\b",
    re.IGNORECASE,
)
_RESTRICT_TEST = re.compile(r"\b(?:no|not|never|avoid|without|don['’]t)\b", re.IGNORECASE)


def _requests_new_test(brief: str) -> bool:
    for sentence in re.split(r"[.;!?\n]", brief):
        if (request := _NEW_TEST.search(sentence)) and not _RESTRICT_TEST.search(sentence[: request.start()]):
            return True
    return False


TestPolicy = Literal["open", "existing_first"]
CiSamples = Callable[[str, tuple[str, ...]], set[CiSample]]
_UNASSIGNED = RepairAssignment(root_id=None, origin_task=None, base_ref=None)


@dataclass(frozen=True)
class RepairSource:
    """Host-side inputs to the common repair lifecycle, not launch or publication authority."""

    items: RepairItems
    default_test_policy: TestPolicy
    limit_new_offers: bool
    wake_on_director_turn: bool = False
    assignment_of: Callable[[int], RepairAssignment] = lambda _span: _UNASSIGNED
    pr_of: Callable[[int], int | None] = lambda _span: None
    director_directives: Callable[[str], list[dict[str, str]]] = lambda _job: []
    prompt_prefix: Callable[[dict[str, Any]], str] = lambda _context: ""
    ci_samples: CiSamples | None = None

    def new_offer_limit(self, policy: MendPolicy) -> int | None:
        # Read the live policy; a limit-only edit does not rebuild the reader.
        return policy.max_open_pull_requests if self.limit_new_offers else None

    def test_policy(self, span: Span) -> TestPolicy:
        if self.default_test_policy == "open" or span.allow_new_tests or _requests_new_test(span.reason):
            return "open"
        return "existing_first"

    def signal(self, sha: str, label: str) -> dict[str, Any] | None:
        try:
            return self.items.signal(sha, label)
        except MiddenError:
            return None  # Missing detector evidence is no reason not to start.


def _midden_repairs(service: WatchService, config: WatchConfig, _checkout: ReviewCheckout) -> RepairSource:
    items = service.midden(config, resolve_credential(config.midden_credential, service.environ))

    def ci_samples(sha: str, labels: tuple[str, ...]) -> set[CiSample]:
        # Some read-only clients provide no historical measurements.
        samples = getattr(items, "ci_samples", None)
        return samples(sha, labels) if samples is not None else set()

    return RepairSource(items, "open", limit_new_offers=True, ci_samples=ci_samples)


def _sinbin_repairs(_service: WatchService, config: WatchConfig, checkout: ReviewCheckout) -> RepairSource:
    return RepairSource(
        LedgerItems(checkout, config.ledger_path, config.forgejo_url, config.repo),
        "existing_first",
        limit_new_offers=True,
    )


@dataclass(frozen=True)
class SourceBinding:
    source_kind: str
    build: Callable[[Any], EventSource[Any]]
    poll_effect: str
    grant: str

    def bind(self, work: Any) -> EventSource[Any]:
        return BoundPoll(
            self.build(work), PLUGINS.effects[self.poll_effect], HostAccess(frozenset({self.grant}), _no_lease)
        )


def _no_lease(_kind: str) -> bool:
    return False


@dataclass(frozen=True)
class BoundPoll:
    source: EventSource[Any]
    effect: Effect
    access: HostAccess

    def poll(self, cursor: str | None, now: datetime) -> list[EventRecord[Any]]:
        return self.effect.run(self.access, self.source, cursor, now)


@dataclass(frozen=True)
class StandingSourceBinding(SourceBinding):
    """Adapt a standing declaration and merge operator controls without changing its transport."""

    trigger_options: Callable[[Mapping[str, Any]], dict[str, Any]]
    trigger_settings: Callable[[WatchConfig, Mapping[str, Any], Mapping[str, Any]], WatchConfig]
    merge_scope: Callable[[WatchConfig, WatchConfig, Mapping[str, Any]], Policy | MendPolicy]
    repair_source: Callable[[WatchService, WatchConfig, ReviewCheckout], RepairSource] | None = None

    def from_trigger(
        self,
        name: str,
        repo: Mapping[str, Any],
        identity: Mapping[str, Any],
        trigger: Mapping[str, Any],
    ) -> WatchConfig:
        every = min((event["every"]["seconds"] for event in trigger["on"] if event["kind"] == "timer"), default=0)
        source = trigger["source"]
        options = {
            "forge": repo["forge"],
            "repo": repo["repo"],
            "clone": repo["clone"],
            "trusted_ref": repo["trusted_ref"],
            "login": identity["login"],
            "credential": credential_reference(identity["token"]),
            "role": source_sessions(self.source_kind)[0],
        }
        options.update(self.trigger_options(source))
        settings = self.trigger_settings(validate_source(name, self.source_kind, options), source, identity)
        webhook_events = tuple(
            sorted({name for event in trigger["on"] if event["kind"] == "webhook" for name in event["events"]})
        )
        return replace(settings, interval_seconds=every, trigger_bound=True, webhook_events=webhook_events)

    def merge_saved(
        self, applied: WatchConfig, options: Mapping[str, Any], attributes: Mapping[str, Any]
    ) -> WatchConfig:
        current = validate_source(applied.id, self.source_kind, options)
        existing = cast("Policy | MendPolicy", current.policy)  # Only review and repair sources stand.
        policy = replace(
            self.merge_scope(applied, current, attributes),
            max_attempts=existing.max_attempts,
            redispatch_after_seconds=existing.redispatch_after_seconds,
            redispatch_backoff_cap_seconds=existing.redispatch_backoff_cap_seconds,
        )
        return replace(
            applied,
            policy=policy,
            enabled=current.enabled,
            dry_run=applied.dry_run or current.dry_run,
            agent_token=current.agent_token,
            max_nudges=current.max_nudges,
            runner_secrets=current.runner_secrets,
            readable_paths=current.readable_paths,
        )


def credential_reference(token: str) -> str:
    source, reference = token.removeprefix("<SECRET:").removesuffix(">").split(":", 1)
    return f"env:{reference}" if source == "env" else reference


def _pull_settings(config: WatchConfig, source: Mapping[str, Any], _identity: Mapping[str, Any]) -> WatchConfig:
    return replace(
        config,
        policy=replace(
            cast("Policy", config.policy),
            active_within_seconds=(source.get("active_within") or {}).get("seconds"),
            exclude_labels=tuple(source["exclude_labels"]),
        ),
    )


def _midden_options(source: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "midden": source["url"],
        "midden_credential": credential_reference(source["token"]),
        "repair": {"branch_prefix": MEND_BRANCH_PREFIX},
    }


def _ledger_options(source: Mapping[str, Any]) -> dict[str, Any]:
    return {"ledger": source["path"], "repair": {"branch_prefix": "firestorm/ledger-"}}


def _author_settings(config: WatchConfig, _source: Mapping[str, Any], identity: Mapping[str, Any]) -> WatchConfig:
    return replace(config, author_name=identity.get("name") or "", author_email=identity.get("email") or "")


def _pull_scope(applied: WatchConfig, current: WatchConfig, _attributes: Mapping[str, Any]) -> Policy:
    policy, existing = cast("Policy", applied.policy), cast("Policy", current.policy)
    return replace(
        policy,
        min_pr=existing.min_pr,
        only_pulls=existing.only_pulls,
        max_age_seconds=existing.max_age_seconds,
        exclude_labels=tuple(dict.fromkeys([*policy.exclude_labels, *existing.exclude_labels])),
    )


def _repair_scope(applied: WatchConfig, current: WatchConfig, attributes: Mapping[str, Any]) -> MendPolicy:
    policy, existing = cast("MendPolicy", applied.policy), cast("MendPolicy", current.policy)
    return replace(
        policy,
        branch_prefix=policy.branch_prefix if attributes.get("branch_prefix") else existing.branch_prefix,
        labels=existing.labels,
        only_spans=existing.only_spans,
        exclude_labels=existing.exclude_labels,
        min_age_seconds=existing.min_age_seconds,
    )


SOURCE_BY_TRIGGER = {
    ForgejoPulls.kind: StandingSourceBinding(
        REVIEW,
        lambda work: ForgejoPulls(work.forgejo),
        "observe_pulls",
        "read_pulls",
        trigger_options=lambda _source: {},
        trigger_settings=_pull_settings,
        merge_scope=_pull_scope,
    ),
    MiddenFlakes.kind: StandingSourceBinding(
        MEND,
        lambda work: MiddenFlakes(work.repair_source.items, lambda: work.config.trusted_ref),
        "observe_flakes",
        "read_flakes",
        trigger_options=_midden_options,
        trigger_settings=_author_settings,
        merge_scope=_repair_scope,
        repair_source=_midden_repairs,
    ),
    SinbinEntries.kind: StandingSourceBinding(
        LEDGER,
        lambda work: SinbinEntries(work.repair_source.items, lambda: work.config.trusted_ref),
        "observe_entries",
        "read_entries",
        trigger_options=_ledger_options,
        trigger_settings=_author_settings,
        merge_scope=_repair_scope,
        repair_source=_sinbin_repairs,
    ),
}
STANDING_BY_KIND = {source.source_kind: source for source in SOURCE_BY_TRIGGER.values()}
_SOURCES: dict[str, SourceBinding] = STANDING_BY_KIND | {
    CHIT: SourceBinding(
        CHIT, lambda work: ChitFrontier(work.chit, lambda: work.config), "observe_tickets", "read_tickets"
    ),
}


def bind_event_source(kind: str, work: Any) -> EventSource[Any] | None:
    binding = _SOURCES.get(kind)
    return binding.bind(work) if binding else None

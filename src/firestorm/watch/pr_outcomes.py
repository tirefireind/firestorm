"""Publish acknowledged merge effects without conflating a branch tip with a merge commit."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from firestorm.plugins.forgejo import ForgejoError
from firestorm.pr_events import exact_sha

if TYPE_CHECKING:
    from datetime import datetime

    from firestorm.plugins.forgejo import Forgejo, PullRequest
    from firestorm.topics import TopicStore
    from firestorm.watch.config import WatchConfig

log = logging.getLogger(__name__)


def record_host_merge(
    topics: TopicStore, config: WatchConfig, forge: Forgejo, pr: PullRequest, now: datetime, *, method: str
) -> None:
    """Called after merge succeeds. Forgejo's merge endpoint returns 204, not the merge SHA."""
    args = (config.forgejo_url, config.repo)
    topics.pr_merged(*args, pr, now, watch_id=config.id, method=method)
    if exact_sha(pr.merge_commit_sha):
        return
    try:
        merged = forge.pull(pr.number)
    except ForgejoError:
        log.warning("%s could not read the merge commit of PR #%s; will reconcile", config.id, pr.number)
        return
    if merged.merged:
        # The topic store checks the head/base-ref before completing this acknowledgement.
        topics.pr_merged(*args, merged, now, watch_id=config.id)

"""Shared call arguments for native review rules."""

from collections.abc import Mapping
from typing import Any

from firestorm.bundles.manifest import REVIEW_ROSTER_ATTR
from firestorm.bundles.runtime import record

OFFER_PHASE = "offer"
AGGREGATE_PHASE = "aggregate"


def review_roster(attrs: Mapping[str, Any]) -> Any:
    """Resolve the roster as supplied to a native review rule, including saved pins."""
    return attrs.get(REVIEW_ROSTER_ATTR) or record(reviewers=[])

"""Construct historical pins from test sources without widening current admission."""

from firestorm.bundles.manifest import BundleError, _compile
from firestorm.bundles.replay import replay_bundle
from firestorm.bundles.stormfile import _PRELAYER_PRELUDE, StormfileError, _evaluate

# Reuse the archived explicit-layer declarations, not the pre-layer aliases.
# Current library files use attr.policy for the same serialized graph reference.
SAVED_PRELUDE = (
    _PRELAYER_PRELUDE + "\nattr = struct(**dict({k: getattr(attr, k) for k in dir(attr)}, policy = attr.function))\n"
)


def build_saved_fixture(stormfile, *, pins=None, current_repo=None, repo_root=None):
    try:
        evaluation = _evaluate(stormfile, current_repo=current_repo, repo_root=repo_root, prelude=SAVED_PRELUDE)
    except StormfileError as exc:
        raise BundleError([str(exc)]) from exc
    bundle, problems = _compile(evaluation, pins=pins, prelude=SAVED_PRELUDE)
    if problems:
        raise BundleError(problems)
    return bundle


def replay_saved_fixture(stormfile, instance, *, since):
    return replay_bundle(build_saved_fixture(stormfile), instance, since=since)

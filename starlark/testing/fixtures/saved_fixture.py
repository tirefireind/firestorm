"""Construct historical pins from test sources without widening current admission."""

from functools import partial

import starlark as sl

from firestorm.bundles.manifest import BundleError, _compile
from firestorm.bundles.replay import replay_bundle
from firestorm.bundles.stormfile import (
    _PRELAYER_PRELUDE,
    STARLARK_DIALECT,
    STARLARK_GLOBALS,
    StormfileError,
    _evaluate,
    _validate_references,
    new_module,
)

# Reuse the archived explicit-layer declarations, not the pre-layer aliases.
# Current library files use attr.policy for the same serialized graph reference.
SAVED_PRELUDE = (
    _PRELAYER_PRELUDE + "\nattr = struct(**dict({k: getattr(attr, k) for k in dir(attr)}, policy = attr.function))\n"
)


# Register at the archived constructor's shared assembly boundary, so the
# public bindings stay untouched. The bridge never becomes a replay layer.
_REGISTER_DEPLOYMENT = sl.parse(
    "fixture_registration.star",
    """
_saved_assemble_bundle = _assemble_bundle

def _assemble_bundle(*args, **kwargs):
    return _register_fixture_deployment(_saved_assemble_bundle(*args, **kwargs))
""",
    dialect=STARLARK_DIALECT,
)


def _fixture_module(apply, *, register_deployment, **bindings):
    module = new_module(apply, prelude=SAVED_PRELUDE, **bindings)
    module.add_callable("_register_fixture_deployment", register_deployment)
    sl.eval(module, _REGISTER_DEPLOYMENT, STARLARK_GLOBALS)
    return module


def build_saved_fixture(stormfile, *, pins=None, current_repo=None, repo_root=None):
    try:
        evaluation = _evaluate(
            stormfile,
            current_repo=current_repo,
            repo_root=repo_root,
            module_factory=_fixture_module,
            check_references=partial(_validate_references, required_kind=None),
        )
    except StormfileError as exc:
        raise BundleError([str(exc)]) from exc
    bundle, problems = _compile(evaluation, pins=pins, prelude=SAVED_PRELUDE)
    if problems:
        raise BundleError(problems)
    return bundle


def replay_saved_fixture(stormfile, instance, *, since):
    return replay_bundle(build_saved_fixture(stormfile), instance, since=since)

"""Guard the shipped source tree; saved bundle layers are deliberately not linted."""

import re
from importlib.resources import files
from importlib.resources.abc import Traversable

_OBSOLETE = {"flow_keys.star", "landing_turn.star", "legacy_prelude.star", "machine_prelude.star", "policy.star"}
_FOSSIL = re.compile(r"(?:^|_)(?:v[0-9]+|compat)(?:_|\.star$)")
_DEFS_REF = re.compile(r"[\"'](?:@firestorm//defs|//projects/firestorm/defs):([^\"']+)[\"']")


def _sources(root: Traversable, prefix: str = ""):
    for item in root.iterdir():
        path = f"{prefix}{item.name}"
        if item.is_dir():
            yield from _sources(item, path + "/")
        elif item.name.endswith(".star"):
            yield path, item.read_text()


def test_shipped_starlark_uses_one_prelude_and_canonical_sources() -> None:
    modules = dict(_sources(files("firestorm_starlark")))
    assert {path for path in modules if path.endswith("prelude.star")} == {"bundles/prelude.star"}

    problems = []
    seen: dict[str, str] = {}
    for path, source in sorted(modules.items()):
        name = path.rsplit("/", 1)[1]
        if name in _OBSOLETE or _FOSSIL.search(name):
            problems.append(f"{path}: obsolete, versioned, or compatibility source")
        first = seen.setdefault(source, path)
        if first != path:
            problems.append(f"{path}: duplicate of {first}")
        for ref in _DEFS_REF.finditer(source):
            if "//projects/firestorm/defs:" in ref[0]:
                problems.append(f"{path}: use @firestorm//defs:{ref[1]} in live sources")
            if f"defs/{ref[1]}" not in modules:
                problems.append(f"{path}: {ref[0]} names a missing shipped module")
    assert not problems, "\n".join(problems)

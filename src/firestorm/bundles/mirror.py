"""A prime's mirror: what it is made of, as the instance's applied bundle declares it.

A prime sees itself on starting, on resuming and whenever it asks (`firestorm_look` with
`what="self"`): its self-graph, the prime and every minion its Ref edges reach; a contract for each
minion, generated from its declaration, saying what triggers it, what it owns and what it does on
its own; and what the prime must never do itself. So it perceives its minions' reflexes as part of
its own body, not as interference.

A job has a mirror only when an applied bundle names it as a prime. The console draws any job an applied
bundle names, a prime or a minion, from its self-graph (`self_graph`).
"""

from __future__ import annotations

import shutil
import subprocess
from functools import lru_cache
from pathlib import Path
from typing import Any

from firestorm.bundles.binding import adapter, is_template, resolve
from firestorm.bundles.topology import analyze_bundle
from firestorm.flows.graph import graph_document, portrait, render_ascii
from firestorm.watch.config import DEFAULT_MERGE_MODE

#: What a prime never does itself: each is a minion's, or nobody's.
NEVER = (
    "add or remove a hold label on any pull request: Firestorm manages holds for your tasks",
    "have a worker touch a pull request or branch other than its own task's",
    "spawn a task that will not open a pull request into your branch",
    "wait on CI or a review: your minions act on both and tell you",
)


def _ref(target: dict[str, Any], name: str) -> str | None:
    value = target["attr"].get(name)
    return value["ref"] if isinstance(value, dict) and "ref" in value else None


def _contract(target: dict[str, Any], prime: dict[str, Any], triggers: list[dict[str, Any]]) -> str:
    name, rule, attr = target["name"], target["rule"], target["attr"]
    if adapter(target) == "mend":
        hold = (
            f"It leases the pull request locally and with a Forgejo {attr['hold_label']} label during follow-ups, "
            "and releases only its own visible hold. "
            if attr.get("visible_follow_up_hold")
            else f"It leases the pull request during follow-ups and releases orphaned {attr['hold_label']} labels on owned pulls. "
        )
        review, rebase = _ref(target, "review_ref"), _ref(target, "rebase_ref")
        branch = prime["attr"].get("working_branch")
        mode = attr.get("merge") or DEFAULT_MERGE_MODE
        if mode == "auto":
            merge = (
                f"merges into your working branch{f' {branch}' if branch else ''} when a reviewer approves its "
                "head and CI there is green, forgiven failures included"
            )
        elif mode == "review-watch":
            merge = f"delegates protected delivery to {review}'s landing decision, subject to the host grant"
        else:
            merge = "hands an approved pull request to the director to merge"
        return (
            f"{name} ({rule}) is started by your spawn_task. It owns the branches "
            f"{attr['branch_prefix'] or '<configured prefix>'}<item>-<slug>. {hold}"
            + (f"It calls {rebase} on a conflict, " if rebase else "It answers a conflict itself, ")
            + (f"asks {review} for a review on each push, " if review else "")
            + f"and {merge}."
        )
    if adapter(target) == "review":
        on = [
            f"a timer every {_every(item['every']['seconds'])}"
            if item["kind"] == "timer"
            else f"a webhook on {', '.join(item['events'])}"
            for trigger in triggers
            if trigger["target"] == name
            for item in trigger["on"]
        ]
        return (
            f"{name} ({rule}) reviews eligible pull requests after {_every(attr['quiet']['seconds'])} of quiet. "
            f"Managed pulls with hold labels configured may be reviewed as soon as they are released. "
            f"It posts as {attr['identity']['login']}. "
            + (f"It is started by {' and '.join(on)}, " if on else "")
            + "and your request_review asks it now. Its verdict is its own: new information is a new commit."
        )
    if adapter(target) == "rebase":
        ledgers = attr["sinbin_ledgers"]
        return (
            f"{name} ({rule}) rebases a conflicted pull request with Git and the ledger rules"
            + (f" for {', '.join(ledgers)}" if ledgers else "")
            + f", then a resolver session bounded to {_every(attr['resolve_within']['seconds'])}, "
            "and pushes under a lease. It is started by a conflict your "
            "mend minion meets, or by your rebase_pull."
        )
    return f"{name} ({rule})."


def _every(seconds: int) -> str:
    for unit, size in (("d", 86400), ("h", 3600), ("m", 60)):
        if seconds and seconds % size == 0:
            return f"{seconds // size}{unit}"
    return f"{seconds}s"


def _takes(name: str, spec: dict[str, Any]) -> str:
    """What one argument of an action takes, as its constraints say."""
    bounds = [
        f">= {spec['min']}" if spec.get("min") is not None else "",
        f"<= {spec['max']}" if spec.get("max") is not None else "",
        f"<= {spec['max_len']} chars" if spec.get("max_len") is not None and spec["type"] == "string" else "",
        f"one of {', '.join(spec['values'])}" if spec.get("values") else "",
        "optional" if not spec.get("mandatory") else "",
    ]
    said = " ".join([spec["type"], *(bound for bound in bounds if bound)])
    return f"{name}: {said}" + (f", {spec['doc']}" if spec.get("doc") else "")


def own_actions(target: dict[str, Any]) -> list[dict[str, Any]]:
    """The actions a target declares beside every prime's, by name: each one's doc and what its arguments take."""
    return [
        {
            "name": name,
            "doc": spec["doc"],
            "takes": [_takes(arg, value) for arg, value in spec["args"].items()],
            "implementation": spec["implementation"],
        }
        for name, spec in sorted((target.get("actions") or {}).items())
    ]


def mirror(
    instance: Path,
    job_id: str,
    *,
    title: str | None = None,
    minions: tuple[str, ...] | None = None,
    template: str | None = None,
    invoke: bool = False,
    repository: tuple[str, str] | None = None,
) -> dict[str, Any] | None:
    """A prime storm's mirror from the instance's applied bundles, the prime template invoked as it; None for
    a job no applied bundle declares as a prime."""
    found = resolve(
        instance,
        job_id,
        title=title,
        minions=minions,
        template=template,
        invoke=invoke,
        repository=repository,
        inspection=True,
    )
    if found is None or not is_template(found.target):
        return None
    prime = found.target
    reached = [
        found.targets[ref]
        for ref in (_ref(prime, field) for field in ("minion_ref", "review_ref", "rebase_ref"))
        if ref and ref in found.targets
    ]
    topology = analyze_bundle(found.bundle, manifest_id=found.manifest_id)
    graph = graph_document(found.bundle, job_id, topology=topology)
    return {
        "manifest_id": found.manifest_id,
        "ascii": render_ascii(found.bundle, job_id, topology=topology),
        "dot": graph["dot"],
        "analysis": graph["analysis"],
        "contracts": [_contract(target, prime, found.triggers) for target in reached],
        "never": list(NEVER),
        "actions": own_actions(prime),
    }


#: The attrs by which a target reaches the minions it is made of.
_REFS = ("minion_ref", "review_ref", "rebase_ref")


@lru_cache(maxsize=64)
def svg(dot: str) -> str | None:
    """DOT drawn by Graphviz, or None where it is not installed or cannot draw it. A page draws the
    same graph on every load; the DOT is the whole input, so the drawing is cached by it."""
    exe = shutil.which("dot")
    if exe is None:
        return None
    try:
        drawn = subprocess.run([exe, "-Tsvg"], input=dot, capture_output=True, text=True, timeout=20, check=False)
    except (OSError, subprocess.TimeoutExpired):
        return None
    return drawn.stdout[drawn.stdout.index("<svg") :] if drawn.returncode == 0 and "<svg" in drawn.stdout else None


def self_graph(
    instance: Path,
    job_id: str,
    *,
    title: str | None = None,
    minions: tuple[str, ...] | None = None,
    template: str | None = None,
    invoke: bool = False,
    repository: tuple[str, str] | None = None,
    draw: bool = True,
) -> dict[str, Any] | None:
    """What the console draws for a job an applied bundle declares, a minion or a prime storm invoked from its
    template: its graph (as text, DOT and SVG), the contract of each minion it is or reaches, the actor bundles
    it runs, and its declaration."""
    found = resolve(
        instance,
        job_id,
        title=title,
        minions=minions,
        template=template,
        invoke=invoke,
        repository=repository,
        inspection=True,
    )
    if found is None:
        return None
    topology = analyze_bundle(found.bundle, manifest_id=found.manifest_id)
    graph = graph_document(found.bundle, job_id, topology=topology)
    if not draw:
        return graph
    target = found.target
    prime = target if is_template(target) else {"attr": {}}
    reached = [found.targets[ref] for ref in (_ref(target, field) for field in _REFS) if ref and ref in found.targets]
    shown = reached if is_template(target) else [target, *reached]
    actors = sorted(
        {
            value["name"]
            for value in target["attr"].values()
            if isinstance(value, dict) and value.get("kind") == "actor_bundle" and "name" in value
        }
    )
    return {
        "manifest_id": found.manifest_id,
        "rule": target["rule"],
        "ascii": render_ascii(found.bundle, job_id, topology=topology),
        **graph,
        "svg": (drawn := svg(graph["dot"])),
        "svg_tall": svg(portrait(graph["dot"])) if drawn else None,
        "contracts": [_contract(item, prime, found.triggers) for item in shown],
        "actors": actors,
        "target": target,
        "actions": own_actions(target),
    }


def mirror_text(seen: dict[str, Any]) -> str:
    """The mirror as a prime reads it in its prompt and its look."""
    return (
        "\n".join(
            [
                f"You, in the mirror (bundle {seen['manifest_id'][:19]}):",
                "",
                seen["ascii"].rstrip(),
                "",
                "Your minions, and what each does on its own:",
                *(f"- {line}" for line in seen["contracts"]),
                "",
                *(
                    [
                        "Your Stormfile's own actions, which firestorm_supervise takes beside every prime's:",
                        *(
                            f"- {entry['name']}({'; '.join(entry['takes'])}): {entry['doc']}"
                            for entry in seen.get("actions", [])
                        ),
                        "",
                    ]
                    if seen.get("actions")
                    else []
                ),
                "What you never do yourself:",
                *(f"- Never {line}." for line in seen["never"]),
            ]
        )
        + "\n"
    )

"""Load the orchestration graph from Starlark and lay it out with Graphviz."""

from __future__ import annotations

import json
import re
import shutil
import subprocess
from importlib.resources import files
from typing import Any

import jinja2
import starlark
from jinja2 import meta

from firestorm.bundles.personas import default_persona, validate_persona
from firestorm.bundles.stormfile import STARLARK_DIALECT, STARLARK_GLOBALS
from firestorm.watch.config import validate_source

WORKSPACE_KINDS_BY_ROLE = {
    "critic": "review_checkout",
    "mender": "repair_checkout",
    "supervisor": "review_checkout",
    "implementer": "repair_checkout",
}


def packaged_chart(name: str) -> str:
    """A packaged workflow's Starlark: the seed for a job's first graph revision."""
    if not re.fullmatch(r"[a-z][a-z0-9_]*", name):
        raise ValueError("invalid chart name")
    return files("firestorm_starlark").joinpath(f"charts/{name}.star").read_text()


#: Packaged workflows that are templates for jobs made another way, not jobs of their own:
#: a supervisor job is made from a goal, by the director or another supervisor.
TEMPLATE_CHARTS = frozenset({"supervise"})
_OTHER_CHARTS = frozenset({"consultation", "instance"})


def source_charts() -> dict[str, "OrchestrationWorkflow"]:
    """Every packaged workflow that declares a source and is a job of its own, by chart name.
    The charts directory also holds state charts, which are not workflows and are passed over."""
    found = {}
    for entry in sorted(files("firestorm_starlark").joinpath("charts").iterdir(), key=lambda item: item.name):
        name = entry.name.removesuffix(".star")
        if not entry.name.endswith(".star") or name in TEMPLATE_CHARTS | _OTHER_CHARTS:
            continue
        workflow = OrchestrationWorkflow()
        workflow.load(source=entry.read_text())
        if workflow.sources:
            found[name] = workflow
    return found


def _complaint(exc: starlark.StarlarkError) -> ValueError:
    """What a Starlark failure says and where, without the traceback and source listing:
    this is shown beside the editor that saved the workflow, and recorded as a job's fault."""
    text = str(exc)
    said = re.search(r"(?m)^error: (?:[A-Za-z]+Error: )?(.+)$", text)
    where = re.search(r"--> [^:\n]+:(\d+):", text)
    message = said.group(1) if said else (text.strip().splitlines() or ["invalid workflow Starlark"])[0]
    return ValueError(f"{message} (line {where.group(1)})" if where else message)


def _hooks(module: starlark.FrozenModule) -> set[str]:
    """Inspect exports without evaluating any hook."""
    loader = starlark.FileLoader(lambda _label: module)
    names = ("input_manifest", "tool_timeout_policy", "resource_manifest", "resource_enter", "resource_exit")
    found = set()
    for name in names:
        source = f'load("orchestration.star", hook = "{name}")\ntype(hook)'
        ast = starlark.parse("requires.star", source, dialect=STARLARK_DIALECT)
        try:
            kind = starlark.eval(starlark.Module(), ast, STARLARK_GLOBALS, loader)
        except starlark.StarlarkError:
            continue
        if kind != "function":
            raise ValueError(f"{name} must be a function")
        found.add(name)
    return found


class OrchestrationWorkflow:
    def __init__(self) -> None:
        self.nodes: list[dict[str, str]] = []
        self.edges: list[dict[str, str]] = []
        self.name: str | None = None
        self.objective: str | None = None
        self.actors: dict[str, dict[str, Any]] = {}
        self.templates: dict[str, str] = {}
        self.inputs: dict[str, tuple[str, ...]] = {}
        self.resources: dict[str, dict[str, str]] = {}
        self.tool_timeouts: dict[str, dict[str, int]] = {}
        #: Where work comes from, by name: the declared kind, options and checked settings.
        self.sources: dict[str, dict[str, Any]] = {}
        #: The roles this workflow binds personas for.
        self.roles: tuple[str, ...] = ()
        #: The packaged prompt each role's persona starts from, where not the role's own.
        self.persona_templates: dict[str, str] = {}
        self._module = None

    def load(self, *, source: str | None = None, personas: dict[str, dict[str, Any]] | None = None) -> None:
        previous = self.__dict__.copy()
        try:
            self._load(source=source, personas=personas)
        except Exception as exc:
            self.__dict__.clear()
            self.__dict__.update(previous)
            if isinstance(exc, starlark.StarlarkError):
                raise _complaint(exc) from exc
            raise

    def _load(self, *, source: str | None = None, personas: dict[str, dict[str, Any]] | None = None) -> None:
        self.nodes = []
        self.edges = []
        self.name = None
        self.objective = None
        self.inputs = {}
        self.resources = {}
        self.tool_timeouts = {}
        self.sources = {}
        self.persona_templates = {}
        self._module = None
        if source is None:
            source = 'workflow("empty", "Empty")\nnode("n", "n", "work")\n'
        if not isinstance(source, str) or not source.strip() or len(source) > 65536:
            raise ValueError("workflow Starlark must contain at most 65536 characters")

        def workflow(name: str, objective: str) -> None:
            if self.name is not None:
                raise ValueError("workflow may only be declared once")
            if not isinstance(name, str) or not re.fullmatch(r"[a-z][a-z0-9_-]{0,63}", name):
                raise ValueError("invalid workflow name")
            if not isinstance(objective, str) or not 1 <= len(objective) <= 200:
                raise ValueError("invalid workflow objective")
            self.name = name
            self.objective = objective

        def node(node_id: str, label: str, kind: str) -> None:
            if (
                not isinstance(node_id, str)
                or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", node_id)
                or not isinstance(label, str)
                or not 1 <= len(label) <= 500
                or kind not in {"work", "dispatcher", "mailbox", "pool", "gate", "review", "source"}
            ):
                raise ValueError("invalid workflow node")
            if any(item["id"] == node_id for item in self.nodes):
                raise ValueError(f"duplicate workflow node: {node_id}")
            self.nodes.append({"id": node_id, "label": label, "kind": kind})

        def declare_source(source_id: str, kind: str, label: str, **options: Any) -> None:
            """Where this workflow's work comes from. It is a node of the graph, and
            its options are the whole configuration of the service that polls it."""
            if len(self.sources) >= 4:
                raise ValueError("a workflow declares at most four sources")
            node(source_id, label, "source")
            settings = validate_source(source_id, kind, options)
            self.sources[source_id] = {"kind": kind, "options": dict(options), "settings": settings}

        def edge(source: str, target: str, label: str, kind: str) -> None:
            if (
                not isinstance(source, str)
                or not isinstance(target, str)
                or not isinstance(label, str)
                or len(label) > 200
                or kind not in {"flow", "return", "review", "review_feedback"}
            ):
                raise ValueError("invalid workflow edge")
            self.edges.append({"source": source, "target": target, "label": label, "kind": kind})

        module = starlark.Module()
        module.add_callable("workflow", workflow)
        module.add_callable("node", node)
        module.add_callable("edge", edge)
        module.add_callable("source", declare_source)
        module.add_callable(
            "rebase_workflow",
            lambda automatic=True, sinbin_ledgers=None: {
                "automatic": automatic,
                "sinbin_ledgers": [] if sinbin_ledgers is None else sinbin_ledgers,
            },
        )

        def persona_template(role: str, template: str) -> None:
            """The packaged prompt this workflow's `role` persona starts from. Read when the
            job is made; after that the persona's own revisions are what run."""
            if role in self.persona_templates:
                raise ValueError(f"persona_template for {role} is declared twice")
            default_persona(role, template)
            self.persona_templates[role] = template

        module.add_callable("persona_template", persona_template)
        starlark.eval(
            module,
            starlark.parse("orchestration.star", source, dialect=STARLARK_DIALECT),
            STARLARK_GLOBALS,
        )
        self._module = module.freeze()
        hooks = _hooks(self._module)
        self.roles = tuple(sorted({role for entry in self.sources.values() for role in entry["settings"].roles}))
        required = set(self.roles)
        if personas is None:
            personas = {
                role: {"config": config, "template_source": template}
                for role in self.roles
                for config, template in [default_persona(role, self.persona_templates.get(role))]
            }
        if set(personas) != set(self.roles):
            raise ValueError("workflow must point to one bundle for each persona")
        self.actors = {
            role: validate_persona(role, personas[role]["config"], personas[role]["template_source"])
            for role in self.roles
        }
        self.templates = {role: personas[role]["template_source"] for role in self.roles}
        # A workflow whose sources start no agent has no role to give inputs or timeouts.
        if self.roles and self.sources and not {"input_manifest", "tool_timeout_policy"} <= hooks:
            raise ValueError("a workflow with a source declares input_manifest and tool_timeout_policy")
        if "input_manifest" in hooks:
            inputs = self._module.call("input_manifest")
            if (
                not isinstance(inputs, dict)
                or not required <= set(inputs) <= set(self.roles)
                or any(
                    not isinstance(names, list)
                    or len(names) > 32
                    or any(not isinstance(name, str) or not re.fullmatch(r"[a-z_][a-z0-9_]*", name) for name in names)
                    or len(set(names)) != len(names)
                    for names in inputs.values()
                )
            ):
                raise ValueError("invalid workflow input manifest")
            for role, names in inputs.items():
                referenced = meta.find_undeclared_variables(jinja2.Environment().parse(self.templates[role]))
                if not referenced <= set(names):
                    raise ValueError(
                        f"{role} template uses undeclared workflow inputs: {sorted(referenced - set(names))}"
                    )
            self.inputs = {role: tuple(names) for role, names in inputs.items()}
        if "resource_manifest" in hooks:
            resources = self._module.call("resource_manifest")
            if (
                not isinstance(resources, dict)
                or not required <= set(resources) <= set(self.roles)
                or any(
                    not isinstance(bindings, dict)
                    or len(bindings) > 8
                    or any(
                        not isinstance(name, str)
                        or not re.fullmatch(r"[a-z_][a-z0-9_]*", name)
                        or kind
                        not in {
                            "git_worktree",
                            "existing_worktree",
                            "private_directory",
                            "review_checkout",
                            "repair_checkout",
                        }
                        for name, kind in bindings.items()
                    )
                    for bindings in resources.values()
                )
            ):
                raise ValueError("invalid workflow resource manifest")
            for role, bindings in resources.items():
                kind = bindings.get("workspace")
                if kind is not None and kind != WORKSPACE_KINDS_BY_ROLE[role]:
                    raise ValueError(f"unsupported {role} workspace kind: {kind}")
            if any(resources.values()) and not {"resource_enter", "resource_exit"} <= hooks:
                raise ValueError("workflow resource hooks must declare enter and exit")
            self.resources = resources
        if "tool_timeout_policy" in hooks:
            policy = self._module.call("tool_timeout_policy")
            if (
                not isinstance(policy, dict)
                or not required <= set(policy) <= set(self.roles)
                or any(
                    not isinstance(values, dict)
                    or "default" not in values
                    or len(values) > 32
                    or any(
                        not isinstance(name, str)
                        or not re.fullmatch(r"[a-z][a-z0-9_]*", name)
                        or type(seconds) is not int
                        or not 1 <= seconds <= 86400
                        for name, seconds in values.items()
                    )
                    for values in policy.values()
                )
            ):
                raise ValueError("invalid workflow tool timeout policy")
            self.tool_timeouts = policy
        ids = {item["id"] for item in self.nodes}
        if (
            self.name is None
            or self.objective is None
            or not ids
            or any(e["source"] not in ids or e["target"] not in ids for e in self.edges)
        ):
            raise ValueError("invalid orchestration workflow")
        self.dot({"slots": 1, "occupied": 0, "running": 0, "unknown": 0})

    def resource_enter(self, role: str, name: str, inputs: dict[str, Any]) -> dict[str, Any]:
        if self._module is None or name not in self.resources.get(role, {}):
            raise ValueError("workflow resource is not declared")
        try:
            result = self._module.call("resource_enter", role, name, inputs)
        except starlark.StarlarkError as exc:
            raise _complaint(exc) from exc
        if not isinstance(result, dict) or result.get("kind") != self.resources[role][name]:
            raise ValueError("invalid resource enter operation")
        return result

    def resource_exit(self, role: str, name: str, lease: dict[str, Any]) -> dict[str, Any]:
        if self._module is None or name not in self.resources.get(role, {}):
            raise ValueError("workflow resource is not declared")
        try:
            result = self._module.call("resource_exit", role, name, lease)
        except starlark.StarlarkError as exc:
            raise _complaint(exc) from exc
        if not isinstance(result, dict) or result.get("kind") != self.resources[role][name]:
            raise ValueError("invalid resource exit operation")
        return result

    def dot(self, metrics: dict[str, Any]) -> str:
        if self.name is None:
            raise RuntimeError("orchestration workflow has not been loaded")
        # Graphviz owns node and edge placement. The config owns topology,
        # labels, and semantic kinds; campaign capacity and live counts are dynamic.
        lines = [
            "digraph workflow {",
            f'  graph [rankdir=TB, label={json.dumps(self.objective)}, labelloc=t, labeljust=c, fontsize=15, bgcolor="transparent", pad="0.22", nodesep="0.30", ranksep="0.38", splines="spline", fontname="sans-serif"];',
            '  node [shape=box, style="rounded,filled", fillcolor="#ffffff", color="#ca4f1f", penwidth=1.6, fontname="sans-serif", fontsize=12, margin="0.28,0.20"];',
            '  edge [color="#ca4f1f", fontcolor="#595959", penwidth=1.45, arrowsize=0.75, fontname="sans-serif", fontsize=9];',
        ]
        styles = {
            "dispatcher": 'color="#bf321c", penwidth=2.8',
            "mailbox": 'fillcolor="#f5f9ef", color="#777777"',
            "pool": 'fillcolor="#fff2d6", penwidth=2.2',
            "gate": 'color="#a9431b"',
            "source": 'shape=cylinder, fillcolor="#eef4fb", color="#4a6f9c"',
            "review": 'color="#777777", fontcolor="#595959", style="rounded,filled,dashed"',
        }
        for item in self.nodes:
            label = item["label"].format(**metrics)
            attrs = [f"label={json.dumps(label)}", f"class={json.dumps('node ' + item['kind'])}"]
            if item["kind"] in styles:
                attrs.append(styles[item["kind"]])
            lines.append(f"  {item['id']} [{', '.join(attrs)}];")
        for item in self.edges:
            attrs = [f"label={json.dumps(item['label'])}", f"class={json.dumps('edge ' + item['kind'])}"]
            if item["kind"] == "return":
                attrs.extend(['color="#777777"', 'fontcolor="#595959"', 'style="dashed"', "constraint=false"])
            elif item["kind"] == "review":
                attrs.extend(['color="#777777"', 'fontcolor="#595959"', 'style="dashed"'])
            elif item["kind"] == "review_feedback":
                attrs.extend(['color="#777777"', 'fontcolor="#595959"', 'style="dashed"', "constraint=false"])
            lines.append(f"  {item['source']} -> {item['target']} [{', '.join(attrs)}];")
        lines.append("}")
        return "\n".join(lines)

    def render_svg(self, metrics: dict[str, Any]) -> str | None:
        executable = shutil.which("dot")
        if executable is None:
            return None
        try:
            result = subprocess.run(
                [executable, "-Tsvg"], input=self.dot(metrics), capture_output=True, text=True, timeout=10, check=False
            )
        except (OSError, subprocess.TimeoutExpired):
            return None
        if result.returncode != 0 or "<svg" not in result.stdout:
            return None
        return result.stdout[result.stdout.index("<svg") :]

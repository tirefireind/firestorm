"""A prime sees itself in the mirror: its self-graph and a contract for each minion it is made of, from
the instance's applied bundle, on starting, on resuming and whenever it looks."""

from __future__ import annotations

import asyncio
import json
import shutil
from pathlib import Path
from xml.etree import ElementTree

from starlette.requests import Request

from firestorm import app as app_module
from firestorm.bundles.manifest import build_stormfile, install
from firestorm.bundles.mirror import mirror, mirror_text, self_graph
from firestorm.watch import commands

FIXTURE = Path(__file__).parent / "fixtures" / "stormfile" / "contact_light"
SECRETS = {"FIRESTORM_AUTHOR_TOKEN": "a", "FIRESTORM_REVIEWER_TOKEN": "r", "FIRESTORM_MIDDEN_TOKEN": "m"}


def applied(instance: Path, tmp_path: Path) -> None:
    """The Contact Light bundle, applied to an instance; sv-no-sim-godot is a storm invoked from its prime."""
    project = tmp_path / "stormfile"
    shutil.copytree(FIXTURE, project, copy_function=shutil.copyfile)
    stormfile = project / "Stormfile"
    install(build_stormfile(stormfile), instance, environ=SECRETS, read_1password=lambda _: True)


def test_a_prime_sees_itself_and_what_each_of_its_minions_does(tmp_path: Path) -> None:
    instance = tmp_path / "instance"
    repo = ("https://git.tirefireind.us", "contact-light/source")
    assert mirror(instance, "sv-no-sim-godot", repository=repo, invoke=True) is None  # nothing applied: no mirror
    applied(instance, tmp_path)
    seen = mirror(instance, "sv-no-sim-godot", repository=repo, invoke=True)
    assert seen["ascii"].startswith("prime sv-no-sim-godot (from cl-prime)")
    assert seen["dot"].startswith("digraph firestorm {")
    [tasks, review, rebase] = seen["contracts"]
    assert tasks == (
        "cl-tasks (mend_minion) is started by your spawn_task. It owns the branches "
        "arrdem/sv-no-sim-godot-<item>-<slug>. It leases the pull request during follow-ups and releases orphaned "
        "wip labels on owned pulls. It calls cl-rebase on a conflict, asks cl-review for a review on each push, and "
        "merges into your working branch when a reviewer approves its head "
        "and CI there is green, forgiven failures included."
    )
    assert review.startswith("cl-review (review_minion) reviews eligible pull requests after 5m of quiet")
    assert "It is started by a timer every 5m and a webhook on pull_request, pull_request_review" in review
    assert rebase.startswith(
        "cl-rebase (rebase_minion) rebases a conflicted pull request with Git and the ledger "
        "rules for tools/godot/stepping/stepping.sinbin"
    )
    text = mirror_text(seen)
    assert text.startswith("You, in the mirror (bundle sha256:")
    assert "- Never add or remove a hold label on any pull request: Firestorm manages holds for your tasks." in text
    # A minion is no prime, and a job the bundle does not declare has no mirror; any prime storm is one
    # invoked from the template.
    assert mirror(instance, "cl-mend") is None and mirror(instance, "cl-elsewhere") is None
    assert mirror(instance, "sv-elsewhere", repository=repo, invoke=True)["ascii"].startswith(
        "prime sv-elsewhere (from cl-prime)"
    )


def test_every_applied_target_draws_its_self_graph_for_the_console(tmp_path: Path) -> None:
    """The console draws any job an applied bundle names, a prime or a minion: its graph as an SVG, its
    contracts, the actor bundles it runs and its declaration."""

    instance = tmp_path / "instance"
    repo = ("https://git.tirefireind.us", "contact-light/source")
    assert self_graph(instance, "cl-review") is None
    applied(instance, tmp_path)
    review = self_graph(instance, "cl-review")
    # Drawn by Graphviz where it is installed, as on the release host; without it the console shows the text.
    drawn = shutil.which("dot") is not None
    assert review["rule"] == "review_minion" and (review["svg"].startswith("<svg") if drawn else review["svg"] is None)
    assert review["contracts"][0].startswith("cl-review (review_minion) reviews eligible pull requests")
    assert "critic" in review["actors"]
    assert review["target"]["name"] == "cl-review"
    assert review["nodes"]["trigger:cl-review"]["scope"] == "trigger:cl-review"
    assert any(node["kind"] == "policy" for node in review["nodes"].values())
    if drawn:
        svg = ElementTree.fromstring(review["svg"])
        groups = svg.findall(".//{*}g[@class='node']")
        assert {group.find("{*}title").text for group in groups} == set(review["nodes"])
    prime = self_graph(instance, "sv-no-sim-godot", repository=repo, invoke=True)
    assert prime["rule"] == "prime" and "cl-tasks" in prime["dot"]
    assert not drawn or "cl-tasks" in prime["svg"].replace("&#45;", "-")  # Graphviz escapes hyphens
    seen = mirror(instance, "sv-no-sim-godot", repository=repo, invoke=True)
    assert prime["contracts"] == seen["contracts"]
    assert prime["analysis"] == seen["analysis"]
    assert prime["analysis"]["manifest_id"] == prime["manifest_id"]
    assert prime["analysis"]["targets"]["sv-no-sim-godot"]["invoked_from"] == "cl-prime"
    assert "cl-mend" not in prime["analysis"]["targets"]


def test_the_workflow_page_draws_the_applied_graph(tmp_path: Path, monkeypatch) -> None:

    monkeypatch.setenv("FIRESTORM_STATE", str(tmp_path / "state.sqlite3"))
    monkeypatch.setenv("FIRESTORM_INSTANCE_ROOT", str(tmp_path))
    runtime = app_module.Runtime()
    monkeypatch.setattr(app_module, "runtime", runtime, raising=False)
    commands.create_supervisor(
        runtime.store,
        name="no-sim-godot",
        title="No simulation in Godot",
        goal="g",
        mode="summit",
        project={
            "name": "contact-light/source",
            "forge": "https://git.tirefireind.us",
            "clone": "ssh://forgejo@git.tirefireind.us/contact-light/source.git",
            "trusted_ref": "trunk",
        },
    )

    def page(path: str, view, **params) -> str:
        return asyncio.run(
            view(
                Request(
                    {
                        "type": "http",
                        "method": "GET",
                        "scheme": "http",
                        "path": path,
                        "query_string": b"",
                        "headers": [],
                        "path_params": {"job_id": "sv-no-sim-godot", **params},
                    }
                )
            )
        ).body.decode()

    try:
        before = page("/jobs/sv-no-sim-godot/workflow", app_module.workflow_view)
        assert "from the applied bundle" not in before and 'id="graph-editor"' not in before
        applied(runtime.driver_path.parent, tmp_path)
        workflow = page("/jobs/sv-no-sim-godot/workflow", app_module.workflow_view)
        assert 'id="graph-editor"' not in workflow and "Persona pointers" not in workflow
        settings = page("/jobs/sv-no-sim-godot/settings", app_module.job_settings_view)
        assert "Edit graph Starlark" not in settings and "/personas/mender/bundle" not in settings
        graph = workflow.split('class="self-graph"')[1]
        drawing = "<svg" if shutil.which("dot") else "prime sv-no-sim-godot"
        assert drawing in graph and "cl-tasks (mend_minion) is started by your spawn_task" in graph
        overview = page("/jobs/sv-no-sim-godot", app_module.job_view).split('class="self-graph"')[1]
        assert drawing in overview
        for details in (graph, overview):
            assert 'data-job-id="sv-no-sim-godot" data-events-url="/api/events"' in details
            assert 'id="drawer"' in details and 'aria-controls="drawer"' in details
            assert 'id="graph-node-inspector"' not in details
            assert 'src="/app/graph_inspector.js"' in details
            metadata = json.loads(details.split("data-graph-metadata>", 1)[1].split("</script>", 1)[0])
            assert metadata["nodes"]["cl-tasks"]["scope"] == "actor:mend"
            assert {node for edge in metadata["edges"] for node in (edge["from"], edge["to"])} <= metadata[
                "nodes"
            ].keys()
        runtime.store.register_bundle_job(
            "cl-review",
            "Review watch",
            "forgejo:contact-light/source",
            project="contact-light/source",
            forge="https://git.tirefireind.us",
        )
        standing = page("/jobs/cl-review", app_module.job_view, job_id="cl-review")
        assert 'data-job-id="cl-review" data-events-url="/api/events"' in standing
    finally:
        runtime.store.db.close()

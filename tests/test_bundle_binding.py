"""A job runs as the instance's applied bundle declares it. A standing minion job is the target of its own
name; a prime storm is invoked from the bundle's prime template, named, titled and branching as itself,
with the minions it has attached. Its agents take their model, limits, prompt and mounts from the bundle,
and a revision of an actor bundle reaches the next agent it starts."""

from __future__ import annotations

import asyncio
import json
import shutil
from dataclasses import replace
from datetime import timedelta
from pathlib import Path

import pytest
from test_supervise import WORKING, Rig
from watch_rig import NOW, pull

from firestorm.bundles import editing
from firestorm.bundles.actions import for_job
from firestorm.bundles.binding import resolve
from firestorm.bundles.editing import revise_actor
from firestorm.bundles.manifest import BundleError, build_stormfile, install
from firestorm.bundles.mirror import mirror, mirror_text, self_graph
from firestorm.driver.main import _register_applied_jobs, _source_jobs
from firestorm.watch import commands
from firestorm.watch.forgejo import ForgejoError
from firestorm.watch.service import WatchService

FIXTURE = Path(__file__).parent / "fixtures" / "stormfile" / "contact_light"
SECRETS = {
    "FIRESTORM_AUTHOR_TOKEN": "a",
    "FIRESTORM_REVIEWER_TOKEN": "r",
    "FIRESTORM_MIDDEN_TOKEN": "m",
    "FIRESTORM_TEST_ACTOR_SECRET": "test-only",
}


#: A library of the project's own actions, which its prime template declares beside every prime's.
OWN_ACTIONS = """
def retire_pull_impl(ctx, pr, reason):
    ctx.pulls.edit(pr = pr, body = "Retired: " + reason)
    ctx.pulls.close(pr = pr, reason = reason)

def open_working_branch_impl(ctx, branch):
    ctx.branches.create(branch = branch)

OWN = [
    storm.action(storm.function(":actions.star", "retire_pull_impl"), name = "retire_pull", doc = "Close a pull request with a note saying why.",
           args = {"pr": attr.int(mandatory = True, min = 1, doc = "the pull request"),
                   "reason": attr.string(mandatory = True, max_len = 80, doc = "why it is retired")}),
    storm.action(storm.function(":actions.star", "open_working_branch_impl"), name = "open_working_branch", doc = "Cut the storm's working branch.",
           args = {"branch": attr.string(mandatory = True, doc = "the branch")}),
]
"""
PRIME_MOUNTS = "    mounts = [BOOK, CHIT],\n    allocation"


def apply(
    instance: Path,
    tmp_path: Path,
    implementer: str | None = None,
    actions: str | None = None,
    skills: str | None = None,
) -> None:
    """The Contact Light bundle applied to `instance`; with `implementer`, its tasks' prompt is the project's own;
    with `actions`, a library whose OWN actions its prime template declares."""
    project = tmp_path / "stormfile"
    shutil.copytree(FIXTURE, project, copy_function=shutil.copyfile, dirs_exist_ok=True)
    stormfile = project / "Stormfile"
    stormfile.write_text(
        stormfile.read_text().replace(
            'storm.onepassword("op://vault/item/field")',
            'storm.env_secret("FIRESTORM_TEST_ACTOR_SECRET")',
        )
    )
    if implementer is not None:
        (project / "prompts").mkdir(exist_ok=True)
        (project / "prompts" / "implementer.md.j2").write_text(implementer)
    if skills is not None:
        stormfile = project / "Stormfile"
        template = '    template = PromptRef("prompts/implementer.md.j2"),'
        assert stormfile.read_text().count(template) == 1
        stormfile.write_text(stormfile.read_text().replace(template, f"{template}\n    skills = {skills},"))
    if actions is not None:
        (project / "actions.star").write_text(actions)
        text = (project / "Stormfile").read_text()
        assert text.count(PRIME_MOUNTS) == 1
        text = text.replace(PRIME_MOUNTS, "    mounts = [BOOK, CHIT],\n    actions = OWN,\n    allocation")
        (project / "Stormfile").write_text('load(":actions.star", "OWN")\n' + text)
    install(
        build_stormfile(project / "Stormfile"),
        instance,
        environ=SECRETS,
        read_1password=lambda _: True,
    )


def test_a_prime_storm_is_the_template_invoked_as_itself(tmp_path: Path) -> None:
    instance = tmp_path / "instance"
    apply(instance, tmp_path)
    seen = mirror(instance, "sv-no-sim-godot", title="No simulation in Godot", minions=("mend", "rebase"), invoke=True)
    assert seen["ascii"].startswith("prime sv-no-sim-godot (from cl-prime): No simulation in Godot")
    [tasks, review, rebase] = seen["contracts"]
    assert "It owns the branches arrdem/sv-no-sim-godot-<item>-<slug>." in tasks
    assert rebase.startswith("cl-rebase (rebase_minion)")
    # Another storm from the same template is itself, and a storm without the rebase minion does not reach it.
    other = mirror(instance, "sv-procgen", title="Procgen content", minions=("mend",), invoke=True)
    assert other["ascii"].startswith("prime sv-procgen (from cl-prime): Procgen content")
    assert [line.split(" ")[0] for line in other["contracts"]] == ["cl-tasks", "cl-review"]
    assert "arrdem/sv-procgen-<item>-<slug>" in other["contracts"][0]
    # A standing minion is its own target; a job no bundle declares has none.
    assert self_graph(instance, "cl-review")["rule"] == "review_minion"
    assert mirror(instance, "cl-review") is None and self_graph(instance, "cl-elsewhere") is None


def test_review_workflow_fans_out_resumes_and_routes_the_next_patch(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    project = tmp_path / "workflow_bundle"
    shutil.copytree(FIXTURE, project, copy_function=shutil.copyfile)
    stormfile = project / "Stormfile"
    text = (
        stormfile.read_text()
        .replace(
            "cl_review = review_minion(",
            """
integration = storm.actor(
    name = "integration-reviewer",
    role = "critic",
    model = storm.model("openai/gpt-6.1-sol", tier = "workhorse"),
    template = storm.prompt("prompts/review_report.md.j2"),
)
schema = storm.actor(
    name = "schema-reviewer",
    role = "schema-specialist",
    model = storm.model("openai/gpt-6.1-sol", tier = "workhorse"),
    template = storm.prompt("reviewers/schema.md.j2"),
)
cl_review = review_minion(
    workflow = storm.function("//projects/firestorm/defs:review.star", "review_workflow"),
    workflow_options = struct(
        reviewers = [
            struct(
                name = "integration", actor = integration, globs = ["src/**"],
                instructions = "Trace cross-component changes.",
            ),
            struct(
                name = "schema", actor = schema, globs = ["**/*.sql"],
                deadline = duration.minutes(2), retry = struct(attempts = 2, initial = duration.minutes(1)),
            ),
            struct(name = "frontend", actor = integration, globs = ["ui/**"]),
        ],
    ),
""",
        )
        .replace("quiet = duration.minutes(5)", "quiet = duration.minutes(0)")
    )
    stormfile.write_text(text)
    template = project / "reviewers" / "schema.md.j2"
    template.parent.mkdir()
    template.write_text("Review PR {{ pr }} at {{ head_sha }} for schema compatibility.")
    install(build_stormfile(stormfile), tmp_path, environ=SECRETS, read_1password=lambda _: True)
    template.write_text("This resource changed after the bundle was built.")
    job = rig.web.create_source_job("review", instance_root=tmp_path)["job_id"]
    candidate = pull(31, head_repo="contact-light/source", base_repo="contact-light/source")
    rig.forgejo.pulls[candidate.number] = candidate
    rig.forgejo.login = "claude-reviewer"
    original_head = candidate.head_sha
    incremental_head, uncovered_head, retry_head, invalid_head = [value * 40 for value in ("9", "8", "7", "6")]

    def patch(old, new):
        if (old, new) == (original_head, incremental_head):
            paths = ["src/fix.py"]
        elif new == uncovered_head:
            paths = ["docs/guide.md"]
        elif new == retry_head:
            paths = ["schema.sql"]
        else:
            paths = ["schema.sql", "src/fix.py"]
        return {"from_sha": old, "to_sha": new, "files": [{"path": path, "status": "M"} for path in paths], "text": ""}

    rig.checkout.patch = patch

    def service():
        return WatchService(
            job,
            store=rig.dispatch.watches,
            web_store=rig.web,
            manager=rig.runners,
            instance_root=tmp_path,
            environ=SECRETS,
            forge=lambda _config, _token: rig.forgejo,
            checkout=lambda _config, _root: rig.checkout,
            driver=rig.runners.driver,
            messenger=rig.runners.messenger,
            runner_ready_timeout=1,
        )

    def tick(watch, seconds, *, trigger=True):
        if trigger:
            rig.web.submit_watch_trigger(job, source="test")
        snapshot = asyncio.run(watch.run_once(now=NOW + timedelta(seconds=seconds)))
        assert snapshot["sweep"]["error"] is None, snapshot
        if not trigger:
            assert snapshot["sweep"]["reason"] == "flow_replay"

    def report(activation, candidate, findings=None):
        rig.web.record_pr_review(
            command_id=f"report:{activation}",
            activation_id=activation,
            pr=candidate.number,
            head_sha=candidate.head_sha,
            verdict="no_verdict",
            body="Report.",
            summary="Report.",
            checks=[],
            report={"schema_version": 1, "findings": findings} if findings is not None else None,
        )

    watch = service()
    tick(watch, 0)
    launches = rig.runners.launched
    assert len(launches) == 2, rig.dispatch.watches.status(job)
    [first, second] = [launch["activation_id"] for launch in launches]
    prompts = [rig.runners.prompts[activation] for activation in (first, second)]
    assert any("Trace cross-component changes." in prompt for prompt in prompts)
    assert any("for schema compatibility." in prompt for prompt in prompts)
    assert all("This resource changed" not in prompt for prompt in prompts)
    assert all("firestorm_submit_review" in prompt for prompt in prompts)
    assert {launch["role"] for launch in launches} == {"critic"}
    original_run = watch.work.workflows.run(candidate)
    assert original_run.flow_key == f"31@{original_head}"
    assert original_run.supersession_group == "31"
    finding = {
        "severity": "P2",
        "path": "schema.sql",
        "start_line": 1,
        "end_line": 2,
        "title": "Missing validation",
        "evidence": "Old rows omit that value.",
    }
    report(first, candidate, [finding])
    old_base = candidate.base_sha
    candidate = replace(candidate, base_sha="b" * 40)
    rig.forgejo.pulls[candidate.number] = candidate
    rig.checkout.descends.add((old_base, candidate.base_sha))
    before_local = rig.checkout.local_pull
    base_checks = []

    def observe_base(head, base):
        base_checks.append((head, base))
        return before_local(head, base)

    rig.checkout.local_pull = observe_base
    tick(watch, 6, trigger=False)
    assert not rig.forgejo.posted
    assert watch.work.workflows.run(candidate).id == original_run.id
    assert len(launches) == 2
    assert base_checks == [(candidate.head_sha, candidate.base_sha)]
    rig.checkout.local_pull = before_local
    watch = service()
    report(second, candidate, [finding])
    post_review = rig.forgejo.post_review

    def lose_reply(*args, **kwargs):
        post_review(*args, **kwargs)
        raise ForgejoError("connection lost after the forge recorded the review")

    rig.forgejo.post_review = lose_reply
    tick(watch, 12, trigger=False)
    assert watch.work.workflows.run(candidate).state == "running"
    rig.forgejo.post_review = post_review
    watch = service()
    tick(watch, 18)
    assert watch.work.workflows.run(candidate).state == "posted"
    [published] = rig.forgejo.posted
    assert published["body"].count("Missing validation") == 1
    assert "(integration, schema)" in published["body"]
    assert len(launches) == 2

    candidate = replace(candidate, head_sha=incremental_head)
    rig.forgejo.pulls[candidate.number] = candidate
    rig.checkout.descends.add((original_head, candidate.head_sha))
    tick(watch, 30)
    assert len(launches) == 3
    newest = launches[-1]["activation_id"]
    assert "schema.sql" not in rig.runners.prompts[newest]
    report(newest, candidate, [])
    tick(watch, 36)
    assert len(rig.forgejo.posted) == 2
    assert rig.forgejo.posted[-1]["body"].count("Missing validation") == 1

    candidate = replace(candidate, head_sha=uncovered_head)
    rig.forgejo.pulls[candidate.number] = candidate
    rig.checkout.descends.add((incremental_head, uncovered_head))
    tick(watch, 42)
    uncovered = watch.work.workflows.run(candidate)
    assert uncovered.state == "no_verdict"
    assert "No reviewer matched the new changes" in json.loads(uncovered.result_json)["body"]
    assert len(launches) == 3 and len(rig.forgejo.posted) == 2

    candidate = replace(candidate, head_sha=retry_head)
    rig.forgejo.pulls[candidate.number] = candidate
    tick(watch, 60)
    assert len(launches) == 4
    stale_run = watch.work.workflows.run(candidate)
    stale_activation = launches[-1]["activation_id"]
    candidate = replace(candidate, base_sha="c" * 40)
    rig.forgejo.pulls[candidate.number] = candidate
    tick(watch, 66)
    assert rig.dispatch.watches.q.workflow_run_by_id(id=stale_run.id).state == "stale"
    assert rig.dispatch.watches.case(stale_activation).state == "stale"
    assert len(launches) == 5
    retry_run = watch.work.workflows.run(candidate)
    assert retry_run.id != stale_run.id

    report(launches[-1]["activation_id"], candidate)
    tick(watch, 71, trigger=False)
    tick(watch, 130, trigger=False)
    assert len(launches) == 5
    watch = service()
    tick(watch, 131, trigger=False)
    assert len(launches) == 6
    retried = launches[-1]
    assert retried["model_config"]["budget"]["max_elapsed_seconds"] == 55
    tick(watch, 186, trigger=False)
    assert rig.dispatch.watches.case(retried["activation_id"]).state == "expired"
    expired = watch.work.workflows.run(candidate)
    assert expired.state == "no_verdict"
    assert json.loads(expired.result_json)["coverage"] == [
        {"reviewer": "schema", "state": "expired", "limitations": []},
    ]
    assert len(launches) == 6 and len(rig.forgejo.posted) == 2

    candidate = replace(candidate, head_sha=incremental_head)
    rig.forgejo.pulls[candidate.number] = candidate
    tick(watch, 190)
    assert len(launches) == 8
    assert watch.work.workflows.run(candidate).state == "running"
    assert "schema.sql" in rig.runners.prompts[launches[-2]["activation_id"]]

    template.write_text("Review {{ pr }}.")
    (project / "invalid.star").write_text('def invalid(ctx): ctx.actions.await_all(["unknown-future"])\n')
    stormfile.write_text(
        text.replace('//projects/firestorm/defs:review.star", "review_workflow', ':invalid.star", "invalid')
    )
    install(build_stormfile(stormfile), tmp_path, environ=SECRETS, read_1password=lambda _: True)
    candidate = replace(candidate, head_sha=invalid_head)
    rig.forgejo.pulls[candidate.number] = candidate
    tick(watch, 192)
    failed = watch.work.workflows.run(candidate)
    assert failed.state == "failed"
    assert "await_all requires futures from spawn_actor" in json.loads(failed.result_json)["error"]
    tick(watch, 198)
    assert watch.work.workflows.run(candidate) == failed
    assert len(launches) == 8 and len(rig.forgejo.posted) == 2


    (project / "invalid.star").write_text("def invalid(ctx): ctx.actions.done(ctx.item.number)\n")
    corrected = build_stormfile(stormfile)
    install(corrected, tmp_path, environ=SECRETS, read_1password=lambda _: True)
    update = asyncio.run(watch.run_once(now=NOW + timedelta(seconds=199)))
    assert update["sweep"]["reason"] == "bundle_changed"
    recovered = watch.work.workflows.run(candidate)
    assert recovered.id != failed.id
    assert (recovered.state, recovered.manifest_id, recovered.head_sha) == (
        "done", corrected.manifest_id, failed.head_sha
    )
    prior = rig.dispatch.watches.q.workflow_run_by_id(id=failed.id)
    assert prior.state == "stale" and prior.result_json == failed.result_json


def test_a_conversation_model_reaches_the_project_bound_interactive_runner(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    instance = rig.runners.root
    apply(instance, tmp_path)
    selected = {"provider": "openrouter", "model": "google/gemini-4-carbon", "thinking": "xhigh"}
    created = commands.create_agent(
        rig.web,
        task="Find the adapter owner.",
        mode="implementer",
        instance_root=instance,
        chat_model=selected,
    )
    assert created["kind"] == "conversation"
    assert rig.web.storm_configuration(created["job_id"]) is None
    rig.tick(0, service=rig.make(created["job_id"]))
    [launch] = rig.runners.launched
    assert {key: launch["model_config"][key] for key in selected} == selected
    assert launch["model_config"]["parameters"] == {}
    assert "max_elapsed_seconds" not in launch["model_config"]["budget"]
    assert launch["forge_file"]


def test_a_live_storm_binds_its_agents_from_the_applied_bundle_and_its_revisions(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    head = rig.start()
    rig.ask(head, "create_branch", branch=WORKING)
    rig.tick(5)
    skill = Path("tools/ownership/SKILL.md")
    apply(
        rig.runners.root,
        tmp_path,
        implementer="The project's own implementer prompt.\n",
        skills=f'[SkillRef(REPO, "{skill}")]',
    )
    rig.ask(head, "spawn_task", title="Task", brief="b", base=WORKING)
    rebound = rig.tick(60)
    assert not rebound.get("fault"), rebound
    workers = [launch for launch in rig.runners.launched if launch["role"] == "mender"]
    assert len(workers) == 1, [row["reason"] for row in rebound.get("admission_failed", ())]
    [launch] = workers
    assert json.loads(launch["forge_file"].read_text())["secrets"] == {"EMB_TOKEN": "test-only"}
    actor_packet = rig.dispatch.watches.packet(launch["activation_id"])["actor"]
    assert actor_packet["secret_env"]["EMB_TOKEN"] == "<SECRET:env:FIRESTORM_TEST_ACTOR_SECRET>"

    assert rig.runners.prompts[launch["activation_id"]].endswith("The project's own implementer prompt.")
    assert launch["skill_paths"] == (skill,)
    assert (launch["model_config"]["provider"], launch["model_config"]["model"]) == ("openai", "gpt-6.1-sol")
    assert launch["model_config"]["budget"] == {"max_elapsed_seconds": 21600}
    assert {str(path) for path in launch["readable_paths"]} >= {"/home/user/Documents/hobby/contact-light/docs"}
    # A revision of the actor bundle reaches the next task the storm starts.
    revise_actor(
        rig.runners.root,
        flowset="contact-light",
        target="cl-tasks",
        note="Sharper.",
        template_source="A revised implementer prompt.\n",
    )
    rig.ask(head, "spawn_task", title="Another", brief="b", base=WORKING)
    rig.tick(120)
    second = [launch for launch in rig.runners.launched if launch["role"] == "mender"][-1]
    assert rig.runners.prompts[second["activation_id"]].endswith("A revised implementer prompt.")


def test_capacity_for_the_dispatcher_and_admission_comes_from_the_applied_invocation(tmp_path: Path) -> None:

    rig = Rig(tmp_path)
    instance = rig.runners.root
    apply(instance, tmp_path)
    first = editing.applied(instance)[0]["manifest_id"]
    revised = editing.revise_capacity(
        instance,
        flowset="contact-light",
        target="sv-netauth",
        slots=20,
        max_open=20,
        allocation={"tokens": 21, "implementer": 20, "finisher": 20, "prime": 1},
        note="Move live capacity to the Stormfile",
        expected_manifest_id=first,
    )
    rig.start()
    config = rig.service.config
    assert config.slots == config.policy.max_open_pull_requests == 20
    assert config.allocation.tokens == 21
    assert config.allocation.limits == {"implementer": 20, "finisher": 20, "supervisor": 1}
    assert commands.job_settings(rig.web, "sv-netauth", instance_root=instance).allocation == config.allocation
    another = resolve(instance, "sv-other", invoke=True)
    tasks = another.target["attr"]["minion_ref"]["ref"]
    assert another.targets[tasks]["attr"]["slots"] == 6
    assert another.target["attr"]["allocation"]["tokens"] == 16
    reviewed = editing.revise_capacity(
        instance,
        flowset="contact-light",
        target="cl-review",
        slots=20,
        note="Use the available review quota",
        expected_manifest_id=revised.manifest_id,
    )
    assert resolve(instance, "cl-review").target["attr"]["slots"] == 20
    assert editing.bundle(instance, reviewed.manifest_id).manifest["revisions"][-1]["target"] == "cl-review"
    with pytest.raises(BundleError, match="applied bundle changed"):
        editing.revise_capacity(
            instance, flowset="contact-light", target="cl-review", slots=1, note="Stale", expected_manifest_id=first
        )


def test_an_applied_storm_operates_without_reading_retired_graph_records(tmp_path: Path, monkeypatch) -> None:
    rig = Rig(tmp_path)
    apply(rig.runners.root, tmp_path)
    head = rig.start()

    def retired(*_args, **_kwargs):
        raise AssertionError("an active Stormfile job read a retired graph record")

    for name in ("graph_bundle", "current_graph_bundle", "add_graph_bundle"):
        monkeypatch.setattr(rig.web, name, retired)

    assert commands.set_job_subgoals(rig.web, "sv-netauth", ["Use the moving branch."], note="Director update")
    assert commands.job_settings(rig.web, "sv-netauth", instance_root=rig.runners.root).subgoals == (
        "Use the moving branch.",
    )
    rig.ask(head, "spawn_task", title="Make a change", brief="Move the relevant row.", base="trunk")
    result = rig.tick(60)
    assert not result["sweep"]["error"], result
    mender = next(launch["activation_id"] for launch in rig.runners.launched if launch["role"] == "mender")
    packet = rig.dispatch.watches.packet(mender)
    assert packet["actor"]["manifest_id"].startswith("sha256:")
    assert "Use the moving branch." in rig.runners.prompts[mender]


def test_new_applied_jobs_store_settings_without_creating_graph_bundles(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    apply(rig.runners.root, tmp_path)
    made = commands.create_supervisor(
        rig.web, name="new-goal", title="Use Stormfile", goal="Carry the plan.", instance_root=rig.runners.root
    )
    job_id = made["job_id"]
    assert rig.web.graph_bundle(job_id) is None
    assert commands.job_goal(rig.web, job_id) == "Carry the plan."
    service = rig.make(job_id)
    assert not rig.tick(60, service=service)["sweep"]["error"]
    reviewer = rig.web.create_source_job("review", instance_root=rig.runners.root)["job_id"]
    assert rig.web.graph_bundle(reviewer) is None
    assert commands.job_settings(rig.web, reviewer, instance_root=rig.runners.root).slots == 3


def test_a_storm_template_declares_its_own_actions_over_the_same_bindings(tmp_path: Path) -> None:
    instance = tmp_path / "instance"
    apply(instance, tmp_path, actions=OWN_ACTIONS)
    actions = for_job(instance, "sv-procgen", invoke=True)
    assert {"retire_pull", "open_working_branch", "spawn_task", "close_pull"} <= set(actions.manifest)
    assert actions.manifest["retire_pull"]["args"]["reason"]["max_len"] == 80
    assert actions.effects("retire_pull", {"pr": 9, "reason": "dup"}) == [
        ("pulls.edit", {"pr": 9, "body": "Retired: dup"}),
        ("pulls.close", {"pr": 9, "reason": "dup"}),
    ]
    with pytest.raises(ValueError, match="retire_pull: pr is not a valid int"):
        actions.check("retire_pull", {"pr": 0, "reason": "dup"})
    # A standing minion is not the template, and a job no bundle declares has only every prime's.
    assert "retire_pull" not in for_job(instance, "cl-review").manifest
    assert "retire_pull" not in for_job(instance, "cl-elsewhere").manifest
    # The storm sees its own actions, and what each takes, in its mirror and on its graph.
    text = mirror_text(mirror(instance, "sv-procgen", title="Procgen", minions=("mend",), invoke=True))
    assert (
        "- retire_pull(pr: int >= 1, the pull request; reason: string <= 80 chars, why it is retired): "
        "Close a pull request with a note saying why."
    ) in text
    assert [entry["name"] for entry in self_graph(instance, "sv-procgen", invoke=True)["actions"]] == [
        "open_working_branch",
        "retire_pull",
    ]


def test_an_action_no_dispatcher_could_load_is_refused_when_the_stormfile_is_built(tmp_path: Path) -> None:
    with pytest.raises(BundleError, match="expected a module label and public Starlark symbol"):
        apply(tmp_path / "instance", tmp_path, actions=OWN_ACTIONS.replace("retire_pull_impl", "_retire_pull_impl"))
    with pytest.raises(BundleError, match="cl-prime: its action close_pull is one every prime already has"):
        apply(
            tmp_path / "instance", tmp_path, actions=OWN_ACTIONS.replace('name = "retire_pull"', 'name = "close_pull"')
        )


def test_a_live_storm_carries_out_its_own_actions_and_its_head_is_given_them(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    apply(rig.runners.root, tmp_path, actions=OWN_ACTIONS)
    head = rig.start()
    [launch] = [launch for launch in rig.runners.launched if launch["role"] == "supervisor"]
    given = json.loads(Path(launch["actions_manifest"]).read_text())["actions"]
    assert {"retire_pull", "open_working_branch", "spawn_task"} <= set(given)
    rig.settle(head)
    rig.ask(head, "open_working_branch", branch=WORKING)
    rig.tick(60)
    assert WORKING in rig.forgejo.branches
    assert f"created {WORKING} from the forge's trunk" in rig.told(head)


def test_interactive_implementer_uses_the_project_actor_and_waits_for_the_director(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    apply(rig.runners.root, tmp_path)
    job = commands.create_agent(rig.web, task="Implement the adapter with me.", mode="implementer")["job_id"]
    service = rig.make(job)
    tick = rig.tick(0, service=service)
    assert not tick["sweep"]["error"], tick
    assert len(rig.runners.launched) == 1, tick
    [launch] = rig.runners.launched
    assert launch["role"] == "implementer"
    assert launch["model_config"]["model"] == "gpt-6.1-sol"
    assert {str(path) for path in launch["readable_paths"]} >= {
        "/home/user/Documents/hobby/contact-light/docs",
        "/home/user/Documents/hobby/contact-light/chit",
    }
    assert launch["forge_file"].is_file()
    assert not launch.get("ship_when_green") and not launch.get("actions_manifest")
    head = launch["activation_id"]
    assert "Implement the adapter with me." in rig.runners.prompts[head]
    assert "arrdem/" + job + "-work" in rig.runners.prompts[head]
    rig.settle(head)
    rig.tick(600, service=service)
    assert len(rig.runners.launched) == 1 and not rig.told(head)
    assert not rig.web.continuation_commands(head)
    commands.close_implementer(rig.web, job, head)
    rig.tick(700, service=service)
    rig.tick(800, service=service)
    assert rig.web.job(job)["state"] == "done"
    assert rig.web.session(head)["status"] == "archived"
    assert head not in rig.runners.summaries and len(rig.runners.launched) == 1
    assert launch["cwd"].is_dir()


@pytest.mark.parametrize("mode", ["classical", "staged", "undeclared_actor"])
def test_primitive_pull_flow_starts_from_the_applied_trigger(tmp_path: Path, mode: str) -> None:
    rig = Rig(tmp_path)
    project = tmp_path / "primitive"
    project.mkdir()
    (project / "review.md.j2").write_text("Wave {{ wave }} for pull request {{ pr }}.")
    (project / "flow.star").write_text("""
def inspect_pull(ctx):
    states = []
    if ctx.attr.mode == "undeclared_actor":
        actor = dict(ctx.attr.worker, role = "undeclared_persona")
        unregistered = ctx.actions.spawn_actor("unknown", actor, deadline = duration.minutes(2))
        ctx.actions.await_all([unregistered])
    if ctx.attr.mode == "staged":
        first = ctx.actions.spawn_actor(
            "first", ctx.attr.worker, inputs = {"wave": 1}, deadline = duration.minutes(2),
        )
        [initial] = ctx.actions.await_all([first])
        second = ctx.actions.spawn_actor(
            "second", ctx.attr.worker, inputs = {"wave": 2}, deadline = duration.minutes(2),
        )
        [final] = ctx.actions.await_all([second])
        states = [initial["state"], final["state"]]
    ctx.actions.done({
        "item": ctx.item.number,
        "chart": ctx.attr.topic,
        "base": ctx.resources.snapshot["base"],
        "marker": ctx.attr.metadata.marker["fields"]["part"].label,
        "states": states,
    })

def pull_key(item):
    return "receipt/%s" % item.head

def group(item):
    return "pull/%s" % item.number

def snapshot(ctx):
    return {"base": ctx.item.base_sha}
""")
    stormfile = project / "Stormfile"
    stormfile.write_text(
        """
repo = storm.repo(name = "repo", forge = "https://git.tirefireind.us", repo = "contact-light/source",
                  clone = "ssh://git@git.tirefireind.us/contact-light/source.git")
identity = storm.identity(login = "claude", token = storm.env_secret("FIRESTORM_AUTHOR_TOKEN"))
worker = storm.actor(name = "worker", role = "specialist", model = storm.model("openai/gpt-6.1-sol"),
                     template = storm.prompt("review.md.j2"))
inspect = storm.rule(
    name = "inspect",
    implementation = storm.function(":flow.star", "inspect_pull"),
    attrs = {"repo": attr.repo(mandatory = True), "identity": attr.identity(mandatory = True),
             "topic": attr.string(mandatory = True), "mode": attr.string(mandatory = True),
             "worker": attr.actor_bundle(mandatory = True), "metadata": attr.object(mandatory = True)},
    inputs = {"worker": ["wave", "pr"]},
    resources = {"snapshot": storm.function(":flow.star", "snapshot")},
    key = storm.function(":flow.star", "pull_key"),
    supersedes = storm.function(":flow.star", "group"),
)
target = inspect(
    name = "pull-receipts", repo = repo, identity = identity, topic = "live", worker = worker, mode = "MODE",
    metadata = struct(marker = {"kind": "starlark_struct", "fields": {"part": struct(label = "dictionary")}}),
)
storm.apply([storm.flowset(name = "receipt-flows", flows = [target], triggers = [
    storm.trigger(target = target, source = source.forgejo_pulls(repo, identity = identity),
                  on = storm.webhook(repo, events = ["pull_request"])),
])])
""".replace("MODE", mode)
    )
    bundle = build_stormfile(stormfile)
    install(bundle, rig.runners.root, environ=SECRETS)
    _register_applied_jobs(rig.web, rig.runners.root)
    job = "pull-receipts"
    assert job in _source_jobs(rig.web)
    assert rig.web.job(job)["project"] == "contact-light/source"
    assert rig.web.graph_bundle(job) is None

    watch = rig.make(job)
    rig.tick(0, watch, sweep=False)
    pr = pull(72, head_repo="contact-light/source", base_repo="contact-light/source")
    rig.forgejo.pulls[pr.number] = pr
    rig.checkout.patch = lambda old, new: {"from_sha": old, "to_sha": new, "files": [], "text": ""}
    rig.web.submit_watch_trigger(job, source="webhook:push")
    assert rig.tick(301, watch, sweep=False)["sweep"] is None
    rig.web.submit_watch_trigger(job, source="webhook:pull_request")
    outcome = rig.tick(302, watch, sweep=False)
    assert outcome["sweep"] and outcome["sweep"]["error"] is None, outcome
    run = watch.work.workflows.run(pr)
    assert run.flow_key == f"receipt/{pr.head_sha}"
    assert run.supersession_group == f"pull/{pr.number}"
    launches = rig.runners.launched
    if mode == "undeclared_actor":
        assert run.state == "failed"
        assert "must select an actor bundle declared on the target" in json.loads(run.result_json)["error"]
        assert not launches
        return

    if mode == "staged":
        assert run.state == "running"
        for wave in (1, 2):
            assert len(launches) == wave
            launch = launches[-1]
            assert launch["role"] == "critic"
            activation = launch["activation_id"]
            assert f"Wave {wave} for pull request {pr.number}." in rig.runners.prompts[activation]
            rig.web.record_pr_review(
                command_id=f"report:{activation}",
                activation_id=activation,
                pr=pr.number,
                head_sha=pr.head_sha,
                verdict="no_verdict",
                body="Report.",
                summary="Report.",
                checks=[],
                report={"schema_version": 1, "findings": []},
            )
            watch = rig.make(job)
            outcome = rig.tick(302 + wave, watch, sweep=False)
            assert outcome["sweep"]["reason"] == "flow_replay"
            assert outcome["sweep"]["error"] is None
        run = watch.work.workflows.run(pr)
    else:
        assert not launches
    assert run.state == "done"
    assert json.loads(run.result_json) == {
        "item": pr.number,
        "chart": "live",
        "base": pr.base_sha,
        "marker": "dictionary",
        "states": ["reported", "reported"] if mode == "staged" else [],
    }


def test_applied_merge_mode_controls_landing_into_the_working_branch(tmp_path: Path) -> None:
    rig = Rig(tmp_path)
    apply(rig.runners.root, tmp_path)
    stormfile = tmp_path / "stormfile" / "Stormfile"
    original = stormfile.read_text()
    stormfile.write_text(original.replace('merge = "auto"', 'merge = "director"'))
    install(build_stormfile(stormfile), rig.runners.root, environ=SECRETS)
    commands.attach_minion(rig.web, "sv-netauth", "rebase", note="Exercise the bundled resolver")
    prime = rig.start()
    rig.ask(prime, "create_branch", branch=WORKING)
    rig.tick(10)
    config = rig.service.config
    candidate = pull(
        80,
        author=config.login,
        head_ref=f"{config.policy.branch_prefix}1-fix",
        base_ref=WORKING,
        head_repo=config.repo,
        base_repo=config.repo,
        base_sha=rig.forgejo.branches[WORKING],
    )
    rig.forgejo.pulls[candidate.number] = candidate
    rig.forgejo.review(candidate.number, "claude-reviewer", "APPROVED", candidate.head_sha)
    rig.forgejo.ci_states[candidate.head_sha] = "success"
    assert config.merge_mode == "director"
    assert config.policy.burnin_seconds == 3 * 86400
    assert config.rebase.resolve_seconds == 45 * 60
    assert config.watchdog_thresholds.max_item_events == 12
    rig.tick(20)
    assert not rig.forgejo.merged

    stormfile.write_text(original.replace('    merge = "auto",\n', ""))
    install(build_stormfile(stormfile), rig.runners.root, environ=SECRETS)
    rig.tick(30)
    assert rig.service.config.merge_mode == "auto"
    assert rig.forgejo.merged == [(candidate.number, candidate.head_sha)]

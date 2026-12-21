"""Label storage, console APIs, and the offline review-finding workflow."""

from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

import pytest
from starlette.applications import Starlette
from starlette.testclient import TestClient

from firestorm import app as app_module
from firestorm.labels import FINDING_QUALITY_NAMESPACE
from firestorm.store import Store
from firestorm.watch import commands, findings_cli, findings_driver
from firestorm.watch.finding_classifier import (
    CLASSIFIER_VERSION,
    CONTRIVED_ANCHORS,
    DEFAULT_THRESHOLD,
    GENUINE_ANCHORS,
    EvalSample,
    evaluate_corpus,
    score_finding,
    split_blocking_findings,
    structural_contrived_score,
)

CONTRIVED = (
    "Suppose the coordinator times out while the queue is transiently unavailable. If the row disappears before "
    "the worker rolls back, then the job might stay in progress."
)
GENUINE = "When the caller explicitly removes a draft, the unconditional delete also removes its published copy."
REVIEW = f"""Review of the change

- **P1** `src/jobs.py:32` A job might stay in progress
  {CONTRIVED}
- **P0:** Published data loss
  {GENUINE}
  - This happens on the ordinary delete path.
- **P2** Advisory detail

### Checks
- **P1** Not a finding
### Non-blocking
- **P1** Also not a finding
"""


def no_embeddings(_):
    return None


@pytest.fixture
def state(tmp_path):
    path = tmp_path / "state.sqlite3"
    store = Store(path)
    store.register_bundle_job("job", "A job", "review", project="example/source", forge="https://forge.example")
    store.register_activation(
        activation_id="critic", job_id="job", role="critic", task_ref="pr:12@abc", tasking="Review"
    )
    store.record_pr_review(
        command_id="review",
        activation_id="critic",
        pr=12,
        head_sha="abc",
        verdict="request_changes",
        body=REVIEW,
        summary="Two findings.",
        checks=[],
    )
    store.set_session_status("critic", "archived")
    yield path, store
    store.db.close()


def test_label_store(state):
    path, store = state
    session = store.add_label(
        subject_kind="session",
        subject_ref="critic",
        namespace=FINDING_QUALITY_NAMESPACE,
        label="genuine_p1",
        note="  Useful session.  ",
        metadata={"count": 2},
        labeled_by="director",
    )
    finding = store.add_label(
        subject_kind="review_finding",
        subject_ref="review#finding-1",
        session_id="critic",
        namespace=FINDING_QUALITY_NAMESPACE,
        label="contrived",
    )
    review = store.add_label(subject_kind="review_submission", subject_ref="review", namespace="topic", label="ci")
    assert session["note"] == "Useful session."
    assert finding["job_id"] == "job" and finding["session_id"] == "critic"
    assert CONTRIVED in finding["metadata"]["text"]
    assert review["job_id"] is None

    reopened = Store(path, migrate=False)
    try:
        assert reopened.list_labels() == [review, finding, session]
        for filters, expected in [
            ({"session_id": "critic"}, [finding, session]),
            ({"job_id": "job"}, [finding, session]),
            ({"subject_kind": "review_submission"}, [review]),
            ({"subject_ref": "review#finding-1"}, [finding]),
            ({"namespace": FINDING_QUALITY_NAMESPACE}, [finding, session]),
            ({"label": "genuine_p1"}, [session]),
            ({"job_id": "job", "label": "ci"}, []),
        ]:
            assert reopened.list_labels(**filters) == expected
        assert reopened.delete_label(finding["id"])
        assert not reopened.delete_label(finding["id"])
        assert store.list_labels(session_id="critic") == [session]
    finally:
        reopened.db.close()


@pytest.fixture
def console_runtime(state, monkeypatch):
    path, _ = state
    monkeypatch.setenv("FIRESTORM_STATE", str(path))
    runtime = app_module.Runtime()
    monkeypatch.setattr(app_module, "runtime", runtime, raising=False)
    yield runtime
    runtime.store.db.close()


def test_labels_rest_api_and_session_view(console_runtime):
    with TestClient(Starlette(routes=app_module.app.routes)) as client:
        payload = {"subject_kind": "session", "subject_ref": "critic", "namespace": "topic", "label": "ci"}
        made = client.post("/api/labels", json={**payload, "metadata": {"issue": 6}})
        assert made.status_code == 201
        row = made.json()
        assert row["metadata"] == {"issue": 6}
        assert row["labeled_by"] == "operator" and row["created_at"]
        assert client.get("/api/labels?session_id=critic&namespace=topic").json() == {"labels": [row]}
        assert client.get("/api/labels?unknown=no").status_code == 400
        assert client.get("/api/labels?label=x&label=y").status_code == 400
        assert client.delete(f"/api/labels/{row['id']}").status_code == 200
        assert client.delete(f"/api/labels/{row['id']}").status_code == 404
        assert client.delete(f"/api/labels/{2**63}").status_code == 400
        assert client.post("/api/labels", content="(", headers={"Content-Type": "application/json"}).status_code == 400
        assert client.post("/api/labels", content=json.dumps(payload)).status_code == 415
        for bad in (
            [],
            {},
            {**payload, "job_id": "different"},
            {**payload, "metadata": []},
            {**payload, "label": None},
        ):
            assert client.post("/api/labels", json=bad).status_code == 400
        page = client.get("/sessions/critic?embed=1")
        assert page.status_code == 200
        assert 'data-add-label="overweighted_p2"' in page.text
        assert 'value="review#finding-1" data-kind="review_finding"' in page.text
        assert 'value="review" data-kind="review_submission"' in page.text


def test_local_finding_label_infers_session_and_evaluates(console_runtime, capsys):
    store = console_runtime.store
    path = store.path
    payload = {
        "subject_kind": "review_finding",
        "subject_ref": "review#finding-1",
        "namespace": FINDING_QUALITY_NAMESPACE,
        "label": "contrived",
    }
    with TestClient(Starlette(routes=app_module.app.routes)) as client:
        made = client.post("/api/labels", json=payload)
        assert made.status_code == 201
        row = made.json()
        assert (row["session_id"], row["job_id"]) == ("critic", "job")
        assert CONTRIVED in row["metadata"]["text"]

        for extra in (
            {"session_id": "different"},
            {"job_id": "different"},
            {"subject_ref": "review#finding-3", "metadata": {"text": "Not a real finding"}},
            {"subject_ref": "external"},
            {"subject_ref": "external", "metadata": {"text": "  "}},
            {"subject_ref": "external", "metadata": {"text": 42}},
        ):
            assert client.post("/api/labels", json={**payload, **extra}).status_code == 400
        assert store.list_labels() == [row]

        external = client.post(
            "/api/labels",
            json={
                **payload,
                "subject_ref": "external",
                "label": "genuine_p1",
                "metadata": {"text": GENUINE},
            },
        )
        assert external.status_code == 201
        assert external.json()["session_id"] is None

    findings_cli.main(["eval", "--db", str(path), "--no-embeddings"])
    report = json.loads(capsys.readouterr().out)
    assert report["roc_auc"] == 1.0
    assert {item["ref"] for item in report["items"]} == {"review#finding-1", "external"}


def test_acceptance_review_transcript_has_review_subject_but_no_findings(console_runtime):
    store = console_runtime.store
    store.register_activation(
        activation_id="acceptance",
        job_id="job",
        role="critic",
        task_ref="pr:13@def",
        tasking="Verify acceptance",
    )
    report = {
        "lens": "acceptance",
        "acceptance_verdict": "accepted",
        "summary": "Both encodings work through the production reader.",
        "evidence": "The production reader handles independently varied signed and unsigned inputs.",
    }
    store.record_pr_review(
        command_id="acceptance-report",
        activation_id="acceptance",
        pr=13,
        head_sha="def",
        verdict="no_verdict",
        body=report["summary"],
        summary=report["summary"],
        checks=[],
        report=report,
    )
    store.set_session_status("acceptance", "archived")
    with TestClient(Starlette(routes=app_module.app.routes)) as client:
        page = client.get("/sessions/acceptance?embed=1")
        assert page.status_code == 200
        assert 'value="acceptance-report" data-kind="review_submission"' in page.text
        assert 'data-kind="review_finding"' not in page.text


def test_fragment_review_transcript_keeps_submission_without_blocking_findings(console_runtime):
    store = console_runtime.store
    store.register_activation(
        activation_id="fragment-critic",
        job_id="job",
        role="critic",
        task_ref="pr:13@def",
        tasking="Trace the reader",
    )
    report = {
        "schema_version": 2,
        "findings": [
            {
                "location": {"path": "reader.py", "start_line": 14, "end_line": 14},
                "classification": {
                    "category": "bug_or_contract",
                    "fault_steps": 1,
                    "evidence_kind": "code_trace",
                    "raw_severity": "P0",
                },
                "title": "An empty record loses its offset",
                "claim": "The empty-record path resets the caller's offset.",
                "evidence": "Line 14 returns zero without consulting the offset.",
            },
        ],
    }
    submission = {
        "command_id": "fragment-report",
        "activation_id": "fragment-critic",
        "pr": 13,
        "head_sha": "def",
        "verdict": "no_verdict",
        "body": "Structured review report submitted.",
        "summary": "Recorded observations.",
        "checks": [],
        "expected_report_version": 2,
    }
    with pytest.raises(ValueError, match="requires a v2 observation report"):
        store.record_pr_review(**submission, report={"schema_version": 1, "findings": []})
    store.record_pr_review(**submission, report=report)
    assert store.pr_review_for_activation("fragment-critic")["report"] == report
    store.set_session_status("fragment-critic", "archived")
    with TestClient(Starlette(routes=app_module.app.routes)) as client:
        page = client.get("/sessions/fragment-critic?embed=1")
        assert page.status_code == 200
        assert 'value="fragment-report" data-kind="review_submission"' in page.text
        assert 'data-kind="review_finding"' not in page.text
    with pytest.raises(ValueError, match="unknown blocking finding"):
        store.add_label(
            subject_kind="review_finding",
            subject_ref="fragment-report#finding-1",
            namespace="topic",
            label="reader",
        )


def test_split_blocking_findings():
    first, second = split_blocking_findings(REVIEW)
    assert first == f"A job might stay in progress\n{CONTRIVED}"
    assert second.startswith(f"Published data loss\n{GENUINE}")
    assert "ordinary delete path" in second
    assert split_blocking_findings("### Non-blocking\n- P1: Do not count") == []


def test_structural_scoring():
    assert structural_contrived_score(CONTRIVED) >= DEFAULT_THRESHOLD
    assert structural_contrived_score(GENUINE) < DEFAULT_THRESHOLD
    assert (
        structural_contrived_score("When a single write times out, the retry appends a second copy.")
        < DEFAULT_THRESHOLD
    )
    assert structural_contrived_score("Use `rollback` instead of `timeout`. The result is always empty.") == 0


def test_embedding_margin_and_fail_open(monkeypatch):
    monkeypatch.delenv("FIRESTORM_EMBEDDING_URL", raising=False)
    fallback = score_finding(CONTRIVED)
    assert fallback.embedding_margin is None
    assert fallback.combined_score == fallback.structural_score and fallback.flagged
    assert fallback.classifier_version == CLASSIFIER_VERSION

    def embed(texts):
        assert tuple(texts) == (GENUINE, *CONTRIVED_ANCHORS, *GENUINE_ANCHORS)
        return [(1, 0)] * (1 + len(CONTRIVED_ANCHORS)) + [(-1, 0)] * len(GENUINE_ANCHORS)

    scored = score_finding(GENUINE, embed_fn=embed)
    assert scored.embedding_margin == pytest.approx(2.0)
    assert scored.combined_score > scored.structural_score

    def timeout(_):
        raise TimeoutError

    for bad in (timeout, no_embeddings, lambda texts: [(0, 0)] * len(texts), lambda _: [(1,)]):
        assert score_finding(CONTRIVED, embed_fn=bad) == fallback


@pytest.mark.parametrize(
    ("text", "threshold", "structural"),
    [
        # Lower the operating threshold so topic similarity alone would clear it.
        ("The merge base is wrong in the rebase summary.", 0.20, 0.0),
        (
            (
                "Suppose the index restarts after a leader loses its reply and while metadata is transiently inconsistent. "
                "Only then could a second writer use the old cursor."
            ),
            DEFAULT_THRESHOLD,
            0.97,
        ),
    ],
)
def test_embedding_similarity_cannot_replace_structural_evidence(text, threshold, structural):
    def similar_to_contrived(texts):
        assert tuple(texts) == (text, *CONTRIVED_ANCHORS, *GENUINE_ANCHORS)
        return [(1, 0)] * (1 + len(CONTRIVED_ANCHORS)) + [(-1, 0)] * len(GENUINE_ANCHORS)

    report = evaluate_corpus(
        [EvalSample("topic-match", text, "genuine_p1")], threshold=threshold, embed_fn=similar_to_contrived
    )
    [item] = report.items
    assert item.score.embedding_margin == pytest.approx(2.0)
    assert item.score.structural_score == pytest.approx(structural)
    assert item.score.combined_score >= threshold
    assert item.score.flagged is False
    assert report.false_positives == 0


def test_contrived_anchors_do_not_name_specific_storage_technologies():
    for anchor in CONTRIVED_ANCHORS:
        assert not any(term in anchor.casefold() for term in ("sqlite", "database", "postgres", "connection"))


def test_eval_binary_metrics_with_ties_and_missing_classes():
    samples = [
        EvalSample("pos-a", CONTRIVED, "contrived"),
        EvalSample("pos-b", "Suppose the worker restarts while the request times out before cleanup.", "contrived"),
        EvalSample("neg-a", GENUINE, "genuine_p1"),
        EvalSample("neg-b", "After the first request the parser returns None instead of a result.", "genuine_p1"),
        EvalSample("exclude", CONTRIVED, "duplicate"),
    ]
    report = evaluate_corpus([*samples, samples[0]], embed_fn=no_embeddings)
    assert report.roc_auc == report.precision == 1.0
    assert report.recall == 0.5  # pos-b ranks above both negatives but misses the structural gate.
    assert [item.ref for item in report.items][:2] == ["pos-a", "pos-b"]
    assert (report.true_positives, report.true_negatives, report.ignored) == (1, 2, 1)
    tied = evaluate_corpus([samples[0], EvalSample("same-score", CONTRIVED, "genuine_p1")], embed_fn=no_embeddings)
    assert tied.roc_auc == tied.precision == 0.5
    assert tied.recall == 1.0
    assert evaluate_corpus(samples[:1], embed_fn=no_embeddings).roc_auc is None
    assert evaluate_corpus([], embed_fn=no_embeddings).precision is None
    with pytest.raises(ValueError, match="conflicting binary samples"):
        evaluate_corpus([samples[0], EvalSample("pos-a", CONTRIVED, "genuine_p1")], embed_fn=no_embeddings)


def test_cli_round_trip(state, tmp_path, capsys):
    path, _ = state
    findings_cli.main(["reviews", "--db", str(path), "--pr", "12"])
    [review] = json.loads(capsys.readouterr().out)
    assert review["command_id"] == "review"
    for index, label in [(1, "contrived"), (2, "genuine_p1")]:
        findings_cli.main(
            [
                "label",
                "--db",
                str(path),
                "--session-id",
                "critic",
                "--subject-ref",
                f"review#finding-{index}",
                "--label",
                label,
            ]
        )
        assert json.loads(capsys.readouterr().out)["metadata"]["text"]
    fixture = tmp_path / "findings.jsonl"
    findings_cli.main(["export", "--db", str(path), "--out", str(fixture)])
    for source in (["--db", str(path)], ["--jsonl", str(fixture)]):
        findings_cli.main(["eval", *source, "--no-embeddings"])
        report = json.loads(capsys.readouterr().out)
        assert report["roc_auc"] == 1
        assert report["threshold"] == DEFAULT_THRESHOLD
        assert len(report["items"]) == 2
    missing = tmp_path / "missing.sqlite3"
    with pytest.raises(SystemExit) as failure:
        findings_cli.main(["eval", "--db", str(missing)])
    assert failure.value.code == 2 and not missing.exists()


def test_cli_eval_smoke_fixture(capsys):
    fixture = Path(__file__).with_name("fixtures") / "finding_quality.jsonl"
    findings_cli.main(["eval", "--jsonl", str(fixture), "--no-embeddings"])
    report = json.loads(capsys.readouterr().out)
    assert report["roc_auc"] == pytest.approx(6.5 / 9)
    assert report["precision"] == 1.0
    assert report["recall"] == pytest.approx(1 / 3)
    assert report["ignored"] == 2


@pytest.mark.parametrize("reply", ["{}", '{"ref": {"label": "invented", "note": "x"}}', '{"ref": {}, "ref": {}}'])
def test_agent_rejects_missing_unknown_and_duplicate_annotations(reply):
    with pytest.raises(ValueError):
        findings_driver._proposals(reply, {"ref"})


@pytest.mark.parametrize("native", [False, True])
def test_agent_label_model_override_uses_real_launch_route_and_keeps_proposals_separate(
    state, monkeypatch, capsys, native
):
    db, store = state
    origin = "https://forge.example"
    project = {"name": "example/source", "forge": origin}
    selection = {"provider": "example", "model": "labeler"}

    async def available():
        return [selection]

    monkeypatch.setattr(store, "project", lambda name: project if name == project["name"] else None)
    monkeypatch.setattr(
        app_module,
        "runtime",
        SimpleNamespace(store=store, driver_path=None, pi_models=SimpleNamespace(available=available)),
        raising=False,
    )
    calls = []

    def post(url, path, body):
        assert url == origin
        calls.append(path)
        response = client.post(path, json=body)
        assert response.status_code == 200, response.text
        result = response.json()
        if path != "/api/agents":
            return result
        owner = result["conversation_id"]
        config = commands.job_settings(store, owner)
        assert config.chat_model == {**selection, "thinking": "off"}
        assert config.text_only and CONTRIVED in config.goal
        # Simulate the runner's final event, not agent creation or model validation.
        store.register_activation(
            activation_id="labeler", job_id=owner, role="supervisor", task_ref="", tasking="Labeling"
        )
        proposals = {
            "review#finding-1": {"label": "contrived", "note": "Depends on three faults."},
            "review#finding-2": {"label": "genuine_p1", "note": "A direct failure."},
        }
        message = {"role": "assistant", "content": [{"type": "text", "text": json.dumps(proposals)}]}
        if native:
            path = db.parent / "time_pi-id.jsonl"
            path.write_text(
                json.dumps({"type": "session", "id": "pi-id"})
                + "\n"
                + json.dumps({"type": "message", "message": message})
                + "\n"
            )
            store.append_runner_event(
                "labeler",
                {
                    "type": "runner_ready",
                    "activation_id": "labeler",
                    "sequence": 1,
                    "native_summaries": True,
                    "transcript": {"path": str(path), "native_session_id": "pi-id", "start_offset": 0},
                },
            )
        else:
            store.append("labeler", owner, "message_end", {"message": message})
        return result

    monkeypatch.setattr(findings_driver, "_post", post)
    argv = ["agent-label", "--db", str(db), "--url", origin, "--review-id", "review"]
    argv += ["--model", "example/labeler", "--timeout", "1"]
    with TestClient(Starlette(routes=app_module.app.routes)) as client:
        for expected in [2, 0]:
            findings_cli.main(argv)
            [review] = json.loads(capsys.readouterr().out)["reviews"]
            assert review["added"] == expected
            if expected:
                owner = review["conversation_id"]
    assert calls == ["/api/agents", f"/api/conversations/{owner}/close"]
    assert store.list_labels(namespace=FINDING_QUALITY_NAMESPACE) == []
    labels = store.list_labels(namespace=findings_driver.AGENT_NAMESPACE)
    assert {row["label"] for row in labels} == {"contrived", "genuine_p1"}
    assert all(row["session_id"] == "critic" and row["metadata"]["labeling_session_id"] == "labeler" for row in labels)
    assert all(row["metadata"]["text"] for row in labels)

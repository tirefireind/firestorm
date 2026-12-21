from datetime import UTC, datetime, timedelta
from functools import partial

import pytest
from firestorm_starlark_testing.host_effects import FakeEmbeddings, MemoryHostEffects

from firestorm.bundles.history import HistoricalRules
from firestorm.bundles.manifest import Bundle, digest
from firestorm.bundles.runtime import RuleError
from firestorm.bundles.stormfile import PRELUDE
from firestorm.plugins.protocol import HostAccess
from firestorm.plugins.workflow_effects import WorkflowHostEffects

NOW = datetime(2026, 1, 2, tzinfo=UTC)


def _plan(source, event=None, *, allow=True):
    label = ":fixture.star"
    layers = {digest(text): text for text in (PRELUDE, source)}
    bundle = Bundle({"layers": sorted(layers), "prelude": digest(PRELUDE), "modules": {label: digest(source)}}, layers)
    return partial(
        HistoricalRules(bundle, bundle.manifest_id).replay,
        {"kind": "function", "label": label, "name": "run"},
        event or {},
        {},
        allow_host_effects=allow,
    )


_READ = """
def run(ctx):
    docs = ctx.actions.docs
    query = docs.query("query", "records", **ctx.event.get("query", {}))
    row = docs.get("get", "records", "shared")
    ctx.actions.done({"ids": [row["doc_id"] for row in query["documents"]], "row": row["document"]})
"""

_WRITE = """
def run(ctx):
    docs = ctx.actions.docs
    one = docs.put("put", "records", "shared", {"nested": {"name": ctx.event["name"], "ok": True}, "nullable": None},
                   partition_key = "p", sort_key = "k/3", schema_ver = 2)
    again = docs.put("put_again", "records", "shared", {"nullable": None, "nested": {"ok": True, "name": ctx.event["name"]}},
                     partition_key = "p", sort_key = "k/3", schema_ver = 2)
    docs.put_many("batch", "records", [
        {"doc_id": "z", "doc": {"nested": {"name": "Z", "ok": 1}, "n": 3}, "partition_key": "p", "sort_key": "k/2"},
        {"doc_id": "a", "doc": {"nested": {"name": "A"}, "n": 4}, "partition_key": "p", "sort_key": "k/2"},
        {"doc_id": "other", "doc": {}, "partition_key": "other", "sort_key": "k/5"},
        {"doc_id": "expired", "doc": {}, "partition_key": "p", "sort_key": "k/5", "expires_at": "2026-01-01T23:00:00Z"},
    ])
    rev = one["documents"][0]["rev"]
    patch = docs.patch("patch", "records", "shared", {"nested": {"ok": None, "added": "yes"}}, expected_rev = rev)
    stale = docs.patch("stale", "records", "shared", {"nested": None}, expected_rev = rev)
    ctx.actions.done([one["documents"][0], again["documents"][0], patch, stale])
"""


def test_document_receipts_preserve_revisions_and_storm_isolation():
    with MemoryHostEffects() as host:
        host.start("one", "write")
        plan = _plan(_WRITE, {"name": "first"})
        [outcome] = host.replay("one", "write", NOW, plan)["completions"]
        created_rev, patched_rev = outcome[0]["rev"], outcome[2]["rev"]
        assert patched_rev > created_rev
        assert outcome == [
            {"doc_id": "shared", "rev": created_rev, "changed": True},
            {"doc_id": "shared", "rev": created_rev, "changed": False},
            {"status": "ok", "doc_id": "shared", "rev": patched_rev, "changed": True},
            {"status": "conflict", "doc_id": "shared", "rev": patched_rev},
        ]
        assert host.replay("one", "write", NOW + timedelta(hours=1), plan)["completions"] == [outcome]
        with pytest.raises(PermissionError, match="owned by the bound storm"):
            host.replay("two", "write", NOW, plan)
        host.start("two", "write-two")
        # Writes in the first storm do not advance the second storm's clock.
        assert host.replay("two", "write-two", NOW, _plan(_WRITE, {"name": "ignored by one"}))["completions"] == [
            outcome
        ]
        host.start("one", "read")
        reader = _plan(
            _READ, {"query": {"partition_key": "p", "sort_prefix": "k/", "sort_gte": "k/2", "sort_lt": "k/4"}}
        )
        [seen] = host.replay("one", "read", NOW, reader)["completions"]
        assert seen["ids"] == ["shared", "a", "z"]
        assert (seen["row"]["schema_ver"], seen["row"]["rev"]) == (2, patched_rev)
        assert seen["row"]["doc"] == {"nested": {"name": "first", "added": "yes"}, "nullable": None}
        host.start("two", "read-two")
        assert (
            host.replay("two", "read-two", NOW, reader)["completions"][0]["row"]["doc"]["nested"]["name"]
            == "ignored by one"
        )
        host.start("three", "read-empty")
        assert host.replay("three", "read-empty", NOW, reader)["completions"] == [{"ids": [], "row": None}]
        host.start("one", "write-again")
        host.replay("one", "write-again", NOW + timedelta(hours=1), _plan(_WRITE, {"name": "new"}))
        # A read receipt is a snapshot, not a pointer into the mutable document table.
        assert host.replay("one", "read", NOW + timedelta(hours=1), reader)["completions"] == [seen]


@pytest.mark.parametrize(
    ("where", "expected"),
    [
        ({"n": 3}, ["z"]),
        ({"n": {"$eq": True}}, []),
        ({"n": {"$eq": 3.0}}, ["z"]),
        ({"n": {"$lt": 4}}, ["z"]),
        ({"n": {"$gte": 3, "$lte": 4}}, ["a", "z"]),
        ({"n": {"$gt": 3}}, ["a"]),
        ({"n": {"$ne": 4}}, ["shared", "z"]),
        ({"n": {"$in": [4, True]}}, ["a"]),
        ({"n": {"$nin": [3, 4]}}, ["shared"]),
        ({"nullable": None}, ["shared"]),
        ({"nullable": {"$exists": False}}, ["a", "z"]),
        ({"nullable": {"$exists": True}}, ["shared"]),
        ({"nested.name": {"$prefix": "fi"}}, ["shared"]),
        ({"nested.name": "x' OR 1=1 --"}, []),
        ({"nested.name": {"$prefix": "%"}}, []),
    ],
)
def test_safe_predicates_match_typed_json_scalars(where, expected):
    with MemoryHostEffects() as host:
        host.start("scope", "write")
        host.replay("scope", "write", NOW, _plan(_WRITE, {"name": "first"}))
        host.start("scope", "query")
        [result] = host.replay("scope", "query", NOW, _plan(_READ, {"query": {"partition_key": "p", "where": where}}))[
            "completions"
        ]
        assert result["ids"] == expected


@pytest.mark.parametrize(
    "where",
    [
        {"nested.name') OR 1=1 --": "first"},
        {"nested[0]": 3},
        {"n": {"$sql": "1=1"}},
        {"n": {"$gte": True}},
        {"n": {"$in": [{"x": 1}]}},
        {"n": {"$exists": 0}},
    ],
)
def test_invalid_predicates_do_not_leave_a_receipt(where):
    with MemoryHostEffects() as host:
        host.start("scope", "query")
        with pytest.raises((ValueError, TypeError), match="where|predicate|exists"):
            host.replay("scope", "query", NOW, _plan(_READ, {"query": {"where": where}}))
        assert list(host.q.host_effect_fingerprints(run_id="query")) == []


def test_batch_rollback_and_request_hash_verification():
    with MemoryHostEffects() as host:
        host.start("scope", "run")
        bad_batch = _plan("""
def run(ctx):
    ctx.actions.docs.put_many("batch", "records", [
        {"doc_id": "first", "doc": {"ok": True}},
        {"doc_id": "spoofed", "doc": {}, "storm_id": "another"},
    ])
    ctx.actions.done(None)
""")
        with pytest.raises(ValueError, match="envelope"):
            host.replay("scope", "run", NOW, bad_batch)
        assert host.q.storm_document(storm_id="scope", collection="records", doc_id="first") is None
        assert list(host.q.host_effect_fingerprints(run_id="run")) == []
        host.replay("scope", "run", NOW, _plan(_WRITE, {"name": "original"}))
        with pytest.raises(ValueError, match="different inputs"):
            host.replay("scope", "run", NOW, _plan(_WRITE, {"name": "changed"}))
        with pytest.raises(ValueError, match="omitted"):
            host.replay("scope", "run", NOW, _plan("def run(ctx):\n    ctx.actions.done(None)\n"))
        with pytest.raises(ValueError, match="omitted"):
            host.replay("scope", "run", NOW, _plan(_READ))
        assert len(list(host.q.host_effect_fingerprints(run_id="run"))) == 5


def test_starlark_cannot_supply_scope_and_nonworkflow_hosts_do_not_expose_actions():
    with pytest.raises(RuleError, match="storm_id"):
        _plan("""
def run(ctx):
    ctx.actions.docs.get("get", "records", "target", storm_id = "another")
""")({})
    with pytest.raises(RuleError, match="docs"):
        _plan(_READ, allow=False)({})
    with MemoryHostEffects() as host:
        host.start("scope", "run")
        runner = WorkflowHostEffects(
            host.db, HostAccess(frozenset(), lambda _: True, storm_id="scope"), "run", NOW, lambda: None
        )
        with pytest.raises(PermissionError, match="read_storm_documents"):
            runner.advance(_plan(_READ)({}), {})


def test_embedding_fake_hydrates_receipts_and_preserves_unavailable_fallback():
    plan = _plan("""
def run(ctx):
    result = ctx.actions.embed("embed", ["one", "two", "one"])
    if result["status"] == "ok":
        ctx.actions.done(vector.cosine(result["vectors"][0], result["vectors"][2]))
    else:
        ctx.actions.done("fallback")
""")
    embeddings = FakeEmbeddings({"one": [2, 0]})
    with MemoryHostEffects(embeddings=embeddings) as host:
        host.start("scope", "unavailable")
        assert host.replay("scope", "unavailable", NOW, plan)["completions"] == ["fallback"]
        embeddings.vectors["two"] = [0, 1]
        assert host.replay("scope", "unavailable", NOW, plan)["completions"] == ["fallback"]
        host.start("scope", "ok")
        assert host.replay("scope", "ok", NOW, plan)["completions"] == [1.0]
        host.embeddings = None
        assert host.replay("scope", "ok", NOW, plan)["completions"] == [1.0]
        host.start("scope", "absent-profile")
        assert host.replay("scope", "absent-profile", NOW, plan)["completions"] == ["fallback"]
        assert embeddings.calls == [("one", "two"), ("one", "two")]


def test_63_synchronous_effects_fit_with_a_final_completion_pass():
    plan = _plan(
        """
def run(ctx):
    for i in range(ctx.event["count"]):
        ctx.actions.docs.get("get-%d" % i, "records", "missing")
    ctx.actions.done("ok")
""",
        {"count": 63},
    )
    with MemoryHostEffects() as host:
        host.start("scope", "run")
        assert host.replay("scope", "run", NOW, plan)["completions"] == ["ok"]
        assert len(list(host.q.host_effect_fingerprints(run_id="run"))) == 63

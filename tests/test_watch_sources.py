"""The four snapshot readers report addressable items followed by completion."""

from pathlib import Path
from types import SimpleNamespace

import pytest
from watch_rig import NOW, TRUNK, FakeCheckout, FakeForgejo, pull

from firestorm.bundles.binding import bind_event_source
from firestorm.plugins.ledger import LedgerItems, item_id
from firestorm.plugins.midden import Span
from firestorm.watch.config import CHIT, LEDGER, MEND, REVIEW, SUPERVISE
from firestorm.watch.source_binding import RepairSource
from firestorm.watch.sources import EventRecord, SnapshotComplete, read_snapshot


def test_forgejo_records_are_keyed_and_sorted_with_no_source_resume_cursor() -> None:
    first, second = pull(2), pull(10)
    work = SimpleNamespace(forgejo=FakeForgejo([second, first]))
    source = bind_event_source(REVIEW, work)
    assert source is not None
    assert source.poll("unused", NOW) == [
        EventRecord("forgejo_pulls", "2", NOW, first),
        EventRecord("forgejo_pulls", "10", NOW, second),
        EventRecord("forgejo_pulls", None, NOW, SnapshotComplete()),
    ]
    assert read_snapshot(lambda: source.poll(None, NOW)) == ("", [first, second])


def test_midden_records_preserve_the_judged_revision_separately_from_the_span_revision() -> None:
    span = Span(9, "//example:test", "b" * 40, NOW, "midden", True)

    def open_spans(ref: str) -> tuple[str, list[Span]]:
        assert ref == "release"
        return TRUNK, [span]

    items = SimpleNamespace(open_spans=open_spans, signal=lambda *_: None, commit_url=lambda sha: sha)
    work = SimpleNamespace(
        repair_source=RepairSource(items, "open", limit_new_offers=True),
        config=SimpleNamespace(trusted_ref="release"),
    )
    source = bind_event_source(MEND, work)
    assert source is not None
    assert source.poll(None, NOW) == [
        EventRecord("midden_flakes", "9", NOW, span),
        EventRecord("midden_flakes", None, NOW, SnapshotComplete(TRUNK)),
    ]


def test_missing_sinbin_file_completes_an_empty_snapshot_at_the_trusted_head(tmp_path: Path) -> None:
    checkout = FakeCheckout(FakeForgejo([]), tmp_path)
    items = LedgerItems(checkout, "checks.sinbin", "https://forge", "o/r")
    work = SimpleNamespace(
        repair_source=RepairSource(items, "existing_first", limit_new_offers=True),
        config=SimpleNamespace(trusted_ref="release"),
    )
    source = bind_event_source(LEDGER, work)
    assert source is not None
    assert source.poll(None, NOW) == [EventRecord("sinbin_entries", None, NOW, SnapshotComplete(TRUNK))]
    checkout.files["checks.sinbin"] = "1 path.py :: //example:test\n"
    record, marker = source.poll(None, NOW)
    assert record.key == str(item_id("//example:test"))
    assert record.payload.open_sha == TRUNK
    assert marker.payload == SnapshotComplete(TRUNK)
    assert checkout.fetched == ["release", "release"]


def test_empty_chit_frontier_still_reports_the_shared_tree_revision(tmp_path: Path) -> None:
    work = SimpleNamespace(
        chit=SimpleNamespace(head=lambda _root: TRUNK, run=lambda _root, *_args: "[]"),
        config=SimpleNamespace(chit_root=tmp_path, policy=SimpleNamespace(milestones=())),
    )
    source = bind_event_source(CHIT, work)
    assert source is not None
    assert source.poll(None, NOW) == [EventRecord("chit_frontier", None, NOW, SnapshotComplete(TRUNK))]
    assert bind_event_source(SUPERVISE, work) is None


@pytest.mark.parametrize("records", [[], [EventRecord("forgejo_pulls", "2", NOW, pull(2))]])
def test_an_incomplete_batch_is_not_an_empty_snapshot(records: list[EventRecord]) -> None:
    with pytest.raises(ValueError, match="did not complete a snapshot"):
        read_snapshot(lambda: records)

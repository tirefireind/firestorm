"""A run measured by debt ledgers burns down a list: Firestorm writes that list as its plan's acceptance
rows, one row per file or owner a ledger still holds rows in, so plan items can map onto it."""

from __future__ import annotations

import json
from pathlib import Path

from firestorm.burndown_list import hotspots, label, sync, target


def test_a_row_is_counted_against_its_file_or_else_its_owner() -> None:
    assert (
        target("authority_group_lookup :: packages/game/scripts/overlay.gd :: _find_dispatcher")
        == "packages/game/scripts/overlay.gd"
    )
    assert target("packages/gd/src/belt.rs :: AsteroidBelt :: binding") == "packages/gd/src/belt.rs"
    assert target("packages/game/tests/approach_capture.gd") == "packages/game/tests/approach_capture.gd"
    assert target("packages/clients/player/game -> packages/content/grammars") == "packages/clients/player/game"
    assert target("class :: BeltMount") == "BeltMount"
    assert (
        target("//packages/clients/player/game:test_local_prediction_clock")
        == "//packages/clients/player/game:test_local_prediction_clock"
    )
    assert label("godot state", 'a "b", c') == "godot_state:a_b_c"
    rows = ["x :: a/f.rs :: 1", "x :: a/f.rs :: 2", "x :: a/g.rs :: 1", "class :: Drone"]
    assert hotspots(rows, 2) == [("a/f.rs", 2), ("a/g.rs", 1)]


def test_the_list_is_written_beside_the_plan_and_retired_targets_close(tmp_path: Path) -> None:
    path = tmp_path / "plan.rows.json"
    assert sync(path, {"owners": ["k :: a/f.rs :: 1", "k :: a/g.rs :: 1"], "readers": ["class :: Drone"]})
    written = json.loads(path.read_text())
    assert [(row["label"], row["status"], row["family"]) for row in written["rows"]] == [
        ("owners:a/f.rs", "OPEN", "owners"),
        ("owners:a/g.rs", "OPEN", "owners"),
        ("readers:Drone", "OPEN", "readers"),
    ]
    assert not sync(path, {"owners": ["k :: a/f.rs :: 1", "k :: a/g.rs :: 1"], "readers": ["class :: Drone"]}), (
        "an unchanged list is not rewritten"
    )
    # A target whose rows are all retired stays on the list, closed, so items naming it still read.
    assert sync(path, {"owners": ["k :: a/f.rs :: 1"], "readers": ["class :: Drone"]})
    states = {row["label"]: row["status"] for row in json.loads(path.read_text())["rows"]}
    assert states == {"owners:a/f.rs": "OPEN", "owners:a/g.rs": "CLOSED", "readers:Drone": "OPEN"}


def test_a_list_someone_made_by_hand_is_never_overwritten(tmp_path: Path) -> None:
    path = tmp_path / "plan.rows.json"
    path.write_text(json.dumps({"rows": [{"label": "rfc-1", "status": "OPEN"}]}))
    assert not sync(path, {"owners": ["k :: a/f.rs :: 1"]})
    assert json.loads(path.read_text()) == {"rows": [{"label": "rfc-1", "status": "OPEN"}]}

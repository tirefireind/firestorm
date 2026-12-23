"""The scoreboard as anyone may see it: how many, how long and whose move, never what the work says.

`/public/` is served without a session, so nothing here is hidden by a template or
a browser. The page is drawn from the dictionary this module builds field by field out of the
signed-in board. A field added to the board later stays private until it is named here.

Published: counts, timings, storm ids, pull request numbers, whose turn, and tokens by model.
Not published: titles, project scopes, repository names, forge links, why a pull request waits,
watch errors, owner questions, and money.
"""

from __future__ import annotations

from typing import Any

from firestorm.scoreboard import Tile

#: The tiles that may be shown, by label. "Waiting on you" and both spend tiles are absent on purpose.
LIVE_TILES = ("Open pull requests", "With their authors", "In review", "Sessions running")
WINDOW_TILES = (
    "Landed",
    "Open → landed, p50",
    "To first review, p50",
    "Review rounds per landed",
    "Landed on the first review",
    "Sessions started",
)
TURNS = {"you": "Director turn", "author": "With their authors", "review": "In review", "settling": "Settling"}
_TRAFFIC = (
    "provider",
    "model",
    "tokens_up",
    "tokens_down",
    "cache_read_tokens",
    "cache_write_tokens",
    "reasoning_tokens",
    "cache_hit_rate",
)


def _tiles(tiles: list[Tile], labels: tuple[str, ...]) -> list[Tile]:
    found = {tile.label: tile for tile in tiles}
    return [
        # A note is free text (the p90 is the only one worth having here), so it is dropped unless it is that.
        Tile(
            label=label,
            value=tile.value,
            delta=tile.delta,
            trend=tile.trend,
            spark=list(tile.spark),
            note=tile.note if tile.note.startswith("p90 ") else "",
        )
        for label in labels
        if (tile := found.get(label))
    ]


def public_board(board: dict[str, Any], storms: dict[str, str]) -> dict[str, Any]:
    """The publishable part of a scoreboard. `storms` names each repository by the storm that reviews it."""

    def storm(row: dict[str, Any]) -> str:
        return storms.get(row["url"].rpartition("/pulls/")[0], "")

    turns = {turn: [] for turn in TURNS}
    for row in board["open"]:
        if row["turn"] in turns:
            turns[row["turn"]].append(
                {"pr": row["pr"], "storm": storm(row), "waited": row["waited"], "rounds": row["rounds"]}
            )
    return {
        "window": board["window"],
        "windows": list(board["windows"]),
        "last_landed": board["last_landed"],
        "storms": sorted(set(storms.values())),
        "live": _tiles(board["live"], LIVE_TILES),
        "windowed": _tiles(board["windowed"], WINDOW_TILES),
        "model_traffic": [{key: row[key] for key in _TRAFFIC} for row in board["model_traffic"]],
        "open_groups": [{"label": TURNS[turn], "rows": rows} for turn, rows in turns.items() if rows],
        "landed": [
            {
                "pr": row["pr"],
                "storm": storm(row),
                "when": row["when"],
                "open_for": row["open_for"],
                "rounds": row["rounds"],
            }
            for row in board["landed"]
        ],
    }

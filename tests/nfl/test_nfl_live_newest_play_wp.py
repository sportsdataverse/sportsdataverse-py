"""Win probability after the newest play of a game in progress, when it changed possession (offline).

Real ESPN games cut right after a change of possession, as the feed looks until the next play arrives. The end
state is the other team's view; it was scored with the first team's margin and never turned back, so a punt or an
interception showed the wrong team's chance until the next snap. The finished game says what the number should be.
"""

from __future__ import annotations

import copy
import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nfl.nfl_pbp import NFLPlayProcess

FIX = Path(__file__).parent / "fixtures"
CHANGED = pl.col("start.pos_team.id") != pl.col("end.pos_team.id")


def _summary(game_id: int) -> dict:
    with gzip.open(FIX / f"summary_{game_id}_trimmed.json.gz", "rt", encoding="utf-8") as fh:
        return json.load(fh)


def _plays(game_id: int, summary: dict) -> pl.DataFrame:
    odds = {"gameSpread": 2.5, "overUnder": 45.5, "homeFavorite": True, "gameSpreadAvailable": False}
    proc = NFLPlayProcess(gameId=game_id, join_participants=False, odds_override=odds)
    proc.espn_nfl_pbp(summary=summary)
    proc.run_processing_pipeline()
    return proc.plays_frame


def _live_after(summary: dict, play_id: int) -> dict:
    """The summary as it stood when ``play_id`` was the newest play."""
    cut = copy.deepcopy(summary)
    drives = []
    for drive in cut["drives"]["previous"]:
        drives.append(drive)
        ids = [int(p["id"]) for p in drive["plays"]]
        if play_id in ids:
            drive["plays"] = drive["plays"][: ids.index(play_id) + 1]
            break
    cut["drives"]["previous"] = drives
    cut["header"]["competitions"][0]["status"]["type"].update(state="in", completed=False)
    return cut


@pytest.mark.parametrize(
    ("game_id", "play_type"),
    [
        (331208021, "Punt"),
        (260101021, "Interception Return"),
        (401671719, "Fumble Recovery (Opponent)"),
        (271209009, "Punt Return Touchdown"),
    ],
)
def test_the_newest_play_reads_as_it_will_once_the_next_one_arrives(game_id, play_type):
    summary = _summary(game_id)
    final = _plays(game_id, copy.deepcopy(summary)).filter(CHANGED, pl.col("type.text") == play_type)
    assert final.height
    row = final.row(final.height // 2, named=True)
    live = _plays(game_id, _live_after(summary, row["id"])).filter(pl.col("id") == row["id"]).row(0, named=True)
    assert live["home_wp_after"] == pytest.approx(row["home_wp_after"], abs=0.03)
    assert live["wpa"] == pytest.approx(row["wpa"], abs=0.03)
    # one board, whichever team reads it
    assert live["home_wp_after"] + live["away_wp_after"] == pytest.approx(1.0)


@pytest.mark.parametrize(
    ("game_id", "play_id"),
    [
        (401326383, 4013263832990),  # ESPN leaves the kicking team in end.pos_team on this touchback
    ],
)
def test_a_touchback_keeps_the_receivers_view(game_id, play_id):
    summary = _summary(game_id)
    row = _plays(game_id, copy.deepcopy(summary)).filter(pl.col("id") == play_id).row(0, named=True)
    live = _plays(game_id, _live_after(summary, play_id)).filter(pl.col("id") == play_id).row(0, named=True)
    assert live["home_wp_after"] == pytest.approx(row["home_wp_after"], abs=0.03)


def test_the_newest_play_that_kept_possession_is_untouched():
    summary = _summary(331208021)
    final = _plays(331208021, copy.deepcopy(summary))
    row = final.filter(~CHANGED, pl.col("type.text") == "Rush").row(5, named=True)
    live = _plays(331208021, _live_after(summary, row["id"])).filter(pl.col("id") == row["id"]).row(0, named=True)
    assert live["home_wp_after"] == pytest.approx(row["home_wp_after"], abs=0.05)

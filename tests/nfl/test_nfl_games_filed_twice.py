"""The three NFL games ESPN filed twice count each play once."""

from __future__ import annotations

import gzip
import json
from functools import lru_cache
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nfl import nfl_pbp
from sportsdataverse.nfl.nfl_pbp import NFLPlayProcess

_FIXTURES = Path(__file__).parent / "fixtures"


@lru_cache(maxsize=None)
def _run(game_id: int) -> dict:
    summary = json.loads(gzip.decompress((_FIXTURES / f"doubled_{game_id}_trimmed.json.gz").read_bytes()))
    proc = NFLPlayProcess(gameId=game_id)
    proc.espn_nfl_pbp(summary=summary)
    return proc.run_processing_pipeline()


def _box(final: dict) -> dict:
    """``{team: (carries, ESPN's, attempts, ESPN's)}``."""
    box = final["advBoxScore"]
    total = lambda table, col, team: sum(r[col] or 0 for r in box[table] if r["pos_team"] == team)  # noqa: E731
    return {
        e["abbreviation"]: (
            total("rush", "Car", e["team_id"]),
            e["rushingAttempts"],
            total("pass", "Att", e["team_id"]),
            e["pass_attempts"],
        )
        for e in box["espn_team"]
    }


@pytest.mark.parametrize(
    ("game_id", "rows", "box"),
    [
        # one of the Vikings' league passes is nowhere in the feed
        (300103016, 151, {"NYG": (12, 12, 28, 28), "MIN": (32, 32, 36, 37)}),
        (301024024, 168, {"NE": (22, 22, 32, 32), "SD": (19, 19, 50, 50)}),
        (400554385, 183, {"OAK": (18, 18, 41, 41), "SEA": (38, 38, 35, 35)}),
    ],
)
def test_games_filed_twice_count_once(game_id, rows, box):
    final = _run(game_id)
    assert len(final["plays"]) == rows
    assert _box(final) == box


def test_a_play_filed_only_under_espns_number_sits_in_league_order():
    plays = _run(400554385)["plays"]
    # the opening kickoff and the first field goal; their ids are longer than the league rows', so they sorted last
    assert plays[0]["type.text"] == "Kickoff" and plays[0]["id"] == 400554385101849902
    periods = [p["period.number"] for p in plays]
    assert periods == sorted(periods)


def test_a_listed_play_missing_from_the_game_raises():
    drop = json.loads((Path(nfl_pbp.__file__).parent / "data" / "refiled_plays.json").read_text(encoding="utf-8"))
    game = drop["games"]["301024024"]
    ids = pl.DataFrame({"id": [str(i) for i in game["drop"]]})
    assert nfl_pbp._drop_refiled_plays(ids, 301024024).is_empty()
    with pytest.raises(ValueError, match="1 plays in refiled_plays.json aren't in the game"):
        nfl_pbp._drop_refiled_plays(ids[1:], 301024024)
    assert nfl_pbp._drop_refiled_plays(ids, 401326517).height == ids.height

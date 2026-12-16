"""The three NFL games ESPN filed twice count each play once."""

from __future__ import annotations

import gzip
import json
from functools import lru_cache
from pathlib import Path

import pytest

from sportsdataverse.football.sources.dispatch import AdaptedGame, _run_processor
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


def _drives(plays: list[int]) -> dict:
    return {"previous": [{"id": "1", "plays": [{"id": str(i), "period": {"number": 4}} for i in plays]}]}


@pytest.mark.parametrize("game_id", [300103016, 301024024])
def test_a_play_filed_under_another_quarter_gets_the_leagues(game_id):
    """3010240240115 and four more first-quarter plays sat in the 3rd and 4th, so the play before ended a half."""
    plays = _run(game_id)["plays"]
    periods = [p["period.number"] for p in plays]
    assert periods == sorted(periods)
    if game_id == 301024024:
        row = next(p for p in plays if p["id"] == 3010240240298)
        assert not row["end_of_half"] and abs(row["EPA"]) < 1


def test_a_listed_play_missing_from_the_game_raises():
    path = Path(nfl_pbp.__file__).parent / "data" / "refiled_plays.json"
    game = json.loads(path.read_text(encoding="utf-8"))["games"]["301024024"]
    kept = {**game["order"], **game["quarter"]}
    listed = [*game["drop"], *map(int, kept)]
    drives, order = nfl_pbp._drop_refiled_plays(_drives(listed), 301024024)
    plays = {p["id"]: p["period"]["number"] for d in drives["previous"] for p in d["plays"]}
    assert list(plays) == list(kept) and {i: plays[i] for i in game["quarter"]} == game["quarter"]
    assert order == {int(i): n for i, n in game["order"].items()}
    # drives already cleaned come back as they are, and a game with no plays yet has nothing to drop
    assert nfl_pbp._drop_refiled_plays(drives, 301024024) == (drives, order)
    assert nfl_pbp._drop_refiled_plays({}, 301024024) == ({}, {})
    # more plays than the game keeps and no listed copy among them: the copies have new ids
    renumbered = [*map(int, kept), *range(1, game["kept"] + 1)]
    with pytest.raises(ValueError, match=f"{len(game['drop'])} plays listed"):
        nfl_pbp._drop_refiled_plays(_drives(renumbered), 301024024)
    with pytest.raises(ValueError, match="1 plays listed in refiled_plays.json.*rebuild the list"):
        nfl_pbp._drop_refiled_plays(_drives(listed[1:]), 301024024)
    assert nfl_pbp._drop_refiled_plays(_drives(listed), 401326517) == (_drives(listed), {})


def test_a_drive_made_only_of_copies_is_gone():
    final = _run(301024024)
    assert len(final["drives"]["previous"]) == 31
    assert sum(len(d["plays"]) for d in final["drives"]["previous"]) == len(final["plays"])


def test_another_feeds_plays_are_left_alone():
    """The league's feed adapted to ESPN's shape numbers its own plays: none of the listed ones is in it."""
    summary = json.loads(gzip.decompress((_FIXTURES / "doubled_400554385_trimmed.json.gz").read_bytes()))
    del summary["drives"]["previous"][0]
    proc, game = _run_processor("nfl", 400554385, AdaptedGame(summary=summary, source="shield"))
    assert proc.source == "shield" and len(game["plays"]) > 300
    with pytest.raises(ValueError, match="aren't in the game"):
        _run_processor("nfl", 400554385, AdaptedGame(summary=summary))

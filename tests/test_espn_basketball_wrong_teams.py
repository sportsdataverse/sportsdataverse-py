"""Plays ESPN logs under a team that is not in the game (NM-0873), on real finals.

``tests/fixtures/espn_wrong_team_plays/README.md`` says where each game comes from and what is wrong in it.
"""

from __future__ import annotations

import gzip
import json
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from sportsdataverse._espn_basketball_pbp import club_team_ids
from sportsdataverse.mbb import helper_mbb_play_by_play, mbb_pbp
from sportsdataverse.nba import helper_nba_play_by_play
from sportsdataverse.wbb import helper_wbb_play_by_play, wbb_pbp
from sportsdataverse.wnba import helper_wnba_play_by_play, wnba_pbp

FIX = Path(__file__).resolve().parent / "fixtures" / "espn_wrong_team_plays"
BUILD = {
    "mbb": helper_mbb_play_by_play,
    "nba": helper_nba_play_by_play,
    "wbb": helper_wbb_play_by_play,
    "wnba": helper_wnba_play_by_play,
}


def _final(game: str) -> dict[str, Any]:
    return json.loads(gzip.decompress((FIX / f"{game}.json.gz").read_bytes()))


def _espn_teams(final: dict[str, Any]) -> list[int | None]:
    return [int(p["team.id"]) if p.get("team.id") not in (None, "") else None for p in final["plays"]]


@pytest.mark.parametrize(
    ("game", "espn_id", "club", "plays", "source", "score"),
    [
        # a whole club under another id; ESPN's running score ended 131-0, and its log has 3 home points too many
        ("mbb_253510006", 2758, 248, 172, "espn", (69, 62)),
        # a player the box score lists for the club; ESPN's running score ended 63-60
        ("mbb_330300189", 277, 2006, 15, "rebuilt", (55, 68)),
        # a player the box score leaves out, placed by her rebounds and steals; ESPN's score ended 80-40
        ("wbb_330650526", 36, 338, 25, "rebuilt", (73, 47)),
        # two players the box score leaves out; ESPN's log of this game is short of the 85-61 final
        ("mbb_313342565", 599, 3160, 3, "espn", (86, 22)),
        # San Antonio's timeouts and team rebounds under the id the franchise had in Utah
        ("wnba_230628004", 15, 17, 14, "rebuilt", (64, 49)),
    ],
)
def test_a_wrong_team_is_read_as_the_club_it_stands_for(
    game: str, espn_id: int, club: int, plays: int, source: str, score: tuple[int, int]
) -> None:
    final = _final(game)
    out = BUILD[game.split("_")[0]](final)
    before = pl.Series(_espn_teams(final), dtype=pl.Int32)
    changed = pl.DataFrame({"espn": before, "team_id": out["team_id"]}).filter(
        pl.col("espn").ne_missing(pl.col("team_id"))
    )
    assert changed.group_by("espn", "team_id").len().rows() == [(espn_id, club, plays)]
    clubs = {int(c["team"]["id"]) for c in final["header"]["competitions"][0]["competitors"]}
    assert set(out["team_id"].drop_nulls()) == clubs
    assert out["score_source"].unique().to_list() == [source]
    assert out.select("home_score", "away_score").row(-1) == score


def test_a_rebuilt_game_ends_on_the_official_final() -> None:
    for game in ("mbb_330300189", "wbb_330650526", "wnba_230628004"):
        final = _final(game)
        sides = final["header"]["competitions"][0]["competitors"]
        official = tuple(int(next(c for c in sides if c["homeAway"] == s)["score"]) for s in ("home", "away"))
        assert BUILD[game.split("_")[0]](final).select("home_score", "away_score").row(-1) == official


def test_a_stray_line_of_another_game_keeps_its_team() -> None:
    """Miami's Eddie Jones in New York at Orlando: one play, no evidence, so nothing is guessed."""
    final = _final("nba_241227019")
    out = helper_nba_play_by_play(final)
    assert out["team_id"].to_list() == _espn_teams(final)
    assert out.filter(pl.col("team_id") == 14)["text"].to_list() == ["Eddie Jones missed 12 ft jumper."]


def test_a_game_of_two_clubs_is_returned_as_it_came() -> None:
    final = _final("mbb_330300189")
    plays = pl.DataFrame(final["plays"], infer_schema_length=None)
    right = plays.filter(pl.col("team.id") != "277")
    assert club_team_ids(right, final) is right
    assert club_team_ids(plays, {**final, "header": {}}) is plays


def test_evidence_that_disagrees_settles_nothing() -> None:
    """The two players on the wrong id's plays, one put on each club's box score: ESPN's id stays."""
    final = _final("mbb_313342565")
    plays = pl.DataFrame(final["plays"], infer_schema_length=None)
    home, away = "2565", "3160"
    final["boxscore"]["players"] = [
        {"team": {"id": t}, "statistics": [{"athletes": [{"athlete": {"id": a, "displayName": None}}]}]}
        for t, a in ((home, "60791"), (away, "60794"))
    ]
    assert club_team_ids(plays, final)["team.id"].to_list() == plays["team.id"].to_list()


def _nested(play: dict[str, Any]) -> dict[str, Any]:
    """A play of the final (dotted keys) as ESPN's summary nests it."""
    out: dict[str, Any] = {}
    for key, value in play.items():
        *path, last = key.split(".")
        if value is None or "participants" in path:
            continue
        spot = out
        for part in path:
            spot = spot.setdefault(part, {})
        spot[last] = value
    ids = [play.get(f"participants.{i}.athlete.id") for i in (0, 1)]
    return out | {"participants": [{"athlete": {"id": i}} for i in ids if i is not None]}


@pytest.mark.parametrize(
    ("game", "module", "score"),
    [
        ("mbb_330300189", mbb_pbp, (55, 68)),
        ("wbb_330650526", wbb_pbp, (73, 47)),
        ("wnba_230628004", wnba_pbp, (64, 49)),
    ],
)
def test_the_live_play_by_play_reads_the_right_club_too(game: str, module: Any, score: tuple[int, int]) -> None:
    league = game.split("_")[0]
    final = _final(game)
    final["plays"] = [_nested(p) for p in final["plays"]]
    line = {"homeTeamSpread": 0.0, "gameSpread": 0.0, "homeFavorite": True, "overUnder": 0.0}
    payload, init = getattr(module, f"helper_{league}_game_data")(final, line | {"gameSpreadAvailable": False})
    plays = getattr(module, f"helper_{league}_pbp_features")(int(game.split("_")[1]), payload, init)["plays"]
    clubs = {c["team"]["id"] for c in final["header"]["competitions"][0]["competitors"]}
    assert set(plays["team.id"].drop_nulls()) == clubs
    assert plays.select("homeScore", "awayScore").row(-1) == score

"""Offline tests for the defensive box score counted from stats.ncaa.org play text.

The pages are committed captures of real games. ``OFFICIAL`` is each game's own ``team_stats`` page (read
2026-12-25 and 2026-12-26 from the captures in sportsdataverse/ncaa-mfb-football-raw), which nobody derived from the text here.
"""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb import cfb_ncaa_player_defense, parse_cfb_ncaa_pbp
from sportsdataverse.cfb.cfb_ncaa_defense import _NEEDED, PLAYER_DEFENSE_SCHEMA
from sportsdataverse.cfb.cfb_ncaa_pbp import _decompose_play_text

FIX = Path(__file__).resolve().parents[1] / "fixtures" / "cfb_ncaa"

STATS = ["solo_tfl", "assist_tfl", "sacks", "qb_hurries", "pass_breakups", "forced_fumbles", "fumble_recoveries"]
# STFL, ATFL, Sacks, QBH, PBU, FF, Fumbles Recovered
OFFICIAL = {
    ("1735106", "Villanova"): [6, 4, 4, 0, 2, 1, 1],
    ("1735106", "Colgate"): [7, 0, 1, 3, 1, 0, 0],
    ("1735120", "Wagner"): [2, 8, 2, 1, 2, 1, 1],
    ("1735120", "UConn"): [5, 2, 4, 1, 3, 0, 0],
    ("1735539", "Shorter"): [3, 2, 0, 1, 0, 0, 0],
    ("1735539", "ETSU"): [5, 4, 2, 2, 2, 1, 1],
    ("1735890", "LSU"): [8, 2, 3, 3, 9, 0, 0],
    ("1735890", "Vanderbilt"): [4, 4, 2, 2, 2, 0, 1],
    ("1736435", "SFA"): [8, 0, 4, 0, 2, 0, 0],
    ("1736435", "Lamar University"): [4, 0, 0, 1, 5, 0, 0],
    ("230304", "South Dakota St."): [6, 2, 2, 1, 2, 0, 0],
    ("230304", "Missouri St."): [3, 16, 2, 0, 1, 0, 0],
    ("1737981", "Jacksonville St."): [2, 6, 1, 7, 3, 1, 0],
    ("1737981", "UT Martin"): [2, 14, 3, 6, 3, 0, 0],
}
# What the text cannot give, each checked play by play:
KNOWN = {
    # the text names two tacklers on one stop, the official box credits one of them alone
    ("1736435", "SFA"): {"solo_tfl": 7, "assist_tfl": 2},
    ("1736435", "Lamar University"): {"solo_tfl": 3, "assist_tfl": 2},
}


def _pbp(game: str) -> pl.DataFrame:
    return parse_cfb_ncaa_pbp((FIX / f"mfb_play_by_play_{game}.html").read_text(encoding="utf-8"), contest_id=game)


@pytest.mark.parametrize(("game", "team"), list(OFFICIAL))
def test_team_sums_are_the_official_totals(game: str, team: str) -> None:
    got = cfb_ncaa_player_defense(_pbp(game)).filter(pl.col("team") == team).select(pl.col(STATS).sum())
    assert got.row(0, named=True) == {**dict(zip(STATS, OFFICIAL[game, team])), **KNOWN.get((game, team), {})}


def test_credits_go_to_the_named_defenders() -> None:
    etsu = cfb_ncaa_player_defense(_pbp("1735539")).filter(pl.col("team") == "ETSU")
    rows = {r["player"]: r for r in etsu.iter_rows(named=True)}
    # "sacked for loss of 9 yards (Jalen Porter), fumble by Tyler Pullum recovered by ETSU Nasir Player"
    assert rows["Jalen Porter"]["forced_fumbles"] == 1
    assert rows["Jalen Porter"]["sack_yards"] >= 9
    assert rows["Nasir Player"]["fumble_recoveries"] == 1


def test_a_stop_given_to_the_school_or_its_state_is_no_player() -> None:
    """New Haven at LIU and St. Thomas (MN) at Davidson, both 2026."""
    texts = {
        "LIU": "No Huddle-Shotgun Greenwood,Ethan rush middle for 3 yards loss to the LIU22 (New Haven).",
        "St. Thomas (MN)": "No Huddle-Shotgun St. Thomas (MN) rush middle for 2 yards loss to the DAVID25, End Of Play.",
    }
    rivals = {"LIU": "New Haven", "St. Thomas (MN)": "Davidson"}
    empty = dict.fromkeys(_NEEDED)
    rows = [
        {**empty, **_decompose_play_text(text), "contest_id": offense, "offense": offense, "play_text": text}
        for offense, text in texts.items()
    ] + [{**empty, "contest_id": home, "offense": away, "play_type": "drive_start"} for home, away in rivals.items()]
    got = cfb_ncaa_player_defense(pl.DataFrame(rows, infer_schema_length=None))
    assert got.select("team", "player", "solo_tfl", "tfl_yards").rows() == [("New Haven", "TEAM", 1, 3.0)]


def test_shared_stops_are_halves_and_the_columns_agree() -> None:
    df = pl.concat([cfb_ncaa_player_defense(_pbp(g)) for g in ("1735106", "1735120", "6386512")])
    assert dict(df.schema) == PLAYER_DEFENSE_SCHEMA
    assert df.select((pl.col("tfl") == pl.col("solo_tfl") + pl.col("assist_tfl") / 2).all()).item()
    assert df.select((pl.col("tfl_yards") >= pl.col("sack_yards")).all()).item()
    assert df.select(pl.struct("contest_id", "team", "player").is_duplicated().any()).item() is False


def test_several_games_are_counted_apart() -> None:
    games = ["1735539", "1735890"]
    both = cfb_ncaa_player_defense(pl.concat([_pbp(g) for g in games]))
    assert both.equals(pl.concat([cfb_ncaa_player_defense(_pbp(g)) for g in games]))


def test_an_empty_frame_keeps_the_schema() -> None:
    empty = cfb_ncaa_player_defense(parse_cfb_ncaa_pbp(""))
    assert empty.height == 0
    assert dict(empty.schema) == PLAYER_DEFENSE_SCHEMA
    assert list(cfb_ncaa_player_defense(_pbp("1735539"), return_as_pandas=True).columns) == list(PLAYER_DEFENSE_SCHEMA)


def test_a_frame_without_the_recovery_columns_is_refused() -> None:
    with pytest.raises(ValueError, match="fumble_recovered_by, fumble_recovery_team"):
        cfb_ncaa_player_defense(_pbp("1735539").drop("fumble_recovered_by", "fumble_recovery_team"))

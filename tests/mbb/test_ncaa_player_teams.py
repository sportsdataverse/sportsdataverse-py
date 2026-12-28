"""NCAA player-box side attribution on captured plays with independent box scores.

team_attribution.parquet is the player-stat input projection of
ncaa-{league}-hoops-raw/{league}/json/{contest}.json.gz (contest_id -> game_id).
The expected assist and rounded minute totals come from the archived NCAA
individual_stats HTML for those contests. Keep the actual clock durations
and the source's spelling collision in the play-by-play.
"""

from __future__ import annotations

import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.mbb.mbb_ncaa_stats_agg import ncaa_mbb_player_stats
from sportsdataverse.scrape.ncaa.identity import enrich_parsed
from sportsdataverse.wbb.wbb_ncaa_stats_agg import ncaa_wbb_player_stats
from tests.mbb._bigballr_oracle import FIXTURES


def _game(contest: str) -> pl.DataFrame:
    return pl.read_parquet(FIXTURES / "team_attribution.parquet").filter(pl.col("game_id") == contest)


@pytest.mark.parametrize("simple", [True, False])
@pytest.mark.parametrize(
    ("contest", "player", "opponent", "assists"),
    [
        ("1107655", "AL.NOLEN", "Tennessee Tech", 7),  # MBB 2010
        ("878228", "LEAH.COTTON", "NIU", 6),  # WBB 2011
    ],
)
def test_deadball_rebound_does_not_duplicate_assists(
    contest: str, player: str, opponent: str, assists: int, simple: bool
) -> None:
    stats = ncaa_mbb_player_stats if contest == "1107655" else ncaa_wbb_player_stats
    pbp = _game(contest)
    rows = stats(pbp, simple=simple).filter(pl.col("player") == player)
    assert rows.select("team", "ast").rows() == [("Minnesota", assists), (opponent, 0)]
    # A partial capture retains the opponent deadball row and Minnesota's
    # assisted baskets but lacks the assister's own primary events.
    partial = pbp.filter(~((pl.col("event_team") == "Minnesota") & (pl.col("player_1") == player)))
    assert stats(partial, simple=simple).filter(pl.col("player") == player).select("team", "ast").rows() == [
        (opponent, 0)
    ]


def test_opposing_harris_players_get_separate_starts_minutes_and_assists() -> None:
    # WBB 2019. The feed calls both Akia Harris and Akiya Harris AKIA.HARRIS.
    rows = ncaa_wbb_player_stats(_game("1625523"), multi_games=True).filter(pl.col("player") == "AKIA.HARRIS")
    assert rows.select("team", "gs", "mins", "o_poss", "ast", "ast_half", "ast_trans", "pts", "pf").rows() == [
        ("Tennessee St.", 0, 1.867, 4, 0, 0, 0, 0, 1),
        ("Tennessee Tech", 1, 35, 66, 2, 2, 0, 11, 0),
    ]


def test_unique_assister_preserved_when_wrong_basket_has_assist() -> None:
    # MBB 2018. One of Sam's three official assists is attached to an
    # Alabama A&M basket. Only Southern U. has him on the court.
    rows = ncaa_mbb_player_stats(_game("20348")).filter(pl.col("player") == "JARED.SAM")
    assert rows.select("team", "ast").rows() == [("Southern U.", 3)]


def test_partial_lineup_cannot_establish_an_opponent_assist() -> None:
    pbp = _game("20348").with_columns(pl.lit(None).alias("away_1"))
    rows = ncaa_mbb_player_stats(pbp).filter(pl.col("player") == "JARED.SAM")
    assert rows.select("team", "ast").rows() == [("Southern U.", 2)]


def test_missing_assist_and_lineup_data_keep_primary_counts() -> None:
    pbp = _game("1625523").with_columns(
        pl.lit(None).alias("player_2"),
        *(pl.lit(None).alias(f"{side}_{i}") for side in ("home", "away") for i in range(1, 6)),
    )
    rows = ncaa_wbb_player_stats(pbp, multi_games=True).filter(pl.col("player") == "AKIA.HARRIS")
    assert rows.select("team", "gs", "mins", "ast", "pts", "pf").rows() == [
        ("Tennessee St.", 0, 0, 0, 0, 1),
        ("Tennessee Tech", 0, 0, 0, 11, 0),
    ]


def test_player_box_does_not_borrow_opposing_roster_id(tmp_path: Path) -> None:
    # Relevant fields only from the 2019 WBB team list and side rosters.
    teams = tmp_path / "wbb/teams/json"
    rosters = tmp_path / "wbb/rosters/json/2019"
    teams.mkdir(parents=True)
    rosters.mkdir(parents=True)
    sides = {
        "451839": ("Tennessee St.", "6081197", "Akiya Harris"),
        "451840": ("Tennessee Tech", "5781513", "Akia Harris"),
    }
    (teams / "2019.json").write_text(json.dumps([{"team": row[0], "ncaa_team_id": k} for k, row in sides.items()]))
    for team_id, (team, player_id, name) in sides.items():
        (rosters / f"{team_id}.json").write_text(
            json.dumps([{"team": team, "player_id": player_id, "clean_name": name}])
        )
    pbp = _game("1625523")
    rows = ncaa_wbb_player_stats(pbp).filter(pl.col("player") == "AKIA.HARRIS").to_dicts()
    enrich_parsed(
        {"contest_id": "1625523", "pbp": pbp.head(1).to_dicts(), "player_box": rows},
        root=tmp_path,
        league="wbb",
        season=2019,
    )
    assert [(r["team"], r["player_id"], r["clean_name"]) for r in rows] == [
        ("Tennessee St.", None, None),
        ("Tennessee Tech", "5781513", "Akia Harris"),
    ]

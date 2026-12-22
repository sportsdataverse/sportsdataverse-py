"""Basketball season stats from play-by-play against ESPN's box score.

Real games; provenance and season-wide agreement in ``tests/fixtures/basketball_season_stats/README.md``.
"""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path

import pandas as pd
import polars as pl
import pytest

import sportsdataverse as sdv

FIXTURES = Path(__file__).parent / "fixtures" / "basketball_season_stats"
LEAGUES = ["nba", "wnba", "mbb", "wbb"]
STATS = [
    *("points", "field_goals_made", "field_goals_attempted", "three_point_field_goals_made"),
    *("three_point_field_goals_attempted", "free_throws_made", "free_throws_attempted", "offensive_rebounds"),
    *("defensive_rebounds", "assists", "steals", "blocks", "turnovers", "fouls"),
]
ALL_STAR, PLAY_IN, PLAYOFF = 401752957, 401766462, 401768037
#: Louisville at Arkansas State, November 2007: the feed has no turnovers or blocks and only some assists and steals.
EARLY_COLLEGE = 273140045
NOT_RECORDED = {"assists", "steals", "blocks", "turnovers"}


def _plays(league: str) -> pl.DataFrame:
    return pl.read_parquet(FIXTURES / f"pbp_{league}.parquet")


def _box(kind: str, league: str) -> pl.DataFrame:
    box = pl.read_parquet(FIXTURES / f"box_{kind}.parquet")
    return box.filter((pl.col("league") == league) & (pl.col("game_id") != ALL_STAR))


def _stats(league: str, kind: str) -> Callable[..., pl.DataFrame]:
    return getattr(getattr(sdv, league), f"calculate_{league}_{kind}_stats")


def _differences(box: pl.DataFrame, ours: pl.DataFrame, keys: list[str]) -> list[tuple[object, ...]]:
    """``(*keys, stat, box, ours)`` wherever the two disagree on a stat the feed records."""
    both = box.join(ours, on=keys, how="left", suffix="_ours")
    out: list[tuple[object, ...]] = []
    for stat in STATS:
        rows = both.with_columns(pl.col(f"{stat}_ours").fill_null(0))
        if stat in NOT_RECORDED:
            rows = rows.filter(pl.col("game_id") != EARLY_COLLEGE)
        rows = rows.filter(pl.col(stat) != pl.col(f"{stat}_ours"))
        out += [(*r[:-2], stat, *r[-2:]) for r in rows.select(*keys, stat, f"{stat}_ours").rows()]
    return out


@pytest.mark.parametrize("league", LEAGUES)
def test_player_games_equal_the_box_score(league: str) -> None:
    ours = _stats(league, "player")(_plays(league), summary_level="game")
    box = _box("player", league).rename({"athlete_id": "player_id"})
    assert _differences(box, ours, ["game_id", "team_id", "player_id"]) == []
    # and nobody is added: a coach's technical foul names a coach
    extra = ours.join(box, on=["game_id", "player_id"], how="anti")
    assert extra.filter(pl.sum_horizontal(STATS) > 0).is_empty()


@pytest.mark.parametrize("league", LEAGUES)
def test_team_games_equal_the_box_score(league: str) -> None:
    ours = _stats(league, "team")(_plays(league), summary_level="game")
    # ESPN's total_turnovers has the team's own, its turnovers only the players' in the NBA and WNBA
    box = _box("team", league).with_columns(turnovers=pl.col("total_turnovers"))
    differences = _differences(box, ours, ["game_id", "team_id"])
    # a technical foul the box counts and we keep apart, and one foul the feed does not have
    known = {(401706370, 2459, "fouls", 31, 30), (401721246, 2400, "fouls", 24, 25)}
    assert set(differences) == (known if league == "mbb" else set())


def test_all_star_games_are_left_out() -> None:
    plays = _plays("nba")
    assert plays.filter(pl.col("game_id") == ALL_STAR).height == 120
    teams = sdv.nba.calculate_nba_team_stats(plays)
    assert not teams.filter(pl.col("team").str.starts_with("Team")).height
    players = sdv.nba.calculate_nba_player_stats(plays, summary_level="game")
    assert ALL_STAR not in players["game_id"].to_list()


def test_season_type_picks_the_games() -> None:
    def games(season_type: str) -> set[int]:
        frame = sdv.nba.calculate_nba_team_stats(_plays("nba"), summary_level="game", season_type=season_type)
        return set(frame["game_id"].to_list())

    assert games("regular") == {401071007, 401070747}
    assert games("postseason") == {PLAYOFF}
    assert games("both") == {401071007, 401070747, PLAY_IN, PLAYOFF}


def test_college_plays_before_2009_have_no_turnovers_blocks_or_possessions() -> None:
    plays = _plays("mbb").filter(pl.col("game_id") == EARLY_COLLEGE)
    teams = sdv.mbb.calculate_mbb_team_stats(plays)
    players = sdv.mbb.calculate_mbb_player_stats(plays)
    for frame in (teams, players):
        assert frame["turnovers"].null_count() == frame["blocks"].null_count() == frame.height
    # nothing that needs the turnovers may be a number either
    for column in ("possessions", "offensive_rating", "turnover_pct"):
        assert teams[column].null_count() == teams.height, column
    later = sdv.mbb.calculate_mbb_team_stats(_plays("mbb").filter(pl.col("season") == 2025))
    assert later["possessions"].null_count() == 0


def test_free_throws_without_a_shooter_role_still_count() -> None:
    plays = _plays("mbb").filter(pl.col("is_free_throw") & pl.col("shooter_player_id").is_null())
    assert plays.height > 50, "the February 2025 games were picked for these"


def test_seasons_add_up_the_games() -> None:
    plays = _plays("wbb")
    season = sdv.wbb.calculate_wbb_player_stats(plays)
    assert season["team"].null_count() == season["player_name"].null_count() == 0
    games = sdv.wbb.calculate_wbb_player_stats(plays, summary_level="game")
    summed = games.group_by("player_id").agg(pl.len().alias("games"), pl.col(STATS).sum())
    both = season.join(summed, on="player_id", suffix="_sum", validate="1:1")
    assert both.height == season.height
    for column in ("games", *STATS):
        assert (both[column] == both[f"{column}_sum"]).all(), column


def test_rates_of_one_team_game() -> None:
    """Houston at San Antonio, 2018-11-30, worked by hand from the box score."""
    teams = sdv.nba.calculate_nba_team_stats(_plays("nba"), summary_level="game")
    game = teams.filter(pl.col("game_id") == 401071007)
    box = _box("team", "nba").filter(pl.col("game_id") == 401071007)
    for row in box.iter_rows(named=True):
        ours = game.row(by_predicate=pl.col("team_id") == row["team_id"], named=True)
        other = box.row(by_predicate=pl.col("team_id") != row["team_id"], named=True)
        fga, fgm, threes = (
            row[c] for c in ("field_goals_attempted", "field_goals_made", "three_point_field_goals_made")
        )
        assert ours["effective_field_goal_pct"] == pytest.approx((fgm + 0.5 * threes) / fga)
        assert ours["true_shooting_pct"] == pytest.approx(
            row["points"] / (2 * (fga + 0.44 * row["free_throws_attempted"]))
        )
        rebounds = row["offensive_rebounds"] + other["defensive_rebounds"]
        assert ours["offensive_rebound_pct"] == pytest.approx(row["offensive_rebounds"] / rebounds)
        assert ours["offensive_rating"] == pytest.approx(100 * row["points"] / ours["possessions"])
        assert ours["net_rating"] == pytest.approx(ours["offensive_rating"] - ours["defensive_rating"])


@pytest.mark.parametrize("league", LEAGUES)
def test_pandas_output(league: str) -> None:
    plays = _plays(league)
    for kind in ("player", "team"):
        out = _stats(league, kind)(plays, return_as_pandas=True)
        assert isinstance(out, pd.DataFrame)
        ours = _stats(league, kind)(plays)
        assert list(out.columns) == ours.columns and len(out) == ours.height
        assert out["points"].tolist() == ours["points"].to_list()


@pytest.mark.parametrize("kind", ["player", "team"])
def test_no_plays_keep_the_columns(kind: str) -> None:
    plays = _plays("nba")
    empty = _stats("nba", kind)(plays.clear())
    assert empty.height == 0
    assert empty.schema == _stats("nba", kind)(plays).schema


@pytest.mark.parametrize("kind", ["player", "team"])
def test_bad_arguments_are_named(kind: str) -> None:
    stats = _stats("nba", kind)
    with pytest.raises(ValueError, match="summary_level"):
        stats(_plays("nba"), summary_level="week")
    with pytest.raises(ValueError, match="season_type"):
        stats(_plays("nba"), season_type="preseason")
    with pytest.raises(ValueError, match="text"):
        stats(_plays("nba").drop("text"))

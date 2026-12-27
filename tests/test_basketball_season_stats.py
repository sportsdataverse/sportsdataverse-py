"""Basketball season stats from play-by-play against ESPN's box score.

Real games; provenance and season-wide agreement in ``tests/fixtures/basketball_season_stats/README.md``.
"""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path

import pandas as pd
import polars as pl
import pytest
from polars.testing import assert_frame_equal

import sportsdataverse as sdv

FIXTURES = Path(__file__).parent / "fixtures" / "basketball_season_stats"
LEAGUES = ["nba", "wnba", "mbb", "wbb"]
STATS = [
    *("points", "field_goals_made", "field_goals_attempted", "three_point_field_goals_made"),
    *("three_point_field_goals_attempted", "free_throws_made", "free_throws_attempted", "offensive_rebounds"),
    *("defensive_rebounds", "assists", "steals", "blocks", "turnovers", "fouls"),
]
ALL_STAR, PLAY_IN, PLAYOFF = 401752957, 401766462, 401768037
#: Atlanta at Phoenix, November 2025: three missed heaves, one of Jordan Goodwin's.
HEAVES, GOODWIN = 401810094, 4278402
#: Two men's games, each with a made "Three Point Jumper" worth 3 that put 2 on the score: game -> shooter.
CHANGED_TO_TWO = {401573407: 4897852, 401602633: 5175170}
STEPHEN_CRUZ = 5247650
#: Mount St. Mary's at George Washington, November 2007: the feed has no turnovers or blocks and only some assists and steals.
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
    # and nobody is added, but for a Paul Quinn player whose five shots the plays have and ESPN's box leaves out
    extra = ours.join(box, on=["game_id", "player_id"], how="anti").filter(pl.sum_horizontal(STATS) > 0)
    known = [(401720664, STEPHEN_CRUZ, 4)] if league == "mbb" else []
    assert extra.select("game_id", "player_id", "points").rows() == known


@pytest.mark.parametrize("league", LEAGUES)
def test_team_games_equal_the_box_score(league: str) -> None:
    ours = _stats(league, "team")(_plays(league), summary_level="game")
    # ESPN's total_turnovers has the team's own, its turnovers only the players' in the NBA and WNBA
    box = _box("team", league).with_columns(turnovers=pl.col("total_turnovers"))
    differences = _differences(box, ours, ["game_id", "team_id"])
    # a technical foul the box counts and we keep apart, and one foul the feed does not have
    known = {(401706370, 2459, "fouls", 31, 30), (401721246, 2400, "fouls", 24, 25)}
    assert set(differences) == (known if league == "mbb" else set())


def test_a_technical_from_the_bench_has_a_game_row_but_is_no_game_played() -> None:
    # Tristan Thompson sat out against Memphis on 2025-02-23 and was called for one; he played in the playoffs
    thompson, bench = 6474, 401705385
    plays = _plays("nba").filter(pl.col("game_id").is_in([bench, PLAYOFF]))
    logs = sdv.nba.calculate_nba_player_stats(plays, summary_level="game")
    ours = logs.filter(pl.col("player_id") == thompson).sort("game_id")
    columns = ("game_id", "player_name", "opponent", "technical_fouls", "points", "field_goals_attempted")
    assert ours.select(columns).row(0) == (bench, "Tristan Thompson", "Memphis", 1, 0, 0)
    season = sdv.nba.calculate_nba_player_stats(plays).filter(pl.col("player_id") == thompson)
    assert season.select("games", "technical_fouls").rows() == [(1, 1)]


def test_a_technical_foul_makes_a_player_only_of_someone_named_in_it_or_elsewhere() -> None:
    def called(league: str, game: int) -> tuple[pl.DataFrame, pl.DataFrame]:
        plays = _plays(league).filter((pl.col("game_id") == game) & pl.col("foul_player_id").is_not_null())
        return _plays(league).filter(pl.col("game_id") == game), plays.filter(pl.col("is_technical"))

    # with only the technicals to go by, the player named is still there
    _, fouls = called("nba", 401705385)
    alone = sdv.nba.calculate_nba_player_stats(fouls)
    names = {"Donovan Mitchell", "Desmond Bane", "Ja Morant", "Tristan Thompson", "Evan Mobley"}
    assert set(alone["player_name"]) == names
    assert alone.select("games", "technical_fouls").unique().rows() == [(0, 1)]
    # Tulsa against Los Angeles, 2015-08-28: the Los Angeles coach has an id and no name
    plays, fouls = called("wnba", 400610803)
    coach = fouls.filter(pl.col("foul_player_name").is_null()).select("foul_player_id", "text").rows()
    assert [text.split(" technical")[0] for _, text in coach] == ["Brian Agler"]
    assert coach[0][0] not in sdv.wnba.calculate_wnba_player_stats(plays)["player_id"].to_list()
    # Paul Quinn at Lamar, 2024-11-04: a player the feed gives an id and no name, who also shot
    plays, fouls = called("mbb", 401720664)
    assert fouls.filter(pl.col("foul_player_name").is_null())["text"].to_list() == ["Technical Foul on Stephen Cruz."]
    cruz = sdv.mbb.calculate_mbb_player_stats(plays).filter(pl.col("player_id") == STEPHEN_CRUZ)
    assert cruz.select("points", "games", "technical_fouls").rows() == [(4, 1, 1)]


def test_a_double_foul_counts_for_both_players_and_teams() -> None:
    def fouls(game: int, text: str) -> tuple[set[tuple[object, ...]], dict[str, tuple[int, int]]]:
        plays = _plays("nba").filter((pl.col("game_id") == game) & pl.col("text").str.contains(text))
        columns = ("fouls", "technical_fouls")
        players = sdv.nba.calculate_nba_player_stats(plays, summary_level="game")
        teams = sdv.nba.calculate_nba_team_stats(plays, summary_level="game")
        assert teams["possessions"].sum() <= 1  # one play is still one possession
        rows = players.select("player_name", "team", "opponent", *columns).rows()
        return set(rows), {team: tuple(counts) for team, *counts in teams.select("team", *columns).rows()}

    # the feed's one row is Mitchell's and Cleveland's
    players, teams = fouls(401705385, "^Double technical")
    assert players == {
        ("Donovan Mitchell", "Cleveland", "Memphis", 0, 1),
        ("Desmond Bane", "Memphis", "Cleveland", 0, 1),
    }
    assert teams == {"Cleveland": (0, 1), "Memphis": (0, 1)}
    # Gobert and Porter had a double personal and a double technical foul together
    players, teams = fouls(401705718, "(?i)double (personal|technical)")
    gobert, porter = (
        ("Rudy Gobert", "Minnesota", "Milwaukee", 1, 1),
        ("Kevin Porter Jr.", "Milwaukee", "Minnesota", 1, 1),
    )
    assert players == {gobert, porter}
    assert teams == {"Minnesota": (1, 1), "Milwaukee": (1, 1)}
    # one that names Diabate twice stays one foul
    players, teams = fouls(401705470, "^Double technical")
    assert players == {("Moussa Diabate", "Charlotte", "Cleveland", 0, 1)}
    assert teams == {"Charlotte": (0, 1), "Cleveland": (0, 0)}


def test_a_missed_jumper_from_past_the_arc_is_a_three_only_when_the_text_leaves_it_open() -> None:
    from sportsdataverse._common.basketball_season_stats import NBA, _three

    plays = pl.DataFrame(
        [
            ("Kobe Bryant misses 25-foot step back jumpshot", 0, 25.0, True),
            ("Josh Hart misses 24-foot jumper", 0, 24.0, False),
            ("Paul George  misses 25-foot jumper", 0, 25.0, True),
            ("De'Aaron Fox misses 24-foot pullup jump shot", 0, 24.0, False),
            ("Rudy Gay  misses 23-foot 3-point jumper", 0, 23.0, True),
            ("Josh Hart makes 24-foot jumper", 3, 24.0, True),
            ("Kobe Bryant makes 25-foot step back jumpshot", 2, 25.0, False),
        ],
        schema=["text", "score_value", "shot_distance", "three"],
        orient="row",
    ).with_columns(_corner=pl.lit(False))
    assert plays.select(_three(NBA)).to_series().to_list() == plays["three"].to_list()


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

    regular = {401071007, 401070747, 401705385, 401705470, 401705718, HEAVES}
    assert games("regular") == regular
    assert games("postseason") == {PLAYOFF}
    assert games("both") == regular | {PLAY_IN, PLAYOFF}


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


def test_a_missed_heave_is_no_ones_attempt_and_its_shooter_still_played() -> None:
    plays = _plays("nba").filter(pl.col("game_id") == HEAVES)
    heave = pl.col("text").str.contains("(?i)heave")
    shots, columns = plays.filter(heave), ["field_goals_attempted", "three_point_field_goals_attempted"]
    assert shots["is_made_shot"].to_list() == [False] * 3
    stats = sdv.nba.calculate_nba_team_stats
    assert_frame_equal(
        stats(plays, summary_level="game").select("team_id", *columns).sort("team_id"),
        stats(plays.filter(~heave), summary_level="game").select("team_id", *columns).sort("team_id"),
    )
    only = sdv.nba.calculate_nba_player_stats(shots, summary_level="game").filter(pl.col("player_id") == GOODWIN)
    assert only.select(*columns).row(0) == (0, 0)


@pytest.mark.parametrize("game", CHANGED_TO_TWO)
def test_a_three_that_put_two_on_the_score_is_a_two(game: int) -> None:
    plays = _plays("mbb").filter(pl.col("game_id") == game)
    column = "three_point_field_goals_made"

    def threes(frame: pl.DataFrame) -> int:
        ours = sdv.mbb.calculate_mbb_player_stats(frame, summary_level="game")
        return ours.filter(pl.col("player_id") == CHANGED_TO_TWO[game])[column].item()

    box = (
        _box("player", "mbb")
        .filter((pl.col("game_id") == game) & (pl.col("athlete_id") == CHANGED_TO_TWO[game]))[column]
        .item()
    )
    assert threes(plays) == box
    # without the running score there is only the value and the text to go by
    assert threes(plays.drop("home_score", "away_score")) == box + 1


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

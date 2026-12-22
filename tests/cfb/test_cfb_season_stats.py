"""Season stats from play-by-play against ESPN's box score (``tests/fixtures/cfb_season_stats/README.md``)."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import polars as pl
import pytest

from sportsdataverse.cfb import calculate_cfb_player_stats, calculate_cfb_team_stats, clean_cfb_pbp

FIXTURES = Path(__file__).parents[1] / "fixtures" / "cfb_season_stats"
#: The feed has every play of these three. 401532401 (Fordham at Buffalo) is the one that writes initials.
COMPLETE = [401539479, 401520319, 401551789]
FORDHAM_BUFFALO = 401532401


@pytest.fixture(scope="module")
def espn() -> pl.DataFrame:
    return pl.read_parquet(FIXTURES / "pbp_espn.parquet")


@pytest.fixture(scope="module")
def cfbfastr() -> pl.DataFrame:
    raw = pl.read_parquet(FIXTURES / "pbp_cfbfastr.parquet")
    return clean_cfb_pbp(raw.with_columns(play_type=pl.col("orig_play_type")))


@pytest.fixture(scope="module", params=["espn", "cfbfastr"])
def pbp(request: pytest.FixtureRequest) -> pl.DataFrame:
    """The same games as ``load_cfb_pbp`` and as ``load_cfb_pbp_r`` name them."""
    return request.getfixturevalue(request.param)


def _num(name: str) -> pl.Expr:
    return pl.col(name).cast(pl.Int64)


def _box(category: str, name: str = "box_player.parquet") -> pl.DataFrame:
    box = pl.read_parquet(FIXTURES / name).filter(pl.col("category") == category)
    made = pl.col("completions/passingAttempts").str.split("/")
    columns = {
        "passing": {
            "completions": made.list.get(0, null_on_oob=True).cast(pl.Int64),
            "attempts": made.list.get(1, null_on_oob=True).cast(pl.Int64),
            "passing_yards": _num("passingYards"),
            "passing_tds": _num("passingTouchdowns"),
            "interceptions": _num("interceptions"),
        },
        "rushing": {
            "box_carries": _num("rushingAttempts"),
            "box_yards": _num("rushingYards"),
            "rushing_tds": _num("rushingTouchdowns"),
        },
        "receiving": {
            "receptions": _num("receptions"),
            "receiving_yards": _num("receivingYards"),
            "receiving_tds": _num("receivingTouchdowns"),
        },
    }[category]
    # ESPN lists a team's own kneels and sacks under a negative athlete id
    return box.filter(pl.col("athlete_id") > 0).select("game_id", player_id="athlete_id", **columns)


def _with_box_rushing(stats: pl.DataFrame) -> pl.DataFrame:
    """The official rushing line counts a sack as a carry for a loss."""
    return stats.with_columns(
        pl.col("game_id").cast(pl.Int64),
        box_carries=pl.col("carries") + pl.col("sacks"),
        box_yards=pl.col("rushing_yards") + pl.col("sack_yards"),
    )


@pytest.mark.parametrize("category", ["passing", "rushing", "receiving"])
def test_player_lines_equal_the_box(pbp: pl.DataFrame, category: str) -> None:
    stats = _with_box_rushing(calculate_cfb_player_stats(pbp, summary_level="game"))
    box = _box(category).filter(pl.col("game_id").is_in(COMPLETE)).sort("game_id", "player_id")
    names = [c for c in box.columns if c not in ("game_id", "player_id")]
    got = box.select("game_id", "player_id").join(stats, on=["game_id", "player_id"], how="left", maintain_order="left")
    assert box.height >= 6
    assert got.select(pl.col(names).cast(pl.Int64)).rows() == box.select(names).rows()


def test_team_lines_equal_the_box(espn: pl.DataFrame) -> None:
    stats = calculate_cfb_team_stats(espn, summary_level="game")
    made = pl.col("completionAttempts").str.split("/" if "/" in _team_box()["completionAttempts"][0] else "-")
    box = _team_box().select(
        "game_id",
        "team_id",
        completions=made.list.get(0).cast(pl.Int64),
        attempts=made.list.get(1).cast(pl.Int64),
        interceptions=_num("interceptions"),
    )
    got = box.select("game_id", "team_id").join(stats, on=["game_id", "team_id"], how="left", maintain_order="left")
    names = ["completions", "attempts", "interceptions"]
    assert box.height == 6
    assert got.select(pl.col(names).cast(pl.Int64)).rows() == box.select(names).rows()


def _team_box() -> pl.DataFrame:
    return pl.read_parquet(FIXTURES / "box_team.parquet").filter(pl.col("game_id").is_in(COMPLETE))


def test_offense_and_defense_mirror_each_other(pbp: pl.DataFrame) -> None:
    """What one team gains in a game is what the other allows."""
    stats = calculate_cfb_team_stats(pbp, summary_level="game")
    pairs = stats.join(stats, left_on=["game_id", "team"], right_on=["game_id", "opponent"], suffix="_other")
    assert pairs.height == stats.height == 2 * pbp["game_id"].n_unique()
    allowed = [c for c in stats.columns if c.endswith("_allowed")]
    assert len(allowed) >= 15
    for name in allowed:
        assert pairs[name].to_list() == pytest.approx(pairs[f"{name.removesuffix('_allowed')}_other"].to_list()), name


def test_initials_are_matched_to_the_player(cfbfastr: pl.DataFrame) -> None:
    """This feed writes a touchdown "J.Smith 7 Yd pass from C.Montes", without ids: the scores still reach the player.

    The box gives CJ Montes 23 of 36 for 309 yards and 5 touchdowns, and Cole Snyder 3 touchdowns.
    """
    stats = calculate_cfb_player_stats(cfbfastr.filter(pl.col("game_id") == FORDHAM_BUFFALO))
    passers = stats.filter(pl.col("attempts") > 5)
    box = _box("passing").filter(pl.col("game_id") == FORDHAM_BUFFALO)
    got = box.select("player_id", "passing_tds").join(passers, on="player_id", how="inner", suffix="_ours")
    assert got.height == passers.height == 2
    assert got["passing_tds_ours"].to_list() == got["passing_tds"].to_list()
    montes = passers.filter(pl.col("player_name") == "CJ Montes")
    assert montes.select("completions", "attempts", "passing_yards", "passing_tds").rows() == [(23, 36, 309.0, 5)]
    scorers = stats.filter((pl.col("receiving_tds") > 0) | (pl.col("rushing_tds") > 0))
    assert scorers.height == 7
    assert scorers["player_id"].null_count() == 0


def test_scores_with_passer_and_receiver_swapped_are_put_right(cfbfastr: pl.DataFrame) -> None:
    """cfbfastR's release files "X 7 Yd pass from Y" with X's id as the passer. Nobody throws to himself here."""
    passes = cfbfastr.filter(pl.col("pass_td") == 1)
    swapped = passes.filter(pl.col("completion_player") == pl.col("receiver_player_name"))
    assert swapped.height >= 5
    stats = calculate_cfb_player_stats(passes)
    throwers = stats.filter(pl.col("passing_tds") > 0)
    assert throwers["passing_tds"].sum() == stats["receiving_tds"].sum() == passes.height
    assert throwers["receiving_tds"].sum() == 0


def _cleaned(name: str) -> pl.DataFrame:
    raw = pl.read_parquet(FIXTURES / name)
    return clean_cfb_pbp(raw.with_columns(play_type=pl.coalesce("orig_play_type", "play_type")))


def test_names_written_with_jersey_numbers_equal_the_box() -> None:
    """ "#17 D.Mestemaker pass complete deep right to #4 C.Dorner caught at CLT00": cfbfastR 2025 names no passer there."""
    pbp = _cleaned("pbp_jersey_numbers.parquet")
    unnamed = pbp.filter((pl.col("pass_td") == 1) & pl.col("passer_player_name").is_null())
    assert unnamed.height == 6  # every touchdown pass of the game
    stats = _with_box_rushing(calculate_cfb_player_stats(pbp, summary_level="game"))
    for category in ("passing", "rushing", "receiving"):
        box = _box(category, "box_jersey_numbers.parquet")
        lines = box.join(stats, on=["game_id", "player_id"], how="left", suffix="_ours")
        for column in [c for c in box.columns if c not in ("game_id", "player_id")]:
            ours = lines[f"{column}_ours"].cast(pl.Float64)
            assert ours.to_list() == lines[column].cast(pl.Float64).to_list(), (category, column)
    assert not stats.filter(pl.col("player_name").str.contains("Shotgun|Huddle|#")).height


def test_bowl_games_without_a_season_type_are_postseason() -> None:
    """cfbfastR's 2014-2022 files label no bowl game: 313 of the 314 unlabeled games are bowls filed under week 1."""
    pbp = _cleaned("pbp_bowl_2014.parquet")
    assert pbp["season_type"].null_count() == pbp.height
    both = calculate_cfb_player_stats(pbp, summary_level="game")
    assert both["season_type"].unique().to_list() == ["postseason"]
    assert calculate_cfb_player_stats(pbp, summary_level="game", season_type="postseason").equals(both)
    assert calculate_cfb_player_stats(pbp, season_type="regular").is_empty()
    # the one other unlabeled game (2020, week 3) keeps its blank and only counts under "both"
    unlabeled = pbp.with_columns(week=pl.lit(3))
    assert calculate_cfb_team_stats(unlabeled)["plays"].sum() == calculate_cfb_team_stats(pbp)["plays"].sum()
    assert calculate_cfb_team_stats(unlabeled, season_type="postseason").is_empty()


def test_a_season_is_the_sum_of_its_games(pbp: pl.DataFrame) -> None:
    for calculate, key in ((calculate_cfb_player_stats, "player_name"), (calculate_cfb_team_stats, "team")):
        keys = list(dict.fromkeys(["team", key]))
        season = calculate(pbp).sort(keys)
        games = calculate(pbp, summary_level="game").group_by(keys).agg(pl.col(pl.Int64, pl.Float64).sum()).sort(keys)
        for name in ("carries", "attempts", "passing_yards", "rushing_yards", "passing_epa", "rushing_first_downs"):
            assert season[name].to_list() == pytest.approx(games[name].to_list()), name


def test_season_type_and_subsets(espn: pl.DataFrame) -> None:
    """Michigan and Washington's title game is the only postseason game here."""
    bowl = calculate_cfb_team_stats(espn, season_type="postseason")
    rest = calculate_cfb_team_stats(espn, season_type="regular")
    assert sorted(bowl["team"]) == ["Michigan Wolverines", "Washington Huskies"]
    assert rest.height == 4
    assert calculate_cfb_team_stats(espn).height == 6
    empty = calculate_cfb_player_stats(espn.clear())
    assert empty.height == 0
    assert empty.schema == calculate_cfb_player_stats(espn).schema


def test_no_play_snaps_do_not_count(espn: pl.DataFrame) -> None:
    everything = calculate_cfb_team_stats(espn)["plays"].sum()
    wiped = espn.with_columns(penalty_no_play=pl.lit(True))
    assert everything > 300
    assert calculate_cfb_team_stats(wiped).height == 0


def test_rates_follow_from_the_totals(espn: pl.DataFrame) -> None:
    """Quinn Ewers against Oklahoma State: the NCAA's passing efficiency from his box line."""
    row = calculate_cfb_player_stats(espn).filter(pl.col("player_name") == "Quinn Ewers").row(0, named=True)
    points = 8.4 * row["passing_yards"] + 330 * row["passing_tds"] + 100 * row["completions"]
    assert row["passer_rating"] == pytest.approx((points - 200 * row["interceptions"]) / row["attempts"])
    assert row["yards_per_attempt"] == pytest.approx(row["passing_yards"] / row["attempts"])
    assert calculate_cfb_player_stats(espn).filter(pl.col("carries") == 0)["yards_per_carry"].null_count() > 0


def test_bad_arguments_are_named(espn: pl.DataFrame) -> None:
    for calculate in (calculate_cfb_player_stats, calculate_cfb_team_stats):
        with pytest.raises(ValueError, match="summary_level 'week'"):
            calculate(espn, summary_level="week")
        with pytest.raises(ValueError, match="season_type 'REG'"):
            calculate(espn, season_type="REG")
        with pytest.raises(ValueError, match=r"missing: .*EPA"):
            calculate(espn.drop("EPA"))


def test_pandas(espn: pl.DataFrame) -> None:
    for calculate in (calculate_cfb_player_stats, calculate_cfb_team_stats):
        out = calculate(espn, return_as_pandas=True)
        assert isinstance(out, pd.DataFrame)
        assert out.shape == calculate(espn).shape


@pytest.fixture(scope="module")
def covid() -> pl.DataFrame:
    return pl.read_parquet(FIXTURES / "pbp_2020.parquet")


def test_spring_games_count_and_all_star_games_do_not(covid: pl.DataFrame) -> None:
    def games(season_type: str) -> set[int]:
        frame = calculate_cfb_team_stats(covid, summary_level="game", season_type=season_type)
        return set(frame["game_id"].to_list())

    assert games("regular") == games("both") == {401279078, 401207156, 401207174}
    assert games("postseason") == set()


def test_a_player_has_one_spelling_in_every_game(covid: pl.DataFrame) -> None:
    """The feed has "Willie Taggart" in the first game and "Willie Taggart Jr." in the second."""
    logs = calculate_cfb_player_stats(covid, summary_level="game").filter(pl.col("player_id") == 4433917)
    assert set(logs["game_id"].to_list()) == {401207156, 401207174}
    assert logs["player_name"].n_unique() == 1


def test_games_count_offense_in_one_and_defense_in_another(covid: pl.DataFrame) -> None:
    owls = "Florida Atlantic Owls"
    attacking = (pl.col("game_id") == 401207156) & (pl.col("pos_team") == owls)
    defending = (pl.col("game_id") == 401207174) & (pl.col("def_pos_team") == owls)
    teams = calculate_cfb_team_stats(covid.filter(attacking | defending))
    assert teams.filter(pl.col("team") == owls)["games"].to_list() == [2]


def test_a_play_credited_to_the_team_is_no_players(espn: pl.DataFrame) -> None:
    team_ids = pl.any_horizontal(pl.col("rusher_player_id") < 0, pl.col("passer_player_id") < 0)
    assert espn.filter(team_ids).height
    players = calculate_cfb_player_stats(espn)
    assert players.filter(pl.col("player_name").str.contains("(?i)team")).is_empty()
    # the team keeps them
    carries = calculate_cfb_team_stats(espn)["carries"].sum()
    assert carries > players["carries"].sum()

"""``nba_pbp_canonical`` on three real games from the ``nba_stats_pbp`` release (fixture README)."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nba.nba_pbp_canonical import _ADDED, _name_keys, nba_pbp_canonical

FIXTURE = Path(__file__).parents[1] / "fixtures" / "nba_pbp_canonical" / "nba_pbp_3games.parquet"
NEW = list(_ADDED)


@pytest.fixture(scope="module")
def pbp() -> pl.DataFrame:
    return pl.read_parquet(FIXTURE)


@pytest.fixture(scope="module")
def out(pbp: pl.DataFrame) -> pl.DataFrame:
    return nba_pbp_canonical(pbp)


def test_adds_columns_and_keeps_the_rest(pbp: pl.DataFrame, out: pl.DataFrame) -> None:
    assert out.columns == pbp.columns + NEW
    assert out.select(pbp.columns).equals(pbp)  # no existing value or row order changes
    assert nba_pbp_canonical(out).equals(out)  # runs twice


def test_scores_carry_forward_to_the_final(out: pl.DataFrame) -> None:
    final = (
        out.sort("order_index")
        .group_by("game_id")
        .agg(
            pl.col("home_team_id").first(),
            pl.col("away_team_id").first(),
            pl.col("home_score").last(),
            pl.col("away_score").last(),
        )
    )
    assert sorted(final.rows()) == [
        ("0021500002", 1610612741, 1610612739, 97, 95),  # CHI 97 CLE 95, "0"/"0" placeholders ignored
        ("0022500232", 1610612750, 1610612743, 112, 123),  # the 60-55 "End of 4th Period" row is not read
        ("0022500597", 1610612748, 1610612760, 122, 120),
    ]
    # The one drop is the source's order: an and-one's free throw (101-110) before its layup (100-110).
    drops = out.sort("game_id", "order_index").filter(
        (pl.col("home_score").diff().over("game_id") < 0) | (pl.col("away_score").diff().over("game_id") < 0)
    )
    assert drops.select("game_id", "order_index", "home_score").rows() == [("0022500232", 455, 100)]
    assert out.dtypes[out.columns.index("home_score")] == pl.Int64


def test_free_throw_numbers(out: pl.DataFrame) -> None:
    ft = out.filter(pl.col("action_type") == "Free Throw").select("sub_type", "ft_number", "ft_attempts").unique()
    got = {r[0]: r[1:] for r in ft.rows()}
    assert got["Free Throw 2 of 3"] == (2, 3)
    assert got["Free Throw Flagrant 1 of 2"] == (1, 2)
    assert got["Free Throw Technical"] == (None, None)
    assert (
        out.filter(pl.col("action_type") != "Free Throw")["ft_number"].null_count()
        == out.filter(pl.col("action_type") != "Free Throw").height
    )


def test_fouls(out: pl.DataFrame) -> None:
    fouls = out.filter(pl.col("action_type") == "Foul")
    assert fouls["foul_class"].null_count() == 0
    assert out.filter(pl.col("action_type") != "Foul")["foul_class"].null_count() == out.height - fouls.height
    by_sub = dict(fouls.select("sub_type", "foul_class").unique().rows())
    assert by_sub["Shooting"] == "personal"
    assert by_sub["Offensive Charge"] == "offensive"
    assert by_sub["Technical"] == "technical"
    assert fouls.filter(pl.col("is_shooting_foul"))["sub_type"].unique().to_list() == ["Shooting"]
    assert fouls.filter(pl.col("is_looseball_foul"))["sub_type"].unique().to_list() == ["Loose Ball"]
    assert out.filter(pl.col("is_flagrant"))["sub_type"].to_list() == ["Flagrant Type 1"]
    assert out.select(pl.col("is_shooting_foul", "is_looseball_foul", "is_flagrant").null_count()).row(0) == (0, 0, 0)


def test_turnovers(out: pl.DataFrame) -> None:
    to = out.filter(pl.col("action_type") == "Turnover")
    by_sub = dict(to.select("sub_type", "turnover_type").unique().rows())
    assert by_sub["Bad Pass"] == "badpass"
    assert by_sub["Out of Bounds Lost Ball Turnover"] == "lostball"
    assert by_sub["Shot Clock Turnover"] == "shotclock"
    assert by_sub["Foul"] == "offensive"  # 2016's name for an offensive-foul turnover
    assert by_sub["Poss Lost Ball Turnover"] == "lostball"
    assert set(to.filter(pl.col("turnover_type") == "other")["sub_type"]) <= {"Backcourt Turnover", "Inbound Turnover"}
    team = to.filter(pl.col("is_team_turnover"))
    assert team.height == 3 and (team["player_name"].fill_null("") == "").all()
    assert not out.filter(pl.col("action_type") != "Turnover")["is_team_turnover"].any()


def test_timeouts_and_challenges(out: pl.DataFrame) -> None:
    assert dict(out["timeout_type"].drop_nulls().value_counts().rows()) == {"full": 35, "short": 2, "challenge": 1}
    ch = out.filter(pl.col("challenge_outcome").is_not_null()).select("sub_type", "challenge_outcome").unique()
    assert {r[1] for r in ch.rows() if "Overturn" in r[0]} == {"accepted"}
    assert {r[1] for r in ch.rows() if "Overturn" not in r[0]} == {"rejected"}


def test_assisters(out: pl.DataFrame) -> None:
    a = out.filter(pl.col("assist_player_name").is_not_null())
    ids = {(g, n): i for g, n, i in a.select("game_id", "assist_player_name", "assist_player_id").unique().rows()}
    assert ids[("0022500597", "Jovic")] == 1631107  # Jović, accents folded
    assert ids[("0022500597", "Jal. Williams")] == 1631114  # own rows tell Jalen ...
    assert ids[("0022500597", "Jay. Williams")] == 1631119  # ... from Jaylin, both "J. Williams"
    assert ids[("0022500597", "K. Williams")] is None  # Kenrich has no row of his own
    assert ids[("0021500002", "Butler")] == 202710  # the release names him "Butler III"
    assert a["assist_player_id"].null_count() == 1
    assert (a["assist_player_id"] != a["person_id"].cast(pl.Int64)).all()  # never the shooter


def test_a_name_two_teammates_share_points_to_nobody(pbp: pl.DataFrame) -> None:
    okc = pbp.filter((pl.col("game_id") == "0022500597") & (pl.col("player_name") == "Williams"))
    assert okc["person_id"].n_unique() == 2  # Jalen and Jaylin
    people = okc.select("game_id", "team_id", pl.col("person_id").cast(pl.Int64), "player_name", "player_name_i")
    assert _name_keys(people, ("player_name", "player_name_i")).height == 0  # "Williams", "J. Williams" dropped


def test_missing_column_and_empty_input(pbp: pl.DataFrame) -> None:
    with pytest.raises(ValueError, match="score_home"):
        nba_pbp_canonical(pbp.drop("score_home"))
    empty = nba_pbp_canonical(pbp.head(0))
    assert empty.height == 0 and empty.columns == pbp.columns + NEW


def test_pandas_keeps_nullable_ids(pbp: pl.DataFrame) -> None:
    pdf = nba_pbp_canonical(pbp, return_as_pandas=True)
    assert str(pdf["assist_player_id"].dtype) in {"Int64", "int64[pyarrow]"}

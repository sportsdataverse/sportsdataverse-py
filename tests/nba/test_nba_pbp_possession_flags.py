"""``nba_pbp_possession_flags`` on the nine ``nba_pbp_canonical`` fixture games and their release possessions."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nba.nba_pbp_canonical import _POSS_ADDED, nba_pbp_possession_flags

FIX = Path(__file__).parents[1] / "fixtures" / "nba_pbp_canonical"


@pytest.fixture(scope="module")
def pbp() -> pl.DataFrame:
    return pl.read_parquet(FIX / "nba_pbp_canonical.parquet")


@pytest.fixture(scope="module")
def poss() -> pl.DataFrame:
    return pl.read_parquet(FIX / "nba_possessions.parquet")


@pytest.fixture(scope="module")
def out(pbp: pl.DataFrame, poss: pl.DataFrame) -> pl.DataFrame:
    return nba_pbp_possession_flags(pbp, poss)


def test_appends_columns_and_keeps_rows(pbp: pl.DataFrame, poss: pl.DataFrame, out: pl.DataFrame) -> None:
    assert out.columns == pbp.columns + list(_POSS_ADDED)
    assert out.select(pbp.columns).equals(pbp)
    assert nba_pbp_possession_flags(out, poss).equals(out)  # runs twice
    assert [out.schema[c] for c in _POSS_ADDED] == [pl.Int64, pl.Int64, pl.Boolean, pl.Boolean]


def test_rows_without_a_held_possession_get_nulls(pbp: pl.DataFrame, out: pl.DataFrame) -> None:
    # the 21 rows with no possession_number, plus 0022500232's trailing possession 202, which the release omits
    nulls = out.filter(pl.col("offense_team_id").is_null())
    assert nulls.height == pbp["possession_number"].null_count() + 2
    assert nulls.filter(pl.col("possession_number").is_not_null()).select(
        "game_id", "possession_number"
    ).unique().rows() == [("0022500232", 202)]


def test_offense_is_the_shooters_team(out: pl.DataFrame) -> None:
    made = out.filter((pl.col("action_type").str.strip_chars() == "Made Shot") & (pl.col("team_id") != 0))
    off = made.filter(pl.col("offense_team_id") != pl.col("team_id")).group_by("game_id").len()
    # Only in the two games whose release possessions are off: 0020000376 is one of the 11 padded 2001 games the
    # producer built 4 possessions for, and in 0022500232 the and-one's free throw ordered before its layup shifts
    # the numbering after it. Over whole seasons the offense is the shooter's team on 99.92-99.99% of made shots.
    assert sorted(off.rows()) == [("0020000376", 34), ("0022500232", 10)]
    assert (made["offense_team_id"] != made["defense_team_id"]).all()


def test_flags_come_from_the_possessions(out: pl.DataFrame, poss: pl.DataFrame) -> None:
    per_poss = (
        out.filter(pl.col("is_transition").is_not_null())
        .group_by("game_id", "possession_number")
        .agg(pl.col("is_transition").first(), pl.col("is_garbage_time").first())
    )
    held = per_poss.join(
        poss.select(
            "game_id", "possession_number", pl.col("is_transition").alias("t"), pl.col("is_garbage_time").alias("g")
        ),
        on=["game_id", "possession_number"],
    )
    assert held.height == per_poss.height and (held["is_transition"] == held["t"]).all()
    assert (held["is_garbage_time"] == held["g"]).all()
    garbage = out.filter(pl.col("is_garbage_time") == True)["game_id"].unique().to_list()
    assert garbage == ["0029600021"]  # 1997 DAL 94 SAC 107: the only one of the nine with garbage time


def test_duplicate_possession_and_missing_column(pbp: pl.DataFrame, poss: pl.DataFrame) -> None:
    with pytest.raises(ValueError, match="appears twice"):
        nba_pbp_possession_flags(pbp, pl.concat([poss, poss.head(1)]))
    with pytest.raises(ValueError, match="possessions is missing column"):
        nba_pbp_possession_flags(pbp, poss.drop("is_garbage_time"))
    with pytest.raises(ValueError, match="pbp is missing column"):
        nba_pbp_possession_flags(pbp.drop("possession_number"), poss)


def test_pandas_keeps_nullable_ids(pbp: pl.DataFrame, poss: pl.DataFrame) -> None:
    pdf = nba_pbp_possession_flags(pbp, poss, return_as_pandas=True)
    assert str(pdf["offense_team_id"].dtype) in {"Int64", "int64[pyarrow]"}

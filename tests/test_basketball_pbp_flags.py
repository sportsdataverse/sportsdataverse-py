"""``espn_descriptor_flags`` on real ESPN basketball rows.

Fixtures: the committed ESPN summary captures (``tests/fixtures/espn/basketball_pbp/``, through the
release builders) and 2027 release slices (``tests/fixtures/bb_pbp_descriptor_flags/``, provenance in
its README). Every count is checked against what the text itself says, so a rule that stops
matching fails here.
"""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse._basketball_pbp_flags import DESCRIPTOR_SCHEMA, espn_descriptor_flags

FIX = Path(__file__).parent / "fixtures" / "bb_pbp_descriptor_flags"


@pytest.fixture(scope="module")
def mbb() -> pl.DataFrame:
    return espn_descriptor_flags(pl.read_parquet(FIX / "espn_mbb_pbp_2027.parquet"))


@pytest.fixture(scope="module")
def nba() -> pl.DataFrame:
    return espn_descriptor_flags(pl.read_parquet(FIX / "espn_nba_pbp_2027.parquet"))


def _n(df: pl.DataFrame, expr: pl.Expr) -> int:
    return df.filter(expr).height


def test_columns_and_dtypes(mbb: pl.DataFrame) -> None:
    src = pl.read_parquet(FIX / "espn_mbb_pbp_2027.parquet")
    assert mbb.columns == src.columns + list(DESCRIPTOR_SCHEMA)
    assert {c: mbb.schema[c] for c in DESCRIPTOR_SCHEMA} == DESCRIPTOR_SCHEMA
    assert mbb.height == src.height


def test_empty_frame_gets_typed_columns() -> None:
    out = espn_descriptor_flags(pl.DataFrame(schema={"game_id": pl.Int32}))
    assert out.height == 0 and {c: out.schema[c] for c in DESCRIPTOR_SCHEMA} == DESCRIPTOR_SCHEMA


def test_missing_column_raises() -> None:
    with pytest.raises(ValueError, match="clock_display_value"):
        espn_descriptor_flags(pl.DataFrame({"game_id": [1], "type_text": ["x"], "text": ["y"]}))


@pytest.mark.parametrize("lg", ["mbb", "nba"])
def test_text_counts(lg: str, request: pytest.FixtureRequest) -> None:
    df: pl.DataFrame = request.getfixturevalue(lg)
    tx = pl.col("text").str.to_lowercase()
    assert _n(df, pl.col("is_assisted") == True) == _n(df, tx.str.contains("assist"))
    for flag, word in [("is_pullup", "pullup"), ("is_step_back", "step back"), ("is_driving", "driving")]:
        on_fga = (pl.col("is_field_goal") == True) & (
            tx.str.contains(word) | pl.col("type_text").str.to_lowercase().str.contains(word)
        )
        assert _n(df, pl.col(flag) == True) == _n(df, on_fga), flag
    fga = df.filter(pl.col("is_field_goal") == True)
    assert fga["shot_family"].null_count() == 0
    assert df.filter(pl.col("is_field_goal") == False)["shot_family"].null_count() == df.height - fga.height
    ft = df.filter(pl.col("is_free_throw") == True)
    assert ft.height and ft["ft_number"].null_count() == ft.filter(pl.col("ft_kind") == "technical").height
    assert (ft["ft_number"] <= ft["ft_attempts"]).all()
    tov = df.filter(pl.col("is_turnover") == True)
    assert tov.height and tov["turnover_type_std"].null_count() == 0


def test_college_links_blocks_and_steals_to_the_row_before(mbb: pl.DataFrame) -> None:
    # every block row belongs to one blocked shot (next row, or after the rebound); same for steals
    assert _n(mbb, pl.col("is_blocked") == True) == _n(mbb, pl.col("type_text") == "Block Shot")
    assert _n(mbb, pl.col("is_live_ball_turnover") == True) == _n(mbb, pl.col("type_text") == "Steal")
    assert _n(mbb, pl.col("is_steal") == True) == _n(mbb, pl.col("type_text") == "Steal")


def test_college_foul_class_is_unknown_but_technicals_are_named(mbb: pl.DataFrame) -> None:
    personal = mbb.filter(pl.col("type_text") == "PersonalFoul")
    assert personal.height and personal["foul_class"].null_count() == personal.height
    assert personal["is_shooting_foul"].null_count() == personal.height
    assert (mbb.filter(pl.col("type_text") == "Technical Foul")["foul_class"] == "technical").all()
    assert mbb.filter(pl.col("is_foul") == False)["is_shooting_foul"].null_count() == 0


def test_college_challenge_reads_the_text_not_the_swapped_label(mbb: pl.DataFrame) -> None:
    ch = mbb.filter(pl.col("type_text").str.contains("Challenge"))
    assert ch.height
    for row in ch.iter_rows(named=True):
        text = row["text"].lower()
        want = "overturned" if "(overturned)" in text else "stands"
        assert row["challenge_outcome"] == want
        assert row["challenge_timeout_retained"] == ("retain" in text)


def test_college_five_second_inbound(mbb: pl.DataFrame) -> None:
    rows = mbb.filter(pl.col("text").str.contains("5 sec inbound"))
    assert rows.height and (rows["turnover_type_std"] == "five_seconds").all()
    assert (rows["is_team_turnover"] == True).all()


def test_nba_type_labels(nba: pl.DataFrame) -> None:
    fouls = nba.filter(pl.col("is_foul") == True)
    assert fouls["foul_class"].null_count() == 0
    assert (nba.filter(pl.col("type_text") == "Shooting Foul")["is_shooting_foul"] == True).all()
    assert (nba.filter(pl.col("type_text").str.contains("Flagrant Foul"))["is_flagrant"] == True).all()
    blocks = nba.filter(pl.col("text").str.contains(" blocks "))
    assert blocks.height and (blocks["is_blocked"] == True).all() and (blocks["is_block"] == True).all()
    stands = nba.filter(pl.col("type_text") == "Coach's Challenge (Stands)")
    assert stands.height and (stands["challenge_outcome"] == "stands").all()


def test_links_stop_at_the_game_boundary(mbb: pl.DataFrame) -> None:
    # a missed shot ending game A must not take the block that opens game B
    src = pl.read_parquet(FIX / "espn_mbb_pbp_2027.parquet")
    block = src.filter(pl.col("type_text") == "Block Shot").head(1)
    shot = src.filter((pl.col("type_text") == "LayUpShot") & (pl.col("scoring_play") == False)).head(1)
    clock = shot["clock_display_value"]
    frame = pl.concat(
        [
            shot.with_columns(pl.lit(1, dtype=pl.Int32).alias("game_id")),
            block.with_columns(pl.lit(2, dtype=pl.Int32).alias("game_id"), clock.alias("clock_display_value")),
        ]
    )
    assert espn_descriptor_flags(frame)["is_blocked"].to_list() == [False, False]
    same = frame.with_columns(pl.lit(1, dtype=pl.Int32).alias("game_id"))
    assert espn_descriptor_flags(same)["is_blocked"].to_list() == [True, False]

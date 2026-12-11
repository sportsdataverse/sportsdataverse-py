"""The NCAA release consumers read both the data build's old names and sdv-py's NCAA column names.

A release built on :func:`~sportsdataverse.mbb.mbb_ncaa_descriptors.add_ncaa_pbp_columns` carries the qualifier
columns (``points_in_paint``, ``from_turnover``) and ``is_assisted``; seasons built before carry ``is_paint``,
``is_from_turnover`` and ``assist_player``. Each consumer gives the same answer on either.
"""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.mbb import mbb_shot_zone_profiles as msz
from sportsdataverse.mbb.mbb_epv import ncaa_epv_inputs
from sportsdataverse.mbb.mbb_ncaa_descriptors import NCAA_PBP_ADDED_SCHEMA, add_ncaa_pbp_columns
from sportsdataverse.mbb.mbb_ncaa_qualifiers import _QUALIFIER_SCHEMA
from sportsdataverse.mbb.ncaa_pbp.to_espn_summary import _tally
from tests.mbb.test_mbb_ncaa_descriptors import V1, V2, _parse

FIX = Path(__file__).resolve().parents[1] / "fixtures"


def test_epv_reads_points_in_paint() -> None:
    old = pl.read_parquet(FIX / "bb_epv" / "mbb_pbp_2025.parquet")
    new = old.with_columns(pl.col("is_paint").cast(pl.Int8).alias("points_in_paint")).drop("is_paint")
    assert old["is_paint"].sum() > 0
    for a, b in zip(ncaa_epv_inputs(old), ncaa_epv_inputs(new), strict=True):
        assert a.equals(b)


def test_shot_zones_read_is_assisted() -> None:
    shots = pl.read_parquet(FIX / "bb_shot_zones" / "ncaa_mbb_shots_2025.parquet")
    old = pl.read_parquet(FIX / "bb_shot_zones" / "ncaa_mbb_pbp_fg_2025.parquet")
    new = old.with_columns(pl.col("assist_player").is_not_null().alias("is_assisted")).drop("assist_player")
    a, b = msz.ncaa_shot_zone_rows(shots, old), msz.ncaa_shot_zone_rows(shots, new)
    assert a["assisted"].sum() > 0 and a.equals(b)


def test_the_summary_reads_from_turnover() -> None:
    _, df = _parse("qualifiers/pbp_6388769")
    # the release's ESPN team ids, which the summary sides by; stand-ins from the two team names
    ids = {"home_espn_team_id": pl.lit(1), "away_espn_team_id": pl.lit(2)}
    team = pl.when(pl.col("event_team") == pl.col("home")).then(1).when(pl.col("event_team") == pl.col("away")).then(2)
    df = df.with_columns(**ids, event_team_espn_team_id=team)
    assert df["from_turnover"].sum() > 0
    old = df.with_columns((pl.col("from_turnover") == 1).alias("is_from_turnover")).drop("from_turnover")
    new_sides, old_sides = _tally(df.to_dicts())[1], _tally(old.to_dicts())[1]
    assert new_sides == old_sides and new_sides["home"]["to_pts"] + new_sides["away"]["to_pts"] > 0


@pytest.mark.parametrize("name", [*list(V2)[:2], *V1])
def test_rows_parsed_before_the_qualifiers_get_them(name: str) -> None:
    # a data build's parsed JSON from before the qualifier columns: they are read from the text first
    _, df = _parse(name)
    older = df.drop(*_QUALIFIER_SCHEMA, *NCAA_PBP_ADDED_SCHEMA)
    again = add_ncaa_pbp_columns(older)
    assert set(again.columns) == set(df.columns)
    assert again.select(df.columns).equals(df)

"""ACC-0355: the first row of a game with a penalty in its text gets an EPA.

ESPN's 2006-2008 NFL feed often has no opening-kickoff row, so a game's first row is a scrimmage
play. When that play carries a penalty in its text, ``calculate_epa`` adds ``EP_between``, which reads
the previous play's ``EP_end``; with no previous play it was null, so the published EPA was null on
exactly these 10 rows of ``espn_nfl_pbp`` (3 in 2006, 4 in 2007, 3 in 2008).

Fixture: ``tests/fixtures/nfl_ep_wp/espn_opening_penalty_2006_2008.parquet``, the first three rows of
each affected game from the ``espn_nfl_pbp`` release, with the release's own ``EPA`` as ``EPA_release``
and ``EPA_before_fix`` (calculate_epa's output before the fix) as the reference for the rows the fix must
not move.
"""

from __future__ import annotations

from pathlib import Path

import polars as pl

from sportsdataverse.nfl.ep_wp import calculate_epa

_FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "nfl_ep_wp" / "espn_opening_penalty_2006_2008.parquet"


def _derive() -> pl.DataFrame:
    rows = pl.read_parquet(_FIXTURE)
    out = calculate_epa(rows.drop("EPA_before_fix", "EPA_release", "season"))
    return (
        rows.select("season", "game_id", "game_play_number", "EPA_before_fix", "EPA_release")
        .with_columns(out["EPA"], out["EP_start"], out["EP_end"], out["EP_between"])
        .with_columns(pl.int_range(pl.len()).over("game_id").alias("ix"))
    )


def test_game_opening_penalty_row_gets_epa():
    first = _derive().filter(pl.col("ix") == 0)
    assert first.height == 10
    assert first.group_by("season").len().sort("season").rows() == [(2006, 3), (2007, 4), (2008, 3)]
    assert first["EPA"].null_count() == 0
    assert first["EP_between"].to_list() == [0.0] * 10
    assert ((first["EPA"] - (first["EP_end"] - first["EP_start"])).abs() < 1e-12).all()
    # 261112004: L.Tomlinson's 1-yard run, wiped out by SD unnecessary roughness, 1st and 10 at the SD 25.
    assert abs(first.filter(pl.col("game_id") == 261112004)["EPA"].item() - (-1.9641413507051766)) < 1e-9
    # nflverse (play_by_play_2006, 2006_10_SD_CIN play 108, the same play) has epa -1.429: the same sign
    # and size; the two EP models differ, so the values are not equal.
    assert abs(first.filter(pl.col("game_id") == 261112004)["EPA"].item() - (-1.4293239668279167)) < 0.6
    # the release published null EPA on exactly these rows
    assert first["EPA_release"].null_count() == 10


def test_later_rows_are_unchanged():
    later = _derive().filter(pl.col("ix") > 0)
    assert later.height == 20
    same = (later["EPA"].is_null() & later["EPA_before_fix"].is_null()) | (
        (later["EPA"] - later["EPA_before_fix"]).abs() < 1e-12
    )
    assert same.all()
    # each game's second row matches the published EPA; the third row's EP_end reads the next play, which
    # the three-row fixture cuts off, so it is checked against EPA_before_fix only
    second = later.filter(pl.col("ix") == 1)
    assert second.height == 10
    assert ((second["EPA"] - second["EPA_release"]).abs() < 1e-12).all()

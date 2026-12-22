"""The men's quarters-shape clock repair (NM-0527) on real stored finals.

Pre-2023 ``hoopR-mbb-raw`` finals carry ``start.game_seconds_remaining`` 600 (first half, first overtime)
or 1200 (second half) seconds high; the period clock beside it is right. Fixtures (provenance in
``tests/fixtures/espn/basketball_pbp/README.md``), the old shape in ``halves_clock/``, the last in ``final/``:

* ``mbb_final_323282239`` (SDCC at CSUF, 2012-13), regulation;
* ``mbb_final_400915503`` (UCI at CAL, 2016-17), one overtime;
* ``mbb_final_401408636`` (UNC vs KU, 2022 title game), regulation;
* ``mbb_final_401364414`` (MSU at MD, 2021-22), one event-order repair (R1, 2nd 17:15);
* ``mbb_final_401574445`` (2023-24), the 2023+ halves shape, whose clock is right.

Expected clocks are read off ``clock_display_value`` and ``period_number``, never off a stored seconds column.
"""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.mbb import helper_mbb_play_by_play
from sportsdataverse.mbb.mbb_play_by_play import _repair_halves_clock

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "espn" / "basketball_pbp"
OLD_SHAPE = [323282239, 400915503, 401408636, 401364414]
CLOCKS = [f"{end}_{scope}_seconds_remaining" for end in ("start", "end") for scope in ("quarter", "half", "game")]
HALVES = ["half", "game_half", "lag_game_half", "lead_game_half"]


def _final(game_id: int) -> dict:
    folder = "halves_clock" if game_id in OLD_SHAPE else "final"
    with gzip.open(FIXTURES / folder / f"mbb_final_{game_id}.json.gz", "rt", encoding="utf-8") as f:
        return json.load(f)


def _displayed(df: pl.DataFrame) -> list[tuple[int, int]]:
    """(period, seconds on the displayed period clock) per row."""
    out = []
    for period, shown in df.select("period_number", "clock_display_value").rows():
        minutes, seconds = shown.split(":")
        out.append((period, 60 * int(minutes) + int(seconds)))
    return out


@pytest.mark.parametrize("game_id", OLD_SHAPE)
def test_start_clocks_match_the_displayed_clock(game_id: int) -> None:
    final = _final(game_id)
    df = helper_mbb_play_by_play(final)
    shown = _displayed(df)
    assert df["start_quarter_seconds_remaining"].to_list() == [s for _, s in shown]
    assert df["start_half_seconds_remaining"].to_list() == [s for _, s in shown]
    expected = [s + (1200 if p == 1 else 0) for p, s in shown]
    assert df["start_game_seconds_remaining"].to_list() == expected
    # what the payload stores, and the releases carried until this repair
    excess = {1: 600, 2: 1200, 3: 600}
    stored = [p["start.game_seconds_remaining"] for p in final["plays"]]
    assert stored == [e + excess[p] for e, (p, _) in zip(expected, shown, strict=True)]


@pytest.mark.parametrize("game_id", OLD_SHAPE)
def test_end_clocks_are_the_next_rows_start(game_id: int) -> None:
    df = helper_mbb_play_by_play(_final(game_id))
    shown = _displayed(df)
    period_clock: list[int | None] = []
    game_clock: list[int | None] = []
    for (p, _), (p_next, s_next) in zip(shown, shown[1:], strict=False):
        left = s_next if p_next == p else 0  # a period's last row runs to 0:00
        period_clock.append(left)
        game_clock.append(left + (1200 if p == 1 else 0))
    assert df["end_quarter_seconds_remaining"].to_list() == [*period_clock, None]
    assert df["end_half_seconds_remaining"].to_list() == [*period_clock, None]
    assert df["end_game_seconds_remaining"].to_list() == [*game_clock, None]


@pytest.mark.parametrize("game_id", OLD_SHAPE)
def test_half_columns(game_id: int) -> None:
    df = helper_mbb_play_by_play(_final(game_id))
    half = [1 if p == 1 else 2 for p, _ in _displayed(df)]  # overtime counts with the second half, as in WBB
    assert df["half"].to_list() == half and df["game_half"].to_list() == half
    assert df["lag_game_half"].to_list() == [None, *map(str, half[:-1])]
    assert df["lead_game_half"].to_list() == [*map(str, half[1:]), None]
    assert df.schema["half"] == pl.Int32 and df.schema["lag_game_half"] == pl.String
    assert {df.schema[c] for c in CLOCKS} == {pl.Int32}


def test_repaired_event_order_keeps_the_clock_by_position() -> None:
    """R1 moves one basket at 2nd 17:15; the clock columns stay in sequence, whichever order came first."""
    final = _final(401364414)
    array, repaired = (helper_mbb_play_by_play(final, order_repairs=o) for o in (False, True))
    moved = repaired.filter(pl.col("order_repair").is_not_null())
    assert moved.select("game_play_number", "order_index").rows() == [(162, 159)]
    assert not array["id"].equals(repaired["id"])
    assert array.select(CLOCKS + HALVES).equals(repaired.select(CLOCKS + HALVES))


def test_a_season_frame_is_repaired_per_game_and_once() -> None:
    games = [helper_mbb_play_by_play(_final(g)) for g in OLD_SHAPE]
    season = pl.concat(games, how="diagonal_relaxed")
    again = _repair_halves_clock(season)
    assert again.equals(season)  # idempotent, and no value crosses a game boundary
    assert season["end_game_seconds_remaining"].null_count() == len(OLD_SHAPE)
    # a frame with the stored clocks (as published) comes back right, with its columns and dtypes
    stored = pl.concat(
        [
            g.with_columns(
                pl.Series(c, [p[c.replace("_", ".", 1)] for p in _final(i)["plays"]], dtype=pl.Float64).cast(pl.Int32)
                for c in CLOCKS
            )
            for i, g in zip(OLD_SHAPE, games, strict=True)
        ],
        how="diagonal_relaxed",
    )
    assert not stored.equals(season)
    fixed = _repair_halves_clock(stored)
    assert fixed.schema == stored.schema and fixed.equals(season)


def test_the_2023_shape_is_untouched() -> None:
    final = _final(401574445)
    df = helper_mbb_play_by_play(final)
    assert "start_quarter_seconds_remaining" not in df.columns
    for col in ("start_period_seconds_remaining", "start_game_seconds_remaining", "end_game_seconds_remaining"):
        assert df[col].to_list() == [p[col.replace("_", ".", 1)] for p in final["plays"]]
    assert _repair_halves_clock(df) is df
    assert _repair_halves_clock(pl.DataFrame()).is_empty()


def test_a_frame_spanning_both_shapes_keeps_the_2023_games() -> None:
    """Seasons loaded together (2022 and 2024): the quarters clock is null on the later game's rows."""
    old, new = helper_mbb_play_by_play(_final(401408636)), helper_mbb_play_by_play(_final(401574445))
    both = pl.concat([old, new], how="diagonal_relaxed")
    assert both["start_quarter_seconds_remaining"].null_count() == new.height
    assert _repair_halves_clock(both).equals(both)

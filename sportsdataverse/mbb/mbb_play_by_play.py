"""ESPN MBB play-by-play producer -- polars port of ``hoopR:::helper_espn_mbb_pbp``.

Source: ``hoopR/R/espn_mbb_data.R`` lines 2951-3235. The MBB helper is
semantically identical to the WBB one (``wbb_play_by_play.py``) after league
normalization (token-ratio 0.9966; the only residual diffs are the function
name and one pipe-style-vs-nested ``jsonlite::toJSON`` call) -- same free-throw
coordinate pin (live for MBB through the shared ``hoopr_coordinates``, which
matches ``(?i)free ?throw``: ``type.text`` ships ``"MadeFreeThrow"`` with no
space, which R's ``str_detect(., "Free Throw")`` never matched; owner ruling
R844-3), same two
participant-athlete columns (``athlete_id_1/2`` -- MBB never populates a third
slot), same both-teams-agnostic column union.

**MBB shares the WBB clock contract, NOT NBA/WNBA's.** MBB game clocks are
whole-integer seconds in every sampled payload (2022 and 2025 vintages), so
``clock_seconds`` and the ``*_seconds_remaining`` columns stay Int32 -- unlike
NBA/WNBA, where sub-second clocks force Float64. MBB does NOT import the WNBA
``_FRACTIONAL_CLOCK_COLS`` override.

**The one real delta: a halves-reshaping vintage split.** MBB payloads from
2023+ ship ``half``/``lag_period``/``lead_period``/``start.period_seconds_
remaining``/``end.period_seconds_remaining`` instead of the WBB/WNBA
``qtr``/``game_half``/``lag_qtr``/``lead_qtr``/``start.quarter_seconds_
remaining`` shape (pre-2023 MBB payloads still use the quarters shape, which is
already covered by WBB's ``_INT32_COLS``). The four period-suffixed columns
have no WBB/WNBA counterpart in any released season, so they're appended to
WBB's int32 tuple here. The payload-first-seen column union (the core's
generic mechanism) handles the vintage split with no per-era branching --
whichever key set a given game's payload carries is what gets unioned in.

**The quarters-shape clock is rebuilt (NM-0527).** The stored pre-2023 payloads baked the
quarters formula (four 600-second quarters) onto a game of two 1200-second halves:
``start.game_seconds_remaining`` is the period clock plus 1800 in the first half, plus 1200 in
the second and plus 600 in the first overtime, instead of plus 1200, 0 and 0. The period clock itself is right, so
:func:`_repair_halves_clock` rebuilds the wider clocks and the half columns from it, in the
convention the WBB halves-era files (2015 and earlier) carry. 2023+ payloads are untouched.

The R-released ``espn_mens_college_basketball_pbp`` parquet is the parity
oracle, with the same ONE deliberate dtype improvement as WBB/WNBA/NBA (#245):
the play ``id`` is emitted Int64 rather than R's precision-losing Float64. MBB
``id`` is an 18-digit concatenation that overflows R's double mantissa (2^53)
-- the released Float64 has ~906k colliding ids in the 2025 season alone
(~41% of rows), so reading ``id`` straight from the payload as Int64 is the
deliberate improvement here (same precedent as #245), and parity is asserted
through the oracle's lossy Float64 view (cast-up, not cast-down).
"""

from __future__ import annotations

import polars as pl

from sportsdataverse.wbb.wbb_play_by_play import (
    _FLOAT64_COLS as _FLOAT64_COLS,
)
from sportsdataverse.wbb.wbb_play_by_play import (
    _INT32_COLS as _WBB_INT32_COLS,
)
from sportsdataverse.basketball.espn_order_repairs import repair_espn_pbp_order
from sportsdataverse.wbb.wbb_play_by_play import _basketball_play_by_play

__all__ = ["helper_mbb_play_by_play", "repair_espn_pbp_order"]

# WBB's Int32 tuple plus the four halves-reshaping (2023+ vintage) columns that
# have no WBB/WNBA counterpart -- see the module docstring.
_INT32_COLS: tuple[str, ...] = (
    *_WBB_INT32_COLS,
    "start_period_seconds_remaining",
    "end_period_seconds_remaining",
    "lag_period",
    "lead_period",
)


# A men's college half, in seconds: what the first half adds to the period clock.
_HALF_SECONDS = 1200


def _repair_halves_clock(df: pl.DataFrame) -> pl.DataFrame:
    """Rebuild the game and half clocks of men's plays stored in the quarters shape (NM-0527).

    ``start_quarter_seconds_remaining`` is the period clock and is right in every published
    season. From it and ``period_number``:

    * ``start_half_*`` is the period clock, and ``start_game_*`` adds the second half's 1200
      seconds in the first half (nothing in overtime);
    * ``end_*`` is the next row's ``start_*``. The last row of a period ends at 0:00 on the
      period clock (``_espn_basketball_pbp.period_end_seconds``) and the game's last row is null.
      The stored values were the PREVIOUS row's start;
    * ``half`` / ``game_half`` is 1 in the first half and 2 from then on (it was 1 in both
      halves), and ``lag_game_half`` / ``lead_game_half`` follow it.

    Rows are read in the order given, per ``game_id``. Inside one clock tick every row has the
    same clock and period, so a frame already in the repaired event order gives the same columns.
    Column order and dtypes are kept, and a second call changes nothing.

    Args:
        df: Plays of one or more games as released, rows in play order.

    Returns:
        pl.DataFrame: ``df`` with those columns rebuilt; ``df`` itself when it is not in the
        quarters shape (2023+ payloads, or an empty frame). In a frame that spans both shapes
        the 2023+ games keep their values.

    Example:
        Correct a published season in place::

            fixed = _repair_halves_clock(load_mbb_pbp([2022]))
    """
    if "start_quarter_seconds_remaining" not in df.columns:
        return df
    period, clock = pl.col("period_number"), pl.col("start_quarter_seconds_remaining")
    period_base = pl.when(period == 1).then(_HALF_SECONDS).otherwise(0)
    half = period.clip(1, 2)
    next_period = period.shift(-1).over("game_id")
    ends_period = period != next_period
    clock_next = pl.when(ends_period).then(0).otherwise(clock.shift(-1).over("game_id"))
    # null on the game's last row, where there is no next row to compare with
    clock_end = pl.when(next_period.is_not_null()).then(clock_next)
    rebuilt = {
        "start_half_seconds_remaining": clock,
        "start_game_seconds_remaining": clock + period_base,
        "end_quarter_seconds_remaining": clock_end,
        "end_half_seconds_remaining": clock_end,
        "end_game_seconds_remaining": clock_end + period_base,
        "half": half,
        "game_half": half,
        "lag_game_half": half.shift(1).over("game_id"),
        "lead_game_half": half.shift(-1).over("game_id"),
    }
    stored_quarters = clock.is_not_null()  # null on the 2023+ games of a frame that spans both shapes
    return df.with_columns(
        pl.when(stored_quarters).then(e.cast(df.schema[c])).otherwise(pl.col(c)).alias(c)
        for c, e in rebuilt.items()
        if c in df.columns
    )


def helper_mbb_play_by_play(final: dict, *, order_repairs: bool = False) -> pl.DataFrame:
    """Parse one game's stored payload into the released play-by-play frame.

    Faithful polars port of ``hoopR:::helper_espn_mbb_pbp``
    (``hoopR/R/espn_mbb_data.R:2951``). Returns one row per play whose column
    set, order, and dtypes match the R-released ``espn_mens_college_
    basketball_pbp`` parquet for that game's season (MBB-only payload columns
    such as ``short_description`` / ``lag_game_half`` / ``lead_game_half``
    surface via the payload-first-seen column union). The clock columns stay
    Int32 (WBB contract, not WNBA/NBA's Float64), and the play ``id`` is Int64
    (read from the payload).

    Args:
        final: One game's stored payload (the ``final.json`` the
            ``hoopR-mbb-raw`` scraper persists) as a dict.
        order_repairs: When True, apply the ESPN event-order repairs R1
            ``andone_ft_after_basket`` and R2 ``putback_rebound_before_basket``
            (:func:`~sportsdataverse.basketball.espn_order_repairs.repair_espn_pbp_order`):
            rows are sorted into the repaired order before the running score is
            rebuilt, and ``order_index``, ``order_repair`` and ``order_source`` are
            appended after ``score_source``. A game whose ESPN scores are kept or patched
            (``score_source`` ``"espn"`` / ``"patched"``) is left in array order, since moving a
            scoring row would make its posted score dip; its ``order_source`` is
            ``"espn_array+scores_kept"`` when a repair applies. Default False keeps ESPN's array order
            and the columns as released, until the releases are rebuilt together
            under the republish guard.

    Returns:
        pl.DataFrame: One row per play. Empty (zero-column) frame when the
        payload has 10 or fewer plays (R guard), or is marked
        ``playByPlaySource == "none"`` and is not a finished game whose plays
        reach the final score -- season builders skip empty frames.
        ``home_score`` / ``away_score`` are rebuilt from the scoring plays
        when that reproduces the header's official final, otherwise they are
        ESPN's per-play values; the last column, ``score_source``
        (``"rebuilt"`` / ``"patched"`` / ``"espn"``), says which: ``"patched"`` is a
        game whose feed is missing scoring plays and whose ESPN scores fall somewhere, the same sum
        with the missing points placed where ESPN's scores show them. Select it by name: a
        release built from this frame can carry columns after it.
        A game stored in the pre-2023 quarters shape has its game and half clocks rebuilt
        from the period clock (the stored ones ran 600 to 1200 seconds high).
        With ``order_repairs``, the rows come in the repaired order (``game_play_number``
        still the ESPN array position) and the empty frame carries the three order columns.

    Example:
        Quick start::

            import json
            from sportsdataverse.mbb import helper_mbb_play_by_play
            final = json.load(open("401746082.json", encoding="utf-8"))
            df = helper_mbb_play_by_play(final)
            print(df.shape)

        Pipeline next step (one line)::

            df.filter(pl.col("shooting_play") == True).height

    See Also:
        * `hoopR`_ -- the R producer this ports; retained as the parity oracle.

    .. _hoopR: https://hoopR.sportsdataverse.org
    """
    df = _basketball_play_by_play(
        final, int32_cols=_INT32_COLS, float64_cols=_FLOAT64_COLS, order_repairs=order_repairs
    )
    return _repair_halves_clock(df)

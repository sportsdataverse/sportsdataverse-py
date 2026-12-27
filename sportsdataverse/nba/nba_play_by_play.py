"""ESPN NBA play-by-play producer -- polars port of ``hoopR:::helper_espn_nba_pbp``.

Source: ``hoopR/R/espn_nba_data.R`` lines 2873-3280. The NBA helper is
semantically identical to the WNBA one (``wnba_play_by_play.py`` /
``wbb_play_by_play.py``) after league normalization -- same statement count,
same free-throw coordinate pin, same three participant-athlete columns
(``athlete_id_1/2/3``), same payload-first-seen column union with no terminal
select.

NBA shares the **WNBA clock contract, not WBB's**: NBA game clocks tick in
fractions of a second in the final minute, so ``clock.seconds`` and the six
derived ``*_seconds_remaining`` features are doubles in the payload and Float64
in the release (verified: 33/400 sampled clock values non-integer). The WNBA
``_INT32_COLS`` / ``_FLOAT64_COLS`` tuples (which move those seven columns to
Float64) are therefore the correct NBA tuples and are imported verbatim.

The R-released ``espn_nba_pbp`` parquet is the parity oracle, with the same ONE
deliberate dtype improvement as WBB/WNBA (#245): the play ``id`` is emitted
Int64 rather than R's precision-losing Float64. NBA ``id`` values (~12 digits)
exceed Int32 but sit under 2^53, so the released Float64 holds them exactly and
the ``dtype_upgrades={"id": (pl.Int64(), pl.Float64())}`` parity escape hatch
compares equal after the cast. ``id`` is read straight from the payload (a
handful of rows carry ``id != concat(game_id, sequence_number)``), never
reconstructed.
"""

from __future__ import annotations

import polars as pl

from sportsdataverse.basketball.espn_order_repairs import repair_espn_pbp_order
from sportsdataverse.basketball.espn_v3_placement import place_espn_by_v3
from sportsdataverse.wbb.wbb_play_by_play import _basketball_play_by_play
from sportsdataverse.wnba.wnba_play_by_play import (
    _FLOAT64_COLS as _FLOAT64_COLS,
)
from sportsdataverse.wnba.wnba_play_by_play import (
    _INT32_COLS as _INT32_COLS,
)

__all__ = ["helper_nba_play_by_play", "place_espn_by_v3", "repair_espn_pbp_order"]


def helper_nba_play_by_play(final: dict, *, order_repairs: bool = False, v3_placement: bool = False) -> pl.DataFrame:
    """Parse one game's stored payload into the released play-by-play frame.

    Faithful polars port of ``hoopR:::helper_espn_nba_pbp``
    (``hoopR/R/espn_nba_data.R:2873``). Returns one row per play whose column
    set, order, and dtypes match the R-released ``espn_nba_pbp`` parquet for
    that game's season (NBA-only payload columns such as ``qtr`` / ``game_half``
    / ``athlete_id_3`` / ``type_abbreviation`` surface via the payload-first-seen
    column union). The seven clock columns are Float64 (WNBA contract), and the
    play ``id`` is Int64 (read from the payload).

    Args:
        final: One game's stored payload (the ``final.json`` the
            ``hoopR-nba-raw`` scraper persists) as a dict.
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
        v3_placement: When True, place the rows inside each clock tick by the
            stats.nba.com v3 event order
            (:func:`~sportsdataverse.basketball.espn_v3_placement.place_espn_by_v3`),
            reading the game's ``load_nba_stats_pbp`` rows and its
            ``load_nba_schedule_crosswalk`` row (each season read once per process).
            A game of season 2013 (NBA 2012-13) or later with at least 95% of its rows aligned is
            placed (``order_source`` ``"v3_placement"``); any other game gets R1 / R2
            whatever ``order_repairs`` says. A missing v3 release, v3 game or crosswalk
            row warns :class:`~sportsdataverse.errors.V3PlacementWarning`, naming the season
            and game, and the game gets R1 / R2; a failed fetch raises ``AssetFetchError``.
            A game whose ESPN scores are kept or patched (``score_source`` ``"espn"`` / ``"patched"``) is never
            placed or repaired: it stays in array order, since a posted score rides with its
            row and would dip where a basket moves (``order_source``
            ``"espn_array+scores_kept"`` where placement or a repair would move a row).
            Appends ``order_index``, ``order_repair``, ``order_source``, ``v3_game_id``
            and ``v3_action_number`` after ``score_source``. Default False.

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
        With ``order_repairs``, the rows come in the repaired order (``game_play_number``
        still the ESPN array position) and the empty frame carries the three order columns.
        With ``v3_placement``, the rows come in the placed order and the empty frame
        carries the five placement columns.

    Raises:
        AssetFetchError: With ``v3_placement``, when reading the v3 release or the schedule crosswalk
            fails (a 403, a rate limit, an exhausted retry budget); a missing one only warns.
        ValueError: With ``v3_placement``, when the release's game id columns are not the documented
            dtypes (a float ESPN id, or a v3 id that is not the zero-padded String).

    Example:
        Quick start::

            import json
            from sportsdataverse.nba import helper_nba_play_by_play
            final = json.load(open("401766128.json", encoding="utf-8"))
            df = helper_nba_play_by_play(final)
            print(df.shape)

        Pipeline next step (one line)::

            df.filter(pl.col("shooting_play") == True).height

    See Also:
        * `hoopR`_ -- the R producer this ports; retained as the parity oracle.

    .. _hoopR: https://hoopR.sportsdataverse.org
    """
    return _basketball_play_by_play(
        final,
        int32_cols=_INT32_COLS,
        float64_cols=_FLOAT64_COLS,
        order_repairs=order_repairs,
        v3_league="nba" if v3_placement else None,
    )

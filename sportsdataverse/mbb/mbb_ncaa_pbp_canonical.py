"""Canonical columns for the stats.ncaa.org play-by-play release (``ncaa_{mbb,wbb}_pbp``).

:func:`ncaa_pbp_canonical` adds, without touching an existing column, the names the NBA play-by-play
already uses, so one consumer reads both leagues:

* ``order_index`` (1..n per contest, the release's row order, which is game order),
  ``possession_number`` (``poss_num``) and ``seconds_remaining`` in the period (from ``clock``);
* the team ids as Int64 ESPN ids (``home_team_id``, ``away_team_id``, ``offense_team_id``,
  ``defense_team_id``; null for a non-Division I team, which has no ESPN id) and ``is_home_offense``;
* the five players of each side by role, ``off_player_{1..5}_id`` / ``def_player_{1..5}_id`` (the
  stats.ncaa.org player ids, String, as in ``{home,away}_{n}_player_id``);
* the event Booleans of ``nba_enhanced_pbp``: ``is_field_goal``, ``is_made_shot``, ``is_missed_shot``,
  ``is_free_throw``, ``is_rebound``, ``is_turnover``, ``is_foul``, ``is_substitution``,
  ``is_jump_ball`` and ``is_timeout``.

The release already carries the play-description tags (``is_fastbreak``, ``is_paint``, ``assist_player``,
``foul_class``, ``turnover_type``, ...), so they are left as they are.

The offense is the possession team (``poss_team``), so a defensive rebound belongs to the
possession it ends; a row with no ``poss_team`` has no offense, defense or player slots. A shot is
a row with a ``made`` / ``missed`` result that is not a free throw; that includes the few shots
the parse leaves without a type (``"NAME made 2PTR"``), whose ``shot_value`` is null. ``is_foul``
marks the fouler's row (``Commits Foul``), not the fouled player's ``Draw Foul`` row, so a foul
counts once. The flags read the parsed ``event_type`` / ``event_result``: where the parse left the
player's name inside ``event_type`` (most of the 2010 season, a few rows in others) they are
False, except ``is_timeout`` and ``is_jump_ball``, which match a substring.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import polars as pl

from sportsdataverse._codegen_runtime import _pandas_ids

if TYPE_CHECKING:
    import pandas as pd

__all__ = ["ncaa_pbp_canonical"]

_SLOTS = range(1, 6)
_REBOUNDS = ("Offensive Rebound", "Defensive Rebound", "Deadball Rebound")
_SUBSTITUTIONS = ("Enters Game", "Leaves Game")
#: The release columns the function reads.
_NEEDED = (
    "contest_id",
    "clock",
    "poss_num",
    "poss_team",
    "home",
    "away",
    "home_espn_team_id",
    "away_espn_team_id",
    "event_type",
    "event_result",
    *(f"{side}_{n}_player_id" for side in ("home", "away") for n in _SLOTS),
)


def ncaa_pbp_canonical(pbp: pl.DataFrame, *, return_as_pandas: bool = False) -> pl.DataFrame | pd.DataFrame:
    """Add the canonical cross-league columns to ``ncaa_{mbb,wbb}_pbp`` rows.

    The returns table describes each column; the module docstring
    (:mod:`sportsdataverse.mbb.mbb_ncaa_pbp_canonical`) gives the rules behind them. Existing columns
    are kept; a column of the same name is replaced, so the function can run twice.

    Args:
        pbp: ``load_ncaa_mbb_pbp`` / ``load_ncaa_wbb_pbp`` rows, whole contests in the release's row
            order (``order_index`` numbers the rows as given).
        return_as_pandas: Return a pandas frame instead of polars.

    Returns:
        ``pbp`` with the canonical columns appended. Empty input gives zero rows with them.

    Raises:
        ValueError: If a column the function reads is missing.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.mbb import load_ncaa_mbb_pbp, ncaa_pbp_canonical
            pbp = ncaa_pbp_canonical(load_ncaa_mbb_pbp(2025))
            pbp.filter(pl.col("is_field_goal") == True).group_by("offense_team_id").len()

    See Also:
        * `hoopR`_ -- the R loaders for the men's release
        * `wehoop`_ -- the R loaders for the women's release

    .. _hoopR: https://hoopR.sportsdataverse.org
    .. _wehoop: https://wehoop.sportsdataverse.org
    """
    missing = [c for c in _NEEDED if c not in pbp.columns]
    if missing:
        raise ValueError(f"ncaa_pbp_canonical: missing column(s) {missing}")
    etype, result = pl.col("event_type"), pl.col("event_result")
    home_off = pl.col("poss_team") == pl.col("home")
    # null-safe branches: a null poss_team gives null ids and slots, never the away side by default
    home_ball, away_ball = home_off == True, home_off == False  # noqa: E712
    home_id = pl.col("home_espn_team_id").cast(pl.Int64)
    away_id = pl.col("away_espn_team_id").cast(pl.Int64)
    mins = pl.col("clock").str.extract(r"^(\d+):", 1).cast(pl.Float64)
    secs = pl.col("clock").str.extract(r":(\d+(?:\.\d+)?)$", 1).cast(pl.Float64)
    is_fg = result.is_in(["made", "missed"]).fill_null(False) & (etype != "Free Throw").fill_null(True)
    out = pbp.with_columns(
        pl.int_range(1, pl.len() + 1, dtype=pl.Int64).over("contest_id").alias("order_index"),
        pl.col("poss_num").cast(pl.Int64).alias("possession_number"),
        (mins * 60 + secs).alias("seconds_remaining"),
        home_id.alias("home_team_id"),
        away_id.alias("away_team_id"),
        pl.when(home_ball).then(home_id).when(away_ball).then(away_id).alias("offense_team_id"),
        pl.when(home_ball).then(away_id).when(away_ball).then(home_id).alias("defense_team_id"),
        home_off.alias("is_home_offense"),
        *(
            pl.when(home_ball)
            .then(pl.col(f"{own}_{n}_player_id"))
            .when(away_ball)
            .then(pl.col(f"{other}_{n}_player_id"))
            .cast(pl.Utf8)
            .alias(f"{role}_player_{n}_id")
            for role, own, other in (("off", "home", "away"), ("def", "away", "home"))
            for n in _SLOTS
        ),
        is_fg.alias("is_field_goal"),
        (is_fg & (result == "made")).alias("is_made_shot"),
        (is_fg & (result == "missed")).alias("is_missed_shot"),
        (etype == "Free Throw").fill_null(False).alias("is_free_throw"),
        etype.is_in(_REBOUNDS).fill_null(False).alias("is_rebound"),
        (etype == "Turnover").fill_null(False).alias("is_turnover"),
        (etype == "Commits Foul").fill_null(False).alias("is_foul"),
        etype.is_in(_SUBSTITUTIONS).fill_null(False).alias("is_substitution"),
        etype.str.contains("(?i)jumpball").fill_null(False).alias("is_jump_ball"),
        etype.str.contains("Timeout").fill_null(False).alias("is_timeout"),
    )
    return _pandas_ids(out) if return_as_pandas else out

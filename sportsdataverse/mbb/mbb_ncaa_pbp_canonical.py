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

__all__ = ["ncaa_pbp_canonical", "ncaa_pbp_shot_locations", "ncaa_possessions_canonical"]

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


def _espn_id(col: str) -> pl.Expr:
    """An ESPN team id as Int64: null for a non-Division I team, given as null or an empty string.

    Read as R's ``as.integer`` reads it: ASCII padding stripped, through Float64 so a Float64 column or ``"12.0"`` is
    read too; any other text raises.
    """
    text = pl.col(col).cast(pl.Utf8).str.strip_chars(" \t\n\r\f\v")
    return pl.when(text != "").then(text).cast(pl.Float64).cast(pl.Int64)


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
    home_ball, away_ball = home_off == True, home_off == False
    home_id, away_id = _espn_id("home_espn_team_id"), _espn_id("away_espn_team_id")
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


#: The shot-chart columns :func:`ncaa_pbp_shot_locations` adds, in order.
_SHOT_ADDED = ("shot_x", "shot_y", "shot_distance", "shot_zone", "shot_match")
_SHOT_PBP = ("contest_id", "period", "clock", "shot_value", "event_result", "player_1_id")
_SHOT_SHOTS = (
    "contest_id",
    "period",
    "sec_left",
    "made",
    "point_value",
    "shooter_player_id",
    "shot_x",
    "shot_y",
    "dist_ft",
    "shot_zone",
)


def _nth_pairs(left: pl.DataFrame, right: pl.DataFrame, keys: list[str]) -> pl.DataFrame:
    """(_r, _s): the n-th left row of each key paired with the n-th right row, both in their own order."""
    # the key dtypes are pinned on both sides in _shot_keys
    nth = pl.int_range(pl.len()).over(keys).alias("_n")
    return (
        left.sort("_r")
        .with_columns(nth)
        .join(right.sort("_s").with_columns(nth), on=[*keys, "_n"], how="inner")
        .select("_r", "_s")
    )


def _shot_keys(pbp: pl.DataFrame, shots: pl.DataFrame) -> tuple[pl.DataFrame, pl.DataFrame]:
    """The pbp's field goals (``_r``) and the chart's shots (``_s``) on one set of key names and dtypes."""
    clock = pl.col("clock").str.split(":")
    fg = (
        pbp.with_row_index("_r")
        .filter(
            pl.col("shot_value").cast(pl.Float64).is_in([2.0, 3.0]) & pl.col("event_result").is_in(["made", "missed"])
        )
        .select(
            "_r",
            pl.col("contest_id").cast(pl.Utf8),
            pl.col("period").cast(pl.Int64),
            (
                clock.list.get(0, null_on_oob=True).cast(pl.Int64, strict=False) * 60
                + clock.list.get(1, null_on_oob=True).cast(pl.Float64, strict=False)
            )
            .cast(pl.Float64)
            .alias("sec_left"),
            (pl.col("event_result") == "made").alias("made"),
            pl.col("shot_value").cast(pl.Int64).alias("point_value"),
            pl.col("player_1_id").cast(pl.Utf8).alias("shooter"),
        )
    )
    # 2019-2026 shots carry period / sec_left as an all-null column: pin the dtypes so the keys still join.
    sh = (
        shots.select(
            pl.col("contest_id").cast(pl.Utf8),
            pl.col("period").cast(pl.Int64),
            # a NaN time is a missing one: polars would sort it first and join it to another NaN
            pl.col("sec_left").cast(pl.Float64).fill_nan(None),
            pl.col("made").cast(pl.Boolean),
            pl.col("point_value").cast(pl.Int64),
            pl.col("shooter_player_id").cast(pl.Utf8).alias("shooter"),
            pl.col("shot_x").cast(pl.Float64),
            pl.col("shot_y").cast(pl.Float64),
            pl.col("dist_ft").cast(pl.Float64).alias("shot_distance"),
            pl.col("shot_zone").cast(pl.Utf8),
        )
        .sort(
            # game order: timed shots by period and seconds left, tenths included (exact ties keep the release
            # order); untimed ones as given
            ["contest_id", "period", "sec_left"],
            descending=[False, False, True],
            nulls_last=True,
            maintain_order=True,
        )
        # under a minute the chart keeps tenths (53.9) and the pbp clock whole seconds (00:53): key on its floor
        .with_columns(pl.col("sec_left").floor())
        .with_row_index("_s")
    )
    return fg, sh


def ncaa_pbp_shot_locations(
    pbp: pl.DataFrame, shots: pl.DataFrame, *, return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """Add the shot chart's location to each field goal of the stats.ncaa.org play-by-play release.

    Each two- or three-point attempt (``shot_value`` 2/3, ``made`` / ``missed``) is paired with one shot of
    the ``ncaa_{mbb,wbb}_shots`` release, in two passes:

    1. **time**: the same contest, period, seconds left (the pbp's period ``clock``), result and point value,
       the n-th such attempt with the n-th such shot. A pair whose two shooter ids disagree is dropped.
    2. **sequence**, for what pass 1 left: the same contest, shooter, result and point value, in game order.
       It is the only pass for the seasons whose shots carry no timing (2019-2026 as released).

    Of the field goals in contests the chart covers: 2027 (timed) pairs 99.9% for both leagues (99.8% by time);
    2019-2026, by sequence alone, 91.8-95.5%. Where both passes could pair a 2027 field goal they pick the same
    shot 99.8-99.9% of the time. Under a minute the chart keeps tenths of a second and the pbp clock whole
    seconds, so the time key is the chart's floor. Free throws, non-shots and unpaired field goals get nulls.

    Args:
        pbp: ``load_ncaa_mbb_pbp`` / ``load_ncaa_wbb_pbp`` rows: whole contests, in the release's row order (game
            order). A contest missing some of its field goals shifts the n-th pairing onto the wrong attempts.
        shots: ``load_ncaa_mbb_shots`` / ``load_ncaa_wbb_shots`` rows: every charted shot of the same contests, since
            a missing one shifts the n-th pairing too. Timed shots are put in game order by period and seconds left;
            untimed ones (2019-2026) have nothing to sort by and are taken in the order given, which in the release
            is game order.
        return_as_pandas: Return a pandas frame instead of polars.

    Returns:
        ``pbp`` in its own row order with ``shot_x`` / ``shot_y`` (feet, the chart's frame, from the basket),
        ``shot_distance`` (feet, the NBA release's name), ``shot_zone`` and ``shot_match`` (``time`` or
        ``sequence``) appended. A column of the same name is replaced, so the function can run twice.

    Raises:
        ValueError: If a column the function reads is missing from either frame.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.mbb import load_ncaa_mbb_pbp, load_ncaa_mbb_shots, ncaa_pbp_shot_locations
            pbp = ncaa_pbp_shot_locations(load_ncaa_mbb_pbp(2027), load_ncaa_mbb_shots(2027))
            pbp.filter(pl.col("shot_match").is_not_null()).select("event_description", "shot_distance")

    See Also:
        * `hoopR`_ -- the R loaders for the men's release
        * `wehoop`_ -- the R loaders for the women's release

    .. _hoopR: https://hoopR.sportsdataverse.org
    .. _wehoop: https://wehoop.sportsdataverse.org
    """
    for frame, needed, label in ((pbp, _SHOT_PBP, "pbp"), (shots, _SHOT_SHOTS, "shots")):
        missing = [c for c in needed if c not in frame.columns]
        if missing:
            raise ValueError(f"ncaa_pbp_shot_locations: {label} is missing column(s) {missing}")
    fg, sh = _shot_keys(pbp, shots)
    timed = _nth_pairs(
        fg, sh.filter(pl.col("sec_left").is_not_null()), ["contest_id", "period", "sec_left", "made", "point_value"]
    )
    shooters = timed.join(fg.select("_r", "shooter"), on="_r").join(
        sh.select("_s", pl.col("shooter").alias("_s_shooter")), on="_s"
    )
    timed = shooters.filter((pl.col("shooter") == pl.col("_s_shooter")).fill_null(True)).select("_r", "_s")
    seq = _nth_pairs(
        fg.join(timed, on="_r", how="anti").filter(pl.col("shooter").is_not_null()),
        sh.join(timed, on="_s", how="anti"),
        ["contest_id", "shooter", "made", "point_value"],
    )
    pairs = pl.concat(
        [
            timed.with_columns(pl.lit("time").alias("shot_match")),
            seq.with_columns(pl.lit("sequence").alias("shot_match")),
        ]
    )
    out = (
        pbp.drop([c for c in _SHOT_ADDED if c in pbp.columns])
        .with_row_index("_r")
        .join(pairs, on="_r", how="left")
        .join(sh.select("_s", *_SHOT_ADDED[:4]), on="_s", how="left")
        .sort("_r")
        .drop("_r", "_s")
        .select(pl.exclude(_SHOT_ADDED), *_SHOT_ADDED)
    )
    return _pandas_ids(out) if return_as_pandas else out


#: The possessions release columns :func:`ncaa_possessions_canonical` reads.
_POSS_NEEDED = (
    "contest_id",
    "period",
    "poss_num",
    "poss_team",
    "home",
    "away",
    "home_espn_team_id",
    "away_espn_team_id",
    "is_assisted",
    "is_transition",
    "is_garbage_time",
    "first_shot_time",
    "last_event_time",
    *(f"{side}_{n}_player_id" for side in ("home", "away") for n in _SLOTS),
)
#: The pbp release columns it reads, besides those :func:`ncaa_pbp_canonical` reads.
_POSS_PBP_NEEDED = ("event_team", "shot_value", "home_score", "away_score", "period")
#: The canonical columns :func:`ncaa_possessions_canonical` adds, in order.
_POSS_ADDED = (
    "game_id",
    "possession_number",
    "number_in_period",
    "home_team_id",
    "away_team_id",
    "offense_team_id",
    "defense_team_id",
    "is_home_offense",
    *(f"{role}_player_{n}_id" for role in ("off", "def") for n in _SLOTS),
    "start_order_index",
    "end_order_index",
    "start_seconds_remaining",
    "end_seconds_remaining",
    "duration_seconds",
    "seconds_to_first_shot",
    "start_score_off",
    "start_score_def",
    "points",
    "fg2a",
    "fg2m",
    "fg3a",
    "fg3m",
    "fta",
    "ftm",
    "oreb",
    "dreb",
    "tov",
    "is_second_chance",
    "is_transition",
    "is_garbage_time",
    "is_assisted",
)
_BOX = ("fg2a", "fg2m", "fg3a", "fg3m", "fta", "ftm", "oreb", "dreb", "tov")


def _filed_next_credit(col: str) -> pl.Expr:
    """The rebounds of ``col`` the next possession's rows hold that belong to this possession (0 otherwise).

    Over the per-possession box (``contest_id``, ``poss_num``, ``__period``, ``__team``, ``__missed``, ``dreb``,
    ``col``): the next possession must be the other team's, in the same period and numbered next, and this one must
    have a miss to end or extend and no defensive rebound of its own.
    """
    nxt = [pl.col(c).shift(-1).over("contest_id", order_by="poss_num") for c in (col, "__team", "__period")]
    step = pl.col("poss_num").shift(-1).over("contest_id", order_by="poss_num") - pl.col("poss_num")
    credit = (
        pl.when(
            (nxt[1] != pl.col("__team"))
            & (nxt[2] == pl.col("__period"))
            & (step == 1)
            & pl.col("__missed")
            & (pl.col("dreb") == 0)
        )
        .then(nxt[0])
        .otherwise(0)
        .fill_null(0)
    )
    return credit


def _possession_box(pbp: pl.DataFrame) -> pl.DataFrame:
    """Per ``(contest_id, poss_num)``: the order range, the clock, the score before it and the offense's box."""
    rows = ncaa_pbp_canonical(pbp)
    # sides by name: a non-Division I team has no ESPN id, so its ids are null
    offense = (pl.col("event_team") == pl.col("poss_team")).fill_null(False)
    defense = ((pl.col("event_team") != pl.col("poss_team")) & pl.col("event_team").is_not_null()).fill_null(False)
    v, et, made = pl.col("shot_value"), pl.col("event_type"), pl.col("event_result") == "made"
    before = [
        # the score after the row before, carried past any scoreless row
        pl.col(c).forward_fill().shift(1).over("contest_id", order_by="order_index").fill_null(0)
        for c in ("home_score", "away_score")
    ]
    home_off = pl.col("poss_team") == pl.col("home")
    home_ball, away_ball = home_off == True, home_off == False
    # a team rebound the shooting team takes after its own missed shot is logged "Deadball Rebound": an offensive
    # rebound, as the NBA builder's live team rebounds are. "After" is the last row that is not a substitution,
    # timeout, block, steal or foul (a shot blocked out of bounds, a loose-ball foul); one after a free throw is
    # not counted (the NCAA logs most as dead), nor one at the period's buzzer (a placeholder, as pbpstats drops)
    aside = (
        pl.col("is_substitution")
        | pl.col("is_timeout")
        | pl.col("is_foul")
        | et.is_in(["Blocked Shot", "Steal", "Draw Foul"])
    ).fill_null(False)
    missed_by = pl.when(~aside).then(pl.when(pl.col("is_missed_shot")).then(pl.col("event_team")).otherwise(pl.lit("")))
    last_missed_by = missed_by.shift(1).forward_fill().over("contest_id", order_by="order_index")
    # a missed field goal or free throw; a live one is one a rebound can take: not a free throw with another to come
    # (a dead ball). With no free-throw numbers (the releases before 2016) every miss is live
    miss = pl.col("is_missed_shot") | (pl.col("is_free_throw") & (made == False))
    if {"ft_number", "ft_attempts"} <= set(rows.columns):
        live_miss = miss & ~(pl.col("is_free_throw") & (pl.col("ft_number") < pl.col("ft_attempts"))).fill_null(False)
    else:
        live_miss = miss
    # the team of the last live miss before the row (an offensive rebound rebounds its own); a miss with no team,
    # live or not, breaks the chain
    last_miss_team = (
        pl.when((miss == True) & pl.col("event_team").is_null())
        .then(pl.lit(""))
        .when(live_miss == True)
        .then(pl.col("event_team"))
        .shift(1)
        .forward_fill()
        .over("contest_id", order_by="order_index")
    )
    buzzer = (pl.col("seconds_remaining") == 0).fill_null(False)
    deadball = (et == "Deadball Rebound") & (buzzer == False)
    deadball_oreb = deadball & (last_missed_by == pl.col("event_team")).fill_null(False)
    # the other team's after that miss is a defensive rebound, as the NBA builder credits team rebounds to both sides
    deadball_dreb = (
        deadball & (last_missed_by != pl.col("event_team")).fill_null(False) & (last_missed_by != "").fill_null(False)
    )
    rows = rows.with_columns(
        pl.when(home_ball).then(before[0]).when(away_ball).then(before[1]).alias("__off_before"),
        pl.when(home_ball).then(before[1]).when(away_ball).then(before[0]).alias("__def_before"),
        (((et == "Offensive Rebound") | deadball_oreb) & offense).alias("__oreb"),
        (((et == "Defensive Rebound") | deadball_dreb) & defense).alias("__dreb"),
        # a defensive rebound filed under the rebounder's own (new) possession ended the one before it
        ((et == "Defensive Rebound") & offense).alias("__dreb_next"),
        # an offensive rebound filed under the other team's (next) possession extended the one before it
        ((et == "Offensive Rebound") & defense & (last_miss_team == pl.col("event_team")).fill_null(False)).alias(
            "__oreb_next"
        ),
    )
    box = rows.group_by("contest_id", pl.col("possession_number").alias("poss_num")).agg(
        pl.col("period").first().alias("__period"),
        pl.col("order_index").min().alias("start_order_index"),
        pl.col("order_index").max().alias("end_order_index"),
        pl.col("seconds_remaining").sort_by("order_index").first().alias("start_seconds_remaining"),
        pl.col("seconds_remaining").sort_by("order_index").last().alias("end_seconds_remaining"),
        pl.col("__off_before").sort_by("order_index").first().alias("start_score_off"),
        pl.col("__def_before").sort_by("order_index").first().alias("start_score_def"),
        (pl.col("is_made_shot") & (v == 2) & offense).sum().cast(pl.Int64).alias("fg2m"),
        (pl.col("is_field_goal") & (v == 2) & offense).sum().cast(pl.Int64).alias("fg2a"),
        (pl.col("is_made_shot") & (v == 3) & offense).sum().cast(pl.Int64).alias("fg3m"),
        (pl.col("is_field_goal") & (v == 3) & offense).sum().cast(pl.Int64).alias("fg3a"),
        (pl.col("is_free_throw") & made & offense).sum().cast(pl.Int64).alias("ftm"),
        (pl.col("is_free_throw") & offense).sum().cast(pl.Int64).alias("fta"),
        pl.col("__oreb").sum().cast(pl.Int64).alias("oreb"),
        pl.col("__dreb").sum().cast(pl.Int64).alias("dreb"),
        pl.col("__dreb_next").sum().cast(pl.Int64).alias("__dreb_next"),
        pl.col("__oreb_next").sum().cast(pl.Int64).alias("__oreb_next"),
        pl.col("poss_team").first().alias("__team"),
        # a missed field goal or free throw by the offense: a rebound has a miss to end
        (miss & offense).any().alias("__missed"),
        (live_miss & offense).sum().cast(pl.Int64).alias("__nmiss"),
        (pl.col("is_turnover") & offense).sum().cast(pl.Int64).alias("tov"),
        # the offense's own plays, a field goal with no shot_value included: the onward move needs none
        ((pl.col("is_field_goal") | pl.col("is_free_throw") | pl.col("is_turnover")) & offense)
        .sum()
        .cast(pl.Int64)
        .alias("__acts"),
    )
    # the possession's place in its period, from the whole contest's play-by-play (not the possessions given)
    box = box.with_columns(
        pl.col("poss_num").rank("dense").over("contest_id", "__period").cast(pl.Int64).alias("number_in_period")
    )
    return _credit_filed_next(box)


def _credit_filed_next(box: pl.DataFrame) -> pl.DataFrame:
    """Add the rebounds the play-by-play files under the next possession to the possession they belong to."""
    # The defensive rebounds filed under the next possession go back to this one when that is the other team's, in the
    # same period and numbered next, and this one has a miss to end and no defensive rebound of its own (a defensive
    # rebound ends a possession); otherwise they are dropped as before. The offensive ones the same way, up to this
    # one's misses left to rebound (live ones: a rebound needs a miss to take). Both credits read the uncredited box
    # (26 possessions of MBB 2026 take both)
    box = box.with_columns(
        _filed_next_credit("__dreb_next").alias("__dreb_credit"),
        pl.min_horizontal(
            _filed_next_credit("__oreb_next"), (pl.col("__nmiss") - pl.col("oreb")).clip(lower_bound=0)
        ).alias("__oreb_credit"),
    )
    # when the next possession has no shot, free throw or turnover of its own (the release splitting the rebounder's
    # possession in three around the rebound row) and the one after it is the rebounder's, in the same period and
    # numbered next, the offensive rebound goes on to that one, where its second chance is played
    after = [pl.col(c).shift(-k).over("contest_id", order_by="poss_num") for k, c in ((1, "__acts"), (2, "__team"))]
    gap = pl.col("poss_num").shift(-2).over("contest_id", order_by="poss_num") - pl.col("poss_num")
    period_2 = pl.col("__period").shift(-2).over("contest_id", order_by="poss_num")
    onward = (
        (pl.col("__oreb_credit") > 0)
        & (after[0] == 0)
        & (after[1] == pl.col("__team"))
        & (period_2 == pl.col("__period"))
        & (gap == 2)
    ).fill_null(False)
    box = box.with_columns(pl.when(onward).then(pl.col("__oreb_credit")).otherwise(0).alias("__onward"))
    passed = pl.col("__onward").shift(2).over("contest_id", order_by="poss_num").fill_null(0)
    return box.with_columns(
        (pl.col("dreb") + pl.col("__dreb_credit")).alias("dreb"),
        (pl.col("oreb") + pl.col("__oreb_credit") - pl.col("__onward") + passed).alias("oreb"),
    ).drop(
        "__dreb_next",
        "__oreb_next",
        "__team",
        "__missed",
        "__nmiss",
        "__dreb_credit",
        "__oreb_credit",
        "__acts",
        "__onward",
    )


def _possession_columns() -> list[pl.Expr]:
    """The canonical columns read from a possessions row and its play-by-play box."""
    home_off = pl.col("poss_team") == pl.col("home")
    home_ball, away_ball = home_off == True, home_off == False
    home_id, away_id = _espn_id("home_espn_team_id"), _espn_id("away_espn_team_id")
    return [
        pl.col("contest_id").cast(pl.Utf8).alias("game_id"),
        pl.col("poss_num").cast(pl.Int64).alias("possession_number"),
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
        pl.col("last_event_time").cast(pl.Float64).alias("duration_seconds"),
        pl.col("first_shot_time").cast(pl.Float64).alias("seconds_to_first_shot"),
        (2 * pl.col("fg2m") + 3 * pl.col("fg3m") + pl.col("ftm")).alias("points"),
        (pl.col("oreb") > 0).alias("is_second_chance"),
        (pl.col("is_transition") > 0).alias("is_transition"),
        (pl.col("is_garbage_time") > 0).alias("is_garbage_time"),
        (pl.col("is_assisted") > 0).alias("is_assisted"),
    ]


def ncaa_possessions_canonical(
    possessions: pl.DataFrame, pbp: pl.DataFrame, *, return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """Add the NBA possessions release's columns to ``ncaa_{mbb,wbb}_possessions`` rows.

    The NBA release (``nba_stats_possessions``) carries each possession's offense and defense, its order range and
    clock, its box and Boolean flags; the NCAA one has the possession team by name, Int64 0/1 flags and no box.
    This gives the NCAA rows the NBA names, from the possessions release and its play-by-play.

    * ``game_id`` (``contest_id``), ``possession_number`` (``poss_num``) and ``number_in_period``;
    * the team ids as Int64 ESPN ids (null for a non-Division I team, which has none) and ``is_home_offense``;
    * the five players of each side by role, ``off_player_{1..5}_id`` / ``def_player_{1..5}_id`` (String
      stats.ncaa.org ids, as in ``{home,away}_{n}_player_id``);
    * from the play-by-play: ``start_order_index`` / ``end_order_index`` (``ncaa_pbp_canonical``'s
      ``order_index``), ``start_seconds_remaining`` / ``end_seconds_remaining``, the offense's and defense's
      score before the possession, and the offense's box, ``fg2a``..``ftm``, ``oreb``, ``dreb`` and ``tov``;
    * ``points``, the offense's own points (``2 * fg2m + 3 * fg3m + ftm``). The release's ``pts`` also counts
      the few defense points its play-by-play files under the possession: they agree on 99.9% of 2026
      possessions;
    * ``is_second_chance``, the possession has an offensive rebound (``oreb > 0``). The NBA release's own flag also
      requires the rebound to extend the possession, so it is False on a few NBA possessions with ``oreb > 0``.
      A team rebound the shooting team takes after its own missed shot is logged ``Deadball Rebound``; it counts
      in ``oreb`` (looking past a block, a foul, a steal, a substitution or a timeout in between), except at the
      period's buzzer, where it is a placeholder. One after a missed free throw does not count: the NCAA logs most
      of those as dead. The defense's team rebound after the offense's missed field goal counts in ``dreb`` the same
      way;
    * ``duration_seconds`` (``last_event_time``) and ``seconds_to_first_shot`` (``first_shot_time``, null with no
      field-goal attempt), Float64, both from the change of possession. ``start_seconds_remaining`` is the clock at the
      possession's first play-by-play row, which can be later, so the two clocks do not give the duration;
    * ``is_transition``, ``is_garbage_time`` and ``is_assisted`` as Booleans (the release's ``is_assisted``
      counts the assisted shots, 0 to 2).

    The NCAA rules stay the NCAA's: ``is_transition`` is a first event within 10 seconds (8 for the NBA), and a
    possession ends at the next clock reading after the ball changes hands. A defensive rebound the play-by-play
    files under the rebounder's own (next) possession counts in the ``dreb`` of the possession before, when that one
    is the other team's, in the same period, numbered just before, with a miss and no defensive rebound of its own;
    an offensive rebound filed under the other team's (next) possession counts in the ``oreb`` (and so the
    ``is_second_chance``) of the rebounder's possession before it, under the same conditions, when the last live miss
    (not a free throw with another to come; with no free-throw numbers every miss is live) before it was the
    rebounder's and that possession has a live miss left to rebound. When the next possession has no shot, free throw
    or turnover of its own (a foul or substitution does not count) and the one after it is the rebounder's (same
    period, numbered next), it goes on to that one, where the second chance is played. A wrong-side
    row that meets none of
    this (one after a dead ball or the other team's miss) still counts nowhere; a field goal with no
    ``shot_value`` (247 in 2020) is outside the box and ``points``; and a score the play-by-play corrects downward
    (2012) carries into the start scores.

    Args:
        possessions: ``load_ncaa_mbb_possessions`` / ``load_ncaa_wbb_possessions`` rows.
        pbp: ``load_ncaa_mbb_pbp`` / ``load_ncaa_wbb_pbp`` rows of the same contests and build, whole contests in
            the release's row order.
        return_as_pandas: Return a pandas frame instead of polars.

    Returns:
        ``possessions`` in its own row order with the canonical columns appended; a column of the same name is
        replaced. A possession with no play-by-play rows has null order, clock, score and box columns.

    Raises:
        ValueError: If a column either function reads is missing, or the two ``contest_id`` dtypes differ.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.mbb import load_ncaa_mbb_pbp, load_ncaa_mbb_possessions, ncaa_possessions_canonical
            poss = ncaa_possessions_canonical(load_ncaa_mbb_possessions(2026), load_ncaa_mbb_pbp(2026))
            poss.group_by("offense_team_id").agg(pl.col("points").sum() / pl.len())

    See Also:
        * `hoopR`_ -- the R loaders for the men's release
        * `wehoop`_ -- the R loaders for the women's release

    .. _hoopR: https://hoopR.sportsdataverse.org
    .. _wehoop: https://wehoop.sportsdataverse.org
    """
    for frame, needed, label in (
        (possessions, _POSS_NEEDED, "possessions"),
        (pbp, (*_NEEDED, *_POSS_PBP_NEEDED), "pbp"),
    ):
        missing = [c for c in needed if c not in frame.columns]
        if missing:
            raise ValueError(f"ncaa_possessions_canonical: {label} is missing column(s) {missing}")
    if possessions.schema["contest_id"] != pbp.schema["contest_id"]:
        raise ValueError(
            "ncaa_possessions_canonical: contest_id dtypes differ, "
            f"possessions {possessions.schema['contest_id']} vs pbp {pbp.schema['contest_id']}"
        )
    base = possessions.drop([c for c in _POSS_ADDED if c in possessions.columns and c not in _POSS_NEEDED])
    box = _possession_box(pbp)
    out = base.join(box, on=["contest_id", "poss_num"], how="left", maintain_order="left").with_columns(
        _possession_columns()
    )
    out = out.select(*[c for c in possessions.columns if c not in _POSS_ADDED], *_POSS_ADDED)
    return _pandas_ids(out) if return_as_pandas else out

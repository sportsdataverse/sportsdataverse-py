"""Catcher blocking + throwing value (T6.3, model (2)).

Owns :func:`mlb_catcher_blocking` (dirt-pitch block model) and
:func:`mlb_catcher_throwing` (pop-time-based caught-stealing value). Both are
pure functions over already-loaded frames -- see
:mod:`sportsdataverse.mlb.mlb_run_values` for the shared run-value engine.

**Real-capture finding (documented deviation from a literal ``events``-column
read):** a real 2024-06 capture confirms Baseball Savant's per-pitch
``mlb_statcast_search`` ``events`` column carries **zero**
``wild_pitch``/``passed_ball`` values across 116k pitches (a genuine month
of MLB should have >100). Those events are narrated only as a trailing
clause in the terminal pitch's free-text ``des`` field (e.g. *"Mark Vientos
walks. Starling Marte to 3rd. Wild pitch by pitcher MacKenzie Gore."*),
attached to whichever batter's plate appearance the pitch belongs to -- not
tagged as their own ``events`` value -- and only when the ball got away on the
last pitch: 105 of 2024's 1,678. MLB's play-by-play has all of them, as runner
movements, so :func:`mlb_catcher_blocking` reads them from ``runners`` and falls
back to the ``des`` text (or ``events``, when ``des`` is absent) without it. Because that
``des`` row's ``delta_run_exp`` bundles the *primary* batter outcome (the
walk) together with the WP/PB, it cannot isolate the WP/PB's own run value --
so ``blocking_runs``/``throwing_runs`` use the documented
:data:`sportsdataverse.mlb.mlb_run_values.RUN_VALUES` fallback constants
rather than :func:`sportsdataverse.mlb.mlb_run_values.event_run_value` on
these bundled rows.

**Blocking, against the record and Savant:** the wild pitches read from ``runners``
equal the official season totals in every season 2015-2025, and the passed balls do
too but for one missing in 2016 and in 2018. ``blocking_runs``
correlates with Savant's ``catcher_blocking_runs`` at 0.89 to 0.94 in every season
2018-2026 (0.12 to 0.45 from the pitch text), and with itself a year later at 0.43 to
0.59 for catchers with 1,500 opportunities in both full seasons
(``tools/models/mlb_fielding/score_catcher_blocking.py``).

**Throwing, against Savant:** on the ``catcher_throw`` attempts of
:func:`sportsdataverse.mlb.mlb_stolen_base.sb_attempts_from_statsapi` the season
values correlate with Savant's at 0.86 to 0.93 in every season 2016-2026, and year
to year at 0.29, against 0.38 for Savant's own
(``tools/models/mlb_fielding/score_catcher_throwing.py``).

See Also:
    * `baseballr`_ -- R sibling package for MLB sabermetrics.
    * Baseball Savant catcher blocking / catcher throwing leaderboards --
      concurrent-validity oracles
      (:func:`sportsdataverse.mlb.mlb_statcast.mlb_statcast_leaderboard_catcher_blocking`,
      :func:`sportsdataverse.mlb.mlb_statcast.mlb_statcast_leaderboard_catcher_throwing`).

    .. _baseballr: https://baseballr.sportsdataverse.org
"""

from __future__ import annotations

import warnings
from typing import TYPE_CHECKING

import polars as pl

from sportsdataverse.mlb.mlb_run_values import RUN_VALUES

if TYPE_CHECKING:
    import pandas as pd

_WP_PB_EVENTS = ["wild_pitch", "passed_ball"]
_WP_PB_DES_PATTERN = r"(?i)wild pitch|passed ball"

#: A pitch that was hit, fouled off or that hit the batter can't get past the catcher.
_CONTACT_DESCRIPTIONS = [
    "bunt_foul_tip",
    "foul",
    "foul_bunt",
    "foul_pitchout",
    "foul_tip",
    "hit_by_pitch",
    "hit_into_play",
]
_PA_KEY = ["game_pk", "at_bat_index"]

_BLOCKING_SCHEMA = {
    "catcher_id": pl.Utf8,
    "block_opps": pl.Int64,
    "blocks_above_expected": pl.Float64,
    "blocking_runs": pl.Float64,
}

_THROWING_SCHEMA = {
    "catcher_id": pl.Utf8,
    "attempts": pl.Int64,
    "cs_above_expected": pl.Float64,
    "throwing_runs": pl.Float64,
}


def _loose_pitches(pitches: pl.DataFrame, runners: pl.DataFrame) -> pl.DataFrame:
    """The pitches a wild pitch or passed ball came on, one row each (``game_pk``, ``at_bat_index``, ``pitch_number``).

    A runner movement names its plate appearance but not its pitch. ``origin_base`` is the base the runner held
    when the ball got away, so the pitch is the last one of the plate appearance thrown with that runner there. The
    batter holds no base: he moves on the last pitch, a third strike that got away.
    """
    moves = runners.filter(pl.col("event_type").is_in(_WP_PB_EVENTS)).select(
        pl.col(_PA_KEY).cast(pl.Int64), pl.col("runner_id").cast(pl.Int64), "origin_base"
    )
    last = pitches.group_by(_PA_KEY).agg(pl.col("pitch_number").max().alias("last_pitch"))
    held = (
        pl.concat(
            [
                pitches.select(
                    *_PA_KEY,
                    "pitch_number",
                    pl.col(column).cast(pl.Int64, strict=False).alias("runner_id"),
                    pl.lit(base).alias("origin_base"),
                )
                for column, base in (("on_1b", "1B"), ("on_2b", "2B"), ("on_3b", "3B"))
            ]
        )
        .drop_nulls("runner_id")
        .group_by(*_PA_KEY, "runner_id", "origin_base")
        .agg(pl.col("pitch_number").max())
    )
    return (
        moves.join(last, on=_PA_KEY, how="inner")
        .join(held, on=[*_PA_KEY, "runner_id", "origin_base"], how="left")
        .select(*_PA_KEY, pl.coalesce("pitch_number", "last_pitch").alias("pitch_number"))
        .unique()
    )


_BASES = ("on_1b", "on_2b", "on_3b")


def _occupied(pitches: pl.DataFrame) -> pl.Expr:
    """Only an observed runner qualifies. Some Statcast exports encode empty bases as NaN."""
    bases = [name for name in _BASES if name in pitches.columns]
    if not bases:
        return pl.lit(False)
    return pl.any_horizontal(pl.col(bases).cast(pl.Int64, strict=False).is_not_null())


def _opportunities_from_runners(pitches: pl.DataFrame, runners: pl.DataFrame) -> pl.DataFrame:
    """Every pitch that could get past the catcher with a runner on, plus every one that did."""
    df = pitches.with_columns(
        pl.col("game_pk").cast(pl.Int64),
        (pl.col("at_bat_number").cast(pl.Int64) - 1).alias("at_bat_index"),
        pl.col("pitch_number").cast(pl.Int64),
    )
    # A game that `runners` lacks would read as a game without a single wild pitch, so it can't be used.
    games = df.get_column("game_pk").n_unique()
    df = df.join(runners.select(pl.col("game_pk").cast(pl.Int64)), on="game_pk", how="semi")
    found = df.get_column("game_pk").n_unique()
    if found == 0:
        raise ValueError("mlb_catcher_blocking: `runners` holds none of the games in `pitches`")
    if found < games:
        warnings.warn(
            f"mlb_catcher_blocking() left out {games - found} of {games} games: `runners` holds nothing for them.",
            UserWarning,
            stacklevel=4,
        )
    loose = _loose_pitches(df, runners).with_columns(pl.lit(True).alias("is_loose"))
    df = df.join(loose, on=[*_PA_KEY, "pitch_number"], how="left").with_columns(pl.col("is_loose").fill_null(False))
    runner_on = _occupied(df)
    # A null height is an automatic ball or strike: nothing was thrown.
    thrown = pl.col("pz_norm").is_not_null() & ~pl.col("description").is_in(_CONTACT_DESCRIPTIONS).fill_null(False)
    return df.filter((runner_on & thrown) | pl.col("is_loose"))


def _opportunities_from_text(pitches: pl.DataFrame) -> pl.DataFrame:
    """Pitches below the zone with a runner on, plus the few wild pitches and passed balls the pitch text tells."""
    runner_on = _occupied(pitches)
    is_loose = pl.lit(False)
    if "des" in pitches.columns:
        is_loose = pl.col("des").cast(pl.String).str.contains(_WP_PB_DES_PATTERN).fill_null(False)
    if "events" in pitches.columns:
        is_loose = is_loose | pl.col("events").is_in(_WP_PB_EVENTS).fill_null(False)
    df = pitches.with_columns(is_loose.alias("is_loose"))
    return df.filter(((pl.col("pz_norm") < 0) & runner_on) | pl.col("is_loose"))


def _block_opportunities(
    pitches: pl.DataFrame, runners: pl.DataFrame | None = None, *, dirt_bin_width: float
) -> pl.DataFrame:
    """The pitches a catcher had to stop, with ``is_blocked`` and the pitch's height bin."""
    df = pitches.with_columns(
        ((pl.col("plate_z") - pl.col("sz_bot")) / (pl.col("sz_top") - pl.col("sz_bot"))).alias("pz_norm")
    )
    opps = _opportunities_from_text(df) if runners is None else _opportunities_from_runners(df, runners)
    return opps.with_columns(
        (~pl.col("is_loose")).cast(pl.Int64).alias("is_blocked"),
        (pl.col("pz_norm") / dirt_bin_width).floor().cast(pl.Int64).alias("dirt_bin"),
    )


def _score_blocks(opps: pl.DataFrame) -> pl.DataFrame:
    """Each pitch's ``block_gain``: blocked or not, less the block rate of all pitches in the same height bin."""
    rate = opps.group_by("dirt_bin").agg(pl.col("is_blocked").mean().alias("expected_block_prob"))
    return (
        opps.join(rate, on="dirt_bin", how="left")
        .with_columns(pl.col("fielder_2").cast(pl.Int64, strict=False).cast(pl.Utf8).alias("catcher_id"))
        .with_columns((pl.col("is_blocked") - pl.col("expected_block_prob")).alias("block_gain"))
    )


def _blocks_above_expected(opps: pl.DataFrame) -> pl.DataFrame:
    """Per-catcher blocks above expected and their run value."""
    return (
        _score_blocks(opps)
        .group_by("catcher_id")
        .agg(pl.len().alias("block_opps"), pl.col("block_gain").sum().alias("blocks_above_expected"))
        .with_columns((pl.col("blocks_above_expected") * RUN_VALUES["wp_pb"]).alias("blocking_runs"))
        .sort("blocking_runs", descending=True)
        .select("catcher_id", "block_opps", "blocks_above_expected", "blocking_runs")
    )


def mlb_catcher_blocking(
    pitches: pl.DataFrame,
    runners: pl.DataFrame | None = None,
    *,
    dirt_bin_width: float = 0.2,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Per-catcher blocking runs: wild pitches and passed balls against the number expected.

    Pass ``runners``, MLB's play-by-play runner movements, for a real answer: they hold every wild pitch and passed
    ball. An opportunity is then a pitch thrown with a runner on base that the batter didn't hit, foul off or get hit
    by, or a third strike that got away with the bases empty.

    Without ``runners`` the function can only read the pitch text (``des``), which tells fewer than 1 in 10 of them,
    and counts pitches below the zone with a runner on. Those values say little about a catcher (0.12 to 0.45 against
    Savant's season boards), so the function warns. Missing base
    columns also warn. Only observed runners qualify, but an explicit wild pitch
    or passed ball in the description or event still counts.

    Either way the expected block rate is the rate of all pitches in the same height bin, and ``blocking_runs =
    blocks_above_expected * RUN_VALUES["wp_pb"]`` (the documented fallback constant -- the narrating row's
    ``delta_run_exp`` bundles the primary batter outcome with the WP/PB and cannot isolate the latter's value).

    Args:
        pitches: Pitch-level frame with ``plate_z``/``sz_top``/``sz_bot``,
            ``fielder_2``, ``des`` (or ``events`` as a fallback), and (if
            present) ``on_1b``/``on_2b``/``on_3b``. MiLB feeds (e.g.
            :func:`sportsdataverse.mlb.mlb_statcast_extra.mlb_statcast_search_minors`)
            run through the same function -- there is no Savant blocking
            leaderboard oracle for MiLB. With ``runners`` it also needs
            ``game_pk``, ``at_bat_number``, ``pitch_number``, ``description``
            and all three ``on_*`` columns.
        runners: All runner movements of the same games, from
            :func:`sportsdataverse.mlb.load_mlb_runners`: ``game_pk``,
            ``at_bat_index``, ``runner_id``, ``origin_base``, ``event_type``.
            Don't filter it to the wild pitches: a game with no rows is left
            out, with a warning.
        dirt_bin_width: Bin width of the pitch-height bucket. Defaults
            to ``0.2`` (zone-normalized units).
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        pl.DataFrame: one row per catcher.

        | Column | Type | Description |
        |---|---|---|
        | catcher_id | Utf8 | Catcher MLBAM id (Savant ``fielder_2``) |
        | block_opps | Int64 | Pitches the catcher had to stop with a runner on |
        | blocks_above_expected | Float64 | Sum of (blocked - expected block rate) |
        | blocking_runs | Float64 | blocks_above_expected x RUN_VALUES["wp_pb"] |

    Raises:
        ValueError: With ``runners``, if no game matches or a base column is missing.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.mlb import load_mlb_runners, load_mlb_statcast, mlb_catcher_blocking
            pitches = load_mlb_statcast(2024).filter(pl.col("game_type") == "R")
            blocking = mlb_catcher_blocking(pitches, load_mlb_runners(2024))

        Pipeline next step (one line)::

            blocking.filter(pl.col("block_opps") >= 1000).sort("blocking_runs", descending=True)

    See Also:
        * `baseballr`_ -- R sibling package for MLB sabermetrics.
        * Baseball Savant catcher blocking leaderboard -- concurrent-validity oracle.

        .. _baseballr: https://baseballr.sportsdataverse.org
    """
    if pitches.height == 0:
        out = pl.DataFrame(schema=_BLOCKING_SCHEMA)
        return out.to_pandas() if return_as_pandas else out

    missing = [base for base in _BASES if base not in pitches.columns]
    if runners is not None and missing:
        raise ValueError(f"mlb_catcher_blocking: missing runner columns for runner movements {missing}")
    if runners is None:
        coverage = (
            f" Missing runner columns {missing}. Counting only known occupied bases and reported loose balls."
            if missing
            else ""
        )
        warnings.warn(
            "mlb_catcher_blocking() without `runners` sees fewer than 1 in 10 wild pitches and passed balls. Pass "
            "the runner movements of the same games, such as load_mlb_runners(season)." + coverage,
            UserWarning,
            stacklevel=2,
        )
    opps = _block_opportunities(pitches, runners, dirt_bin_width=dirt_bin_width)
    if opps.height == 0:
        out = pl.DataFrame(schema=_BLOCKING_SCHEMA)
        return out.to_pandas() if return_as_pandas else out

    out = _blocks_above_expected(opps)
    return out.to_pandas() if return_as_pandas else out


def mlb_catcher_throwing(
    sb_attempts: pl.DataFrame,
    poptime: pl.DataFrame | None = None,
    *,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Per-catcher caught-stealing (throwing) value = caught-stealing above average.

    Mirrors Savant's ``catcher_stealing_runs`` leaderboard: ``throwing_runs =
    cs_above_expected * |RUN_VALUES["cs"] - RUN_VALUES["sb"]|`` where
    ``cs_above_expected`` sums ``(caught - expected CS rate)`` over the
    catcher's attempts. **The expected CS rate is catcher-INDEPENDENT** -- the
    empirical league CS rate for the attempt's *difficulty* stratum (the
    attempted ``base``, since a steal of 3rd is caught far more often than a
    steal of 2nd), NOT a function of the catcher's own pop time. The catcher's
    arm/pop time/exchange is the *skill* that produces caught-stealings above
    that baseline; the **prior implementation conditioned the expectation on
    the catcher's own binned pop time, which canceled exactly the signal
    Savant measures** (it correlated ~0 / slightly negative with the
    leaderboard -- the fixed model correlates positively).

    Run value uses the documented :data:`RUN_VALUES` fallback constants (see
    :mod:`sportsdataverse.mlb.mlb_stolen_base` for why a real-capture
    attempt's ``delta_run_exp`` cannot isolate the steal's own run value from
    the bundled primary batter outcome it is narrated alongside).

    Args:
        sb_attempts: One row per stolen-base attempt: for a season, the
            ``catcher_throw`` rows of
            :func:`sportsdataverse.mlb.mlb_stolen_base.sb_attempts_from_statsapi`
            (:func:`sportsdataverse.mlb.mlb_stolen_base.sb_attempts_from_pitches`
            sees only about 1 attempt in 10),
            with ``catcher_id`` (Utf8), ``outcome`` (``"success"`` \\|
            ``"caught"``) and (for the difficulty baseline) ``base``. MiLB
            feeds run through the same function -- there is no Savant throwing
            leaderboard oracle for MiLB.
        poptime: Accepted for call-site compatibility and **not used** -- pop
            time is the catcher's own skill (the mechanism producing
            above-average CS), so it must never enter the *expected* CS model.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        pl.DataFrame: one row per catcher.

        | Column | Type | Description |
        |---|---|---|
        | catcher_id | Utf8 | Catcher MLBAM id |
        | attempts | Int64 | Stolen-base attempts caught behind the plate |
        | cs_above_expected | Float64 | Sum of (caught - per-base league CS rate) |
        | throwing_runs | Float64 | cs_above_expected x \\|RUN_VALUES["cs"] - RUN_VALUES["sb"]\\| |

    Example:
        Quick start::

            from sportsdataverse.mlb.mlb_catcher_defense import mlb_catcher_throwing
            throwing = mlb_catcher_throwing(sb_attempts)

    See Also:
        * `baseballr`_ -- R sibling package for MLB sabermetrics.
        * Baseball Savant catcher throwing leaderboard -- concurrent-validity oracle.

        .. _baseballr: https://baseballr.sportsdataverse.org
    """
    del poptime  # retained in the signature for call-site compatibility only.
    if sb_attempts.height == 0:
        out = pl.DataFrame(schema=_THROWING_SCHEMA)
        return out.to_pandas() if return_as_pandas else out

    att = sb_attempts.with_columns(
        pl.col("catcher_id").cast(pl.Utf8),
        (pl.col("outcome") == "caught").cast(pl.Int64).alias("is_cs"),
    )

    # Expected CS rate is the empirical league rate WITHIN the attempt's
    # difficulty stratum (attempted base) -- deliberately catcher-independent,
    # so a catcher's above-baseline caught-stealings (driven by their arm)
    # survive as signal. Finer strata (e.g. runner sprint speed) are avoided:
    # with the des-narrated attempt sample they grow sparse enough that a
    # catcher's own attempt dominates its stratum mean, re-introducing the
    # self-cancellation this fix removed.
    rv = abs(RUN_VALUES["cs"] - RUN_VALUES["sb"])
    league_cs = att["is_cs"].mean()
    if "base" in att.columns:
        rate = att.group_by("base").agg(pl.col("is_cs").mean().alias("expected_cs_prob"))
        scored = att.join(rate, on="base", how="left")
    else:
        scored = att.with_columns(pl.lit(league_cs).alias("expected_cs_prob"))
    scored = scored.with_columns((pl.col("is_cs") - pl.col("expected_cs_prob").fill_null(league_cs)).alias("cs_gain"))
    out = (
        scored.group_by("catcher_id")
        .agg(pl.len().alias("attempts"), pl.col("cs_gain").sum().alias("cs_above_expected"))
        .with_columns((pl.col("cs_above_expected") * rv).alias("throwing_runs"))
        .sort("throwing_runs", descending=True)
        .select("catcher_id", "attempts", "cs_above_expected", "throwing_runs")
    )
    return out.to_pandas() if return_as_pandas else out

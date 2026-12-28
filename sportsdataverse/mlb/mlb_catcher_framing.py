"""Catcher framing runs (T6.3, model (1)) -- a compute-on-demand
called-strike probability model + per-catcher framing runs.

Owns :func:`called_strike_prob_grid` (a standalone empirical grid utility)
and :func:`mlb_catcher_framing` (the public entry point). The framing entry
point fits a **smooth logistic** P(called strike | zone
location) on takes (reusing the T6.4 zone logistic in
:mod:`sportsdataverse.mlb.mlb_umpire_zone`), then framing runs sum
``(called_strike - P_strike) * count_run_value`` over **shadow-zone** takes
only (``shadow_lo <= P_strike <= shadow_hi``) -- the near-edge pitches where
receiving actually moves the call. Restricting to the shadow zone and
smoothing the edge with a logistic both raise the concurrent correlation with
Savant's leaderboard over a coarse all-takes grid; conditioning the *location*
model on count or handedness was measured to hurt, so it is not done (the
count dependence enters only through the run-value weight). The runs are then
centered: the logistic reads slightly high near the edge, so without centering
a season's league total was -322 (2024) and -344 (2019) runs instead of zero.
All functions are pure over an already-loaded pitch-level Statcast frame -- see
:mod:`sportsdataverse.mlb.mlb_run_values` for the shared run-value engine
and the wire-touching loader.

See Also:
    * `baseballr`_ -- R sibling package for MLB sabermetrics.
    * Baseball Savant catcher framing leaderboard -- the concurrent-validity
      oracle this model's runs are gated against
      (:func:`sportsdataverse.mlb.mlb_statcast.mlb_statcast_leaderboard_catcher_framing`).

    .. _baseballr: https://baseballr.sportsdataverse.org
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import polars as pl

from sportsdataverse.mlb._savant_eras import abs_era_expr
from sportsdataverse.mlb.mlb_hitting_constants import (
    filter_season_type,
    season_type_fit_frame,
    season_type_game_types,
)
from sportsdataverse.mlb.mlb_run_values import count_strike_run_value
from sportsdataverse.mlb.mlb_umpire_zone import fit_zone_model, mlb_umpire_called_strike_prob

if TYPE_CHECKING:
    import pandas as pd

_TAKES = ["called_strike", "ball"]
_ZONE_COLS = ["plate_x", "plate_z", "sz_top", "sz_bot"]

_GRID_SCHEMA = {
    "stand": pl.Utf8,
    "px_bin": pl.Int64,
    "pz_bin": pl.Int64,
    "p_strike": pl.Float64,
    "n": pl.Int64,
}

_FRAMING_SCHEMA = {
    "catcher_id": pl.Utf8,
    "abs_era": pl.Boolean,
    "takes": pl.Int64,
    "framing_runs": pl.Float64,
    "strikes_gained": pl.Float64,
}


def _prep_takes(pitches: pl.DataFrame, *, x_bin: float, z_bin: float) -> pl.DataFrame:
    """Filter to takes and add the zone-relative bin columns shared by the grid + scorer."""
    takes = pitches.filter(pl.col("description").is_in(_TAKES)).with_columns(
        (pl.col("description") == "called_strike").cast(pl.Int64).alias("is_strike"),
        ((pl.col("plate_z") - pl.col("sz_bot")) / (pl.col("sz_top") - pl.col("sz_bot"))).alias("pz_norm"),
    )
    return takes.with_columns(
        (pl.col("plate_x") / x_bin).floor().cast(pl.Int64).alias("px_bin"),
        (pl.col("pz_norm") / z_bin).floor().cast(pl.Int64).alias("pz_bin"),
    )


def called_strike_prob_grid(
    pitches: pl.DataFrame, *, x_bin: float = 0.1, z_bin: float = 0.1, alpha: float = 1.0
) -> pl.DataFrame:
    """Empirical called-strike-probability grid over ``(stand, plate_x, pz_norm)``.

    Pitch height is normalized within the batter's strike zone
    (``pz_norm = (plate_z - sz_bot) / (sz_top - sz_bot)``) so the grid is
    zone-relative and comparable across batters; ``plate_x`` is kept raw
    (feet from the plate's center). Rate per bin is Laplace-smoothed:
    ``(strikes + alpha) / (n + 2 * alpha)``.

    Args:
        pitches: Pitch-level takes frame (``plate_x``, ``plate_z``,
            ``sz_top``, ``sz_bot``, ``stand``, ``description``).
        x_bin: Bin width for ``plate_x``, in feet. Defaults to ``0.1``.
        z_bin: Bin width for zone-normalized height. Defaults to ``0.1``.
        alpha: Laplace smoothing strength. Defaults to ``1.0``.

    Returns:
        pl.DataFrame: one row per observed ``(stand, px_bin, pz_bin)``.

        | Column | Type | Description |
        |---|---|---|
        | stand | Utf8 | Batter handedness (``L``/``R``) |
        | px_bin | Int64 | Horizontal plate-location bin index |
        | pz_bin | Int64 | Zone-normalized vertical bin index |
        | p_strike | Float64 | Laplace-smoothed empirical called-strike probability |
        | n | Int64 | Takes observed in this bin |

    Example:
        Quick start::

            from sportsdataverse.mlb.mlb_catcher_framing import called_strike_prob_grid
            grid = called_strike_prob_grid(pitches, alpha=1.0)
    """
    if pitches.height == 0:
        return pl.DataFrame(schema=_GRID_SCHEMA)
    takes = _prep_takes(pitches, x_bin=x_bin, z_bin=z_bin)
    if takes.height == 0:
        return pl.DataFrame(schema=_GRID_SCHEMA)
    return (
        takes.group_by(["stand", "px_bin", "pz_bin"])
        .agg(pl.col("is_strike").sum().alias("k"), pl.len().alias("n"))
        .with_columns(((pl.col("k") + alpha) / (pl.col("n") + 2 * alpha)).alias("p_strike"))
        .select("stand", "px_bin", "pz_bin", "p_strike", "n")
        .sort("stand", "px_bin", "pz_bin")
    )


def _center_on_league(
    scored: pl.DataFrame,
    reference: pl.DataFrame,
    columns: list[str],
) -> pl.DataFrame:
    """Subtract the reference takes' mean per take, within each ``abs_era``, from ``columns``.

    An era with no reference takes (a postseason frame whose regular season is
    missing for that era) is centered on its own takes.
    """
    means = reference.group_by("abs_era").agg(pl.col(c).mean().alias(f"{c}_league") for c in columns)
    return (
        scored.join(means, on="abs_era", how="left")
        .with_columns(pl.col(c) - pl.coalesce(pl.col(f"{c}_league"), pl.col(c).mean().over("abs_era")) for c in columns)
        .drop(f"{c}_league" for c in columns)
    )


def _called_takes(frame: pl.DataFrame) -> pl.DataFrame:
    return frame.filter(
        pl.col("description").is_in(_TAKES) & pl.all_horizontal([pl.col(c).is_not_null() for c in _ZONE_COLS])
    ).with_columns(
        (pl.col("description") == "called_strike").cast(pl.Int64).alias("is_strike"),
        pl.col("fielder_2").cast(pl.Int64, strict=False).cast(pl.Utf8).alias("catcher_id"),
        pl.col("balls").cast(pl.Int64),
        pl.col("strikes").cast(pl.Int64),
        abs_era_expr(frame.columns).alias("abs_era"),
    )


def _catcher_totals(scored: pl.DataFrame) -> pl.DataFrame:
    return (
        scored.group_by("catcher_id", "abs_era")
        .agg(
            pl.len().alias("takes"),
            pl.col("framing_run").sum().alias("framing_runs"),
            pl.col("strike_gain").sum().alias("strikes_gained"),
        )
        .sort("framing_runs", descending=True)
        .select(list(_FRAMING_SCHEMA))
    )


def _score_takes(pitches: pl.DataFrame, *, season_type: str, shadow_lo: float, shadow_hi: float) -> pl.DataFrame:
    """One row per take with ``strike_gain`` and ``framing_run``, centered on the league."""

    # Select the season type by Savant game_type, never by date, and score its
    # takes against a zone model and run values fit on the regular season.
    season_pitches = filter_season_type(pitches, season_type)
    takes = _called_takes(season_pitches)
    if takes.height == 0:
        return takes
    if season_type == "regular":
        fit_pitches, fit_takes = season_pitches, takes
    else:
        fit_pitches = season_type_fit_frame(pitches, season_type)
        fit_takes = _called_takes(fit_pitches)

    # Smooth P(called strike | zone location) from the T6.4 logistic, fit on
    # the regular-season takes (all of which are called pitches) and scored
    # onto this season type's takes -- the same rows for the regular season.
    model = fit_zone_model(fit_takes)
    rv = count_strike_run_value(fit_pitches)

    def _score(frame: pl.DataFrame) -> pl.DataFrame:
        p_strike = mlb_umpire_called_strike_prob(frame, model=model)["called_strike_prob"]
        gain = pl.col("is_strike") - pl.col("p_strike")
        in_shadow = (pl.col("p_strike") >= shadow_lo) & (pl.col("p_strike") <= shadow_hi)
        return (
            frame.with_columns(p_strike.alias("p_strike"))
            .join(rv, on=["balls", "strikes"], how="left")
            .with_columns(pl.when(in_shadow).then(gain).otherwise(0.0).alias("strike_gain"))
            .with_columns((pl.col("strike_gain") * pl.col("strike_run_value").fill_null(0.0)).alias("framing_run"))
        )

    scored = _score(takes)
    reference = scored if season_type == "regular" else _score(fit_takes)
    return _center_on_league(scored, reference, ["framing_run", "strike_gain"])


def mlb_catcher_framing(
    pitches: pl.DataFrame,
    *,
    shadow_lo: float = 0.1,
    shadow_hi: float = 0.9,
    season_type: str = "regular",
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Per-catcher framing runs from a smooth called-strike logistic (Savant method).

    The zone model estimates ``P_strike`` for each take. Only shadow-zone
    pitches (``shadow_lo <= P_strike <= shadow_hi``) contribute to the raw
    sums. Each is worth ``(actual_strike - P_strike) * strike_run_value(count)``
    defensive runs. Workload counts every take. See
    :func:`sportsdataverse.mlb.mlb_umpire_zone.mlb_umpire_called_strike_prob` and
    :func:`sportsdataverse.mlb.mlb_run_values.count_strike_run_value`.

    Both sums subtract the regular-season mean per take for every take received.
    The model overcalled 2024 shadow strikes (0.508 predicted vs 0.499 actual),
    especially with two strikes, costing about 0.9 runs per 1,000 takes.
    Centering improved correlation with Savant's ``rv_tot`` for catchers with
    500+ takes from 0.885 to 0.945 in 2024 (n=58) and 0.898 to 0.945 in 2019
    (n=64). Mean errors fell from -5.2 to -0.2 and -4.8 to 0.0 runs respectively.

    In 2026, challengeable calls and middle-of-plate locations begin. The zone
    fit uses pre-2026 takes only and warns on later data. Each era is centered
    separately. See ``rules/mlb.yaml#mlb-2026-abs-challenge-system`` and
    ``#mlb-2026-savant-plate-location-middle-of-plate``.

    :func:`sportsdataverse.mlb.mlb_hitting_constants.filter_season_type` uses Savant's ``game_type`` to exclude
    spring training, exhibition and All-Star pitches. For ``season_type="postseason"``, pass both regular-season
    and postseason pitches. A postseason has only about 5,000 takes. Using the regular-season zone, count values
    and centering avoids letting the umpires from one short series set the baseline for that series.
    The regular-season table sums to zero within each era. A postseason table can have a nonzero total.
    If an era has no regular-season reference takes, its postseason takes supply its own centering mean.
    If the entire input lacks regular-season rows, the fit uses postseason data with a ``UserWarning``.

    Args:
        pitches: Pitch-level frame with the take columns
            (``plate_x``/``plate_z``/``sz_top``/``sz_bot``/``stand``/
            ``description``/``balls``/``strikes``/``delta_run_exp``/
            ``fielder_2``/``game_type``). MiLB feeds (e.g.
            :func:`sportsdataverse.mlb.mlb_statcast_extra.mlb_statcast_search_minors`)
            run through the same function -- there is simply no Savant
            leaderboard oracle to gate MiLB output against.
        shadow_lo: Lower P(strike) bound of the frameable shadow zone.
            Defaults to ``0.1``.
        shadow_hi: Upper P(strike) bound of the frameable shadow zone.
            Defaults to ``0.9``.
        season_type: ``"regular"`` (default, ``game_type == "R"``) or
            ``"postseason"`` (``game_type`` in ``F``/``D``/``L``/``W``).
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        pl.DataFrame: one row per catcher and era (one per catcher on a frame
        that does not span 2026), over the chosen season type's takes only.

        | Column | Type | Description |
        |---|---|---|
        | catcher_id | Utf8 | Catcher MLBAM id (Savant ``fielder_2``) |
        | abs_era | Boolean | The takes are from 2026 on: challengeable calls, middle-of-plate frame |
        | takes | Int64 | Called-strike + ball takes caught (all, workload) |
        | framing_runs | Float64 | Sum over shadow-zone takes of (actual - P_strike) x count run-value, centered on the league |
        | strikes_gained | Float64 | Sum over shadow-zone takes of (actual - P_strike), centered on the league |

    Raises:
        ValueError: ``season_type`` is unknown, or ``pitches`` has rows but no
            ``game_type`` column.

    Example:
        Quick start::

            from sportsdataverse.mlb.mlb_catcher_framing import mlb_catcher_framing
            framing = mlb_catcher_framing(pitches)

        Useful parameter combination::

            framing_pd = mlb_catcher_framing(pitches, shadow_lo=0.15, shadow_hi=0.85, return_as_pandas=True)

        Pipeline next step (one line)::

            framing.filter(pl.col("takes") >= 500).sort("framing_runs", descending=True)

    See Also:
        * `baseballr`_ -- R sibling package for MLB sabermetrics.
        * Baseball Savant catcher framing leaderboard -- concurrent-validity oracle.

        .. _baseballr: https://baseballr.sportsdataverse.org
    """
    season_type_game_types(season_type)
    if pitches.height == 0:
        out = pl.DataFrame(schema=_FRAMING_SCHEMA)
        return out.to_pandas() if return_as_pandas else out

    scored = _score_takes(pitches, season_type=season_type, shadow_lo=shadow_lo, shadow_hi=shadow_hi)
    if scored.height == 0:
        out = pl.DataFrame(schema=_FRAMING_SCHEMA)
        return out.to_pandas() if return_as_pandas else out
    out = _catcher_totals(scored)
    return out.to_pandas() if return_as_pandas else out

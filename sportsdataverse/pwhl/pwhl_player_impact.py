"""PWHL by-reference shims over the NHL player-impact spine (Phase 7, Decision D6).

The player-impact **math** (xG feature recipe, weighted-ridge RAPM, GSAx, GAR/WAR
assembly) is league-agnostic; only the constants differ (``LEAGUE_CONSTANTS["pwhl"]``
in ``nhl_player_impact_constants.py``). Mirrors how ``sportsdataverse.wbb`` re-exports
``sportsdataverse.mbb`` by reference.

Coverage caveats (see the design spec's Decision D6 + Open Items):

- **Borrowed xG boosters.** The PWHL has no PWHL-trained xG model; ``pwhl_xg`` scores
  PWHL shots with the same published ``nhl_xg_models`` boosters as the NHL (documented
  approximation -- ``LEAGUE_CONSTANTS["pwhl"].xg_booster_league == "nhl"``).
- **~2 seasons of PWHL history** as of 2026 -- thin sample for any rate-based constant.
- **HockeyTech input is adapted, not assumed NHL-shaped.** The four stint models accept
  ``load_pwhl_pbp`` + ``load_pwhl_shifts`` frames as published and map them onto the NHL column
  contract through :mod:`sportsdataverse.pwhl._impact_contract` (no missed shots; plays
  published before the visiting taker was parsed name only the home taker on a faceoff; penalty
  drawers are absent -- see that module). Their ``xg`` is the PWHL
  coordinate model (``pwhl_shot_xg``), not the borrowed NHL boosters, which run ~1/3 low on PWHL
  shots. NHL-shaped frames pass through unchanged and are scored with the boosters. They still guard on ``shifts.height`` and return a documented empty frame
  (with a ``cli_warn``) rather than fitting a degenerate ridge on a near-empty shift chart.
"""

from __future__ import annotations

import functools
from typing import TYPE_CHECKING, Any

import polars as pl

from sportsdataverse._codegen_runtime import cli_warn
from sportsdataverse.nhl.nhl_arena import nhl_arena_adjusted_shots
from sportsdataverse.nhl.nhl_gsax import nhl_goalie_gsax
from sportsdataverse.nhl.nhl_on_ice import nhl_line_games, nhl_skater_games
from sportsdataverse.nhl.nhl_rapm import nhl_skater_rapm
from sportsdataverse.nhl.nhl_shot_value import nhl_shooting_talent, nhl_shot_value
from sportsdataverse.nhl.nhl_special_teams import nhl_special_teams_value
from sportsdataverse.nhl.nhl_team_goalie_games import nhl_goalie_games, nhl_shot_shift_context, nhl_team_games
from sportsdataverse.nhl.nhl_unit_ratings import nhl_unit_ratings
from sportsdataverse.nhl.nhl_war import nhl_skater_war
from sportsdataverse.nhl.nhl_xg import nhl_xg
from sportsdataverse.pwhl._impact_contract import (
    adapt_pwhl_impact_inputs,
    adapt_pwhl_pbp,
    is_hockeytech_pbp,
    pwhl_goalie_changes,
    with_stated_strength,
)

if TYPE_CHECKING:
    import pandas as pd

__all__ = [
    "pwhl_arena_adjusted_shots",
    "pwhl_goalie_games",
    "pwhl_goalie_gsax",
    "pwhl_line_games",
    "pwhl_shooting_talent",
    "pwhl_shot_shift_context",
    "pwhl_shot_value",
    "pwhl_skater_games",
    "pwhl_skater_rapm",
    "pwhl_skater_war",
    "pwhl_special_teams_value",
    "pwhl_team_games",
    "pwhl_unit_ratings",
    "pwhl_xg",
]

# Minimum shift-chart row count before a stint-dependent model is fit; it distinguishes
# "empty/near-empty" from "some coverage exists" rather than encoding a fitted threshold.
_MIN_PWHL_SHIFTS_ROWS = 10

#: ① native xG scoring, borrowing the NHL's published boosters (Decision D6).
pwhl_xg = functools.partial(nhl_xg, league="pwhl")
pwhl_xg.__doc__ = """PWHL shim over :func:`sportsdataverse.nhl.nhl_xg.nhl_xg` with ``league='pwhl'``.

Scores NHL-shaped shots with the NHL's published ``nhl_xg_models`` boosters.
Use ``pwhl_shot_xg`` for HockeyTech events and the PWHL coordinate model.

Args:
    pbp: a PWHL play-by-play frame shaped like ``load_nhl_pbp_full`` (same column
        contract -- ``x``, ``x_fixed``, ``strength_state``, ``home_skaters``/
        ``away_skaters``, ``game_seconds``, ``event_id``, ``secondary_type``,
        ``event_team_abbr``, ``home_abbr``/``away_abbr``, ``season``, ``empty_net``,
        ``shot_distance``, ``shot_angle``). Missing booster features raise ValueError.
    model_dir: booster directory; ``None`` downloads-and-caches on first use.
    return_as_pandas: return a pandas DataFrame instead of polars.

Returns:
    Same schema as :func:`nhl_xg`: the input frame with ``xg:Float64``,
    ``distance_to_net:Float64``, ``shot_angle:Float64``, ``shot_danger:Utf8`` appended.

Example:
    Quick start::

        from sportsdataverse.pwhl.pwhl_player_impact import pwhl_xg
        scored = pwhl_xg(pwhl_pbp, model_dir="tests/fixtures/nhl_player_impact/xg_models")
"""


def pwhl_goalie_gsax(
    pbp: pl.DataFrame,
    shifts: pl.DataFrame,
    *,
    model_dir: str | None = None,
    xg_model: Any = None,
    **kwargs: Any,
) -> pl.DataFrame | pd.DataFrame:
    """④ PWHL goalie GSAx -- shim over :func:`nhl_goalie_gsax` with ``league='pwhl'``.

    A ``load_pwhl_pbp`` frame is adapted like the other shims (see the module docstring): each
    on-net shot is credited to the goalie HockeyTech names on it (``goalie_id``), empty-net shots
    to no goalie, and its ``xg`` is the PWHL coordinate model. ``gsax_per_60`` uses
    :func:`nhl_goalie_gsax`'s event-span TOI proxy, which on HockeyTech input spans the first to
    the last shot a goalie faced.

    Args:
        pbp: a ``load_pwhl_pbp`` frame (adapted, see the module docstring) or a frame
            already shaped like ``load_nhl_pbp_full``.
        shifts: the matching ``load_pwhl_shifts`` frame, or one shaped like ``load_nhl_shifts``
            (unused by the GSAx math -- see :func:`nhl_goalie_gsax`'s TOI-proxy note).
        model_dir: booster directory for NHL-shaped input (the borrowed NHL xG boosters).
        xg_model: a fitted ``PwhlCoordXGModel`` scoring HockeyTech input; ``None`` fits one on
            ``pbp`` (see :func:`sportsdataverse.pwhl.pwhl_xg_proxy.pwhl_shot_xg`). That default is
            an in-sample fit; for a backtest, pass a model fit on prior seasons only.
        **kwargs: forwarded to :func:`nhl_goalie_gsax` (e.g. ``return_as_pandas``).

    Returns:
        Same schema as :func:`nhl_goalie_gsax`: ``player_id:Int64, goalie:Utf8, shots:Int64,
        xga:Float64, ga:Int64, gsax:Float64, gsax_per_60:Float64``.

    Raises:
        ValueError: a HockeyTech pbp column the NHL contract needs is missing.

    Example:
        Quick start::

            from sportsdataverse.pwhl import load_pwhl_pbp, load_pwhl_shifts
            from sportsdataverse.pwhl.pwhl_player_impact import pwhl_goalie_gsax
            gsax = pwhl_goalie_gsax(load_pwhl_pbp(2025), load_pwhl_shifts(2025))
    """
    pbp, shifts, xg_scored = _adapted(pbp, shifts, xg_model)
    return nhl_goalie_gsax(pbp, shifts, model_dir=model_dir, league="pwhl", xg_scored=xg_scored, **kwargs)


def _adapted(pbp: pl.DataFrame, shifts: pl.DataFrame, xg_model: Any) -> tuple[pl.DataFrame, pl.DataFrame, bool]:
    """HockeyTech input -> NHL contract scored with the PWHL xG model; NHL-shaped input as given."""
    if isinstance(xg_model, str):  # the NHL functions' "v1" / "v2": not a PWHL choice, so never dropped silently
        raise ValueError(f"xg_model={xg_model!r}: the PWHL functions take a fitted PwhlCoordXGModel or None")
    if not is_hockeytech_pbp(pbp):
        return pbp, shifts, False
    pbp, shifts = adapt_pwhl_impact_inputs(pbp, shifts, xg_model=xg_model)
    return pbp, shifts, True


def _insufficient_pwhl_shifts(shifts: pl.DataFrame, *, fn_name: str) -> bool:
    """Warn only below the input row threshold. The minimum itself qualifies."""
    if shifts.height < _MIN_PWHL_SHIFTS_ROWS:
        cli_warn(
            f"{fn_name}: insufficient PWHL shift-chart coverage "
            f"({shifts.height} rows < {_MIN_PWHL_SHIFTS_ROWS}) -- returning an empty "
            "frame rather than fitting a degenerate ridge/aggregation. See "
            "sportsdataverse.pwhl.pwhl_player_impact's module docstring."
        )
        return True
    return False


def pwhl_skater_rapm(
    pbp: pl.DataFrame,
    shifts: pl.DataFrame,
    *,
    model_dir: str | None = None,
    xg_model: Any = None,
    **kwargs: Any,
) -> pl.DataFrame | pd.DataFrame:
    """② PWHL skater xG RAPM -- shim over :func:`nhl_skater_rapm` with ``league='pwhl'``.

    Guards on PWHL shift-chart coverage (see the module docstring); returns a documented
    empty frame + ``cli_warn`` rather than fitting a degenerate ridge when ``shifts`` is
    too thin.

    Args:
        pbp: a ``load_pwhl_pbp`` frame (adapted, see the module docstring) or a frame
            already shaped like ``load_nhl_pbp_full``.
        shifts: the matching ``load_pwhl_shifts`` frame, or one shaped like ``load_nhl_shifts``.
        model_dir: booster directory for NHL-shaped input (the borrowed NHL xG boosters).
        xg_model: a fitted ``PwhlCoordXGModel`` scoring HockeyTech input; ``None`` fits one on
            ``pbp`` (see :func:`sportsdataverse.pwhl.pwhl_xg_proxy.pwhl_shot_xg`). That default is
            an in-sample fit: the goals in ``pbp`` shape the xG the ratings are fit to. For a
            backtest, pass a model fit on prior seasons only.
        **kwargs: forwarded to :func:`nhl_skater_rapm` (e.g. ``lam``, ``as_of``,
            ``strength_states``, ``return_as_pandas``).

    Returns:
        Same schema as :func:`nhl_skater_rapm`: ``player_id:Int64,
        xg_rapm_off:Float64, xg_rapm_def:Float64, xg_rapm:Float64,
        toi_minutes:Float64``. A zero-row frame with this schema (+ a ``cli_warn``) when
        PWHL shift coverage is insufficient.

    Raises:
        ValueError: a HockeyTech pbp/shift column the NHL contract needs is missing.

    Example:
        Quick start::

            from sportsdataverse.pwhl import load_pwhl_pbp, load_pwhl_shifts
            from sportsdataverse.pwhl.pwhl_player_impact import pwhl_skater_rapm
            rapm = pwhl_skater_rapm(load_pwhl_pbp(2025), load_pwhl_shifts(2025))
    """
    if _insufficient_pwhl_shifts(shifts, fn_name="pwhl_skater_rapm"):
        return nhl_skater_rapm(pl.DataFrame(), pl.DataFrame())
    pbp, shifts, xg_scored = _adapted(pbp, shifts, xg_model)
    return nhl_skater_rapm(pbp, shifts, model_dir=model_dir, league="pwhl", xg_scored=xg_scored, **kwargs)


def pwhl_unit_ratings(
    pbp: pl.DataFrame,
    shifts: pl.DataFrame,
    *,
    model_dir: str | None = None,
    xg_model: Any = None,
    **kwargs: Any,
) -> pl.DataFrame | pd.DataFrame:
    """⑤ PWHL line/pair ratings -- shim over :func:`nhl_unit_ratings` with ``league='pwhl'``.

    Guards on PWHL shift-chart coverage (see the module docstring).

    Args:
        pbp: a ``load_pwhl_pbp`` frame (adapted, see the module docstring) or a frame
            already shaped like ``load_nhl_pbp_full``.
        shifts: the matching ``load_pwhl_shifts`` frame, or one shaped like ``load_nhl_shifts``.
        model_dir: booster directory for NHL-shaped input (the borrowed NHL xG boosters).
        xg_model: a fitted ``PwhlCoordXGModel`` scoring HockeyTech input; ``None`` fits one on
            ``pbp`` (see :func:`sportsdataverse.pwhl.pwhl_xg_proxy.pwhl_shot_xg`). That default is
            an in-sample fit: the goals in ``pbp`` shape the xG the ratings are fit to. For a
            backtest, pass a model fit on prior seasons only.
        **kwargs: forwarded to :func:`nhl_unit_ratings`. ``players`` (``load_pwhl_rosters``) makes a unit the
            three forwards or the two defenders on the ice, with their names; without it a unit is any three
            (or two) skaters. Also ``unit_type``, ``min_toi``, ``return_as_pandas`` and ``strength_states``
            (5v5 unless given).

    Returns:
        Same schema as :func:`nhl_unit_ratings`: ``team:Utf8, unit_ids:Utf8,
        unit_players:Utf8, toi_minutes:Float64, on_ice_xgf:Float64, on_ice_xga:Float64,
        on_ice_xgf_pct:Float64, summed_rapm:Float64, unit_value:Float64``. A zero-row
        frame with this schema (+ a ``cli_warn``) when PWHL shift coverage is
        insufficient.

    Raises:
        ValueError: a HockeyTech pbp/shift column the NHL contract needs is missing.

    Example:
        Quick start::

            from sportsdataverse.pwhl import load_pwhl_pbp, load_pwhl_rosters, load_pwhl_shifts
            from sportsdataverse.pwhl.pwhl_player_impact import pwhl_unit_ratings
            units = pwhl_unit_ratings(load_pwhl_pbp(2025), load_pwhl_shifts(2025), players=load_pwhl_rosters(2025))
    """
    if _insufficient_pwhl_shifts(shifts, fn_name="pwhl_unit_ratings"):
        return nhl_unit_ratings(pl.DataFrame(), pl.DataFrame())
    pbp, shifts, xg_scored = _adapted(pbp, shifts, xg_model)
    return nhl_unit_ratings(pbp, shifts, model_dir=model_dir, league="pwhl", xg_scored=xg_scored, **kwargs)


def pwhl_special_teams_value(
    pbp: pl.DataFrame,
    shifts: pl.DataFrame,
    *,
    model_dir: str | None = None,
    xg_model: Any = None,
    **kwargs: Any,
) -> pl.DataFrame | pd.DataFrame:
    """⑥ PWHL special-teams value -- shim over :func:`nhl_special_teams_value` with ``league='pwhl'``.

    Guards on PWHL shift-chart coverage (see the module docstring).

    Args:
        pbp: a ``load_pwhl_pbp`` frame (adapted, see the module docstring) or a frame
            already shaped like ``load_nhl_pbp_full``.
        shifts: the matching ``load_pwhl_shifts`` frame, or one shaped like ``load_nhl_shifts``.
        model_dir: booster directory for NHL-shaped input (the borrowed NHL xG boosters).
        xg_model: a fitted ``PwhlCoordXGModel`` scoring HockeyTech input; ``None`` fits one on
            ``pbp`` (see :func:`sportsdataverse.pwhl.pwhl_xg_proxy.pwhl_shot_xg`). That default is
            an in-sample fit: the goals in ``pbp`` shape the xG the ratings are fit to. For a
            backtest, pass a model fit on prior seasons only.
        **kwargs: forwarded to :func:`nhl_special_teams_value` (e.g.
            ``return_as_pandas``).

    Returns:
        Same schema as :func:`nhl_special_teams_value`: ``player_id:Int64,
        pp_toi_minutes:Float64, pk_toi_minutes:Float64, pp_value:Float64,
        pk_value:Float64``. A zero-row frame with this schema (+ a ``cli_warn``) when
        PWHL shift coverage is insufficient.

    Raises:
        ValueError: a HockeyTech pbp/shift column the NHL contract needs is missing.

    Example:
        Quick start::

            from sportsdataverse.pwhl import load_pwhl_pbp, load_pwhl_shifts
            from sportsdataverse.pwhl.pwhl_player_impact import pwhl_special_teams_value
            st = pwhl_special_teams_value(load_pwhl_pbp(2025), load_pwhl_shifts(2025))
    """
    if _insufficient_pwhl_shifts(shifts, fn_name="pwhl_special_teams_value"):
        return nhl_special_teams_value(pl.DataFrame(), pl.DataFrame())
    pbp, shifts, xg_scored = _adapted(pbp, shifts, xg_model)
    return nhl_special_teams_value(pbp, shifts, model_dir=model_dir, league="pwhl", xg_scored=xg_scored, **kwargs)


def pwhl_skater_war(
    pbp: pl.DataFrame,
    shifts: pl.DataFrame,
    *,
    model_dir: str | None = None,
    xg_model: Any = None,
    **kwargs: Any,
) -> pl.DataFrame | pd.DataFrame:
    """③ PWHL GAR/WAR composite -- shim over :func:`nhl_skater_war` with ``league='pwhl'``.

    Guards on PWHL shift-chart coverage (see the module docstring).

    Args:
        pbp: a ``load_pwhl_pbp`` frame (adapted, see the module docstring) or a frame
            already shaped like ``load_nhl_pbp_full``.
        shifts: the matching ``load_pwhl_shifts`` frame, or one shaped like ``load_nhl_shifts``.
        model_dir: booster directory for NHL-shaped input (the borrowed NHL xG boosters).
        xg_model: a fitted ``PwhlCoordXGModel`` scoring HockeyTech input; ``None`` fits one on
            ``pbp`` (see :func:`sportsdataverse.pwhl.pwhl_xg_proxy.pwhl_shot_xg`). That default is
            an in-sample fit: the goals in ``pbp`` shape the xG the ratings are fit to. For a
            backtest, pass a model fit on prior seasons only.
        **kwargs: forwarded to :func:`nhl_skater_war` (e.g. ``return_as_pandas``).

    Returns:
        Same schema as :func:`nhl_skater_war`: ``player_id:Int64, ev_off:Float64,
        ev_def:Float64, pp:Float64, pk:Float64, pens:Float64, faceoffs:Float64,
        gar:Float64, war:Float64``. The feed never names who drew a penalty, so ``pens`` only
        takes away and the league's ``war`` adds up to less than zero (about -13 wins in 2024-25):
        compare players with one another, not with zero. A zero-row frame with this schema (+ a
        ``cli_warn``) when PWHL shift coverage is insufficient.

    Raises:
        ValueError: a HockeyTech pbp/shift column the NHL contract needs is missing.

    Example:
        Quick start::

            from sportsdataverse.pwhl import load_pwhl_pbp, load_pwhl_shifts
            from sportsdataverse.pwhl.pwhl_player_impact import pwhl_skater_war
            war = pwhl_skater_war(load_pwhl_pbp(2025), load_pwhl_shifts(2025))
    """
    if _insufficient_pwhl_shifts(shifts, fn_name="pwhl_skater_war"):
        return nhl_skater_war(pl.DataFrame(), pl.DataFrame())
    pbp, shifts, xg_scored = _adapted(pbp, shifts, xg_model)
    return nhl_skater_war(pbp, shifts, model_dir=model_dir, league="pwhl", xg_scored=xg_scored, **kwargs)


#: PWHL shooting-talent priors, (expected goals of evidence, mean), like ``nhl_shot_value.TALENT_PRIORS``:
#: 191 forwards and 101 defenders of 2023-24 to 2026-27, too few seasons to test on one left out
#: (``tools/fit_nhl_shot_value.py pwhl-talent``).
PWHL_TALENT_PRIORS: dict[str, tuple[float, float]] = {"F": (32.7, 0.941), "D": (28.5, 0.846)}


def pwhl_shot_value(
    pbp: pl.DataFrame,
    *,
    model_dir: str | None = None,
    xg_model: Any = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """PWHL shot rows with danger, rebound, outcome, flurry and score-adjusted xG -- shim over :func:`nhl_shot_value`.

    The rows feed ``nhl_shot_value_summary`` and ``nhl_deserve_to_win`` unchanged. Three things differ from the NHL.
    The feed has no missed shots, so unblocked attempts are shots on goal. It has no whistle rows, so ``outcome`` is
    never ``frozen``; ``stopped`` is a faceoff or a penalty within 3 seconds. The 5v5 score and venue weights are
    the NHL's: PWHL teams' share of attempts by score, 2023-24 to 2026-27, is within two standard errors of them.
    A shot whose strength the feed marks invalid keeps a null ``strength_state`` and weights of 1; the game tables
    carry the last known strength forward instead.

    Args:
        pbp: a ``load_pwhl_pbp`` frame (adapted, see the module docstring) or a frame already shaped like
            ``load_nhl_pbp_full``.
        model_dir: booster directory for NHL-shaped input (the borrowed NHL xG boosters).
        xg_model: a fitted ``PwhlCoordXGModel`` scoring HockeyTech input; ``None`` fits one on ``pbp``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        polars.DataFrame: the schema of :func:`nhl_shot_value`, one row per attempt.

    Raises:
        ValueError: a column the calculation needs is missing.

    Example:
        Quick start::

            from sportsdataverse.pwhl import load_pwhl_pbp, pwhl_shot_value
            shots = pwhl_shot_value(load_pwhl_pbp(2025))

        Each game's chance of being won on the shots taken::

            from sportsdataverse.nhl import nhl_deserve_to_win
            nhl_deserve_to_win(shots).head()
    """
    adapted = pbp.height > 0 and is_hockeytech_pbp(pbp)
    plays = adapt_pwhl_pbp(pbp, xg_model=xg_model) if adapted else pbp
    return nhl_shot_value(
        plays, xg_scored=adapted, model_dir=model_dir, league="pwhl", return_as_pandas=return_as_pandas
    )


def pwhl_arena_adjusted_shots(
    pbp: pl.DataFrame, *, xg_model: Any = None, return_as_pandas: bool = False
) -> pl.DataFrame | pd.DataFrame:
    """PWHL shot locations with each arena's recording habit taken out -- shim over :func:`nhl_arena_adjusted_shots`.

    In 2024-25 some rinks recorded shots 3.5 feet nearer the net, or farther from it, than the same teams' road games.
    In 2025-26 the rinks agree to within chance, and nothing is changed.

    Args:
        pbp: a ``load_pwhl_pbp`` frame, whole seasons.
        xg_model: a fitted ``PwhlCoordXGModel``; it doesn't change the locations, only saves fitting one on ``pbp``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        polars.DataFrame: the schema of :func:`nhl_arena_adjusted_shots`, one row per shot on goal. ``event_id`` is
        the one :func:`pwhl_shot_value` gives the same plays.

    Raises:
        ValueError: ``pbp`` is not a HockeyTech frame, or a column the calculation needs is missing.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.pwhl import load_pwhl_pbp, pwhl_arena_adjusted_shots
            shots = pwhl_arena_adjusted_shots(load_pwhl_pbp(2025))

        Pipeline next step (one line)::

            shots.with_columns(moved=pl.col("arena_adjusted_distance") - pl.col("distance")).describe()
    """
    return nhl_arena_adjusted_shots(adapt_pwhl_pbp(pbp, xg_model=xg_model), return_as_pandas=return_as_pandas)


def pwhl_shooting_talent(
    shots: pl.DataFrame,
    positions: pl.DataFrame | None = None,
    *,
    priors: dict[str, tuple[float, float]] | None = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """:func:`nhl_shooting_talent` with priors fitted on the PWHL's own shooters.

    Args:
        shots: :func:`pwhl_shot_value` output, ideally several seasons.
        positions: a frame with ``player_id`` and ``position``; everyone counts as a forward when ``None``.
        priors: ``{"F": (k, mean), "D": (k, mean)}`` to use instead of the fitted ones.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        polars.DataFrame: the schema of :func:`nhl_shooting_talent`, one row per shooter, best first.

    Example:
        Quick start::

            from sportsdataverse.pwhl import load_pwhl_pbp, pwhl_shooting_talent, pwhl_shot_value
            pwhl_shooting_talent(pwhl_shot_value(load_pwhl_pbp([2024, 2025, 2026]))).head(10)
    """
    use = {**PWHL_TALENT_PRIORS, **(priors or {})}
    return nhl_shooting_talent(shots, positions, priors=use, return_as_pandas=return_as_pandas)


def pwhl_skater_games(
    pbp: pl.DataFrame,
    shifts: pl.DataFrame,
    *,
    positions: pl.DataFrame | None = None,
    xg_model: Any = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """One row per PWHL skater, game and situation -- shim over :func:`nhl_skater_games`.

    Ice time, shifts, goals, assists, hits, blocks, faceoffs and penalty minutes match the league's own box
    scores (2024-25 and 2025-26: ice time to the second in 96% of player games). The feed has no giveaways or
    takeaways, so those columns are 0, and no missed shots. Its shift chart leaves goalies out; when a net is empty is
    read from the play-by-play's goalie changes. The model's outcome columns (``x_rebound`` and the rest) are null.

    Args:
        pbp: a ``load_pwhl_pbp`` frame.
        shifts: the ``load_pwhl_shifts`` frame of the same games.
        positions: a frame with ``player_id`` and ``position``, such as ``load_pwhl_rosters``; see
            :func:`nhl_skater_games`.
        xg_model: a fitted ``PwhlCoordXGModel``; ``None`` fits one on ``pbp``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        polars.DataFrame: the schema of :func:`nhl_skater_games`. Sum it with ``nhl_skater_totals``.

    Raises:
        ValueError: ``pbp`` is not a HockeyTech frame, or a column the calculation needs is missing.

    Example:
        Quick start::

            from sportsdataverse.pwhl import load_pwhl_pbp, load_pwhl_shifts, pwhl_skater_games
            games = pwhl_skater_games(load_pwhl_pbp(2025), load_pwhl_shifts(2025))

        The season's totals::

            from sportsdataverse.nhl import nhl_skater_totals
            nhl_skater_totals(games).head()
    """
    plays, chart, shots = _on_ice_inputs(pbp, shifts, xg_model, "pwhl_skater_games")
    return nhl_skater_games(plays, shots, shifts=chart, positions=positions, return_as_pandas=return_as_pandas)


def pwhl_line_games(
    pbp: pl.DataFrame,
    shifts: pl.DataFrame,
    positions: pl.DataFrame,
    *,
    xg_model: Any = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """PWHL forward trios and defence pairs at 5v5, per game -- shim over :func:`nhl_line_games`.

    The feed has no giveaways, takeaways or missed shots: the giveaway and takeaway columns are 0, and attempts are
    shots on goal and blocked shots.

    Args:
        pbp: a ``load_pwhl_pbp`` frame.
        shifts: the ``load_pwhl_shifts`` frame of the same games.
        positions: a frame with ``player_id`` and ``position``, such as ``load_pwhl_rosters``.
        xg_model: a fitted ``PwhlCoordXGModel``; ``None`` fits one on ``pbp``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        polars.DataFrame: the schema of :func:`nhl_line_games`, one row per line and game, most ice time first.

    Raises:
        ValueError: ``pbp`` is not a HockeyTech frame, or a column the calculation needs is missing.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.pwhl import load_pwhl_pbp, load_pwhl_rosters, load_pwhl_shifts, pwhl_line_games
            lines = pwhl_line_games(load_pwhl_pbp(2025), load_pwhl_shifts(2025), load_pwhl_rosters(2025))
            lines.group_by("unit_ids").agg(pl.col("ice_time").sum()).sort("ice_time").tail()
    """
    plays, chart, shots = _on_ice_inputs(pbp, shifts, xg_model, "pwhl_line_games")
    return nhl_line_games(plays, shots, positions, shifts=chart, return_as_pandas=return_as_pandas)


def pwhl_team_games(
    pbp: pl.DataFrame,
    shifts: pl.DataFrame,
    *,
    xg_model: Any = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """One row per PWHL team, game and situation -- shim over :func:`nhl_team_games`.

    The feed has no giveaways, takeaways or missed shots: the first two columns are 0, and attempts are shots on
    goal and blocked shots.

    Args:
        pbp: a ``load_pwhl_pbp`` frame.
        shifts: the ``load_pwhl_shifts`` frame of the same games.
        xg_model: a fitted ``PwhlCoordXGModel``; ``None`` fits one on ``pbp``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        polars.DataFrame: the schema of :func:`nhl_team_games`, five rows per team and game.

    Raises:
        ValueError: ``pbp`` is not a HockeyTech frame, or a column the calculation needs is missing.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.pwhl import load_pwhl_pbp, load_pwhl_shifts, pwhl_team_games
            teams = pwhl_team_games(load_pwhl_pbp(2025), load_pwhl_shifts(2025))
            teams.filter(pl.col("situation") == "5v5").group_by("team_abbr").agg(pl.col("for_xg", "against_xg").sum())
    """
    plays, chart, shots = _on_ice_inputs(pbp, shifts, xg_model, "pwhl_team_games")
    return nhl_team_games(plays, shots, shifts=chart, return_as_pandas=return_as_pandas)


def pwhl_goalie_games(
    pbp: pl.DataFrame,
    shifts: pl.DataFrame,
    *,
    xg_model: Any = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """One row per PWHL goalie, game and situation -- shim over :func:`nhl_goalie_games`.

    Time in goal comes from the play-by-play's own goalie changes, pulled goalies included, since the league's shift
    chart leaves goalies out. Goals against and starts match the league's box scores in every game of 2024-25 and
    2025-26, and time in goal is within a second in 90%. It stops where a game's shift chart does: two of those 235
    charts miss whole periods.

    Args:
        pbp: a ``load_pwhl_pbp`` frame.
        shifts: the ``load_pwhl_shifts`` frame of the same games.
        xg_model: a fitted ``PwhlCoordXGModel``; ``None`` fits one on ``pbp``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        polars.DataFrame: the schema of :func:`nhl_goalie_games`.

    Raises:
        ValueError: ``pbp`` is not a HockeyTech frame, or a column the calculation needs is missing.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.pwhl import load_pwhl_pbp, load_pwhl_shifts, pwhl_goalie_games
            goalies = pwhl_goalie_games(load_pwhl_pbp(2025), load_pwhl_shifts(2025))
            goalies.filter(pl.col("situation") == "all").group_by("player_id").agg(pl.col("ice_time", "xg", "goals").sum())
    """
    plays, chart, shots = _on_ice_inputs(pbp, shifts, xg_model, "pwhl_goalie_games")
    return nhl_goalie_games(plays, shots, shifts=chart, return_as_pandas=return_as_pandas)


def pwhl_shot_shift_context(
    pbp: pl.DataFrame,
    shifts: pl.DataFrame,
    positions: pl.DataFrame,
    *,
    xg_model: Any = None,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """How long both PWHL sides had been on the ice at each shot -- shim over :func:`nhl_shot_shift_context`.

    A short-handed goal frees the penalised player here, the league's own rule. The league's chart has the shooter off
    the ice at about one shot in nine (2024-25 and 2025-26), and ``shooter_time_on_ice`` is null there.

    Args:
        pbp: a ``load_pwhl_pbp`` frame.
        shifts: the ``load_pwhl_shifts`` frame of the same games.
        positions: a frame with ``player_id`` and ``position``, such as ``load_pwhl_rosters``.
        xg_model: a fitted ``PwhlCoordXGModel``; ``None`` fits one on ``pbp``.
        return_as_pandas: return a pandas DataFrame instead of polars.

    Returns:
        polars.DataFrame: the schema of :func:`nhl_shot_shift_context`, one row per shot.

    Raises:
        ValueError: ``pbp`` is not a HockeyTech frame, or a column the calculation needs is missing.

    Example:
        Quick start::

            from sportsdataverse.pwhl import load_pwhl_pbp, load_pwhl_rosters, load_pwhl_shifts, pwhl_shot_shift_context
            pwhl_shot_shift_context(load_pwhl_pbp(2025), load_pwhl_shifts(2025), load_pwhl_rosters(2025))
    """
    plays, chart, shots = _on_ice_inputs(pbp, shifts, xg_model, "pwhl_shot_shift_context")
    return nhl_shot_shift_context(
        plays, shots, positions, shifts=chart, league="pwhl", return_as_pandas=return_as_pandas
    )


def _on_ice_inputs(
    pbp: pl.DataFrame, shifts: pl.DataFrame, xg_model: Any, fn_name: str
) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    """The adapted plays and line changes, and the plays' shot values."""
    if not is_hockeytech_pbp(pbp):
        raise ValueError(f"{fn_name} reads load_pwhl_pbp frames; use the nhl_ function for NHL-shaped plays")
    plays, chart = adapt_pwhl_impact_inputs(pbp, shifts, xg_model=xg_model)
    chart = with_stated_strength(pl.concat([chart, pwhl_goalie_changes(pbp)], how="diagonal"), pbp)
    shots = nhl_shot_value(plays, xg_scored=True, league="pwhl")
    assert isinstance(shots, pl.DataFrame)
    return plays, chart, shots

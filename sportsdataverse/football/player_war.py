"""League-neutral core of nflWAR-style player wins above replacement (the WPA-based method).

Shared by :mod:`sportsdataverse.nfl.nfl_player_war` and the college adapter. A league adapter builds the
two model frames from its own play-by-play and passes one :class:`PlayerWarSpec` (per league, and per season
when the league size or the model set varies). This module does the rest: team rates, position tables,
replacement level, the varying-intercept fits, WAR and the drive-resampled interval. The method, and every
deliberate difference from the R package, is documented in the NFL module.

**Model-frame contract.** Canonical column names, whatever the league's play-by-play calls them; ids are
String.

* Both frames: ``season``, ``posteam``, ``defteam``, ``epa``, ``wpa``, ``passer_player_name`` and the
  ``spec.covariates`` (numeric).
* ``pass_df``: ``passer_id``, ``receiver_id``, ``passer_position``, ``receiver_position``,
  ``receiver_player_name`` and the ``spec.pass_covariates``. In ``split`` also ``air_wpa_result``,
  ``yac_wpa_result``, ``air_yards`` and ``pass_location``. A pass with no target may carry
  ``receiver_id == receiver_position ==`` :data:`NO_TARGET`: it counts toward its passer's attempts and
  no receiver's targets, and fits as its own receiver level.
* ``rush_df``: ``rusher_id``, ``rusher_position``, ``rusher_player_name``, ``is_sack`` (0/1) and, outside
  ``qb``, ``team_side_gap`` (the non-QB rush model's extra intercept: team-side-gap, team-side or team).

**Model sets.** ``split`` fits nflWAR's four models (air, yards after catch, QB rush, non-QB rush).
``pass`` merges air and yards after catch into one model of the whole play's ``wpa`` (no pass location).
``qb`` fits the pass model (no receiver position) and the QB-rush model and rates QBs only; receivers are
intercepts, pooled past ``depth["rec_targets"] x n_teams`` by targets.
"""

from __future__ import annotations

import logging
import warnings
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Literal, TypeVar

import numpy as np
import polars as pl

from sportsdataverse.football.varying_intercepts import VaryingInterceptFit, fit_varying_intercepts

__all__ = [
    "NO_TARGET",
    "SKILL_POSITIONS",
    "PlayerWarSpec",
    "Replacement",
    "labels",
    "league_replacement",
    "positions_frame",
    "replacement",
    "resample",
    "season_war",
    "with_interval",
]

ModelSet = Literal["split", "pass", "qb"]
Effects = dict[str, dict[str, dict[str, float]]]
Fitter = Callable[..., VaryingInterceptFit]

#: Receiver id and position of a pass without a target, kept in the pass model under its own level.
NO_TARGET = "No_target"
#: nflWAR's rosters held only offensive skill positions; other players have no position and drop out.
SKILL_POSITIONS: tuple[str, ...] = ("QB", "RB", "FB", "WR", "TE")
REPL_QB = "Replacement_QB"
REPL_RB_REC = "Replacement_RB_rec"
REPL_WR_REC = "Replacement_WR_rec"
REPL_TE_REC = "Replacement_TE_rec"
REPL_REC = "Replacement_rec"
REPL_RB_RUSH = "Replacement_RB_rush"
REPL_WR_TE_RUSH = "Replacement_WR_TE_rush"
_RB_POSITIONS = ("RB", "FB")


@dataclass(frozen=True)
class PlayerWarSpec:
    """One league's (and window's) settings for the shared pipeline.

    Attributes:
        name (str): The public function's name, prefixed to its warnings.
        n_teams (int | Mapping[int, int]): League size behind the replacement depths, or ``{season: n}``.
        depth (Mapping[str, float]): Replacement depths in multiples of ``n_teams`` (the pool is
            ``round(depth * n_teams)`` players). ``split`` and ``pass``
            read ``rb_targets``, ``wr_targets``, ``te_targets``, ``rb_rushes`` and ``wr_te_rushes``; ``qb``
            reads ``rec_targets``.
        qb_play_share (float): A QB is not replacement level when he took at least this share of some
            team's QB plays (pass attempts, rushes and sacks).
        model_set (str): ``split``, ``pass`` or ``qb`` (the module docstring).
        covariates (tuple[str, ...]): Fixed effects of every model besides the intercept, in order.
        pass_covariates (tuple[str, ...]): Extra fixed effects of the pass models, after ``covariates``.
        team_col (str): The raw play-by-play's offense column (resampling is within offense).
        game_col (str): Its game id column (String).
        drive_col (str): Its drive column; a null drive is one cluster per game.
        qbs_only (bool): Rate QBs only: skip the non-QB rush model and the receiver and rusher rows, as ``qb``
            does, while the pass model keeps its receiver positions and depth pools.
    """

    name: str
    n_teams: int | Mapping[int, int]
    depth: Mapping[str, float]
    qb_play_share: float = 0.10
    model_set: ModelSet = "split"
    covariates: tuple[str, ...] = ("home",)
    pass_covariates: tuple[str, ...] = ()
    team_col: str = "posteam"
    game_col: str = "game_id"
    drive_col: str = "fixed_drive"
    qbs_only: bool = False


@dataclass(frozen=True)
class Replacement:
    """Each pool's replacement-level player ids; empty when the pool has no replacement level.

    Attributes:
        qb (frozenset[str]): QBs under ``qb_play_share`` of every team's QB plays (pass and rush models).
        rb_rec (frozenset[str]): RBs and FBs past the ``rb_targets`` depth by targets.
        wr_rec (frozenset[str]): WRs past the ``wr_targets`` depth by targets.
        te_rec (frozenset[str]): TEs past the ``te_targets`` depth by targets.
        rb_rush (frozenset[str]): RBs and FBs past the ``rb_rushes`` depth by rushes.
        wr_te_rush (frozenset[str]): WRs and TEs, pooled, past the ``wr_te_rushes`` depth by rushes.
        rec (frozenset[str]): ``qb`` model set only: every receiver past the ``rec_targets`` depth by targets.
    """

    qb: frozenset[str]
    rb_rec: frozenset[str] = frozenset()
    wr_rec: frozenset[str] = frozenset()
    te_rec: frozenset[str] = frozenset()
    rb_rush: frozenset[str] = frozenset()
    wr_te_rush: frozenset[str] = frozenset()
    rec: frozenset[str] = frozenset()


def positions_frame(
    rosters: pl.DataFrame,
    id_col: str,
    position_col: str = "position",
    positions: tuple[str, ...] = SKILL_POSITIONS,
) -> pl.DataFrame:
    """One ``(season, player_id, position)`` per skill-position player-season: the one listed most often.

    Args:
        rosters (pl.DataFrame): Season rosters with ``season``, ``id_col`` and ``position_col``; a player may
            be listed more than once a season.
        id_col (str): The player id column: integer or String, never float (a float id would stringify as
            ``"123.0"`` and match no play).
        position_col (str): The position column.
        positions (tuple[str, ...]): Positions kept; other players drop out.

    Returns:
        pl.DataFrame: ``season`` (Int64), ``player_id`` (``id_col`` as String) and ``position``, one row per
        player-season: the position listed most often, ties to the alphabetically first.

    Raises:
        ValueError: If ``rosters`` lacks a column or ``id_col`` is a float.
    """
    missing = {"season", id_col, position_col} - set(rosters.columns)
    if missing:
        raise ValueError(f"rosters lacks column(s) {sorted(missing)}")
    if rosters.schema[id_col].is_float():
        raise ValueError(f"rosters {id_col} must be an integer or String id, not {rosters.schema[id_col]}")
    return (
        rosters.select(
            pl.col("season").cast(pl.Int64),
            pl.col(id_col).cast(pl.String).alias("player_id"),
            pl.col(position_col).cast(pl.String).alias("position"),
        )
        .drop_nulls()
        .filter(pl.col("position").is_in(positions))
        .group_by(["season", "player_id", "position"])
        .agg(pl.len().alias("n"))
        .sort(["season", "player_id", "n", "position"], descending=[False, False, True, False])
        .unique(subset=["season", "player_id"], keep="first", maintain_order=True)
        .drop("n")
    )


def _with_team_rates(pass_df: pl.DataFrame, rush_df: pl.DataFrame) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Each team's EPA per pass and per rush over the model frames (nflWAR ``team_passing`` / ``team_rushing``)."""
    team_pass = pass_df.group_by("posteam").agg((pl.col("epa").sum() / pl.len()).alias("pass_epa_att"))
    team_rush = rush_df.group_by("posteam").agg((pl.col("epa").sum() / pl.len()).alias("rush_epa_att"))

    def add(df: pl.DataFrame) -> pl.DataFrame:
        return df.join(team_pass, on="posteam", how="left", maintain_order="left").join(
            team_rush, on="posteam", how="left", maintain_order="left"
        )

    return add(pass_df), add(rush_df)


def _position_tables(pass_df: pl.DataFrame, rush_df: pl.DataFrame, model_set: ModelSet) -> dict[str, pl.DataFrame]:
    """nflWAR ``add_position_tables``: per-player play counts, in nflWAR's row order (``_order``). ``qb``
    has the QB table and one ``REC`` table of every targeted receiver."""
    qb_pass = pass_df.group_by("passer_id").agg(pl.len().alias("pass_attempts")).rename({"passer_id": "player_id"})
    qb_rush = (
        rush_df.filter(pl.col("rusher_position") == "QB")
        .group_by("rusher_id")
        .agg((pl.len() - pl.col("is_sack").sum()).alias("rush_attempts"), pl.col("is_sack").sum().alias("sacks"))
        .rename({"rusher_id": "player_id"})
    )
    tables = {"QB": _full_join(qb_pass, qb_rush, ["pass_attempts", "rush_attempts", "sacks"])}

    def targets(df: pl.DataFrame) -> pl.DataFrame:
        return df.group_by("receiver_id").agg(pl.len().alias("targets")).rename({"receiver_id": "player_id"})

    if model_set == "qb":
        rec = targets(pass_df.filter(pl.col("receiver_id") != NO_TARGET))
        tables["REC"] = _full_join(rec, rec.clear().select("player_id"), ["targets"])
        return tables
    for name, positions in (("RB", _RB_POSITIONS), ("WR", ("WR",)), ("TE", ("TE",))):
        rush = (
            rush_df.filter(pl.col("rusher_position").is_in(positions))
            .group_by("rusher_id")
            .agg(pl.len().alias("rush_attempts"))
            .rename({"rusher_id": "player_id"})
        )
        rec = targets(pass_df.filter(pl.col("receiver_position").is_in(positions)))
        tables[name] = _full_join(rec, rush, ["targets", "rush_attempts"])
    return tables


def _full_join(left: pl.DataFrame, right: pl.DataFrame, counts: list[str]) -> pl.DataFrame:
    """dplyr ``full_join`` order: the left keys sorted, then right-only keys sorted; missing counts are 0."""
    left = left.sort("player_id").with_columns(pl.lit(0).alias("_side"))
    right_only = right.join(left.select("player_id"), on="player_id", how="anti").sort("player_id")
    joined = left.join(right, on="player_id", how="left", maintain_order="left")
    out = pl.concat([joined, right_only.with_columns(pl.lit(1).alias("_side"))], how="diagonal_relaxed")
    return out.with_columns([pl.col(c).fill_null(0).cast(pl.Int64) for c in counts]).with_row_index("_order")


def league_replacement(table: pl.DataFrame, stat: str, depth: float, n_teams: int) -> frozenset[str]:
    """One league depth pool: the players ranked past ``round(depth * n_teams)`` by ``stat``.

    Args:
        table (pl.DataFrame): A position table with ``player_id``, ``stat`` and ``_order`` (nflWAR's table
            order, the tie-break of a stable descending sort).
        stat (str): The usage count ranked on (``targets`` or ``rush_attempts``).
        depth (float): The pool's depth in multiples of ``n_teams``. An integer depth (nflWAR's) cuts at
            exactly ``depth * n_teams``.
        n_teams (int): The league size.

    Returns:
        frozenset[str]: The replacement-level player ids; empty when the table holds no more players than the
        cut (no replacement level).
    """
    cut = round(depth * n_teams)
    if table.height <= cut:
        return frozenset()
    ranked = table.sort([stat, "_order"], descending=[True, False])
    return frozenset(ranked["player_id"].to_list()[cut:])


def replacement(
    pass_df: pl.DataFrame, rush_df: pl.DataFrame, tables: dict[str, pl.DataFrame], spec: PlayerWarSpec
) -> Replacement:
    """The season's replacement pools.

    Args:
        pass_df (pl.DataFrame): The season's pass model frame (module docstring), with team rates.
        rush_df (pl.DataFrame): The season's rush model frame.
        tables (dict[str, pl.DataFrame]): The per-position play-count tables of the same frames.
        spec (PlayerWarSpec): The league settings; ``n_teams`` is read for the frames' season when it is a
            mapping.

    Returns:
        Replacement: QBs under ``spec.qb_play_share`` of every team's QB plays, and the league depth pools
        (``spec.depth`` x ``n_teams``, :func:`league_replacement`); in ``qb`` only ``qb`` and ``rec``.

    See Also:
        :func:`league_replacement` -- one depth pool.
    """
    team_pass = pass_df.group_by(["passer_id", "posteam"]).agg(pl.len().alias("pass_attempts"))
    team_rush = (
        rush_df.filter(pl.col("rusher_position") == "QB")
        .group_by(["rusher_id", "posteam"])
        .agg((pl.len() - pl.col("is_sack").sum()).alias("rush_attempts"), pl.col("is_sack").sum().alias("sacks"))
        .rename({"rusher_id": "passer_id"})
    )
    qb_team = (
        team_pass.join(team_rush, on=["passer_id", "posteam"], how="full", coalesce=True)
        .with_columns(pl.col(c).fill_null(0) for c in ("pass_attempts", "rush_attempts", "sacks"))
        .with_columns((pl.col("pass_attempts") + pl.col("rush_attempts") + pl.col("sacks")).alias("total"))
        .with_columns((pl.col("total") / pl.col("total").sum().over("posteam")).alias("share"))
    )
    nfl_level = set(qb_team.filter(pl.col("share") >= spec.qb_play_share)["passer_id"].to_list())
    qbs = frozenset(set(qb_team["passer_id"].to_list()) - nfl_level)
    n = spec.n_teams if isinstance(spec.n_teams, int) else spec.n_teams[int(pass_df["season"][0])]
    depth = spec.depth
    if spec.model_set == "qb":
        return Replacement(qb=qbs, rec=league_replacement(tables["REC"], "targets", depth["rec_targets"], n))
    wr_te = pl.concat([tables["TE"], tables["WR"].with_columns(pl.col("_order") + tables["TE"].height)])
    return Replacement(
        qb=qbs,
        rb_rec=league_replacement(tables["RB"], "targets", depth["rb_targets"], n),
        wr_rec=league_replacement(tables["WR"], "targets", depth["wr_targets"], n),
        te_rec=league_replacement(tables["TE"], "targets", depth["te_targets"], n),
        rb_rush=league_replacement(tables["RB"], "rush_attempts", depth["rb_rushes"], n),
        wr_te_rush=league_replacement(wr_te, "rush_attempts", depth["wr_te_rushes"], n),
    )


def _relabel(pass_df: pl.DataFrame, rush_df: pl.DataFrame, repl: Replacement) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Pool replacement-level players into one model level per pool (nflWAR's relabeling)."""

    def label(col: str, sets: list[tuple[frozenset[str], str]]) -> pl.Expr:
        expr: pl.Expr = pl.col(col)
        for members, name in reversed(sets):
            expr = pl.when(pl.col(col).is_in(list(members))).then(pl.lit(name)).otherwise(expr)
        return expr

    pass_df = pass_df.with_columns(
        label("passer_id", [(repl.qb, REPL_QB)]).alias("passer_level"),
        label(
            "receiver_id",
            [(repl.rb_rec, REPL_RB_REC), (repl.wr_rec, REPL_WR_REC), (repl.te_rec, REPL_TE_REC), (repl.rec, REPL_REC)],
        ).alias("receiver_level"),
    )
    rush_df = rush_df.with_columns(
        label(
            "rusher_id", [(repl.rb_rush, REPL_RB_RUSH), (repl.wr_te_rush, REPL_WR_TE_RUSH), (repl.qb, REPL_QB)]
        ).alias("rusher_level"),
    )
    return pass_df, rush_df


def _dummies(values: pl.Series, levels: list[str]) -> np.ndarray:
    """Treatment-coded columns for every level but the first (the reference), as R's ``contr.treatment``."""
    arr = values.to_numpy()
    return (
        np.column_stack([(arr == lv).astype(np.float64) for lv in levels[1:]])
        if len(levels) > 1
        else np.empty((len(arr), 0))
    )


def _factor_levels(values: pl.Series, reference: str | None = None) -> list[str]:
    levels = sorted(values.drop_nulls().unique().to_list())
    if reference is not None and reference in levels:
        levels.remove(reference)
        levels.insert(0, reference)
    return levels


def _report_passer_fit(
    name: str, response: str, frame: pl.DataFrame, fitted_levels: int, fit: VaryingInterceptFit
) -> None:
    """Record the full sample only. A boundary optimum need not be an optimizer failure."""
    effects = fit.effects[0]
    absent = frame["passer_level"].drop_nulls().n_unique() - fitted_levels
    level = logging.WARNING if absent or not np.any(effects) or not fit.converged else logging.INFO
    logging.getLogger(__name__).log(
        level,
        "%s season=%s response=%s passer fit rows=%d/%d levels=%d omitted_levels=%d "
        "nonzero_effects=%d theta=%.17g sd=%.17g sigma=%.17g reml=%.17g converged=%s",
        name,
        frame["season"][0],
        response,
        fit.n_obs,
        frame.height,
        fitted_levels,
        absent,
        np.count_nonzero(effects),
        fit.theta[0],
        fit.sd[0],
        fit.sigma,
        fit.reml,
        fit.converged,
    )


def _fit(
    df: pl.DataFrame,
    y: str,
    X: np.ndarray,
    group_cols: list[str],
    fitter: Fitter,
    name: str,
    *,
    pass_sample: pl.DataFrame | None = None,
) -> dict[str, dict[str, float]]:
    """Fit one model; return each grouping factor's ``{level: intercept}``.

    Rows with a missing response, covariate or grouping level are left out of the fit, as lmer's
    ``na.omit`` does; they still count in the play totals, as in nflWAR.
    """
    keep = np.isfinite(df[y].to_numpy().astype(np.float64)) & np.isfinite(X).all(axis=1)
    for g in group_cols:
        keep &= df[g].is_not_null().to_numpy()
    df, X = df.filter(pl.Series(keep)), X[keep]
    codes, labels = [], []
    for g in group_cols:
        levels = sorted(df[g].unique().to_list())
        index = {lv: i for i, lv in enumerate(levels)}
        codes.append(np.array([index[v] for v in df[g].to_list()], dtype=np.int64))
        labels.append(levels)
    fit = fitter(df[y].to_numpy().astype(np.float64), X, codes)
    if pass_sample is not None and group_cols[0] == "passer_level":
        _report_passer_fit(name, y, pass_sample, len(labels[0]), fit)
    if not fit.converged:
        warnings.warn(f"{name}: the {y} model ({df.height} plays) did not converge", RuntimeWarning, stacklevel=2)
    return {g: dict(zip(labels[k], fit.effects[k].tolist(), strict=True)) for k, g in enumerate(group_cols)}


def _col(df: pl.DataFrame, c: str) -> np.ndarray:
    return df[c].to_numpy().astype(np.float64)


def _base(df: pl.DataFrame, cols: tuple[str, ...]) -> list[np.ndarray]:
    return [np.ones(df.height), *(_col(df, c) for c in cols)]


def _value_added(
    pass_df: pl.DataFrame,
    rush_df: pl.DataFrame,
    spec: PlayerWarSpec,
    fitter: Fitter = fit_varying_intercepts,
    *,
    report: bool = False,
) -> Effects:
    """nflWAR ``estimate_player_value_added`` with the WPA formulas: each model's ``{group: {level:
    intercept}}``. ``split`` fits ``air``, ``yac``, ``qb_rush`` and ``main_rush``; ``pass`` fits ``pass``,
    ``qb_rush`` and ``main_rush``; ``qb`` fits ``pass`` and ``qb_rush``."""

    def fit(df: pl.DataFrame, y: str, X: np.ndarray, groups: list[str]) -> dict[str, dict[str, float]]:
        return _fit(df, y, X, groups, fitter, spec.name, pass_sample=pass_df if report else None)

    pass_terms = (*spec.covariates, *spec.pass_covariates)
    groups = ["passer_level", "receiver_level", "defteam"]
    rec_dummies = _dummies(pass_df["receiver_position"], _factor_levels(pass_df["receiver_position"], reference="WR"))
    out: Effects = {}
    if spec.model_set == "split":
        loc_dummies = _dummies(pass_df["pass_location"], _factor_levels(pass_df["pass_location"]))
        air_X = np.column_stack([*_base(pass_df, pass_terms), rec_dummies, loc_dummies, _col(pass_df, "rush_epa_att")])
        out["air"] = fit(pass_df, "air_wpa_result", air_X, groups)

        # lmer's na.omit: the yards-after-catch model drops targets without air yards
        keep = pass_df["air_yards"].is_not_null().to_numpy()
        yac_df = pass_df.filter(pl.Series(keep))
        air_yards = _col(yac_df, "air_yards")
        yac_rec = rec_dummies[keep]
        yac_loc = _dummies(yac_df["pass_location"], _factor_levels(yac_df["pass_location"]))
        yac_X = np.column_stack(
            [
                *_base(yac_df, pass_terms),
                air_yards,
                yac_rec,
                yac_loc,
                _col(yac_df, "rush_epa_att"),
                air_yards[:, None] * yac_rec,
            ]
        )
        out["yac"] = fit(yac_df, "yac_wpa_result", yac_X, groups)
    else:
        terms = [*_base(pass_df, pass_terms), *([rec_dummies] if spec.model_set == "pass" else [])]
        out["pass"] = fit(pass_df, "wpa", np.column_stack([*terms, _col(pass_df, "rush_epa_att")]), groups)

    qb_df = rush_df.filter(pl.col("rusher_position") == "QB")
    if qb_df.height:
        qb_X = np.column_stack([*_base(qb_df, spec.covariates), _col(qb_df, "pass_epa_att")])
        out["qb_rush"] = fit(qb_df, "wpa", qb_X, ["rusher_level", "defteam"])
    else:
        out["qb_rush"] = {"rusher_level": {}}
    if spec.model_set != "qb" and not spec.qbs_only:
        main_df = rush_df.filter(pl.col("rusher_position") != "QB")
        pos = _dummies(main_df["rusher_position"], _factor_levels(main_df["rusher_position"], reference="RB"))
        main_X = np.column_stack([*_base(main_df, spec.covariates), pos, _col(main_df, "pass_epa_att")])
        out["main_rush"] = fit(main_df, "wpa", main_X, ["team_side_gap", "rusher_level", "defteam"])
    return out


def _baseline(effects: dict[str, float], name: str, members: frozenset[str]) -> float:
    """A pooled replacement level's intercept. NaN when the position has no replacement level (too few
    players, ``n <= depth x n_teams``): its WAR is then null rather than measured against the average. A
    pool the fit has no plays for (none of that kind) is 0, as nflWAR's
    ``ifelse(is.na(iPA), 0, iPA)`` makes it."""
    return effects.get(name, 0.0) if members else float("nan")


def _above(plays: np.ndarray, ipa: np.ndarray, base: float) -> np.ndarray:
    """``plays x (ipa - base)``, and 0 for a player without plays of that kind whatever the baseline."""
    return np.where(plays > 0, plays * (ipa - base), 0.0)


def _war(
    tables: dict[str, pl.DataFrame], repl: Replacement, effects: Effects, model_set: ModelSet, qbs_only: bool = False
) -> pl.DataFrame:
    """nflWAR ``calculate_above_replacement`` + ``convert_prob_to_wins`` for every position table.

    ``<part>_ipa`` / ``<part>_war`` for ``air``, ``yac``, ``pass`` and ``rush`` (null for a part the model
    set does not fit); ``pass_war`` is ``air_war + yac_war`` in ``split``, and ``war = pass_war + rush_war``.
    """
    parts = ("air", "yac") if model_set == "split" else ("pass",)

    def score(
        part: str, eff: dict[str, float], ids: list[str], plays: np.ndarray, pool: str, members: frozenset[str]
    ) -> list[pl.Series]:
        ipa = np.array([eff.get(m, 0.0) for m in ids])
        base = _baseline(eff, pool, members)
        return [pl.Series(f"{part}_ipa", ipa), pl.Series(f"{part}_war", _above(plays, ipa, base))]

    qb = tables["QB"]
    ids = qb["player_id"].to_list()
    model_id = [REPL_QB if p in repl.qb else p for p in ids]
    passes = qb["pass_attempts"].to_numpy().astype(np.float64)
    runs = (qb["rush_attempts"] + qb["sacks"]).to_numpy().astype(np.float64)
    frames = [
        qb.select(["player_id", "pass_attempts", "rush_attempts", "sacks"]).with_columns(
            pl.lit("QB").alias("position"),
            pl.lit(0, dtype=pl.Int64).alias("targets"),
            pl.Series("replacement_passer", [p in repl.qb for p in ids]),
            pl.lit(None, dtype=pl.Boolean).alias("replacement_receiver"),
            pl.lit(None, dtype=pl.Boolean).alias("replacement_rusher"),
            *(s for p in parts for s in score(p, effects[p]["passer_level"], model_id, passes, REPL_QB, repl.qb)),
            *score("rush", effects["qb_rush"]["rusher_level"], model_id, runs, REPL_QB, repl.qb),
        )
    ]
    pools = (
        ()
        if model_set == "qb" or qbs_only
        else (
            ("RB", repl.rb_rec, REPL_RB_REC, repl.rb_rush, REPL_RB_RUSH),
            ("WR", repl.wr_rec, REPL_WR_REC, repl.wr_te_rush, REPL_WR_TE_RUSH),
            ("TE", repl.te_rec, REPL_TE_REC, repl.wr_te_rush, REPL_WR_TE_RUSH),
        )
    )
    for position, rec_set, rec_name, rush_set, rush_name in pools:
        t = tables[position]
        ids = t["player_id"].to_list()
        rec_id = [rec_name if p in rec_set else p for p in ids]
        rush_id = [rush_name if p in rush_set else p for p in ids]
        targets = t["targets"].to_numpy().astype(np.float64)
        runs = t["rush_attempts"].to_numpy().astype(np.float64)
        frames.append(
            t.select(["player_id", "targets", "rush_attempts"]).with_columns(
                pl.lit(position).alias("position"),
                pl.lit(0, dtype=pl.Int64).alias("pass_attempts"),
                pl.lit(0, dtype=pl.Int64).alias("sacks"),
                pl.lit(None, dtype=pl.Boolean).alias("replacement_passer"),
                pl.Series("replacement_receiver", [p in rec_set for p in ids]),
                pl.Series("replacement_rusher", [p in rush_set for p in ids]),
                *(s for p in parts for s in score(p, effects[p]["receiver_level"], rec_id, targets, rec_name, rec_set)),
                *score("rush", effects["main_rush"]["rusher_level"], rush_id, runs, rush_name, rush_set),
            )
        )
    out = pl.concat(frames, how="diagonal_relaxed").with_columns(
        pl.lit(None, dtype=pl.Float64).alias(f"{p}_{kind}")
        for p in ("air", "yac", "pass")
        if p not in parts
        for kind in ("ipa", "war")
    )
    if model_set == "split":
        out = out.with_columns((pl.col("air_war") + pl.col("yac_war")).alias("pass_war"))
    return out.with_columns((pl.col("pass_war") + pl.col("rush_war")).alias("war"))


def season_war(
    pass_df: pl.DataFrame,
    rush_df: pl.DataFrame,
    repl: Replacement | None,
    spec: PlayerWarSpec,
    *,
    find_replacement: Callable[..., Replacement] = replacement,
    fitter: Fitter = fit_varying_intercepts,
) -> tuple[pl.DataFrame, Replacement]:
    """One season's WAR rows from its model frames.

    Args:
        pass_df (pl.DataFrame): The season's pass model frame (module docstring).
        rush_df (pl.DataFrame): The season's rush model frame.
        repl (Replacement | None): Replacement pools to hold (a resample), or ``None`` to find them.
        spec (PlayerWarSpec): The league settings.
        find_replacement (Callable[..., Replacement]): ``find_replacement(pass_df, rush_df, tables, spec)``
            finds the pools when ``repl`` is ``None``; :func:`replacement` by default.
        fitter (Callable[..., VaryingInterceptFit]): The REML fitter, ``fitter(y, X, groups)``.

    Returns:
        tuple[pl.DataFrame, Replacement]: One row per rated player (``player_id``, ``position``, play counts,
        the ``replacement_*`` flags and ``<part>_ipa`` / ``<part>_war`` for ``air``, ``yac``, ``pass`` and
        ``rush``, and ``war``), and the pools used.

    Raises:
        ValueError: If a model frame is too small to fit (from ``fitter``).

    Notes:
        Full-sample NFL fits log passer-effect diagnostics to
        sportsdataverse.football.player_war at INFO. Missing passer levels,
        all-zero effects or nonconvergence raise the log level to WARNING.
        Fits with a supplied replacement pool, including resamples, omit these diagnostics.

    See Also:
        :func:`with_interval` -- the drive-resampled interval around these rows.
    """
    pass_df, rush_df = _with_team_rates(pass_df, rush_df)
    tables = _position_tables(pass_df, rush_df, spec.model_set)
    report = repl is None and spec.name == "nfl_player_war"
    if repl is None:
        repl = find_replacement(pass_df, rush_df, tables, spec)
    pass_df, rush_df = _relabel(pass_df, rush_df, repl)
    effects = _value_added(pass_df, rush_df, spec, fitter, report=report)
    return _war(tables, repl, effects, spec.model_set, spec.qbs_only), repl


def resample(pbp: pl.DataFrame, rng: np.random.Generator, spec: PlayerWarSpec) -> pl.DataFrame:
    """Each team's drives drawn with replacement from a season's play-by-play (nflWAR
    ``resample_season(drive_level = 1)``).

    Args:
        pbp (pl.DataFrame): One season's play-by-play with ``spec.team_col``, ``spec.game_col`` (String) and
            ``spec.drive_col``.
        rng (np.random.Generator): The draw's generator.
        spec (PlayerWarSpec): Names the team, game and drive columns.

    Returns:
        pl.DataFrame: The drawn drives' rows, a drive drawn twice repeated: every drive, punts and kicks
        included, so the number of model plays varies by replicate as in nflWAR. Plays without a team are left
        out, as R's ``na.omit(teams)``; a game's plays without a drive form one drive.
    """
    # nflWAR pastes GameID-Drive, so a game's plays without a drive number form one cluster
    team = spec.team_col
    pbp = pbp.filter(pl.col(team).is_not_null()).with_columns(
        pl.col(spec.drive_col).fill_null(-1.0).alias("_drive"), pl.col(spec.game_col).fill_null("NA").alias("_game")
    )
    key = [team, "_game", "_drive"]
    drives = pbp.select(key).unique().sort(key)
    draws = []
    for _, team_drives in drives.group_by(team, maintain_order=True):
        draws.append(team_drives[rng.integers(0, team_drives.height, team_drives.height)])
    # the inner join repeats a drive's plays once per draw (a drive drawn twice counts twice)
    return pbp.join(pl.concat(draws), on=key, how="inner", maintain_order="right").drop("_drive", "_game")


def labels(pass_df: pl.DataFrame, rush_df: pl.DataFrame) -> pl.DataFrame:
    """Each player's most common name and the team he made the most model plays for.

    Args:
        pass_df (pl.DataFrame): The season's pass model frame.
        rush_df (pl.DataFrame): The season's rush model frame (a sack takes the passer's name).

    Returns:
        pl.DataFrame: ``player_id``, ``player_name`` and ``team`` (the ``posteam``), ties to the
        alphabetically first.
    """
    rows = pl.concat(
        [
            pass_df.select(
                pl.col("passer_id").alias("player_id"), pl.col("passer_player_name").alias("name"), "posteam"
            ),
            pass_df.select(
                pl.col("receiver_id").alias("player_id"), pl.col("receiver_player_name").alias("name"), "posteam"
            ),
            rush_df.select(
                pl.col("rusher_id").alias("player_id"),
                pl.when(pl.col("is_sack") == 1)
                .then(pl.col("passer_player_name"))
                .otherwise(pl.col("rusher_player_name"))
                .alias("name"),
                "posteam",
            ),
        ]
    )

    def mode(col: str) -> pl.DataFrame:
        return (
            rows.drop_nulls(col)
            .group_by(["player_id", col])
            .agg(pl.len().alias("n"))
            .sort(["player_id", "n", col], descending=[False, True, False])
            .unique(subset="player_id", keep="first", maintain_order=True)
            .drop("n")
        )

    return (
        mode("name")
        .rename({"name": "player_name"})
        .join(mode("posteam").rename({"posteam": "team"}), on="player_id", how="full", coalesce=True)
    )


def _nan_stat(stat: Callable[[np.ndarray], np.ndarray], mat: np.ndarray) -> np.ndarray:
    """A per-player statistic over the resamples, skipping NaN (a position without a replacement level); NaN when
    fewer than two resamples remain."""
    ok = (~np.isnan(mat)).sum(axis=1) >= 2
    out = np.full(mat.shape[0], np.nan)
    if ok.any():
        out[ok] = stat(mat[ok])
    return out


_Frames = TypeVar("_Frames")
_Pools = TypeVar("_Pools")


def with_interval(
    war: pl.DataFrame,
    repl: _Pools,
    n_boot: int,
    season: int,
    spec: PlayerWarSpec,
    *,
    draw: Callable[[], _Frames],
    fit_season: Callable[[_Frames, _Pools], tuple[pl.DataFrame, _Pools]],
) -> tuple[pl.DataFrame, int]:
    """``war`` with nflWAR's drive-resampled interval columns.

    Args:
        war (pl.DataFrame): The season's WAR rows (:func:`season_war`).
        repl: The pools found in the fit (a :class:`Replacement`, or whatever ``fit_season`` holds), held in every
            resample.
        n_boot (int): Resamples to draw; 0 returns ``war`` unchanged.
        season (int): The season, for the warning.
        spec (PlayerWarSpec): The league settings (``name`` prefixes the warning).
        draw (Callable): Returns one resample's model frames (see :func:`resample`), e.g. ``(pass_df, rush_df)``.
        fit_season (Callable): ``fit_season(frames, repl)`` refits a resample's frames with the pools held.

    Returns:
        tuple[pl.DataFrame, int]: ``war`` plus ``war_sd``, ``war_lower`` and ``war_upper`` (the 2.5th and
        97.5th percentiles; a player a resample misses scores 0 there; null where ``war`` is null or fewer than
        two resamples were used), and the number of resamples used. When every resample is too thin the point
        estimates stand and the interval columns are null.

    Warns:
        UserWarning: When resamples too thin to fit (``fit_season`` raised ``ValueError``) were dropped.

    See Also:
        :func:`resample` -- the drive-level draw.
    """
    if not n_boot:
        return war, 0
    draws: list[pl.DataFrame] = []
    for _ in range(n_boot):
        frames = draw()
        try:
            fitted = fit_season(frames, repl)[0]
        except ValueError:  # a resample of a small slice too thin to fit one of the models
            continue
        draws.append(fitted.select(["player_id", "position", pl.col("war").alias(f"b{len(draws)}")]))
    used = len(draws)
    if used < n_boot:
        warnings.warn(
            f"{spec.name}: {n_boot - used} of {n_boot} {season} resamples were too thin to fit and were dropped",
            stacklevel=3,
        )
    if not used:  # every resample too thin: the point estimates stand, the interval is unknown
        return war.with_columns(
            pl.lit(None, dtype=pl.Float64).alias(c) for c in ("war_sd", "war_lower", "war_upper")
        ), 0
    boot = war.select(["player_id", "position"])
    for d in draws:
        boot = boot.join(d, on=["player_id", "position"], how="left", maintain_order="left")
    mat = boot.select([f"b{b}" for b in range(used)]).fill_null(0.0).to_numpy()
    war = war.with_columns(
        pl.Series("war_sd", _nan_stat(lambda m: np.nanstd(m, axis=1, ddof=1), mat)),
        pl.Series("war_lower", _nan_stat(lambda m: np.nanquantile(m, 0.025, axis=1), mat)),
        pl.Series("war_upper", _nan_stat(lambda m: np.nanquantile(m, 0.975, axis=1), mat)),
    ).with_columns(
        # the replacement levels are held fixed, so a WAR undefined in the fit is undefined in every
        # resample (where a player the draw missed would otherwise score 0)
        pl.when(pl.col("war").fill_nan(None).is_null()).then(None).otherwise(pl.col(c).fill_nan(None)).alias(c)
        for c in ("war_sd", "war_lower", "war_upper")
    )
    return war, used

"""NFL player wins above replacement: the nflWAR method on SDV's NFL model play-by-play.

A port of nflWAR (Yurko, Ventura and Horowitz 2019, "nflWAR: a reproducible method for offensive player
evaluation in football", Journal of Quantitative Analysis in Sports 15(3); R package ``ryurko/nflWAR``
at ``3bbaad6``), the WPA-based version with the percentage-of-plays QB replacement level, which is the
paper's headline WAR. Per season:

1. **Model frames** (``prepare_model_data``). Targeted regular-season passes by a QB to a non-QB, and
   runs plus sacks (a sack is the passer's rush). The pass response splits each play's win probability
   added into its air and yards-after-catch parts on a completion, and charges the whole WPA to both on
   an incompletion. Each team's season EPA per pass and per rush are covariates.
2. **Replacement level** (``find_positional_replacement_level``). A QB is replacement level unless he
   took at least 10% of some team's QB plays. Receivers and non-QB rushers past a league depth by targets
   or rushes are: RB 3 x 32 (targets, and separately rushes), WR 4 x 32, TE 2 x 32, and WR and TE rushers
   1 x 32 together. Each position's replacement players are pooled into one model level.
3. **Four varying-intercept models** (``estimate_player_value_added``), fit by REML with
   :func:`sportsdataverse.football.varying_intercepts.fit_varying_intercepts`:

   * air WPA: home, shotgun, no huddle, QB hit, receiver position, pass location, team rush EPA per
     attempt, with intercepts for passer, receiver and defense;
   * yards-after-catch WPA: the same plus air yards and its interaction with receiver position;
   * QB rush WPA: home, shotgun, no huddle, team pass EPA per attempt, with intercepts for rusher and
     defense;
   * non-QB rush WPA: the same plus rusher position, with intercepts for team-side-gap, rusher and
     defense.

   A player's intercept is his individual WPA added per play (``*_ipa``).
4. **Above replacement** (``calculate_above_replacement``). ``WAR = plays x (ipa - replacement ipa)``,
   summed over air, yards after catch and rushing. WPA is already in wins, so no conversion follows.

Uncertainty follows nflWAR's resampling (``resample_season(drive_level = 1)``): each team's drives are
resampled with replacement, the models refit, and the replacement assignment held at the full-season
fit's (``add_replacement_level_sim``). Drives are the cluster, so plays of one drive move together.

**Deliberate differences from the R package** (the play mapping, the position rule and the resampling
are pinned by ``tests/nfl/test_nfl_player_war.py``):

* Shotgun and no-huddle come from the ``shotgun`` / ``no_huddle`` flags, not a grep of the description.
* nflWAR read nflscrapR's ``PlayType``. Here a sack (nflfastR ``play_type == "pass"``, ``sack == 1``) is a
  sack, a scramble (nflfastR ``play_type == "run"``) a run, and two-point tries are dropped.
* Positions are one per player-season from the roster frame passed in, the skill position listed most
  often (QB, RB, FB, WR, TE, as nflWAR's rosters held). nflWAR joined every ``(GSIS_ID, Pos)`` pair a
  season roster held, which duplicates the plays of a player listed twice.
* Players are keyed by GSIS id, not nflWAR's ``"Name-ID"`` string, so replacement-depth ties break by id
  (within nflWAR's table order: targets-table players before rush-only ones).
* With no more players than a replacement depth (``n <= depth x 32``), no player is replacement level
  and the component's WAR (receiving or rushing) of each player there with such plays is null, so his
  total is too.
  nflWAR's ``slice((depth x 32 + 1):n())`` counts down when ``n`` is that small and marks the last
  player. Full seasons never get there; part seasons can. Likewise, when every QB took at least 10% of
  some team's QB plays (a slice of a few games), no QB is replacement level and QB WAR is null; nflWAR
  errors there. These are the only ways WAR is null.
* A resample that draws none of a replacement pool's players gives that pool a baseline of 0 (the
  average); nflWAR's resampling errors on the empty table.
* A null ``two_point_attempt`` or ``sack`` reads as 0.
* A player-season listed at two skill positions equally often takes the alphabetically first.
* A replicate that draws none of a player's drives scores him 0 WAR; nflWAR leaves him out of it.

**Kept from the R package on purpose.** A player with no fitted intercept of a kind (no such plays, or
every such play dropped for a missing covariate) has an intercept of 0, the league average, as nflWAR's
``ifelse(is.na(iPA), 0, iPA)``. A replacement pool that made no plays of a kind (say, replacement QBs
with no rushes) so has a baseline of 0 for it. A pass whose completion is unknown is dropped, as R's
``ifelse`` makes it NA, and a run with no location has no gap, as R's.

Positions come from a roster frame (:func:`sportsdataverse.nfl.load_nfl_rosters` by default, nflverse
season rosters); nothing here reads PFF or Pro Football Reference data.
"""

from __future__ import annotations

import warnings
from dataclasses import dataclass
from collections.abc import Callable
from typing import Literal, overload

import numpy as np
import pandas as pd
import polars as pl

from sportsdataverse.football.varying_intercepts import fit_varying_intercepts

__all__ = ["NFL_PLAYER_WAR_SCHEMA", "PBP_COLUMNS", "QB_PLAY_SHARE", "REPLACEMENT_DEPTH", "nfl_player_war"]

#: Play-by-play columns :func:`nfl_player_war` reads (all present in ``load_nfl_model_pbp``).
PBP_COLUMNS: tuple[str, ...] = (
    "game_id",
    "play_id",
    "season",
    "season_type",
    "week",
    "posteam",
    "defteam",
    "home_team",
    "fixed_drive",
    "play_type",
    "sack",
    "two_point_attempt",
    "complete_pass",
    "qb_hit",
    "shotgun",
    "no_huddle",
    "pass_location",
    "run_location",
    "run_gap",
    "air_yards",
    "epa",
    "wpa",
    "air_epa",
    "yac_epa",
    "air_wpa",
    "yac_wpa",
    "passer_player_id",
    "passer_player_name",
    "receiver_player_id",
    "receiver_player_name",
    "rusher_player_id",
    "rusher_player_name",
)

#: A QB is NFL level (not replacement) when he took at least this share of some team's QB plays (pass
#: attempts, rushes and sacks). nflWAR ``create_percentage_replacement_fn("Perc_Total_Plays", .1)``.
QB_PLAY_SHARE: float = 0.10

#: League size behind the replacement depths (nflWAR's ``32``).
N_TEAMS: int = 32

#: League replacement depths in multiples of 32 teams: players ranked past ``depth * 32`` by the stat are
#: replacement level. nflWAR ``create_league_replacement_fn`` in ``init_nflWAR_season_estimates.R``.
REPLACEMENT_DEPTH: dict[str, int] = {
    "rb_targets": 3,
    "wr_targets": 4,
    "te_targets": 2,
    "rb_rushes": 3,
    "wr_te_rushes": 1,
}

_REPL_QB = "Replacement_QB"
_REPL_RB_REC = "Replacement_RB_rec"
_REPL_WR_REC = "Replacement_WR_rec"
_REPL_TE_REC = "Replacement_TE_rec"
_REPL_RB_RUSH = "Replacement_RB_rush"
_REPL_WR_TE_RUSH = "Replacement_WR_TE_rush"
_RB_POSITIONS = ("RB", "FB")
#: nflWAR's rosters held only offensive skill positions; other players have no position and drop out.
SKILL_POSITIONS: tuple[str, ...] = ("QB", "RB", "FB", "WR", "TE")

#: Output columns of :func:`nfl_player_war`, in order. The interval columns are null without resampling.
NFL_PLAYER_WAR_SCHEMA: dict[str, type[pl.DataType]] = {
    "season": pl.Int64,
    "player_id": pl.String,
    "player_name": pl.String,
    "position": pl.String,
    "team": pl.String,
    "pass_attempts": pl.Int64,
    "sacks": pl.Int64,
    "rush_attempts": pl.Int64,
    "targets": pl.Int64,
    "replacement_passer": pl.Boolean,
    "replacement_receiver": pl.Boolean,
    "replacement_rusher": pl.Boolean,
    "air_ipa": pl.Float64,
    "yac_ipa": pl.Float64,
    "rush_ipa": pl.Float64,
    "air_war": pl.Float64,
    "yac_war": pl.Float64,
    "rush_war": pl.Float64,
    "war": pl.Float64,
    "war_sd": pl.Float64,
    "war_lower": pl.Float64,
    "war_upper": pl.Float64,
    "n_boot": pl.Int64,
}


@dataclass(frozen=True)
class _Replacement:
    qb: frozenset[str]
    rb_rec: frozenset[str]
    wr_rec: frozenset[str]
    te_rec: frozenset[str]
    rb_rush: frozenset[str]
    wr_te_rush: frozenset[str]


def _empty() -> pl.DataFrame:
    return pl.DataFrame(schema=NFL_PLAYER_WAR_SCHEMA)


def _positions_frame(rosters: pl.DataFrame) -> pl.DataFrame:
    """One ``(season, player_id, position)`` per skill-position player-season: the one listed most often."""
    missing = {"season", "gsis_id", "position"} - set(rosters.columns)
    if missing:
        raise ValueError(f"rosters lacks column(s) {sorted(missing)}")
    return (
        rosters.select(
            pl.col("season").cast(pl.Int64),
            pl.col("gsis_id").cast(pl.String).alias("player_id"),
            pl.col("position").cast(pl.String),
        )
        .drop_nulls()
        .filter(pl.col("position").is_in(SKILL_POSITIONS))
        .group_by(["season", "player_id", "position"])
        .agg(pl.len().alias("n"))
        .sort(["season", "player_id", "n", "position"], descending=[False, False, True, False])
        .unique(subset=["season", "player_id"], keep="first", maintain_order=True)
        .drop("n")
    )


def _model_frames(pbp: pl.DataFrame, positions: pl.DataFrame) -> tuple[pl.DataFrame, pl.DataFrame]:
    """nflWAR's ``add_model_variables`` + ``prepare_model_data``: the pass and rush model frames."""
    pos = positions.select(["season", "player_id", "position"])

    def flag(c: str) -> pl.Expr:
        return pl.col(c).fill_null(0) == 1

    plays = (
        pbp.filter((pl.col("season_type") == "REG") & (flag("two_point_attempt") == False))
        .with_columns(
            pl.when(flag("sack"))
            .then(pl.lit("sack"))
            .when(pl.col("play_type") == "pass")
            .then(pl.lit("pass"))
            .when(pl.col("play_type") == "run")
            .then(pl.lit("run"))
            .alias("_play"),
            pl.when(flag("sack"))
            .then(pl.col("passer_player_id"))
            .otherwise(pl.col("rusher_player_id"))
            .alias("rusher_id"),
            pl.col("passer_player_id").alias("passer_id"),
            pl.col("receiver_player_id").alias("receiver_id"),
            (pl.col("posteam") == pl.col("home_team")).cast(pl.Float64).alias("home"),
            pl.col("shotgun").cast(pl.Float64),
            pl.col("no_huddle").cast(pl.Float64),
            pl.col("qb_hit").cast(pl.Float64),
            flag("sack").cast(pl.Int64).alias("is_sack"),
            (pl.col("complete_pass") == 1).alias("_reception"),
        )
        .filter(pl.col("_play").is_not_null())
    )
    for role in ("passer", "receiver", "rusher"):
        plays = plays.join(
            pos.rename({"player_id": f"{role}_id", "position": f"{role}_position"}),
            on=["season", f"{role}_id"],
            how="left",
            maintain_order="left",
        )
    rec = pl.col("_reception")

    # R's ifelse(Reception == 1, ...) is NA on an unknown completion, which drops the play
    def result(part: pl.Expr, whole: pl.Expr) -> pl.Expr:
        return pl.when(rec.is_null()).then(None).when(rec == True).then(part).otherwise(whole)

    plays = plays.with_columns(
        result(pl.col("air_wpa"), pl.col("wpa")).alias("air_wpa_result"),
        result(pl.col("yac_wpa"), pl.col("wpa")).alias("yac_wpa_result"),
        result(pl.col("air_epa"), pl.col("epa")).alias("air_epa_result"),
        result(pl.col("yac_epa"), pl.col("epa")).alias("yac_epa_result"),
        # nflWAR pastes posteam-RunLocation-RunGap, so a missing part becomes the text "NA"
        pl.concat_str(
            [
                pl.col("posteam").fill_null("NA"),
                pl.col("run_location").fill_null("NA"),
                # R's ifelse(RunLocation == "middle", ...) is NA when the location is
                pl.when(pl.col("run_location").is_null())
                .then(None)
                .when(pl.col("run_location") == "middle")
                .then(pl.lit("center"))
                .otherwise(pl.col("run_gap"))
                .fill_null("NA"),
            ],
            separator="-",
        ).alias("team_side_gap"),
    )
    pass_df = plays.filter(
        (pl.col("_play") == "pass")
        & pl.all_horizontal(
            pl.col(c).is_not_null()
            for c in (
                "air_epa_result",
                "air_wpa_result",
                "yac_epa_result",
                "yac_wpa_result",
                "pass_location",
                "receiver_position",
                "passer_position",
                "passer_id",
                "receiver_id",
            )
        )
        & (pl.col("passer_position") == "QB")
        & (pl.col("receiver_position") != "QB")
    )
    rush_df = plays.filter(
        pl.col("_play").is_in(["run", "sack"])
        & pl.all_horizontal(pl.col(c).is_not_null() for c in ("epa", "wpa", "rusher_position", "rusher_id"))
    )
    return pass_df, rush_df


def _with_team_rates(pass_df: pl.DataFrame, rush_df: pl.DataFrame) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Each team's EPA per pass and per rush over the model frames (nflWAR ``team_passing`` / ``team_rushing``)."""
    team_pass = pass_df.group_by("posteam").agg((pl.col("epa").sum() / pl.len()).alias("pass_epa_att"))
    team_rush = rush_df.group_by("posteam").agg((pl.col("epa").sum() / pl.len()).alias("rush_epa_att"))

    def add(df: pl.DataFrame) -> pl.DataFrame:
        return df.join(team_pass, on="posteam", how="left", maintain_order="left").join(
            team_rush, on="posteam", how="left", maintain_order="left"
        )

    return add(pass_df), add(rush_df)


def _position_tables(pass_df: pl.DataFrame, rush_df: pl.DataFrame) -> dict[str, pl.DataFrame]:
    """nflWAR ``add_position_tables``: per-player play counts, in nflWAR's row order (``_order``)."""
    qb_pass = pass_df.group_by("passer_id").agg(pl.len().alias("pass_attempts")).rename({"passer_id": "player_id"})
    qb_rush = (
        rush_df.filter(pl.col("rusher_position") == "QB")
        .group_by("rusher_id")
        .agg((pl.len() - pl.col("is_sack").sum()).alias("rush_attempts"), pl.col("is_sack").sum().alias("sacks"))
        .rename({"rusher_id": "player_id"})
    )
    tables = {"QB": _full_join(qb_pass, qb_rush, ["pass_attempts", "rush_attempts", "sacks"])}
    for name, positions in (("RB", _RB_POSITIONS), ("WR", ("WR",)), ("TE", ("TE",))):
        rec = (
            pass_df.filter(pl.col("receiver_position").is_in(positions))
            .group_by("receiver_id")
            .agg(pl.len().alias("targets"))
            .rename({"receiver_id": "player_id"})
        )
        rush = (
            rush_df.filter(pl.col("rusher_position").is_in(positions))
            .group_by("rusher_id")
            .agg(pl.len().alias("rush_attempts"))
            .rename({"rusher_id": "player_id"})
        )
        tables[name] = _full_join(rec, rush, ["targets", "rush_attempts"])
    return tables


def _full_join(left: pl.DataFrame, right: pl.DataFrame, counts: list[str]) -> pl.DataFrame:
    """dplyr ``full_join`` order: the left keys sorted, then right-only keys sorted; missing counts are 0."""
    left = left.sort("player_id").with_columns(pl.lit(0).alias("_side"))
    right_only = right.join(left.select("player_id"), on="player_id", how="anti").sort("player_id")
    joined = left.join(right, on="player_id", how="left", maintain_order="left")
    out = pl.concat([joined, right_only.with_columns(pl.lit(1).alias("_side"))], how="diagonal_relaxed")
    return out.with_columns([pl.col(c).fill_null(0).cast(pl.Int64) for c in counts]).with_row_index("_order")


def _league_replacement(table: pl.DataFrame, stat: str, depth: int) -> frozenset[str]:
    """Players ranked past ``depth * N_TEAMS`` by ``stat`` (a stable descending sort of nflWAR's table order)."""
    cut = depth * N_TEAMS
    if table.height <= cut:
        return frozenset()
    ranked = table.sort([stat, "_order"], descending=[True, False])
    return frozenset(ranked["player_id"].to_list()[cut:])


def _replacement(pass_df: pl.DataFrame, rush_df: pl.DataFrame, tables: dict[str, pl.DataFrame]) -> _Replacement:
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
    nfl_level = set(qb_team.filter(pl.col("share") >= QB_PLAY_SHARE)["passer_id"].to_list())
    qbs = frozenset(set(qb_team["passer_id"].to_list()) - nfl_level)
    wr_te = pl.concat([tables["TE"], tables["WR"].with_columns(pl.col("_order") + tables["TE"].height)])
    return _Replacement(
        qb=qbs,
        rb_rec=_league_replacement(tables["RB"], "targets", REPLACEMENT_DEPTH["rb_targets"]),
        wr_rec=_league_replacement(tables["WR"], "targets", REPLACEMENT_DEPTH["wr_targets"]),
        te_rec=_league_replacement(tables["TE"], "targets", REPLACEMENT_DEPTH["te_targets"]),
        rb_rush=_league_replacement(tables["RB"], "rush_attempts", REPLACEMENT_DEPTH["rb_rushes"]),
        wr_te_rush=_league_replacement(wr_te, "rush_attempts", REPLACEMENT_DEPTH["wr_te_rushes"]),
    )


def _relabel(pass_df: pl.DataFrame, rush_df: pl.DataFrame, repl: _Replacement) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Pool replacement-level players into one model level per position (nflWAR's relabeling)."""

    def label(col: str, sets: list[tuple[frozenset[str], str]]) -> pl.Expr:
        expr: pl.Expr = pl.col(col)
        for members, name in reversed(sets):
            expr = pl.when(pl.col(col).is_in(list(members))).then(pl.lit(name)).otherwise(expr)
        return expr

    pass_df = pass_df.with_columns(
        label("passer_id", [(repl.qb, _REPL_QB)]).alias("passer_level"),
        label(
            "receiver_id", [(repl.rb_rec, _REPL_RB_REC), (repl.wr_rec, _REPL_WR_REC), (repl.te_rec, _REPL_TE_REC)]
        ).alias("receiver_level"),
    )
    rush_df = rush_df.with_columns(
        label(
            "rusher_id", [(repl.rb_rush, _REPL_RB_RUSH), (repl.wr_te_rush, _REPL_WR_TE_RUSH), (repl.qb, _REPL_QB)]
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


def _fit(df: pl.DataFrame, y: str, X: np.ndarray, group_cols: list[str]) -> dict[str, dict[str, float]]:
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
    fit = fit_varying_intercepts(df[y].to_numpy().astype(np.float64), X, codes)
    if not fit.converged:
        warnings.warn(
            f"nfl_player_war: the {y} model ({df.height} plays) did not converge", RuntimeWarning, stacklevel=2
        )
    return {g: dict(zip(labels[k], fit.effects[k].tolist(), strict=True)) for k, g in enumerate(group_cols)}


def _base(df: pl.DataFrame) -> list[np.ndarray]:
    return [np.ones(df.height)] + [df[c].to_numpy().astype(np.float64) for c in ("home", "shotgun", "no_huddle")]


def _value_added(pass_df: pl.DataFrame, rush_df: pl.DataFrame) -> dict[str, dict[str, dict[str, float]]]:
    """nflWAR ``estimate_player_value_added`` with the WPA formulas: the four models' intercepts."""
    rec_levels = _factor_levels(pass_df["receiver_position"], reference="WR")
    rec_dummies = _dummies(pass_df["receiver_position"], rec_levels)
    loc_dummies = _dummies(pass_df["pass_location"], _factor_levels(pass_df["pass_location"]))
    air_X = np.column_stack(
        [
            *_base(pass_df),
            pass_df["qb_hit"].to_numpy().astype(np.float64),
            rec_dummies,
            loc_dummies,
            pass_df["rush_epa_att"].to_numpy().astype(np.float64),
        ]
    )
    groups = ["passer_level", "receiver_level", "defteam"]
    out = {"air": _fit(pass_df, "air_wpa_result", air_X, groups)}

    # lmer's na.omit: the yards-after-catch model drops targets without air yards
    keep = pass_df["air_yards"].is_not_null().to_numpy()
    yac_df = pass_df.filter(pl.Series(keep))
    air_yards = yac_df["air_yards"].to_numpy().astype(np.float64)
    yac_rec = rec_dummies[keep]
    yac_loc = _dummies(yac_df["pass_location"], _factor_levels(yac_df["pass_location"]))
    yac_X = np.column_stack(
        [
            *_base(yac_df),
            yac_df["qb_hit"].to_numpy().astype(np.float64),
            air_yards,
            yac_rec,
            yac_loc,
            yac_df["rush_epa_att"].to_numpy().astype(np.float64),
            air_yards[:, None] * yac_rec,
        ]
    )
    out["yac"] = _fit(yac_df, "yac_wpa_result", yac_X, groups)

    qb_df = rush_df.filter(pl.col("rusher_position") == "QB")
    if qb_df.height:
        qb_X = np.column_stack([*_base(qb_df), qb_df["pass_epa_att"].to_numpy().astype(np.float64)])
        out["qb_rush"] = _fit(qb_df, "wpa", qb_X, ["rusher_level", "defteam"])
    else:
        out["qb_rush"] = {"rusher_level": {}}
    main_df = rush_df.filter(pl.col("rusher_position") != "QB")
    pos_dummies = _dummies(main_df["rusher_position"], _factor_levels(main_df["rusher_position"], reference="RB"))
    main_X = np.column_stack([*_base(main_df), pos_dummies, main_df["pass_epa_att"].to_numpy().astype(np.float64)])
    out["main_rush"] = _fit(main_df, "wpa", main_X, ["team_side_gap", "rusher_level", "defteam"])
    return out


def _baseline(effects: dict[str, float], name: str, members: frozenset[str]) -> float:
    """A pooled replacement level's intercept. NaN when the position has no replacement level (too few
    players, ``n <= depth x 32``): its WAR is then null rather than measured against the average. A pool
    the fit has no plays for (none of that kind) is 0, as nflWAR's
    ``ifelse(is.na(iPA), 0, iPA)`` makes it."""
    return effects.get(name, 0.0) if members else float("nan")


def _above(plays: np.ndarray, ipa: np.ndarray, base: float) -> np.ndarray:
    """``plays x (ipa - base)``, and 0 for a player without plays of that kind whatever the baseline."""
    return np.where(plays > 0, plays * (ipa - base), 0.0)


def _war(
    tables: dict[str, pl.DataFrame], repl: _Replacement, effects: dict[str, dict[str, dict[str, float]]]
) -> pl.DataFrame:
    """nflWAR ``calculate_above_replacement`` + ``convert_prob_to_wins`` for every position table."""
    air_p, yac_p = effects["air"]["passer_level"], effects["yac"]["passer_level"]
    air_r, yac_r = effects["air"]["receiver_level"], effects["yac"]["receiver_level"]
    qb_rush, main_rush = effects["qb_rush"]["rusher_level"], effects["main_rush"]["rusher_level"]
    frames = []

    qb = tables["QB"]
    ids = qb["player_id"].to_list()
    model_id = [_REPL_QB if p in repl.qb else p for p in ids]
    air = np.array([air_p.get(m, 0.0) for m in model_id])
    yac = np.array([yac_p.get(m, 0.0) for m in model_id])
    rush = np.array([qb_rush.get(m, 0.0) for m in model_id])
    passes = qb["pass_attempts"].to_numpy().astype(np.float64)
    runs = (qb["rush_attempts"] + qb["sacks"]).to_numpy().astype(np.float64)
    frames.append(
        qb.select(["player_id", "pass_attempts", "rush_attempts", "sacks"]).with_columns(
            pl.lit("QB").alias("position"),
            pl.lit(0, dtype=pl.Int64).alias("targets"),
            pl.Series("replacement_passer", [p in repl.qb for p in ids]),
            pl.lit(None, dtype=pl.Boolean).alias("replacement_receiver"),
            pl.lit(None, dtype=pl.Boolean).alias("replacement_rusher"),
            pl.Series("air_ipa", air),
            pl.Series("yac_ipa", yac),
            pl.Series("rush_ipa", rush),
            pl.Series("air_war", _above(passes, air, _baseline(air_p, _REPL_QB, repl.qb))),
            pl.Series("yac_war", _above(passes, yac, _baseline(yac_p, _REPL_QB, repl.qb))),
            pl.Series("rush_war", _above(runs, rush, _baseline(qb_rush, _REPL_QB, repl.qb))),
        )
    )
    for position, rec_set, rec_name, rush_set, rush_name in (
        ("RB", repl.rb_rec, _REPL_RB_REC, repl.rb_rush, _REPL_RB_RUSH),
        ("WR", repl.wr_rec, _REPL_WR_REC, repl.wr_te_rush, _REPL_WR_TE_RUSH),
        ("TE", repl.te_rec, _REPL_TE_REC, repl.wr_te_rush, _REPL_WR_TE_RUSH),
    ):
        t = tables[position]
        ids = t["player_id"].to_list()
        rec_id = [rec_name if p in rec_set else p for p in ids]
        rush_id = [rush_name if p in rush_set else p for p in ids]
        air = np.array([air_r.get(m, 0.0) for m in rec_id])
        yac = np.array([yac_r.get(m, 0.0) for m in rec_id])
        rush = np.array([main_rush.get(m, 0.0) for m in rush_id])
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
                pl.Series("air_ipa", air),
                pl.Series("yac_ipa", yac),
                pl.Series("rush_ipa", rush),
                pl.Series("air_war", _above(targets, air, _baseline(air_r, rec_name, rec_set))),
                pl.Series("yac_war", _above(targets, yac, _baseline(yac_r, rec_name, rec_set))),
                pl.Series("rush_war", _above(runs, rush, _baseline(main_rush, rush_name, rush_set))),
            )
        )
    out = pl.concat(frames, how="diagonal_relaxed")
    return out.with_columns((pl.col("air_war") + pl.col("yac_war") + pl.col("rush_war")).alias("war"))


def _season_war(
    pass_df: pl.DataFrame, rush_df: pl.DataFrame, repl: _Replacement | None
) -> tuple[pl.DataFrame, _Replacement]:
    pass_df, rush_df = _with_team_rates(pass_df, rush_df)
    tables = _position_tables(pass_df, rush_df)
    if repl is None:
        repl = _replacement(pass_df, rush_df, tables)
    pass_df, rush_df = _relabel(pass_df, rush_df, repl)
    return _war(tables, repl, _value_added(pass_df, rush_df)), repl


def _resample(pbp: pl.DataFrame, rng: np.random.Generator) -> pl.DataFrame:
    """Each team's drives drawn with replacement from a season's play-by-play (nflWAR
    ``resample_season(drive_level = 1)``): every drive, punts and kicks included, so the number of model
    plays varies by replicate as in nflWAR. Plays without a team are left out, as R's ``na.omit(teams)``."""
    # nflWAR pastes GameID-Drive, so a game's plays without a drive number form one cluster
    pbp = pbp.filter(pl.col("posteam").is_not_null()).with_columns(
        pl.col("fixed_drive").fill_null(-1.0).alias("_drive"), pl.col("game_id").fill_null("NA").alias("_game")
    )
    key = ["posteam", "_game", "_drive"]
    drives = pbp.select(key).unique().sort(key)
    draws = []
    for _, team in drives.group_by("posteam", maintain_order=True):
        draws.append(team[rng.integers(0, team.height, team.height)])
    # the inner join repeats a drive's plays once per draw (a drive drawn twice counts twice)
    return pbp.join(pl.concat(draws), on=key, how="inner", maintain_order="right").drop("_drive", "_game")


def _labels(pass_df: pl.DataFrame, rush_df: pl.DataFrame) -> pl.DataFrame:
    """Each player's most common name and the team he made the most model plays for."""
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


def _check_inputs(pbp: pl.DataFrame, n_boot: int) -> None:
    """Raise on a negative ``n_boot``, missing play-by-play columns or non-String ids; warn on few resamples."""
    if n_boot < 0:
        raise ValueError(f"n_boot must be >= 0, got {n_boot}")
    if 0 < n_boot < 100:
        warnings.warn(
            f"n_boot={n_boot}: the 2.5th and 97.5th percentiles of so few resamples are close to their extremes",
            stacklevel=3,
        )
    missing = set(PBP_COLUMNS) - set(pbp.columns)
    if missing:
        raise ValueError(f"pbp lacks column(s) {sorted(missing)}")
    bad = [c for c in PBP_COLUMNS if c.endswith("_player_id") and pbp.schema[c] not in (pl.String, pl.Null)]
    if bad:
        raise ValueError(f"pbp id column(s) {bad} must be String (GSIS ids such as '00-0033873')")


def _one_season(
    season_pbp: pl.DataFrame, positions: pl.DataFrame, n_boot: int, rng: np.random.Generator, season: int
) -> pl.DataFrame | None:
    """One regular season's WAR rows, labelled; ``None`` (with a warning) when it lacks air WPA."""
    # seeded per season, so a season's interval does not depend on which other seasons are passed
    # 2003 and 2004 carry air WPA on a handful of plays: a season is fit only when most completions have it
    completions = season_pbp.filter(pl.col("complete_pass") == 1)["air_wpa"]
    if completions.is_empty() or completions.is_finite().fill_null(False).mean() < 0.5:  # NaN and inf are not air WPA
        warnings.warn(
            f"nfl_player_war: {season} has air WPA on under half its completions, so it is skipped", stacklevel=3
        )
        return None
    pass_df, rush_df = _model_frames(season_pbp, positions)
    if pass_df.is_empty() or rush_df.is_empty():
        raise ValueError(
            f"nfl_player_war: {season} has no {'pass' if pass_df.is_empty() else 'rush'} plays left for the "
            "models; check that the rosters' gsis_id values match the play-by-play's player ids"
        )
    war, repl = _season_war(pass_df, rush_df, None)
    war, used = _with_interval(war, season_pbp, positions, repl, n_boot, rng, season)
    war = war.join(_labels(pass_df, rush_df), on="player_id", how="left", maintain_order="left").with_columns(
        pl.lit(season, dtype=pl.Int64).alias("season"), pl.lit(used, dtype=pl.Int64).alias("n_boot")
    )
    return war


def _with_interval(
    war: pl.DataFrame,
    season_pbp: pl.DataFrame,
    positions: pl.DataFrame,
    repl: _Replacement,
    n_boot: int,
    rng: np.random.Generator,
    season: int,
) -> tuple[pl.DataFrame, int]:
    """``war`` with nflWAR's drive-resampled interval columns, and the number of resamples used (a resample
    too thin to fit is dropped with a warning). ``n_boot`` 0 returns ``war`` unchanged."""
    if not n_boot:
        return war, 0
    draws: list[pl.DataFrame] = []
    for _ in range(n_boot):
        bp, br = _model_frames(_resample(season_pbp, rng), positions)
        try:
            draw = _season_war(bp, br, repl)[0]
        except ValueError:  # a resample of a small slice too thin to fit one of the models
            continue
        draws.append(draw.select(["player_id", "position", pl.col("war").alias(f"b{len(draws)}")]))
    used = len(draws)
    if used < n_boot:
        warnings.warn(
            f"nfl_player_war: {n_boot - used} of {n_boot} {season} resamples were too thin to fit and were dropped",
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


@overload
def nfl_player_war(
    pbp: pl.DataFrame,
    rosters: pl.DataFrame | None = ...,
    *,
    n_boot: int = ...,
    seed: int = ...,
    return_as_pandas: Literal[False] = ...,
) -> pl.DataFrame: ...
@overload
def nfl_player_war(
    pbp: pl.DataFrame,
    rosters: pl.DataFrame | None = ...,
    *,
    n_boot: int = ...,
    seed: int = ...,
    return_as_pandas: Literal[True],
) -> pd.DataFrame: ...
@overload
def nfl_player_war(
    pbp: pl.DataFrame,
    rosters: pl.DataFrame | None = ...,
    *,
    n_boot: int = ...,
    seed: int = ...,
    return_as_pandas: bool = ...,
) -> pl.DataFrame | pd.DataFrame: ...
def nfl_player_war(
    pbp: pl.DataFrame,
    rosters: pl.DataFrame | None = None,
    *,
    n_boot: int = 0,
    seed: int = 2018,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Offensive player wins above replacement per season, by the nflWAR method (WPA-based).

    Ports nflWAR (Yurko, Ventura and Horowitz 2019, JQAS 15(3); R package ``ryurko/nflWAR``) onto SDV's
    NFL model play-by-play: four varying-intercept models of win probability added (air, yards after
    catch, QB rushing, other rushing) fit by REML per season, each player's intercept taken as his WPA per
    play, and the difference from his position's pooled replacement-level intercept summed over his plays.
    QBs, RBs (and FBs), WRs and TEs are rated; regular season only. The module docstring of
    ``sportsdataverse.nfl.nfl_player_war`` lists the method and every deliberate difference from the R
    package.

    Each season is fit on its own. ``n_boot`` adds nflWAR's drive-level resampling interval: every team's
    drives are redrawn with replacement, the four models refit, and the replacement assignment held at
    the full-season fit's.

    Args:
        pbp (pl.DataFrame): SDV NFL model play-by-play, as :func:`sportsdataverse.nfl.load_nfl_model_pbp`
            returns it (the columns in ``PBP_COLUMNS``). Any number of seasons; postseason rows are ignored.
            Air and yards-after-catch WPA start in 2006 in that release; a season without them on at least
            half its completions is skipped with a warning.
        rosters (pl.DataFrame | None): Season rosters with ``season``, ``gsis_id`` and ``position``. Each
            player-season takes the position listed most often. ``None`` loads
            :func:`sportsdataverse.nfl.load_nfl_rosters` for the seasons in ``pbp``.
        n_boot (int): Drive-level resamples for the interval columns; 0 (the default) leaves them null. Use 200
            or more for a published interval (under 100 warns); each refits the four models (about 6 s a season).
            nflWAR's percentile interval: each resample re-estimates the shrinkage, so it is wide and need not
            contain ``war``; its coverage is unmeasured. A player a resample misses scores 0 there.
        seed (int): Seed for the resampling; each season draws from ``(seed, season)``.
        return_as_pandas (bool): Return a pandas DataFrame instead of polars.

    Returns:
        pl.DataFrame | pd.DataFrame: One row per season and rated player, sorted by season and descending
        ``war``, nulls last (pandas when ``return_as_pandas``); columns ``NFL_PLAYER_WAR_SCHEMA`` (the returns
        table on the reference page). A WAR column is null only when a position has no replacement level: too
        few players (``n <= depth x 32``, part seasons) or, for QBs, every QB at or above 10% of some team's QB
        plays. The interval columns are null when fewer than two resamples score the player, and for a null
        ``war``. A resample too thin to fit is dropped with a warning; ``n_boot`` counts those used.

    Raises:
        ValueError: If ``pbp`` or ``rosters`` lacks a required column, or ``n_boot`` is negative, or a
            season leaves no pass or no rush plays once joined to the rosters (ids that do not match), or a
            season's slice is too small to fit one of the four models (no more plays than fixed-effect
            columns; a single game can be).

    Example:
        One season::

            from sportsdataverse.nfl import load_nfl_model_pbp, nfl_player_war
            war = nfl_player_war(load_nfl_model_pbp([2024]))
            war.filter(war["position"] == "QB").head(10)

        With a drive-resampled interval::

            war = nfl_player_war(load_nfl_model_pbp([2024]), n_boot=200)
            war.select(["player_name", "position", "war", "war_lower", "war_upper"]).head()

    See Also:
        * :func:`sportsdataverse.nfl.load_nfl_model_pbp` -- the play-by-play this reads
        * :func:`sportsdataverse.football.varying_intercepts.fit_varying_intercepts` -- the REML fitter
        * `nflWAR <https://github.com/ryurko/nflWAR>`_ -- the R package this ports
    """
    _check_inputs(pbp, n_boot)
    pbp = pbp.select(PBP_COLUMNS).with_columns(pl.col("season").cast(pl.Int64))
    seasons = sorted(pbp.filter(pl.col("season_type") == "REG")["season"].unique().drop_nulls().to_list())
    if not seasons:
        out = _empty()
        return out.to_pandas() if return_as_pandas else out
    if rosters is None:
        from sportsdataverse.nfl.nfl_loaders import load_nfl_rosters

        rosters = load_nfl_rosters(seasons)
    positions = _positions_frame(rosters)

    results = []
    for season in seasons:
        season_pbp = pbp.filter((pl.col("season") == season) & (pl.col("season_type") == "REG"))
        war = _one_season(season_pbp, positions, n_boot, np.random.default_rng([seed, season]), season)
        if war is not None:
            results.append(war)
    if not results:
        out = _empty()
    else:
        out = (
            pl.concat(results, how="diagonal_relaxed")
            .with_columns(
                pl.lit(None, dtype=pl.Float64).alias(c) for c in ("war_sd", "war_lower", "war_upper") if n_boot == 0
            )
            .select([pl.col(c).cast(t) for c, t in NFL_PLAYER_WAR_SCHEMA.items()])
            .with_columns(pl.col(c).fill_nan(None) for c, t in NFL_PLAYER_WAR_SCHEMA.items() if t == pl.Float64)
            .sort(["season", "war", "player_id"], descending=[False, True, False], nulls_last=True)
        )
    return out.to_pandas() if return_as_pandas else out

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
from typing import Literal, overload

import numpy as np
import pandas as pd
import polars as pl

from sportsdataverse.football.player_war import (
    SKILL_POSITIONS,  # noqa: F401 -- kept importable from this module
    PlayerWarSpec,
    Replacement,
    labels,
    league_replacement,
    positions_frame,
    resample,
    season_war,
    with_interval,
)
from sportsdataverse.football.player_war import replacement as _replacement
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


def _spec() -> PlayerWarSpec:
    """The shared pipeline's NFL settings, read from the module constants at call time."""
    return PlayerWarSpec(
        name="nfl_player_war",
        n_teams=N_TEAMS,
        depth=REPLACEMENT_DEPTH,
        qb_play_share=QB_PLAY_SHARE,
        covariates=("home", "shotgun", "no_huddle"),
        pass_covariates=("qb_hit",),
    )


def _empty() -> pl.DataFrame:
    return pl.DataFrame(schema=NFL_PLAYER_WAR_SCHEMA)


def _positions_frame(rosters: pl.DataFrame) -> pl.DataFrame:
    """One ``(season, player_id, position)`` per skill-position player-season: the one listed most often."""
    return positions_frame(rosters, "gsis_id")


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


def _league_replacement(table: pl.DataFrame, stat: str, depth: int) -> frozenset[str]:
    """Players ranked past ``depth * N_TEAMS`` by ``stat`` (a stable descending sort of nflWAR's table order)."""
    return league_replacement(table, stat, depth, N_TEAMS)


def _season_war(
    pass_df: pl.DataFrame, rush_df: pl.DataFrame, repl: Replacement | None
) -> tuple[pl.DataFrame, Replacement]:
    return season_war(pass_df, rush_df, repl, _spec(), find_replacement=_replacement, fitter=fit_varying_intercepts)


def _resample(pbp: pl.DataFrame, rng: np.random.Generator) -> pl.DataFrame:
    """Each team's drives drawn with replacement (nflWAR ``resample_season(drive_level = 1)``)."""
    return resample(pbp, rng, _spec())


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
    war, used = with_interval(
        war,
        repl,
        n_boot,
        season,
        _spec(),
        draw=lambda: _model_frames(_resample(season_pbp, rng), positions),
        fit_season=lambda frames, held: _season_war(frames[0], frames[1], held),
    )
    war = war.join(labels(pass_df, rush_df), on="player_id", how="left", maintain_order="left").with_columns(
        pl.lit(season, dtype=pl.Int64).alias("season"), pl.lit(used, dtype=pl.Int64).alias("n_boot")
    )
    return war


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

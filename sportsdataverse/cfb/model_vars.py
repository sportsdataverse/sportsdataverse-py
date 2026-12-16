from typing import Any

import numpy as np
import polars as pl

ep_class_to_score_mapping = {0: 7, 1: -7, 2: 3, 3: -3, 4: 2, 5: -2, 6: 0}

wp_start_touchback_columns = [
    "start.pos_team_receives_2H_kickoff",
    "start.spread_time",
    "start.TimeSecsRem",
    "start.adj_TimeSecsRem",
    "start.ExpScoreDiff_Time_Ratio_touchback",
    "pos_score_diff_start",
    "start.down",
    "start.distance",
    "start.yardsToEndzone.touchback",
    "start.is_home",
    "start.posTeamTimeouts",
    "start.defPosTeamTimeouts",
    "period",
]
wp_start_columns = [
    "start.pos_team_receives_2H_kickoff",
    "start.spread_time",
    "start.TimeSecsRem",
    "start.adj_TimeSecsRem",
    "start.ExpScoreDiff_Time_Ratio",
    "pos_score_diff_start",
    "start.down",
    "start.distance",
    "start.yardsToEndzone",
    "start.is_home",
    "start.posTeamTimeouts",
    "start.defPosTeamTimeouts",
    "period",
]
wp_end_columns = [
    "end.pos_team_receives_2H_kickoff",
    "end.spread_time",
    "end.TimeSecsRem",
    "end.adj_TimeSecsRem",
    "end.ExpScoreDiff_Time_Ratio",
    "end.pos_score_diff",
    "end.down",
    "end.distance",
    "end.yardsToEndzone",
    "end.is_home",
    "end.posTeamTimeouts",
    "end.defPosTeamTimeouts",
    "period",
]

ep_start_touchback_columns = [
    "start.TimeSecsRem",
    "start.yardsToEndzone.touchback",
    "distance",
    "down_1",
    "down_2",
    "down_3",
    "down_4",
    "pos_score_diff_start",
]
ep_start_columns = [
    "start.TimeSecsRem",
    "start.yardsToEndzone",
    "start.distance",
    "down_1",
    "down_2",
    "down_3",
    "down_4",
    "pos_score_diff_start",
]
ep_end_columns = [
    "end.TimeSecsRem",
    "end.yardsToEndzone",
    "end.distance",
    "down_1_end",
    "down_2_end",
    "down_3_end",
    "down_4_end",
    "pos_score_diff_end",
]

ep_final_names = [
    "TimeSecsRem",
    "yards_to_goal",
    "distance",
    "down_1",
    "down_2",
    "down_3",
    "down_4",
    "pos_score_diff_start",
]
#: The EP half feature (cfbfastR-cfb-data ACC-2026-0311): 1 from the third period on, overtime
#: included, else 0. ``TimeSecsRem`` is the seconds left in the half, so without it the last two
#: minutes of Q2 and of Q4 read as one state. The bundled 8-feature ``ep_model`` does not read it;
#: a booster whose ``feature_names`` list it gets it from :func:`_ep_features_for`.
ep_half_feature = "is_second_half"


def _ep_features_for(features: Any, period: Any, feature_names: Any) -> Any:
    """Lay the EP feature frame out for one booster: the shipped 8 features, or those plus the half.

    ``cfb_pbp``, player WAR and fourth-down decisions build the 8 ``ep_final_names`` columns and pass
    them through here with the booster's ``feature_names`` (fourth down: the card's, which a test holds
    equal to the booster's). The card calculators and the stats.ncaa.org path go through
    ``model_calculators.predict_from_card`` instead, which selects the card's features. Either way the
    bundled booster and a booster trained with ``is_second_half`` are both fed what they ask for.

    Args:
        features: polars or pandas frame whose columns are ``ep_final_names``.
        period: each row's period (the state's own quarter; overtime is 5 and up), array-like.
            A null period leaves the half feature missing.
        feature_names: the booster's ``feature_names``; ``None`` returns ``features`` unchanged.

    Returns:
        A frame of the same type whose columns are exactly ``feature_names``.

    Raises:
        ValueError: When the booster asks for a feature this builder does not make.

    Example:
        Quick start::

            X = _ep_features_for(X8, play_df["period"], ep_model.feature_names)
    """
    if feature_names is None:
        return features
    names = list(feature_names)
    unknown = [n for n in names if n not in ep_final_names and n != ep_half_feature]
    if unknown:
        raise ValueError(f"the EP booster asks for features this package does not build: {unknown}")
    if ep_half_feature in names:
        # through polars so a pandas nullable Int64 with pd.NA reads as missing rather than raising
        p = pl.Series(values=period).cast(pl.Float64, strict=False).fill_null(np.nan).to_numpy()
        half = np.where(np.isnan(p), np.nan, (p >= 3).astype(np.float64))
        if isinstance(features, pl.DataFrame):
            features = features.with_columns(pl.Series(ep_half_feature, half, dtype=pl.Float64))
        else:
            features = features.assign(**{ep_half_feature: half})
    return features.select(names) if isinstance(features, pl.DataFrame) else features[names]


wp_final_names = [
    "pos_team_receives_2H_kickoff",
    "spread_time",
    "TimeSecsRem",
    "adj_TimeSecsRem",
    "ExpScoreDiff_Time_Ratio",
    "pos_score_diff_start",
    "down",
    "distance",
    "yards_to_goal",
    "is_home",
    "pos_team_timeouts_rem_before",
    "def_pos_team_timeouts_rem_before",
    "period",
]

# Naive (spread-free) WP feature set = spread WP minus the ``spread_time``
# feature (12-feat). The column-source lists below are positionally aligned to
# ``wp_final_names``, so the naive analogues are derived by dropping the single
# ``spread_time`` slot (index 1) from each list — keeping every other column in
# place. This mirrors the cfbscrapR naive recipe and the bundled ``wp_naive.ubj``.
_spread_time_idx = wp_final_names.index("spread_time")
wp_naive_final_names = [c for i, c in enumerate(wp_final_names) if i != _spread_time_idx]
wp_naive_start_touchback_columns = [c for i, c in enumerate(wp_start_touchback_columns) if i != _spread_time_idx]
wp_naive_start_columns = [c for i, c in enumerate(wp_start_columns) if i != _spread_time_idx]
wp_naive_end_columns = [c for i, c in enumerate(wp_end_columns) if i != _spread_time_idx]

# -------Play type vectors-------------
# Scoring-play types, as cfbfastR's taxonomy lists them, except "Uncategorized". No try is a
# scoring play ("Two Point Rush" flagged failed tries too; "Two Point Pass" was never listed);
# cfb_pbp's positional checks read _SCORED_OR_TWO_POINT_RUSH instead. cfbfastR also leaves out a bare
# "Uncategorized"; no fixture carries one, so it stays until a real game shows what dropping
# it does (cfbfastR-cran-parity-audit 06 P1-6).
scores_vec = [
    "Blocked Punt Touchdown",
    "Blocked Punt (Safety)",
    "Punt (Safety)",
    "Blocked Field Goal Touchdown",
    "Missed Field Goal Return Touchdown",
    "Fumble Recovery (Opponent) Touchdown",
    "Fumble Return Touchdown",
    "Interception Return Touchdown",
    "Pass Interception Return Touchdown",
    "Punt Touchdown",
    "Punt Return Touchdown",
    "Sack Touchdown",
    "Uncategorized Touchdown",
    "Defensive 2pt Conversion",
    "Uncategorized",
    "Safety",
    "Penalty (Safety)",
    "Punt Team Fumble Recovery Touchdown",
    "Kickoff Team Fumble Recovery Touchdown",
    "Kickoff (Safety)",
    "Passing Touchdown",
    "Rushing Touchdown",
    "Field Goal Good",
    "Pass Reception Touchdown",
    "Fumble Recovery (Own) Touchdown",
]
defense_score_vec = [
    "Blocked Punt Touchdown",
    "Blocked Field Goal Touchdown",
    "Missed Field Goal Return Touchdown",
    "Punt Return Touchdown",
    "Fumble Recovery (Opponent) Touchdown",
    "Fumble Return Touchdown",
    "Kickoff Touchdown",  # <--- Kickoff Team recovers the return team fumble and scores
    # A kickoff row's start team is the receiver (cfb_pbp flips ESPN's kicking team), so the
    # kicking team's recovery touchdown is the defense's score, as in cfbfastR's def_TD.
    "Kickoff Team Fumble Recovery Touchdown",
    "Defensive 2pt Conversion",
    "Safety",
    "Sack Touchdown",
    "Interception Return Touchdown",
    "Pass Interception Return Touchdown",
    "Uncategorized Touchdown",
]
turnover_vec = [
    "Blocked Field Goal",
    "Blocked Field Goal Touchdown",
    "Blocked Punt",
    "Blocked Punt Touchdown",
    "Field Goal Missed",
    "Missed Field Goal Return",
    "Missed Field Goal Return Touchdown",
    "Fumble Recovery (Opponent)",
    "Fumble Recovery (Opponent) Touchdown",
    "Fumble Return Touchdown",
    "Defensive 2pt Conversion",
    "Interception",
    "Interception Return",
    "Interception Return Touchdown",
    "Pass Interception Return",
    "Pass Interception Return Touchdown",
    "Kickoff Team Fumble Recovery",
    "Kickoff Team Fumble Recovery Touchdown",
    "Punt Touchdown",
    "Punt Return Touchdown",
    "Sack Touchdown",
    "Uncategorized Touchdown",
]
normalplay = [
    "Rush",
    "Pass",
    "Pass Reception",
    "Pass Incompletion",
    "Pass Completion",
    "Sack",
    "Fumble Recovery (Own)",
]
penalty = ["Penalty", "Penalty (Kickoff)", "Penalty (Safety)"]
offense_score_vec = [
    "Passing Touchdown",
    "Rushing Touchdown",
    "Field Goal Good",
    "Pass Reception Touchdown",
    "Fumble Recovery (Own) Touchdown",
    "Punt Touchdown",  # <--- Punting Team recovers the return team fumble and scores
    "Punt Team Fumble Recovery Touchdown",
    "Kickoff Return Touchdown",
]
punt_vec = [
    "Blocked Punt",
    "Blocked Punt Touchdown",
    "Blocked Punt (Safety)",
    "Punt (Safety)",
    "Punt",
    "Punt Return",
    "Punt Touchdown",
    "Punt Team Fumble Recovery",
    "Punt Team Fumble Recovery Touchdown",
    "Punt Return Touchdown",
]
kickoff_vec = [
    "Kickoff",
    "Kickoff Return (Offense)",
    "Kickoff Return Touchdown",
    "Kickoff Touchdown",
    "Kickoff Team Fumble Recovery",
    "Kickoff Team Fumble Recovery Touchdown",
    "Kickoff (Safety)",
    "Penalty (Kickoff)",
]
int_vec = [
    "Interception",
    "Interception Return",
    "Interception Return Touchdown",
    "Pass Interception",
    "Pass Interception Return",
    "Pass Interception Return Touchdown",
]
end_change_vec = [
    "Blocked Field Goal",
    "Blocked Field Goal Touchdown",
    "Field Goal Missed",
    "Missed Field Goal Return",
    "Missed Field Goal Return Touchdown",
    "Blocked Punt",
    "Blocked Punt Touchdown",
    "Punt",
    "Punt Return",
    "Punt Touchdown",
    "Punt Return Touchdown",
    "Kickoff Team Fumble Recovery",
    "Kickoff Team Fumble Recovery Touchdown",
    "Fumble Recovery (Opponent)",
    "Fumble Recovery (Opponent) Touchdown",
    "Fumble Return Touchdown",
    "Sack Touchdown",
    "Defensive 2pt Conversion",
    "Interception",
    "Interception Return",
    "Interception Return Touchdown",
    "Pass Interception Return",
    "Pass Interception Return Touchdown",
    "Uncategorized Touchdown",
]
kickoff_turnovers = ["Kickoff Team Fumble Recovery", "Kickoff Team Fumble Recovery Touchdown"]

# QBR (xQBR) model features, in the booster's order (a test pins them to the card): the
# five weighted EPA aggregates the box score computes per QB-game, plus the one-hot
# rule-era dummies (cuts 2006/2013/2020). There is no `spread`. The 2026-09-30 retrain
# (cfbfastR-cfb-data models/qbr/PREREG_xqbr_retrain.md) found that dropping it costs
# 0.25 RMSE against ESPN QBR, and keeping it gave a big favorite's QB ~10 more points
# on identical plays. The box score still emits `spread` as a column; the model
# no longer reads it.
qbr_vars = ["qbr_epa", "sack_epa", "pass_epa", "rush_epa", "pen_epa", "era0", "era1", "era2", "era3"]

#: The trained CFB rule-era cuts, the LAST season of era0 / era1 / era2 (era3 is open-ended):
#: the maintainers' rule-catalog ids ``cfb-2007-model-era-cut``, ``cfb-2014-model-era-cut``,
#: ``cfb-2021-model-era-cut``; the bundled model cards' ``era.cuts`` (a test pins them equal). The
#: QBR era dummies and the fourth-down / two-point ``FD_ERA_BOUNDS`` read it.
CFB_MODEL_ERA_CUTS: tuple[int, int, int] = (2006, 2013, 2020)

#: First season ESPN writes the try on the touchdown row (its 2014 participants/text template);
#: through 2013 the try is its own "Extra point by X is good" row, so the touchdown row's score
#: lacks it (the WPA ``+ 0.92`` expected-try adjustment). Rule-catalog id
#: ``cfb-2014-espn-participants-and-text-template``.
CFB_ESPN_TRY_ON_TD_ROW_FROM: int = 2014

#: First season a fair-caught kickoff inside the receiver's 25 is a touchback.
#: Rule-catalog id ``cfb-2018-kickoff-fair-catch-touchback``.
CFB_KICKOFF_FAIR_CATCH_TOUCHBACK_FROM: int = 2018

#: First season of the 12-team CFP selection rule with conference-specific automatic bids (ACC /
#: Big Ten / Big 12 / SEC champions, the best-ranked Group-of-6 team, a top-12 Notre Dame); 2024-2025
#: guaranteed the 5 highest-ranked champions instead. Read by ``cfb_standings.cfb_playoff_seeds``.
CFB_CFP_AUTOBID_2026_FROM: int = 2026

#: ``(first season, first period)`` from which every overtime period is a two-point shootout:
#: one alternating two-point play per team, no possession from the 25 (ESPN period 5 is the
#: first overtime). No shootout before 2019 (rule-catalog id
#: ``cfb-1996-overtime-introduced``); the fifth overtime, period 9, in 2019-20
#: (``cfb-2019-overtime-shootout-from-fifth``); the third, period 7, from 2021
#: (``cfb-2021-overtime-shootout-from-third``). Source: NCAA, "Panel approves changes to
#: overtime rules in football", 2021-04-22,
#: https://www.ncaa.com/news/football/article/2021-04-22/panel-approves-changes-overtime-rules-football
#: (the ncaa.org original, now redirected, archived at
#: https://web.archive.org/web/20250430140415/https://www.ncaa.org/news/2021/4/22/panel-approves-changes-to-overtime-rules-in-football.aspx):
#: "This is a change from the previous rule, which started to use 2-point plays in the fifth
#: overtime period".
OT_SHOOTOUT_FROM_PERIOD: tuple[tuple[int, int], ...] = ((2019, 9), (2021, 7))

#: ``(first season, first period)`` from which one timeout per team covers every remaining overtime
#: period instead of one per period: NCAA Rule 3-1-3-h as amended by the Playing Rules Oversight Panel
#: on 2025-04-16 ("Each team will be allowed one timeout beginning with the third extra period until
#: the game is ended"; https://www.ncaa.org/media-center-changes-to-injury-timeouts-approved-in-football/).
#: Period 7 is the third overtime. No rule-catalog entry yet.
OT_SHARED_TIMEOUT_FROM: tuple[int, int] = (2025, 7)

#: Kickoff-touchback yards-to-endzone by the FIRST season each spot applied, newest first (the twin of
#: :data:`sportsdataverse.nfl.model_vars.TOUCHBACK_YARDLINE_BY_SEASON`). Rule-catalog id
#: ``cfb-2012-kickoff-35-touchback-25``: PROP (February 2012) moved free-kick touchbacks
#: from the 20 to the 25, so a kickoff touchback's next snap is 80 to go through 2011 and 75 from 2012.
#: Every 2012-13 fixture touchback's next snap starts at the 25. cfbfastR's ``create_epa.R`` mirrors this
#: table (cfbfastR #184).
TOUCHBACK_YARDLINE_BY_SEASON: tuple[tuple[int, int], ...] = ((2012, 75), (0, 80))

#: The receiving team's yardline after a kickoff out of bounds, by the FIRST season each spot applied,
#: newest first: the 35 from 2012, the 40 before. The same 2012 rule set
#: (rule-catalog id ``cfb-2012-kickoff-35-touchback-25``, which moved the kick from the 30 to the 35; the
#: catalog entry does not itself state the out-of-bounds spot).
KICKOFF_OUT_OF_BOUNDS_SPOT_BY_SEASON: tuple[tuple[int, int], ...] = ((2012, 35), (0, 40))


def _by_season_expr(table: tuple[tuple[int, int], ...], season: pl.Expr) -> pl.Expr:
    """Resolve a newest-first ``(first_season, value)`` table into a per-row polars expression."""
    # Untyped literals on purpose (the NFL twin casts Int64): the processor's columns keep the dtypes they
    # had when these spots were inline ``.then(75)`` literals (byte-stable on the 1.2 suite).
    expr = pl.lit(table[-1][1])
    for first_season, value in reversed(table[:-1]):
        expr = pl.when(season >= first_season).then(pl.lit(value)).otherwise(expr)
    return expr


def _cfb_touchback_yardline_np(season: Any) -> np.ndarray:
    """:data:`TOUCHBACK_YARDLINE_BY_SEASON` per element of a season array (the numpy decision surfaces).

    A NaN season falls to the oldest spot, as a null season does in :func:`cfb_touchback_yardline_expr`.
    """
    s = np.asarray(season, dtype=float)
    out = np.full(s.shape, TOUCHBACK_YARDLINE_BY_SEASON[-1][1], dtype=np.int64)
    for first_season, value in reversed(TOUCHBACK_YARDLINE_BY_SEASON[:-1]):
        out = np.where(s >= first_season, value, out)
    return out


def cfb_touchback_yardline_expr(season: pl.Expr) -> pl.Expr:
    """Kickoff-touchback yards-to-endzone per row: 80 through 2011, 75 from 2012.

    Reads :data:`TOUCHBACK_YARDLINE_BY_SEASON` (the NCAA 2012 kickoff rule). Named with the ``cfb_``
    prefix so the top-level ``sportsdataverse`` namespace keeps NFL's ``touchback_yardline_expr``
    (2016 cut) distinct from this one.

    Args:
        season: Integer season expression (``pl.col("season")``).

    Returns:
        An integer expression of the touchback yards-to-endzone per row.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.cfb import cfb_touchback_yardline_expr

            df = pl.DataFrame({"season": [2011, 2012]})
            print(df.select(cfb_touchback_yardline_expr(pl.col("season"))).to_series().to_list())  # [80, 75]

        See Also:
            * `cfbfastR`_ -- ``create_epa.R`` sets the same kickoff-touchback spot by season
            * ``sportsdataverse.nfl.model_vars.touchback_yardline_expr`` -- the NFL twin (2016, 2024 and 2025 cuts)

        .. _cfbfastR: https://cfbfastR.sportsdataverse.org
    """
    return _by_season_expr(TOUCHBACK_YARDLINE_BY_SEASON, season)


def cfb_kickoff_out_of_bounds_spot_expr(season: pl.Expr) -> pl.Expr:
    """The receiving team's yardline after a kickoff out of bounds: the 40 through 2011, the 35 from 2012.

    Reads :data:`KICKOFF_OUT_OF_BOUNDS_SPOT_BY_SEASON` (the NCAA 2012 kickoff rule).

    Args:
        season: Integer season expression (``pl.col("season")``).

    Returns:
        An integer expression of the out-of-bounds spot per row.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.cfb import cfb_kickoff_out_of_bounds_spot_expr

            df = pl.DataFrame({"season": [2011, 2012]})
            print(df.select(cfb_kickoff_out_of_bounds_spot_expr(pl.col("season"))).to_series().to_list())  # [40, 35]

        See Also:
            * `cfbfastR`_ -- the R package whose play-by-play this processor mirrors
            * ``sportsdataverse.nfl.model_vars.touchback_yardline_expr`` -- the NFL kickoff-spot twin

        .. _cfbfastR: https://cfbfastR.sportsdataverse.org
    """
    return _by_season_expr(KICKOFF_OUT_OF_BOUNDS_SPOT_BY_SEASON, season)

"""College football player wins above replacement: the nflWAR method on SDV's ESPN CFB play-by-play.

The method is nflWAR's (Yurko, Ventura and Horowitz 2019, JQAS 15(3)), as
:mod:`sportsdataverse.nfl.nfl_player_war` ports it; both run the shared pipeline in
:mod:`sportsdataverse.football.player_war`. This module maps the ESPN CFB play-by-play onto it. Per season:

1. **Plays.** Regular season (``season_type`` ``regular`` or ``spring_regular``, ``is_postseason`` False),
   scrimmage plays that are not no-play penalties, by an **FBS offense** (the schedule's ``home_division`` /
   ``away_division``). FCS defenses stay in, as their own ``defense`` levels; FCS offenses drop out. A sack is
   its passer's rush.
2. **Win probability added is naive** (no pregame line): the chained naive WPA of
   ``tools/models/cfb_player_war/naive_wpa_report.md``. Each play's home WPA is the next real play's
   ``home_wp_before_naive`` minus its own, so a game's WPA sums to its result minus the opening WP; the
   release's ``wpa_naive`` does not (its median game misses by 0.04-0.05).
3. **Model set by season** (``model_set``). ``split`` fits nflWAR's four models: air WPA, yards-after-catch WPA,
   QB rushing and other rushing, and rates receivers from them. It rates QBs from the ``pass`` and QB-rush
   models fit on the ``pass`` frame, as a ``model_set="pass"`` run does (the split frame drops targeted passes
   without air yards or a direction), so their ``air_*`` and ``yac_*`` are null. ``pass`` merges air and yards
   after catch into one model of the whole play's WPA. ``qb`` fits the pass and QB-rush models and rates QBs only. ``split`` needs air yards on at least half
   the season's completions (ESPN has them from 2025 Week 9; the 2025 season as a whole falls short) and
   ``pass`` needs roster positions (2014 on; before that ESPN rosters list every player as ``-``).
4. **Replacement level.** A QB under 10% of every team's QB plays is replacement level. Receivers and non-QB
   rushers past the season's depth by targets or rushes are: the fewest players whose usage reaches the share
   nflWAR's own depth covers in the NFL (:data:`REPLACEMENT_SHARE`), counted on the season's model frames.

**Differences from the NFL port** (pinned by ``tests/cfb/test_cfb_player_war.py``):

* A pass with no target (every CFB interception, and throwaways) stays in the pass models under the receiver
  level ``No_target``, so its passer answers for it; it counts toward no receiver's targets. nflWAR drops it.
* No shotgun, no-huddle or QB-hit covariates (ESPN has none before 2025), and no run gap: the non-QB rush
  model's extra intercept is the team and run direction in ``split``, the team alone otherwise.
* ``home`` is 0 at a neutral site (the schedule's ``neutral_site``).
* Air and yards-after-catch WPA are derived here (:func:`_derive_air_yac_wpa`): the naive WP model scores the
  state where the pass arrives, with a CFB catch clock of :data:`_CFB_PASS_TIME_ELAPSED` seconds.
* ``qb`` seasons (2004-2013) infer QBs from usage: a passer whose season pass attempts and sacks exceed his
  rushes and targets. Receivers there are intercepts only, pooled past the ``rec_targets`` share.
* A touchdown is valued before its try (:func:`_touchdown_wpa`): ESPN folds the try into the touchdown row, so
  the chained WPA charged a failed try to the scorer. The try's WP change goes on no player.
* Replacement depth is set per season by usage coverage (:data:`REPLACEMENT_SHARE`), not a fixed multiple.
* Ids are ESPN's Int64 athlete ids (cast to String for the model levels, never from a float).

Uncertainty is nflWAR's drive resampling, with drives keyed by ``fixed_drive`` (``drive.id`` where the asset
predates it).
"""

from __future__ import annotations

import logging
import warnings
from typing import Literal, overload

import numpy as np
import pandas as pd
import polars as pl

from sportsdataverse.cfb.cfb_wp_overtime import (
    adjust_wp,
    infer_second_possession,
    ot_first_team,
    ot_forced_two_point,
    ot_possession_over_wp,
    ot_touchdown_wp,
    tie_value,
)
from sportsdataverse.football.player_war import (
    NO_TARGET,
    PlayerWarSpec,
    Replacement,
    labels,
    positions_frame,
    resample,
    season_war,
    with_interval,
)
from sportsdataverse.football.player_war import _position_tables
from sportsdataverse.football.player_war import replacement as _replacement
from sportsdataverse.football.varying_intercepts import fit_varying_intercepts

__all__ = ["CFB_PLAYER_WAR_SCHEMA", "PBP_COLUMNS", "QB_PLAY_SHARE", "REPLACEMENT_SHARE", "cfb_player_war"]

_LOG = logging.getLogger(__name__)

ModelSet = Literal["auto", "split", "pass", "qb"]

#: Play-by-play columns :func:`cfb_player_war` reads (all in ``load_cfb_pbp``). ``fixed_drive`` is read too
#: when present (the 2019+ assets); without it the drive is ``drive.id``.
PBP_COLUMNS: tuple[str, ...] = (
    "season",
    "season_type",
    "is_postseason",
    "week",
    "game_id",
    "game_play_number",
    "pos_team_id",
    "pos_team",
    "def_pos_team_id",
    "homeTeamId",
    "start.pos_team.id",
    "drive.id",
    "scrimmage_play",
    "pass_attempt",
    "rush",
    "sack",
    "completion",
    "penalty_flag",
    "penalty_no_play",
    "type.text",
    "EPA",
    "wp_before_naive",
    "home_wp_before_naive",
    "home_wp_after_naive",
    "end.homeScore",
    "end.awayScore",
    # the clock where a touchdown ends, for its pre-try state
    "end.TimeSecsRem",
    "end.adj_TimeSecsRem",
    "homeFinalScore",
    "awayFinalScore",
    "status_type_completed",
    "air_yards",
    "yards_after_catch",
    "pass_direction",
    "rush_direction",
    "passer_player_id",
    "passer_player_name",
    "receiver_player_id",
    "receiver_player_name",
    "rusher_player_id",
    "rusher_player_name",
    # the naive WP model's features at the snap (cfb.model_vars.wp_naive_start_columns), for the catch state
    "period",
    "start.down",
    "start.distance",
    "start.yardsToEndzone",
    "start.TimeSecsRem",
    "start.adj_TimeSecsRem",
    "pos_score_diff_start",
    "start.is_home",
    "start.posTeamTimeouts",
    "start.defPosTeamTimeouts",
    "start.pos_team_receives_2H_kickoff",
)
_ID_COLUMNS = (
    "passer_player_id",
    "receiver_player_id",
    "rusher_player_id",
    "pos_team_id",
    "def_pos_team_id",
    "homeTeamId",
    "start.pos_team.id",
)

#: A QB is not replacement level when he took at least this share of some team's QB plays (nflWAR's 10%, kept:
#: in ESPN CFB 2004-2025 46.6-57.0% of QB-team pairs a season are under 10% and 14.5-22.4% over 80%, the
#: bimodal split the rule assumes; the cfbWAR spec section 4 and the feasibility README, from
#: ``roster_coverage_espn.csv``).
QB_PLAY_SHARE: float = 0.10

#: In ``split``, rate QBs from the one pass model fit on the ``pass`` frame, as a ``model_set="pass"`` run
#: does (owner decision A, 2026-12-13; ``tools/models/cfb_player_war/README.md``, "Model card").
_QBS_FROM_PASS_MODEL = True

#: A sack: ``cfb_pbp``'s ``sack`` flag misses "Sack Touchdown" rows (its ``sack_vec`` counts them).
_SACK = pl.col("sack").fill_null(False) | (pl.col("type.text") == "Sack Touchdown").fill_null(False)

#: Usage shares that set each season's replacement depth: per pool, the fewest players (ranked as nflWAR ranks
#: them) whose targets or rushes reach the share are above replacement, the rest are replacement level. Each
#: share is what nflWAR's own depth (RB 3, WR 4, TE 2, WR+TE rushers 1, x 32 teams) covers in the NFL, the
#: mean over 2021-2025 (``tools/models/cfb_player_war/depth_report.md``, "NFL calibration";
#: ``derive_depth.py``). ``rec_targets`` (the ``qb`` seasons' one receiver pool) is the share of all targets
#: the NFL's 9 x 32 receivers hold.
REPLACEMENT_SHARE: dict[str, float] = {
    "rb_targets": 0.957,
    "wr_targets": 0.921,
    "te_targets": 0.902,
    "rb_rushes": 0.965,
    "wr_te_rushes": 0.683,
    "rec_targets": 0.935,
}

#: Seconds from snap to the ball's arrival in the catch state: the OLS line of the clock run-off (capped at
#: 15 s, the longest a pass can physically last) on air yards over 16,314 FBS 2026 incompletions, at the mean
#: air yards of the completions with non-zero yards after the catch, the only passes it moves (95%
#: game-bootstrap CI 5.0422-5.1531). ``tools/models/cfb_player_war/fit_catch_clock.py``,
#: ``catch_clock_report.md``. The NFL's is 5.704673.
_CFB_PASS_TIME_ELAPSED: float = 5.0972

#: Roster positions resolve from this season (ESPN's earlier rosters list every player as ``-``).
_POSITIONS_FROM = 2014
#: A touchdown's points with the try: 6 plus the 0.92 expected try that ``cfb_pbp`` adds to a touchdown.
_TD_POINTS = 6.92
#: Yards to the end zone after the kickoff that follows a touchdown (a touchback at the 25).
_KICKOFF_YTG = 75.0
_RANK = {"qb": 0, "pass": 1, "split": 2}
#: Scrimmage touchdowns by the offense and by the defense (ESPN ``type.text``; return touchdowns on kicks are
#: never model plays).
_TD_OFFENSE = ("Passing Touchdown", "Rushing Touchdown", "Fumble Recovery (Own) Touchdown")
_TD_DEFENSE = (
    "Interception Return Touchdown",
    "Fumble Recovery (Opponent) Touchdown",
    "Fumble Return Touchdown",
    "Sack Touchdown",
)

#: Output columns of :func:`cfb_player_war`, in order. The interval columns are null without resampling.
CFB_PLAYER_WAR_SCHEMA: dict[str, type[pl.DataType]] = {
    "season": pl.Int64,
    "player_id": pl.Int64,
    "player_name": pl.String,
    "position": pl.String,
    "team": pl.String,
    "team_id": pl.Int64,
    "model_set": pl.String,
    "n_teams": pl.Int64,
    "pass_attempts": pl.Int64,
    "sacks": pl.Int64,
    "rush_attempts": pl.Int64,
    "targets": pl.Int64,
    "replacement_passer": pl.Boolean,
    "replacement_receiver": pl.Boolean,
    "replacement_rusher": pl.Boolean,
    "air_ipa": pl.Float64,
    "yac_ipa": pl.Float64,
    "pass_ipa": pl.Float64,
    "rush_ipa": pl.Float64,
    "air_war": pl.Float64,
    "yac_war": pl.Float64,
    "pass_war": pl.Float64,
    "rush_war": pl.Float64,
    "war": pl.Float64,
    "war_sd": pl.Float64,
    "war_lower": pl.Float64,
    "war_upper": pl.Float64,
    "n_boot": pl.Int64,
}


def _spec(model_set: str, n_teams: int, depth: dict[str, float], qbs_only: bool = False) -> PlayerWarSpec:
    """The shared pipeline's CFB settings for one season, read from the module constants at call time."""
    return PlayerWarSpec(
        name="cfb_player_war",
        n_teams=n_teams,
        depth=depth,
        qb_play_share=QB_PLAY_SHARE,
        model_set=model_set,  # type: ignore[arg-type]
        covariates=("home",),
        team_col="pos_team_id",
        game_col="game_key",
        drive_col="drive_key",
        qbs_only=qbs_only,
    )


def _coverage_depth(pass_df: pl.DataFrame, rush_df: pl.DataFrame, model_set: str, n_teams: int) -> dict[str, float]:
    """The season's replacement depths (multiples of ``n_teams``): per pool, the fewest players, ranked as the
    shared :func:`~sportsdataverse.football.player_war.league_replacement` ranks them, whose usage reaches the
    pool's :data:`REPLACEMENT_SHARE`, over ``n_teams``. That cuts the pool at exactly those players."""
    if n_teams <= 0:
        raise ValueError("cfb_player_war: replacement depth requires at least one team")
    tables = _position_tables(pass_df, rush_df, model_set)  # type: ignore[arg-type]

    def depth(table: pl.DataFrame, stat: str, key: str) -> float:
        n = table.sort([stat, "_order"], descending=[True, False])[stat]
        total = n.sum()
        if not total:
            return 0.0  # No usage to cover, so no arbitrary first player above replacement.
        cum = n.cum_sum() / total
        return int((cum < REPLACEMENT_SHARE[key] - 1e-12).sum() + 1) / n_teams

    if model_set == "qb":
        return {"rec_targets": depth(tables["REC"], "targets", "rec_targets")}
    wr_te = pl.concat([tables["TE"], tables["WR"].with_columns(pl.col("_order") + tables["TE"].height)])
    return {
        "rb_targets": depth(tables["RB"], "targets", "rb_targets"),
        "wr_targets": depth(tables["WR"], "targets", "wr_targets"),
        "te_targets": depth(tables["TE"], "targets", "te_targets"),
        "rb_rushes": depth(tables["RB"], "rush_attempts", "rb_rushes"),
        "wr_te_rushes": depth(wr_te, "rush_attempts", "wr_te_rushes"),
    }


def _empty() -> pl.DataFrame:
    return pl.DataFrame(schema=CFB_PLAYER_WAR_SCHEMA)


def _positions_frame(rosters: pl.DataFrame) -> pl.DataFrame:
    """One ``(season, player_id, position)`` per skill-position player-season: the one listed most often."""
    return positions_frame(rosters, "athlete_id", "position_abbreviation")


def _fbs_flags(schedule: pl.DataFrame) -> pl.DataFrame:
    """Per game: ``home_id``, ``away_id``, whether each side is FBS, and ``neutral_site`` (null reads False)."""
    need = {"game_id", "home_id", "away_id", "home_division", "away_division", "neutral_site"}
    missing = need - set(schedule.columns)
    if missing:
        raise ValueError(f"schedule lacks column(s) {sorted(missing)}")
    bad = [c for c in ("game_id", "home_id", "away_id") if not schedule.schema[c].is_integer()]
    if bad:
        raise ValueError(
            f"schedule id column(s) {bad} must be integer (ESPN ids as Int64), not {schedule.schema[bad[0]]}"
        )
    return schedule.select(
        pl.col("game_id"),
        pl.col("home_id"),
        pl.col("away_id"),
        (pl.col("home_division") == "fbs").fill_null(False).alias("home_fbs"),
        (pl.col("away_division") == "fbs").fill_null(False).alias("away_fbs"),
        pl.col("neutral_site").fill_null(False).alias("neutral_site"),
    ).unique("game_id", keep="first", maintain_order=True)


def _int_ids(frame: pl.DataFrame, col: str) -> pl.Expr:
    """``col`` cast to Int64 (NaN reads null). Raises if the cast nulls a value that was there or changes it (a
    fractional float truncates), which would otherwise merge a game's drives into one resampling cluster."""
    is_float = frame.schema[col].is_float()
    c = pl.col(col).fill_nan(None) if is_float else pl.col(col)
    cast = c.cast(pl.Int64, strict=False)
    changed = (cast.cast(pl.Float64) != c) if is_float else pl.lit(False)
    lost = frame.select(((cast.is_null() & c.is_not_null()) | changed.fill_null(False)).sum()).item()
    if lost:
        raise ValueError(f"pbp {col} has {lost} value(s) that are not integer ids")
    return cast


def _play_order(pbp: pl.DataFrame) -> pl.DataFrame:
    """``pbp`` sorted into play order: by game, then ``game_play_number`` (ESPN's play sequence, Int64 in every
    asset), then ``_row``. A game without play numbers (three 2008 games, one 2014 game, none of them with a
    season type) keeps its row order; a game with only some raises. ``_seq`` is the position in that order."""
    gpn = pl.col("game_play_number")
    partial = (
        pbp.group_by("game_id")
        .agg(gpn.null_count().alias("n"), pl.len())
        .filter(pl.col("n").is_between(1, pl.col("len") - 1))
    )
    if partial.height:
        raise ValueError(f"pbp game(s) {partial['game_id'].sort().to_list()[:5]} lack game_play_number on some rows")
    return pbp.sort(["game_id", "game_play_number", "_row"]).with_columns(
        pl.int_range(pl.len(), dtype=pl.Int64).alias("_seq")
    )


def _chained_naive_wpa(pbp: pl.DataFrame) -> pl.DataFrame:
    """``pbp`` in play order (:func:`_play_order`) with ``wpa``, the offense's chained naive WPA
    (``naive_wpa_report.md``).

    Per game: a Timeout row gets 0; every other row's home WPA is the next non-Timeout row's
    ``home_wp_before_naive`` minus its own; the game's last such row takes the result (1/0) minus its own when
    the game is complete and the feed reaches the final score, and null when it does not (a truncated feed or
    a game in progress). A next WP left null (overtime shootout attempts) keeps the play's own
    ``home_wp_after_naive``. The offense (``start.pos_team.id``) takes the home value, signed.

    By construction a game's home WPA sums to the result minus the opening WP. :func:`_touchdown_wpa` then
    revalues the touchdowns, which breaks that by the try effects it removes.
    """
    real = pl.col("type.text").fill_null("") != "Timeout"
    hwb = pl.col("home_wp_before_naive").cast(pl.Float64)
    pbp = _play_order(pbp).with_columns(
        (pl.col("_seq") == pl.when(real).then(pl.col("_seq")).max().over("game_id")).alias("_at_last")
    )
    at_last = pl.col("_at_last")
    # the feed reaches the final score: the last real row's end score is the box score's
    complete = (
        (pl.col("end.homeScore").filter(at_last).first() == pl.col("homeFinalScore").first())
        & (pl.col("end.awayScore").filter(at_last).first() == pl.col("awayFinalScore").first())
        & pl.col("status_type_completed").fill_null(False).first()
    ).over("game_id")
    result = (
        pl.when(pl.col("homeFinalScore") > pl.col("awayFinalScore"))
        .then(1.0)
        .when(pl.col("homeFinalScore") < pl.col("awayFinalScore"))
        .then(0.0)
    )
    # the next real row's home_wp_before: Timeouts skipped, a null WP kept null (sentinel -1)
    nxt = pl.when(real).then(hwb.fill_null(-1.0)).shift(-1).backward_fill().over("game_id", order_by="_seq")
    nxt = pl.when(nxt == -1.0).then(None).otherwise(nxt)
    home = (
        pl.when(~real)
        .then(0.0)
        .when(at_last & complete & result.is_not_null())
        .then(result - hwb)
        .when(at_last)
        .then(None)
        .when(nxt.is_not_null())
        .then(nxt - hwb)
        .otherwise(pl.col("home_wp_after_naive").cast(pl.Float64) - hwb)
    )
    offense = pl.when(pl.col("start.pos_team.id") == pl.col("homeTeamId")).then(home).otherwise(-home)
    return pbp.with_columns(offense.alias("wpa")).drop("_at_last")


def _naive_wp(state: pl.DataFrame, second: np.ndarray | None = None) -> np.ndarray:
    """The naive WP model's P(win) for the team with the ball, at each row of ``state``.

    ``state`` columns: ``r2k``, ``half_secs``, ``game_secs``, ``score_diff``, ``down``, ``distance``,
    ``ytg``, ``home``, ``pos_to``, ``def_to``, ``period``, ``season``. EP at the state (``cfb_pbp``'s EP model)
    feeds ``ExpScoreDiff_Time_Ratio``, as at the snap; overtime goes through ``adjust_wp`` as ``cfb_pbp`` does,
    with ``second`` (is the team with the ball second in its overtime period; null where unknown).
    """
    from xgboost import DMatrix

    from sportsdataverse.cfb.cfb_pbp import ep_model, wp_naive_model
    from sportsdataverse.cfb.model_vars import ep_class_to_score_mapping, ep_final_names, wp_naive_final_names

    s = state.with_columns(pl.all().cast(pl.Float64))
    ep_x = s.select(
        pl.col("half_secs").alias("TimeSecsRem"),
        pl.col("ytg").alias("yards_to_goal"),
        pl.col("distance"),
        *((pl.col("down") == d).cast(pl.Float64).alias(f"down_{d}") for d in (1, 2, 3, 4)),
        pl.col("score_diff").alias("pos_score_diff_start"),
    )
    assert ep_x.columns == ep_final_names
    probs = ep_model.predict(DMatrix(ep_x))
    ep = probs @ np.array([ep_class_to_score_mapping[k] for k in range(probs.shape[1])], dtype=np.float64)
    wp_x = s.with_columns(pl.Series("_ep", ep)).select(
        pl.col("r2k").alias("pos_team_receives_2H_kickoff"),
        pl.col("half_secs").alias("TimeSecsRem"),
        pl.col("game_secs").alias("adj_TimeSecsRem"),
        ((pl.col("score_diff") + pl.col("_ep")) / (pl.col("game_secs") + 1)).alias("ExpScoreDiff_Time_Ratio"),
        pl.col("score_diff").alias("pos_score_diff_start"),
        pl.col("down"),
        pl.col("distance"),
        pl.col("ytg").alias("yards_to_goal"),
        pl.col("home").alias("is_home"),
        pl.col("pos_to").alias("pos_team_timeouts_rem_before"),
        pl.col("def_to").alias("def_pos_team_timeouts_rem_before"),
        pl.col("period"),
    )
    assert wp_x.columns == wp_naive_final_names
    forced = ot_forced_two_point(s["season"].to_numpy(), s["period"].to_numpy())
    wp = adjust_wp(wp_naive_model.predict(DMatrix(wp_x)), wp_x, second=second, forced=forced)
    probabilities: np.ndarray[tuple[int], np.dtype[np.float64]] = np.asarray(wp, dtype=np.float64)
    return probabilities


def _touchdown_wpa(frame: pl.DataFrame) -> pl.DataFrame:
    """``frame`` with each touchdown's ``wpa`` valued at the touchdown alone, and ``try_wpa``: WPA on no player.

    ESPN folds the try into the touchdown row (its end score counts the try), and the next row is the kickoff,
    so the chained WPA charged the try to the scorer: a failed kick or two-point try debited him. A scrimmage
    touchdown (:data:`_TD_OFFENSE`, :data:`_TD_DEFENSE`; read from the type, as ESPN's score can lag a row; the
    scorer is the side the score moved 6-8 points for, else the type's) is valued instead at the state before
    the try (:func:`_touchdown_value`). A touchdown with a null chained WPA (the last row of a truncated feed)
    stays null, and one that ends regulation and decides the game keeps its chained WPA: it has no try (NCAA
    8-3-2-a) and the chain already takes the result.

    ``try_wpa`` (offense view, null elsewhere) is what that left out: the try and any penalty walked off before
    the kickoff, and when ESPN's score never moves on the touchdown row or the next (39 touchdowns in 2026), the
    touchdown's whole value, as the chain saw no score. A scrimmage row whose score moves a touchdown's 6-8
    points without a touchdown type is ESPN's score catching up on a later play (38 of 42 in 2026; 4 read as
    mis-typed touchdowns): its whole chained WPA moves to ``try_wpa`` and its ``wpa`` is null, so the play is
    left out of the models rather than credited with a score it did not make (``naive_wpa_report.md``). A
    game's home ``wpa`` plus ``try_wpa`` still sums to the result minus the opening WP. Field goals and safeties
    have no try: their next row is the kick with the points already counted.
    """
    home = pl.col("start.pos_team.id") == pl.col("homeTeamId")
    margin = (pl.col("end.homeScore") - pl.col("end.awayScore")).cast(pl.Float64)
    moved = pl.when(home).then(margin).otherwise(-margin) - pl.col("pos_score_diff_start").cast(pl.Float64)
    by_score = pl.when(moved.is_between(6, 8)).then(True).when(moved.is_between(-8, -6)).then(False)
    is_td = pl.col("type.text").is_in(_TD_OFFENSE + _TD_DEFENSE).fill_null(False)
    off = is_td & pl.coalesce(by_score, pl.col("type.text").is_in(_TD_OFFENSE))
    # NCAA 8-3-2-a: a touchdown on the game's last play in regulation that decides it has no try, so its chained
    # WPA (the result minus wp_before) is already the touchdown's value
    real = pl.col("type.text").fill_null("") != "Timeout"
    at_last = pl.col("_seq") == pl.when(real).then(pl.col("_seq")).max().over("game_id")
    scorer = pl.when(off).then(1.0).otherwise(-1.0) * pl.col("pos_score_diff_start").cast(pl.Float64) + 6.0
    walk_off = at_last & (pl.col("period") == 4) & (pl.col("end.TimeSecsRem") <= 0) & ((scorer > 0) | (scorer < -2))
    revalue = is_td & ~walk_off.fill_null(False)
    stray = ~is_td & by_score.is_not_null() & pl.col("scrimmage_play").fill_null(False)
    frame = frame.with_columns(
        (revalue & off).alias("_td_off"), (revalue & ~off).alias("_td_def"), stray.alias("_stray")
    )
    td = frame.filter(
        (pl.col("_td_off") | pl.col("_td_def")) & pl.col("wp_before_naive").is_not_null() & pl.col("wpa").is_not_null()
    )
    if td.is_empty():
        frame = frame.with_columns(pl.lit(None, dtype=pl.Float64).alias("try_wpa"))
    else:
        td_wpa = pl.Series("_td_wpa", _touchdown_value(td)) - td["wp_before_naive"].cast(pl.Float64)
        td = td.select("_row", td_wpa, (pl.col("wpa") - td_wpa).alias("try_wpa"))
        frame = (
            frame.join(td, on="_row", how="left", maintain_order="left")
            .with_columns(pl.coalesce("_td_wpa", "wpa").alias("wpa"))
            .drop("_td_wpa")
        )
    stray = pl.col("_stray")
    return frame.with_columns(
        pl.when(stray).then(pl.col("wpa")).otherwise(pl.col("try_wpa")).alias("try_wpa"),
        pl.when(stray).then(None).otherwise(pl.col("wpa")).alias("wpa"),
    ).drop("_td_off", "_td_def", "_stray")


def _touchdown_value(td: pl.DataFrame) -> np.ndarray:
    """The offense's WP right after each touchdown row of ``td``, before the try (:func:`_touchdown_wpa`).

    In regulation the scorer kicks off up :data:`_TD_POINTS` (the 0.92 expected try that ``cfb_pbp`` credits a
    touchdown, as :func:`_catch_state` values an end-zone catch), the receiver at the 25 with the clock where
    the touchdown ended; a second-quarter touchdown at 0:00 is valued at the second-half kickoff instead (the
    team receiving it, 30:00 left, 3 timeouts each). In overtime it is :func:`ot_touchdown_wp` (the try's
    expected value under that period's rules), and a defensive touchdown ends the game (NCAA): the offense's
    WP is 0.
    """

    def f(c: str) -> pl.Expr:
        return pl.col(c).cast(pl.Float64)

    off, period, sd = pl.col("_td_off"), f("period"), f("pos_score_diff_start")
    r2k, is_home = f("start.pos_team_receives_2H_kickoff"), f("start.is_home")
    pos_to, def_to = f("start.posTeamTimeouts"), f("start.defPosTeamTimeouts")
    game = f("end.adj_TimeSecsRem")
    half = (period == 2) & (f("end.TimeSecsRem") <= 0)
    # the team receiving next: the side scored on, or at the half the team receiving the second-half kickoff
    recv_off = pl.when(half).then(r2k == 1.0).otherwise(~off)
    after = pl.when(off).then(sd + _TD_POINTS).otherwise(sd - _TD_POINTS)  # the offense's margin after it
    kick = td.select(
        pl.when(half).then(0.0).when(recv_off | (period > 2)).then(r2k).otherwise(1.0 - r2k).alias("r2k"),
        pl.when(half).then(1800.0).otherwise(f("end.TimeSecsRem")).alias("half_secs"),
        pl.when(half)
        .then(1800.0)
        .when(period <= 2)
        .then(game.clip(lower_bound=1800.0))
        .otherwise(game)
        .alias("game_secs"),
        pl.when(recv_off).then(after).otherwise(-after).alias("score_diff"),
        pl.lit(1.0).alias("down"),
        pl.lit(10.0).alias("distance"),
        pl.lit(_KICKOFF_YTG).alias("ytg"),
        pl.when(recv_off).then(is_home).otherwise(1.0 - is_home).alias("home"),
        pl.when(half).then(3.0).when(recv_off).then(pos_to).otherwise(def_to).alias("pos_to"),
        pl.when(half).then(3.0).when(recv_off).then(def_to).otherwise(pos_to).alias("def_to"),
        pl.when(half).then(3.0).otherwise(period).alias("period"),
        f("season").alias("season"),
    )
    receiver = _naive_wp(kick)
    value = np.where(td.select(recv_off).to_series().to_numpy(), receiver, 1.0 - receiver)
    # overtime: the scorer's margin before the touchdown, the try's expected value under the period's rules
    ot = td["period"].cast(pl.Float64).fill_null(0.0).to_numpy() >= 5
    if ot.any():
        off_np = td["_td_off"].to_numpy()
        sd_np = td["pos_score_diff_start"].cast(pl.Float64).to_numpy()
        scorer_margin = np.where(off_np, sd_np, -sd_np)
        scorer_second = td.select(pl.when(off).then(pl.col("_ot_second")).otherwise(~pl.col("_ot_second")))
        v = ot_touchdown_wp(
            scorer_margin,
            tie_value(None, n=td.height),
            infer_second_possession(scorer_second.to_series().to_numpy(), scorer_margin),
            ot_forced_two_point(td["season"].to_numpy(), td["period"].to_numpy()),
        )
        # a defensive score in overtime ends the game (NCAA): the offense's WP is 0
        value = np.where(ot, np.where(off_np, v, 0.0), value)
    probabilities: np.ndarray[tuple[int], np.dtype[np.float64]] = np.asarray(value, dtype=np.float64)
    return probabilities


def _catch_state(passes: pl.DataFrame) -> pl.DataFrame:
    """The state where each pass arrives, seen by the team that has the ball there, and ``flip`` (that team
    is the defense at the snap, so the offense's WP is one minus the state's).

    The ball moves by ``air_yards`` (kept within 1..99); reaching the line to gain is a first down, else the
    next down. A 4th-down throw short of the line is a turnover on downs; in overtime it ends the possession
    (``ot_over``: valued by the overtime rules at the margin, not as a snap). A catch in the end zone is a
    touchdown: in regulation the defense receives the kickoff at the 25, down :data:`_TD_POINTS`; in overtime
    (``ot_td``) it is valued by :func:`ot_touchdown_wp`, the try's expected value under the period's rules. The clock
    loses :data:`_CFB_PASS_TIME_ELAPSED` seconds (the game clock no lower than the half in the first half).
    ``second`` is ``_ot_second`` (the offense is second in its overtime period) seen by the team with the ball.
    """

    def f(c: str) -> pl.Expr:
        return pl.col(c).cast(pl.Float64)

    air, dist, ytg0, down = f("air_yards"), f("start.distance"), f("start.yardsToEndzone"), f("start.down")
    period, sd = f("period"), f("pos_score_diff_start")
    home, r2k = f("start.is_home"), f("start.pos_team_receives_2H_kickoff")
    pos_to, def_to = f("start.posTeamTimeouts"), f("start.defPosTeamTimeouts")
    new_ytg = ytg0 - air
    tod = ((down == 4) & (air < dist)).fill_null(False)
    ot_over = tod & (period >= 5).fill_null(False)
    to = tod & ~ot_over
    first = (air >= dist).fill_null(False)
    in_ez = ~tod & (new_ytg <= 0)
    ez = (in_ez & (period <= 4)).fill_null(False)
    ot_td = (in_ez & (period >= 5)).fill_null(False)
    flip = to | ez
    ytg = pl.when(ez).then(pl.lit(_KICKOFF_YTG)).when(to).then(100.0 - new_ytg).otherwise(new_ytg).clip(1.0, 99.0)
    half = (f("start.TimeSecsRem") - _CFB_PASS_TIME_ELAPSED).clip(lower_bound=0.0)
    game = f("start.adj_TimeSecsRem") - _CFB_PASS_TIME_ELAPSED
    game = pl.when(period <= 2).then(game.clip(lower_bound=1800.0)).otherwise(game.clip(lower_bound=0.0))
    return passes.select(
        pl.when(flip & (period <= 2)).then(1.0 - r2k).otherwise(r2k).alias("r2k"),
        half.alias("half_secs"),
        game.alias("game_secs"),
        pl.when(ez).then(-(sd + _TD_POINTS)).when(to).then(-sd).otherwise(sd).alias("score_diff"),
        pl.when(first | flip).then(1.0).otherwise(down + 1.0).alias("down"),
        pl.min_horizontal(pl.when(first | flip).then(10.0).otherwise(dist - air), ytg).alias("distance"),
        ytg.alias("ytg"),
        pl.when(flip).then(1.0 - home).otherwise(home).alias("home"),
        pl.when(flip).then(def_to).otherwise(pos_to).alias("pos_to"),
        pl.when(flip).then(pos_to).otherwise(def_to).alias("def_to"),
        period.alias("period"),
        f("season").alias("season"),
        flip.alias("flip"),
        ot_over.alias("ot_over"),
        ot_td.alias("ot_td"),
        pl.when(flip).then(~pl.col("_ot_second")).otherwise(pl.col("_ot_second")).alias("second"),
    )


def _derive_air_yac_wpa(plays: pl.DataFrame) -> pl.DataFrame:
    """``plays`` plus ``air_wpa`` and ``yac_wpa`` (Float64; null except on non-sack passes with air yards).

    ``air_wpa`` is the offense's naive WP where the pass arrives (:func:`_catch_state`) minus
    ``wp_before_naive``, and ``yac_wpa = wpa - air_wpa`` with the chained ``wpa``. A completion with no penalty
    and zero yards after the catch is all air: ``air_wpa = wpa``, ``yac_wpa = 0``.
    """
    is_pass = (
        (pl.col("pass_attempt").fill_null(False) == True)  # noqa: E712
        & ~_SACK
        & pl.col("air_yards").is_not_null()
    )
    plays = plays.with_columns(is_pass.alias("_ay"))
    passes = plays.filter(pl.col("_ay") == True)  # noqa: E712
    air_wpa = pl.Series("air_wpa", [], dtype=pl.Float64)
    if passes.height:
        state = _catch_state(passes)
        second = state["second"].to_numpy()
        wp = _naive_wp(state.drop("flip", "ot_over", "ot_td", "second"), second)
        air_wp = np.where(state["flip"].to_numpy(), 1.0 - wp, wp)
        # an overtime turnover on downs ends the possession at the snap's margin
        over = state["ot_over"].to_numpy()
        if over.any():
            n = len(state)
            done = ot_possession_over_wp(
                state["score_diff"].to_numpy(),
                tie_value(None, n=n),
                np.asarray(state["second"].fill_null(False).to_numpy(), dtype=bool),
                ot_forced_two_point(state["season"].to_numpy(), state["period"].to_numpy()),
            )
            air_wp = np.where(over, done, air_wp)
        # an overtime catch in the end zone is a touchdown, valued before its try
        ot_td = state["ot_td"].to_numpy()
        if ot_td.any():
            margin = state["score_diff"].to_numpy()
            scored = ot_touchdown_wp(
                margin,
                tie_value(None, n=len(state)),
                infer_second_possession(state["second"].to_numpy(), margin),
                ot_forced_two_point(state["season"].to_numpy(), state["period"].to_numpy()),
            )
            air_wp = np.where(ot_td, scored, air_wp)
        air_wpa = pl.Series("air_wpa", air_wp) - passes["wp_before_naive"].cast(pl.Float64)
    zero_yac = (
        (pl.col("completion") == True) & (pl.col("penalty_flag") == False) & (pl.col("yards_after_catch") == 0)  # noqa: E712
    ).fill_null(False)
    passes = passes.select("_row", air_wpa.alias("air_wpa")).join(
        plays.select("_row", "wpa", "completion", "penalty_flag", "yards_after_catch"), on="_row", how="left"
    )
    passes = passes.with_columns(pl.when(zero_yac).then(pl.col("wpa")).otherwise(pl.col("air_wpa")).alias("air_wpa"))
    passes = passes.select("_row", "air_wpa", (pl.col("wpa") - pl.col("air_wpa")).alias("yac_wpa"))
    return plays.drop("_ay").join(passes, on="_row", how="left", maintain_order="left")


def _prepare(pbp: pl.DataFrame, fbs: pl.DataFrame) -> pl.DataFrame:
    """Regular-season rows with the chained naive WPA (touchdowns valued before the try, :func:`_touchdown_wpa`),
    the FBS-offense and home flags and the String keys."""
    regular = pbp.filter(
        pl.col("season_type").is_in(["regular", "spring_regular"]) & (pl.col("is_postseason") == False)  # noqa: E712
    )
    if regular.schema["game_id"] != fbs.schema["game_id"]:
        raise ValueError(
            f"game_id dtype {regular.schema['game_id']} does not match the schedule's {fbs.schema['game_id']}"
        )
    regular = _chained_naive_wpa(regular).join(fbs, on="game_id", how="left", maintain_order="left")
    first = ot_first_team(regular.columns)
    second = pl.when((pl.col("period") >= 5) & first.is_not_null()).then(pl.col("start.pos_team.id") != first)
    drive = _int_ids(regular, "drive.id")
    if "fixed_drive" in regular.columns:
        drive = pl.coalesce(_int_ids(regular, "fixed_drive"), drive)
    regular = regular.with_columns(
        second.alias("_ot_second"),
        (
            ((pl.col("pos_team_id") == pl.col("home_id")) & (pl.col("home_fbs") == True))  # noqa: E712
            | ((pl.col("pos_team_id") == pl.col("away_id")) & (pl.col("away_fbs") == True))  # noqa: E712
        )
        .fill_null(False)
        .alias("fbs_offense"),
        ((pl.col("pos_team_id") == pl.col("homeTeamId")) & (pl.col("neutral_site").fill_null(False) == False))  # noqa: E712
        .cast(pl.Float64)
        .alias("home"),
        pl.col("game_id").cast(pl.String).alias("game_key"),
        drive.alias("drive_key"),
    )
    return _touchdown_wpa(regular)


def _plays(season_pbp: pl.DataFrame) -> pl.DataFrame:
    """The season's model plays (FBS offense, scrimmage, not a no-play penalty), each typed and keyed."""
    flag = lambda c: pl.col(c).fill_null(False)  # noqa: E731
    sid = lambda c: pl.col(c).cast(pl.String)  # noqa: E731
    return (
        season_pbp.filter(
            (flag("scrimmage_play") == True) & (flag("penalty_no_play") == False) & (pl.col("fbs_offense") == True)  # noqa: E712
        )
        .with_columns(
            pl.when(_SACK)
            .then(pl.lit("sack"))
            .when(flag("pass_attempt"))
            .then(pl.lit("pass"))
            .when(flag("rush"))
            .then(pl.lit("run"))
            .alias("_play"),
        )
        .filter(pl.col("_play").is_not_null())
        .with_columns(
            sid("passer_player_id").alias("passer_id"),
            pl.when(pl.col("_play") == "pass")
            .then(pl.coalesce(sid("receiver_player_id"), pl.lit(NO_TARGET)))
            .alias("receiver_id"),
            pl.when(pl.col("_play") == "sack")
            .then(sid("passer_player_id"))
            .otherwise(sid("rusher_player_id"))
            .alias("rusher_id"),
            sid("pos_team_id").alias("posteam"),
            sid("def_pos_team_id").alias("defteam"),
            pl.col("EPA").cast(pl.Float64).alias("epa"),
            (pl.col("_play") == "sack").cast(pl.Int64).alias("is_sack"),
        )
    )


def _infer_qbs(plays: pl.DataFrame) -> pl.DataFrame:
    """``qb`` seasons: ``(season, player_id, "QB")`` for each player whose season pass attempts and sacks exceed
    his rushes and targets."""
    rows = pl.concat(
        [
            plays.filter(pl.col("_play").is_in(["pass", "sack"])).select(
                "season", pl.col("passer_id").alias("p"), qb=1
            ),
            plays.filter(pl.col("_play") == "run").select("season", pl.col("rusher_id").alias("p"), qb=-1),
            plays.filter(pl.col("_play") == "pass").select("season", pl.col("receiver_id").alias("p"), qb=-1),
        ]
    )
    return (
        rows.drop_nulls("p")
        .group_by(["season", "p"])
        .agg(pl.col("qb").sum())
        .filter(pl.col("qb") > 0)
        .select("season", pl.col("p").alias("player_id"), pl.lit("QB").alias("position"))
    )


def _model_frames(
    season_pbp: pl.DataFrame, positions: pl.DataFrame, model_set: str
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """The pass and rush model frames of one prepared season (:func:`_prepare`, plus :func:`_derive_air_yac_wpa`
    in ``split``). ``positions`` are the roster's, or in ``qb`` the inferred QBs (others pass as ``REC`` /
    ``RUSH``)."""
    plays = _plays(season_pbp)
    pos = positions.select(pl.col("season").cast(pl.Int64), "player_id", "position")
    for role in ("passer", "receiver", "rusher"):
        plays = plays.join(
            pos.rename({"player_id": f"{role}_id", "position": f"{role}_position"}),
            on=["season", f"{role}_id"],
            how="left",
            maintain_order="left",
        )
    plays = plays.with_columns(
        pl.when(pl.col("receiver_id") == NO_TARGET)
        .then(pl.lit(NO_TARGET))
        .otherwise(pl.col("receiver_position"))
        .alias("receiver_position")
    )
    if model_set == "qb":
        plays = plays.with_columns(
            pl.col("receiver_position").fill_null("REC"), pl.col("rusher_position").fill_null("RUSH")
        )
    rec = pl.col("completion")
    if model_set == "split":
        # R's ifelse(Reception == 1, ...): an unknown completion is NA, which drops the play
        def result(part: str) -> pl.Expr:
            return pl.when(rec.is_null()).then(None).when(rec == True).then(pl.col(part)).otherwise(pl.col("wpa"))  # noqa: E712

        plays = plays.with_columns(
            result("air_wpa").alias("air_wpa_result"),
            result("yac_wpa").alias("yac_wpa_result"),
            # ESPN gives no direction for 99.8% of untargeted interceptions: they fit as their own location
            # rather than drop, so the air model still charges them to the passer
            pl.when(pl.col("receiver_id") == NO_TARGET)
            .then(pl.coalesce(pl.col("pass_direction"), pl.lit(NO_TARGET)))
            .otherwise(pl.col("pass_direction"))
            .alias("pass_location"),
            pl.concat_str([pl.col("posteam"), pl.col("rush_direction").fill_null("NA")], separator="-").alias(
                "team_side_gap"
            ),
        )
        extra: tuple[str, ...] = ("air_wpa_result", "yac_wpa_result", "pass_location")
    else:
        plays = plays.with_columns(pl.col("posteam").alias("team_side_gap"))
        extra = ()
    pass_df = plays.filter(
        (pl.col("_play") == "pass")
        & pl.all_horizontal(
            pl.col(c).is_not_null() for c in ("epa", "wpa", "passer_id", "passer_position", "receiver_position", *extra)
        )
        & (pl.col("passer_position") == "QB")
        & (pl.col("receiver_position") != "QB")
    )
    rush_df = plays.filter(
        pl.col("_play").is_in(["run", "sack"])
        & pl.all_horizontal(pl.col(c).is_not_null() for c in ("epa", "wpa", "rusher_position", "rusher_id"))
    )
    return pass_df, rush_df


def _labels(frames: list[tuple[pl.DataFrame, pl.DataFrame]], war: pl.DataFrame) -> pl.DataFrame:
    """Each rated player's name and team (:func:`labels`) from the frames his WAR was fit on: the first fit's,
    and in ``split`` the QBs' from the pass frame (the last)."""
    out = labels(*frames[0])
    if len(frames) == 1:
        return out
    qbs = war.filter(pl.col("position") == "QB")["player_id"]
    return pl.concat(
        [
            out.filter(~pl.col("player_id").is_in(qbs.implode())),
            labels(*frames[-1]).filter(pl.col("player_id").is_in(qbs.implode())),
        ]
    )


def _supported(season: int, season_pbp: pl.DataFrame) -> tuple[str, str]:
    """The richest model set the season supports, and why it is not richer (empty for ``split``)."""
    if season < _POSITIONS_FROM:
        return "qb", f"rosters carry no positions before {_POSITIONS_FROM}"
    # the split frame keeps a completion only with its air yards and direction (_model_frames)
    comp = season_pbp.filter(
        (pl.col("fbs_offense") == True)  # noqa: E712
        & (pl.col("scrimmage_play").fill_null(False) == True)  # noqa: E712
        & (pl.col("pass_attempt").fill_null(False) == True)  # noqa: E712
        & ~_SACK
        & (pl.col("completion") == True)  # noqa: E712
    ).select(pl.col("air_yards").is_not_null() & pl.col("pass_direction").is_not_null())
    if comp.is_empty() or comp.to_series().mean() < 0.5:
        return "pass", "it has air yards and a pass direction on under half its completions"
    return "split", ""


def _season_war(
    pass_df: pl.DataFrame, rush_df: pl.DataFrame, repl: Replacement | None, spec: PlayerWarSpec
) -> tuple[pl.DataFrame, Replacement]:
    return season_war(pass_df, rush_df, repl, spec, find_replacement=_replacement, fitter=fit_varying_intercepts)


def _resample(pbp: pl.DataFrame, rng: np.random.Generator, spec: PlayerWarSpec) -> pl.DataFrame:
    """Each offense's drives drawn with replacement (nflWAR ``resample_season(drive_level = 1)``)."""
    return resample(pbp, rng, spec)


def _check_inputs(pbp: pl.DataFrame, n_boot: int, model_set: str) -> None:
    """Raise on a bad ``n_boot`` or ``model_set``, missing columns or float ids; warn on few resamples."""
    if n_boot < 0:
        raise ValueError(f"n_boot must be >= 0, got {n_boot}")
    if model_set not in ("auto", *_RANK):
        raise ValueError(f"model_set must be 'auto', 'split', 'pass' or 'qb', got {model_set!r}")
    if 0 < n_boot < 100:
        warnings.warn(
            f"n_boot={n_boot}: the 2.5th and 97.5th percentiles of so few resamples are close to their extremes",
            stacklevel=3,
        )
    missing = set(PBP_COLUMNS) - set(pbp.columns)
    if missing:
        raise ValueError(f"pbp lacks column(s) {sorted(missing)}")
    bad = [c for c in (*_ID_COLUMNS, "game_id") if not (pbp.schema[c].is_integer() or pbp.schema[c] == pl.Null)]
    if bad:
        raise ValueError(f"pbp id column(s) {bad} must be integer (ESPN ids as Int64), not {pbp.schema[bad[0]]}")


def _one_season(
    season_pbp: pl.DataFrame,
    rosters: pl.DataFrame | None,
    model_set: str,
    n_boot: int,
    rng: np.random.Generator,
    season: int,
) -> pl.DataFrame:
    """One regular season's WAR rows, labeled."""
    supported, why = _supported(season, season_pbp)
    if model_set == "auto":
        model_set = supported
        if model_set != "split":
            warnings.warn(f"cfb_player_war: {season} is fit with model_set={model_set!r}: {why}", stacklevel=3)
    elif _RANK[model_set] > _RANK[supported]:
        raise ValueError(f"cfb_player_war: {season} cannot fit model_set={model_set!r}: {why}")
    if model_set == "split":
        season_pbp = _derive_air_yac_wpa(season_pbp)
    if model_set == "qb":
        positions = _infer_qbs(_plays(season_pbp))
    else:
        assert rosters is not None
        positions = rosters
    # split rates receivers from the split fit and QBs from a pass fit of the pass frame (the plays and pools a
    # model_set="pass" run uses): the split air model puts starters below the low-leverage replacement QBs
    fits = (model_set, "pass") if model_set == "split" and _QBS_FROM_PASS_MODEL else (model_set,)
    frames = [_model_frames(season_pbp, positions, ms) for ms in fits]
    specs = []
    for k, (ms, (p, r)) in enumerate(zip(fits, frames, strict=True)):
        if p.is_empty() or r.is_empty():
            raise ValueError(
                f"cfb_player_war: {season} has no {'pass' if p.is_empty() else 'rush'} plays left for the "
                "models; check that the rosters' athlete_id values match the play-by-play's player ids"
            )
        n = pl.concat([p["posteam"], r["posteam"]]).n_unique()
        # the depth comes from the full-season frames and is held for every resample
        depth = _coverage_depth(p, r, ms, n)
        _LOG.info("cfb_player_war: %s %s replacement depth %s (n_teams %s)", season, ms, depth, n)
        specs.append(_spec(ms, n, depth, qbs_only=k > 0))
    n_teams = specs[0].n_teams

    def fit(fs: list[tuple[pl.DataFrame, pl.DataFrame]], held: tuple) -> tuple[pl.DataFrame, tuple]:
        out = [_season_war(p, r, h, sp) for (p, r), h, sp in zip(fs, held, specs, strict=True)]
        war = out[0][0]
        if len(out) > 1:  # the QBs' rows from the pass fit, everyone else's from the split fit
            war = pl.concat(
                [war.filter(pl.col("position") != "QB"), out[1][0].select(war.columns)], how="vertical_relaxed"
            )
        return war, tuple(h for _, h in out)

    war, repl = fit(frames, (None,) * len(fits))
    war, used = with_interval(
        war,
        repl,
        n_boot,
        season,
        specs[0],
        draw=lambda: [_model_frames(bp, positions, ms) for bp in [_resample(season_pbp, rng, specs[0])] for ms in fits],
        fit_season=fit,
    )
    names = (
        season_pbp.filter(pl.col("pos_team").is_not_null())
        .group_by(pl.col("pos_team_id").cast(pl.String).alias("team"))
        .agg(pl.col("pos_team").mode().sort().first().alias("team_name"))
    )
    return (
        war.join(_labels(frames, war), on="player_id", how="left", maintain_order="left")
        .join(names, on="team", how="left", maintain_order="left")
        .with_columns(
            pl.col("player_id").cast(pl.Int64),
            pl.col("team").cast(pl.Int64).alias("team_id"),
            pl.col("team_name").alias("team"),
            pl.lit(season, dtype=pl.Int64).alias("season"),
            pl.lit(used, dtype=pl.Int64).alias("n_boot"),
            pl.lit(model_set).alias("model_set"),
            pl.lit(n_teams, dtype=pl.Int64).alias("n_teams"),
        )
    )


def _season_inputs(
    pbp: pl.DataFrame,
    rosters: pl.DataFrame | None,
    schedule: pl.DataFrame | None,
    model_set: ModelSet,
    seasons: list[int],
) -> tuple[pl.DataFrame, pl.DataFrame | None]:
    """Select FBS games and load positions only for seasons and models that use them."""
    if schedule is None:
        from sportsdataverse.cfb.cfb_loaders import load_cfb_schedule

        schedule = load_cfb_schedule(seasons)
    if rosters is None and seasons[-1] >= _POSITIONS_FROM and model_set != "qb":
        from sportsdataverse.cfb.cfb_loaders import load_cfb_rosters

        rosters = load_cfb_rosters([s for s in seasons if s >= _POSITIONS_FROM])
    if rosters is not None:
        rosters = _positions_frame(rosters)
    return _prepare(pbp, _fbs_flags(schedule)), rosters


def _war_table(results: list[pl.DataFrame], n_boot: int) -> pl.DataFrame:
    """Apply the release schema and sort players, retaining null intervals for point estimates."""
    return (
        pl.concat(results, how="diagonal_relaxed")
        .with_columns(
            pl.lit(None, dtype=pl.Float64).alias(c) for c in ("war_sd", "war_lower", "war_upper") if n_boot == 0
        )
        .select([pl.col(c).cast(t) for c, t in CFB_PLAYER_WAR_SCHEMA.items()])
        .with_columns(pl.col(c).fill_nan(None) for c, t in CFB_PLAYER_WAR_SCHEMA.items() if t == pl.Float64)
        .sort(["season", "war", "player_id"], descending=[False, True, False], nulls_last=True)
    )


@overload
def cfb_player_war(
    pbp: pl.DataFrame,
    rosters: pl.DataFrame | None = ...,
    schedule: pl.DataFrame | None = ...,
    *,
    model_set: ModelSet = ...,
    n_boot: int = ...,
    seed: int = ...,
    return_as_pandas: Literal[False] = ...,
) -> pl.DataFrame: ...
@overload
def cfb_player_war(
    pbp: pl.DataFrame,
    rosters: pl.DataFrame | None = ...,
    schedule: pl.DataFrame | None = ...,
    *,
    model_set: ModelSet = ...,
    n_boot: int = ...,
    seed: int = ...,
    return_as_pandas: Literal[True],
) -> pd.DataFrame: ...
@overload
def cfb_player_war(
    pbp: pl.DataFrame,
    rosters: pl.DataFrame | None = ...,
    schedule: pl.DataFrame | None = ...,
    *,
    model_set: ModelSet = ...,
    n_boot: int = ...,
    seed: int = ...,
    return_as_pandas: bool = ...,
) -> pl.DataFrame | pd.DataFrame: ...
def cfb_player_war(
    pbp: pl.DataFrame,
    rosters: pl.DataFrame | None = None,
    schedule: pl.DataFrame | None = None,
    *,
    model_set: ModelSet = "auto",
    n_boot: int = 0,
    seed: int = 2018,
    return_as_pandas: bool = False,
) -> pl.DataFrame | pd.DataFrame:
    """Offensive player wins above replacement per season for FBS players, by the nflWAR method (naive WPA).

    The nflWAR method (Yurko, Ventura and Horowitz 2019, JQAS 15(3)) as
    :func:`sportsdataverse.nfl.nfl_player_war` implements it, on SDV's ESPN CFB play-by-play: varying-intercept
    models of win probability added fit by REML per season, each player's intercept taken as his WPA per play,
    and the difference from his position's pooled replacement-level intercept summed over his plays. FBS
    offenses only (FCS defenses are opponents), regular season only. WPA is the chained naive WPA (no pregame
    line), with a touchdown valued before its try: the try's WP change goes on no player. Each season's
    replacement depth is the fewest players whose usage reaches the share nflWAR's depth covers in the NFL
    (``REPLACEMENT_SHARE``), logged at INFO. The module docstring of ``sportsdataverse.cfb.cfb_player_war``
    lists every difference from the NFL.

    The model set follows the data each season supports (``model_set``): ``split`` (air and yards-after-catch
    models; 2026 on), ``pass`` (one pass model; 2014 on) and ``qb`` (QBs only;
    2004-2013). ``pass_war``
    is the column to compare across seasons. From 2021 to 2024 ESPN names the target on fewer incompletions
    (68.6-81.9% of attempts carry one, against 87.8-88.9% in 2014-2020), so receivers' WAR there leans on the
    incompletions that do; a pass with no target is charged to its passer alone.

    Args:
        pbp (pl.DataFrame): SDV ESPN CFB play-by-play, as :func:`sportsdataverse.cfb.load_cfb_pbp` returns it
            (the columns in ``PBP_COLUMNS``), in any row order (the chained WPA follows ``game_play_number``
            within a game). Any number of seasons; postseason rows are ignored.
        rosters (pl.DataFrame | None): Season rosters with ``season``, ``athlete_id`` and
            ``position_abbreviation``. Each player-season takes the skill position listed most often. ``None``
            loads :func:`sportsdataverse.cfb.load_cfb_rosters` for the seasons from 2014 in ``pbp``.
        schedule (pl.DataFrame | None): The schedule (``game_id``, ``home_id``, ``away_id``, ``home_division``,
            ``away_division``, ``neutral_site``) for the FBS and neutral-site flags. ``None`` loads
            :func:`sportsdataverse.cfb.load_cfb_schedule` for the seasons in ``pbp``.
        model_set (str): ``auto`` (the default) fits each season with the richest set it supports and warns for
            each season that is not ``split``. ``split``, ``pass`` or ``qb`` fits that set, and raises for a season
            that cannot support it (a lower set is always allowed).
        n_boot (int): Drive-level resamples for the interval columns; 0 (the default) leaves them null. Use 200
            or more for a published interval (under 100 warns). nflWAR's percentile interval: each resample
            re-estimates the shrinkage, so it is wide and need not contain ``war``. A player a resample misses
            scores 0 there.
        seed (int): Seed for the resampling; each season draws from ``(seed, season)``.
        return_as_pandas (bool): Return a pandas DataFrame instead of polars.

    Returns:
        pl.DataFrame | pd.DataFrame: One row per season and rated player, sorted by season and descending ``war``,
        nulls last; columns ``CFB_PLAYER_WAR_SCHEMA``. ``model_set`` and ``n_teams`` (the season's FBS offenses)
        are on every row. ``pass_war`` is the pass model's WAR, except for receivers in ``split``, where it is
        ``air_war + yac_war`` (their ``pass_ipa`` is null); ``air_*`` / ``yac_*`` are null for QBs and outside
        ``split``, and ``pass_*`` / ``air_*`` / ``yac_*`` hold no receiving
        value for a QB-only season's receivers (they are not rated). ``war = pass_war + rush_war``. A WAR column
        is null only when a position has no replacement level (too few players in a part season, or every QB
        at or above 10% of some team's QB plays).

    Raises:
        ValueError: If ``pbp``, ``rosters`` or ``schedule`` lacks a required column; an id is not an integer; or
            ``n_boot`` or ``model_set`` is invalid. Also when a season cannot support an explicit ``model_set``,
            leaves no pass or no rush plays once joined to the rosters, or is too small to fit a model.

    Example:
        One season::

            from sportsdataverse.cfb import cfb_player_war, load_cfb_pbp
            war = cfb_player_war(load_cfb_pbp([2024]))
            war.filter(war["position"] == "QB").head(10)

    See Also:
        * :func:`sportsdataverse.nfl.nfl_player_war` -- the NFL port this mirrors
        * :func:`sportsdataverse.cfb.load_cfb_pbp` -- the play-by-play this reads
        * :func:`sportsdataverse.football.varying_intercepts.fit_varying_intercepts` -- the REML fitter
    """
    _check_inputs(pbp, n_boot, model_set)
    cols = [*PBP_COLUMNS, *(["fixed_drive"] if "fixed_drive" in pbp.columns else [])]
    pbp = pbp.select(cols).with_columns(pl.col("season").cast(pl.Int64)).with_row_index("_row")
    regular = pbp.filter(
        pl.col("season_type").is_in(["regular", "spring_regular"]) & (pl.col("is_postseason") == False)  # noqa: E712
    )
    seasons = sorted(regular["season"].unique().drop_nulls().to_list())
    if not seasons:
        out = _empty()
        return out.to_pandas() if return_as_pandas else out
    prepared, rosters = _season_inputs(pbp, rosters, schedule, model_set, seasons)

    results = []
    for season in seasons:
        season_pbp = prepared.filter(pl.col("season") == season)
        rng = np.random.default_rng([seed, season])  # per season: an interval does not depend on the others passed
        results.append(_one_season(season_pbp, rosters, model_set, n_boot, rng, season))
    out = _war_table(results, n_boot)
    return out.to_pandas() if return_as_pandas else out

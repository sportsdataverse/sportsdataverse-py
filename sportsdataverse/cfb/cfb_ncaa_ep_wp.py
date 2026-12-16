"""Expected points and win probability for the NCAA (stats.ncaa.org) cfbfastR frame.

:func:`add_ep_wp` scores the frame :func:`sportsdataverse.cfb.cfb_ncaa_cfbfastr.to_cfbfastr`
returns with the CFB models the ESPN processor (``cfb_pbp.CFBPlayProcess``) already ships,
unchanged: ``ep_model`` for expected points and ``wp_naive`` (spread-free; stats.ncaa.org
carries no betting line) for win probability, each passed through the same
:func:`~sportsdataverse.cfb.cfb_wp_overtime.adjust_wp` overtime correction the ESPN path
applies. No model is refit here.

The ESPN processor reads a play's end state from ESPN's ``end`` block. The NCAA page has
none, so a play's end state is the next live play's start state in the same game, seen
from this play's offense (negated when the ball changed hands). The ESPN processor's
rules for the rows that have no next snap to read are kept:

* a scoring play is worth the points it put on the board (net, from the offense's view),
  plus 0.92 when the try follows on its own row (``6.92`` for a touchdown, as ESPN's
  separate-try rows are scored); a try starts at 0.92 and ends at the points it made;
* a kickoff starts from the touchback spot (1st and 10 at the 25, the 20 before 2012:
  :func:`~sportsdataverse.cfb.model_vars.cfb_touchback_yardline_expr`);
* overtime has no clock, so an overtime snap is not scored by ``ep_model`` (which would read
  it as the last snap of a half) but by the overtime drive model,
  :func:`~sportsdataverse.cfb.cfb_wp_overtime.ot_drive_ep`: P(touchdown) times 7 plus
  P(field goal) times 3 at the snap's down, distance and yards to goal (4.67 at 1st and 10
  from the 25), as the ESPN processor scores it. A two-point shootout period keeps the try
  values below;
* the last play of a half (and of regulation) ends at 0 expected points, as does an
  overtime possession that does not score; the last play of a completed game ends at win
  probability 1, 0 or 0.5 (a tie) from the final score;
* a try's win probability is the expected board at the ensuing kickoff (0.92 / 0.08 for a
  kick, 0.46 / 0.54 for a two-point try, the ESPN processor's weights), so the
  touchdown's WPA holds the try's expectation and the try's WPA its execution. An
  overtime try has no kickoff after it: it is valued by the overtime rules
  (:func:`~sportsdataverse.cfb.cfb_wp_overtime.ot_touchdown_wp` before it, the finished
  possession after it), and a two-point shootout attempt by the shootout rule
  (:func:`~sportsdataverse.cfb.cfb_wp_overtime.ot_shootout_attempt_wp` /
  :func:`~sportsdataverse.cfb.cfb_wp_overtime.ot_shootout_wp`), as the ESPN processor
  values them;
* timeouts, period markers, a penalty row in front of a try, and a penalty row between a
  score and the ensuing kickoff are dead balls: EPA and WPA 0, carrying the state of the
  play before them.

Timeouts remaining are counted the ESPN processor's way from the "Timeout <team>" rows:
each team holds 3 per half and 1 per overtime window (one per period, or one shared from
the third overtime from 2025, :data:`~sportsdataverse.cfb.model_vars.OT_SHARED_TIMEOUT_FROM`),
an adjacent repeat of the same row is one timeout, and the count never goes below 0. A row
whose team matches neither side ("Timeout Other", a media stoppage) is not charged. Where
a page prints no overtime snaps (the 2024 pages, for one), ``to_cfbfastr`` synthesizes one
row per overtime possession (``ot_synthesized``), scored here as a possession from the 25.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Union

import numpy as np
import polars as pl

from sportsdataverse.cfb.cfb_ncaa_cfbfastr import _TRY_ON_ROW_RE
from sportsdataverse.cfb.cfb_wp_overtime import (
    adjust_wp,
    ot_drive_ep,
    ot_drive_rows,
    ot_forced_two_point,
    ot_possession_over_wp,
    ot_shootout_attempt_wp,
    ot_shootout_wp,
    ot_touchdown_wp,
)
from sportsdataverse.cfb.model_calculators import _booster_for, predict_from_card
from sportsdataverse.cfb.model_cards import card_features
from sportsdataverse.cfb.model_vars import (
    OT_SHARED_TIMEOUT_FROM,
    OT_SHOOTOUT_FROM_PERIOD,
    cfb_touchback_yardline_expr,
    ep_class_to_score_mapping,
    ep_half_feature,
)

if TYPE_CHECKING:
    import pandas as pd

__all__ = ["add_ep_wp"]

#: Rows that are not a snap: no state of their own, EPA/WPA 0. ``Unknown`` is what
#: ``to_cfbfastr`` labels the page's down-and-distance, "Start of OT" and "Change of
#: possession" marker lines (a synthesized overtime possession is scored all the same).
_STOPPAGES = ("Timeout", "End Period", "Unknown")
#: Try play types ``to_cfbfastr`` emits (cfb_pbp's ``_TRY_TYPES`` vocabulary).
_TRY_TYPES = (
    "Extra Point Good",
    "Extra Point Missed",
    "Two-Point Conversion Good",
    "Two-Point Conversion Missed",
    "Two Point Pass",
    "Two Point Rush",
    "Blocked PAT",
    "Defensive 2pt Conversion",
)
_TWO_POINT_TYPES = ("Two-Point Conversion Good", "Two-Point Conversion Missed", "Two Point Pass", "Two Point Rush")
#: Expected points of a try (the ESPN processor's ``EP_start`` on every try row).
_TRY_EP = 0.92
#: P(make) behind the try's expected board: the ESPN processor's kick / two-point weights.
_P_XP, _P_2PT = 0.92, 0.46
#: Overtime possessions start 1st and 10 at the 25.
_OT_YTG = 25
#: Timeouts per team: per half in regulation, per overtime window after.
_TIMEOUTS_HALF, _TIMEOUTS_OT = 3, 1
#: The team a "Timeout <team>, clock 07:35." row names (``timeout_team`` when the parser set it).
_TIMEOUT_TEAM_RE = r"(?i)timeout\s+(?:[#/]?\d{1,2}\s+)?([^,]+?)\s*,\s*clock"

_REQUIRED = (
    "game_id",
    "season",
    "period",
    "clock.minutes",
    "clock.seconds",
    "pos_team",
    "def_pos_team",
    "home",
    "down",
    "distance",
    "yards_to_goal",
    "pos_team_score",
    "def_pos_team_score",
    "play_type",
    "kickoff_play",
)


def _next_live(col: Union[str, pl.Expr], live: pl.Expr) -> pl.Expr:
    """The value on the first live row after this one in the game (null when none).

    The value rides in a struct so a live row's own null is carried as that row's value
    instead of being filled past (dead rows are the null structs the fill skips).
    """
    c = pl.col(col) if isinstance(col, str) else col
    return pl.when(live).then(pl.struct(v=c)).shift(-1).backward_fill().over("game_id").struct.field("v")


def _prev_live(col: Union[str, pl.Expr], live: pl.Expr) -> pl.Expr:
    """The value on the last live row before this one in the game (null when none)."""
    c = pl.col(col) if isinstance(col, str) else col
    return pl.when(live).then(pl.struct(v=c)).shift(1).forward_fill().over("game_id").struct.field("v")


def _squash(s: pl.Expr) -> pl.Expr:
    return s.str.to_uppercase().str.replace_all(r"[^A-Z0-9]", "")


def _timeouts(df: pl.DataFrame, home: pl.Expr) -> tuple[pl.Expr, pl.Expr]:
    """Timeouts the home and away teams hold at each row's start (the ESPN processor's count)."""
    p = pl.col("period")
    text = pl.col("play_text") if "play_text" in df.columns else pl.lit(None, dtype=pl.Utf8)
    named = pl.col("timeout_team") if "timeout_team" in df.columns else pl.lit(None, dtype=pl.Utf8)
    tok = _squash(pl.coalesce(named, text.str.extract(_TIMEOUT_TEAM_RE, 1)))
    # the away team is whichever side the home team is not
    away = (
        pl.when(home == True)
        .then(pl.col("def_pos_team"))
        .when(home == False)
        .then(pl.col("pos_team"))
        .drop_nulls()
        .first()
        .over("game_id")
    )
    h, a = _squash(pl.col("home")), _squash(away)
    # an exact name wins; otherwise a unique prefix ("ARMY" is Army West Point's)
    hit_h = h.str.starts_with(tok) | tok.str.starts_with(h)
    hit_a = a.str.starts_with(tok) | tok.str.starts_with(a)
    side = (
        pl.when(tok.str.len_chars() == 0)
        .then(None)
        .when(tok == h)
        .then(True)
        .when(tok == a)
        .then(False)
        .when((hit_h == True) & (hit_a == False))
        .then(True)
        .when((hit_a == True) & (hit_h == False))
        .then(False)
    )
    repeat = (text == text.shift(1).over("game_id")).fill_null(False)
    charged = (pl.col("play_type") == "Timeout").fill_null(False) & (repeat == False)
    home_used = (charged & (side == True)).fill_null(False).cast(pl.Int64)
    away_used = (charged & (side == False)).fill_null(False).cast(pl.Int64)
    shared_season, shared_period = OT_SHARED_TIMEOUT_FROM
    ot_window = pl.when(pl.col("season") >= shared_season).then(pl.min_horizontal(p, shared_period)).otherwise(p)
    window = pl.when(p <= 2).then(1).when(p <= 4).then(2).otherwise(ot_window)
    allotted = pl.when(p <= 4).then(_TIMEOUTS_HALF).otherwise(_TIMEOUTS_OT)
    home_rem, away_rem = (
        (allotted - (used.cum_sum() - used).over("game_id", window)).clip(lower_bound=0)
        for used in (home_used, away_used)
    )
    return home_rem, away_rem


def _state(df: pl.DataFrame, completed: bool | None = None) -> pl.DataFrame:
    """Add the pre-snap model state (``_``-prefixed) and the live / dead-ball flags."""
    p = pl.col("period")
    home = pl.col("pos_team") == pl.col("home")  # null on a row with no offense

    def by_side(if_home: str, if_away: str) -> pl.Expr:
        # null when the row names no offense: the forward fill then carries the last real score
        return pl.when(home == True).then(pl.col(if_home)).when(home == False).then(pl.col(if_away))

    clock = 60 * pl.col("clock.minutes") + pl.col("clock.seconds")
    row = pl.int_range(pl.len()).over("game_id", "period")
    home_to, away_to = _timeouts(df, home)
    out = df.with_columns(
        _is_home=home,
        _home_after=by_side("pos_team_score", "def_pos_team_score").forward_fill().over("game_id").fill_null(0),
        _away_after=by_side("def_pos_team_score", "pos_team_score").forward_fill().over("game_id").fill_null(0),
    )
    out = out.with_columns(_done=_completion(df, completed, clock).fill_null(False))
    # a period is over when another follows it, or the game is complete
    period_over = (p < p.max().over("game_id")) | pl.col("_done")
    out = out.with_columns(
        # Many pages print the clock only on some snaps: the rest are interpolated by row
        # between the printed ones, a period opening at 15:00 and running down to 0:00 at its
        # end (a game in progress holds its last printed clock). Overtime has no clock (the
        # ESPN processor reads 0 there).
        _clock=pl.when(p >= 5)
        .then(0)
        .otherwise(
            pl.when(row == 0)
            .then(pl.coalesce(clock, pl.lit(900)))
            .when((row == pl.len().over("game_id", "period") - 1) & period_over)
            .then(pl.coalesce(clock, pl.lit(0)))
            .otherwise(clock)
            .cast(pl.Float64)
            .interpolate()
            .forward_fill()
            .over("game_id", "period")
        ),
        _half=pl.when(p <= 2).then(1).when(p <= 4).then(2).otherwise(p),
        _kick=pl.col("kickoff_play").fill_null(False),
        _try=pl.col("play_type").is_in(_TRY_TYPES).fill_null(False),
        _ot=p >= 5,
        _synth=(pl.col("ot_synthesized") if "ot_synthesized" in df.columns else pl.lit(False)).fill_null(False),
        _home_to=home_to,
        _away_to=away_to,
    )
    return _dead_balls(_model_state(out))


def _completion(df: pl.DataFrame, completed: bool | None, clock: pl.Expr) -> pl.Expr:
    """Whether each row's game is over (``_done``).

    The caller's ``completed`` wins; else ``to_cfbfastr``'s ``game_completed`` (an untied score
    and an "End of game" line in the fourth quarter or later), or the last printed clock reads
    0:00 in the fourth quarter or later (that clock's own period) with the score not tied and no
    touchdown waiting on its try (the pages, about 2%, that print no such line, and frames
    without the flag). A row's printed clock is its trailing "clock 0:00" when the text has one,
    else its snap clock; overtime has none (the converter's 0 there, and a timeout's "clock
    15:00", are not the game clock).
    ponytail: an overtime game in progress after an untied possession, or an untimed down owed
    after a defensive foul at 0:00, reads complete; pass completed=False for live games.
    """
    if completed is not None:
        return pl.lit(completed)
    p, pt = pl.col("period"), pl.col("play_type")
    text = pl.col("play_text") if "play_text" in df.columns else pl.lit(None, dtype=pl.Utf8)
    # the ruling only: a review's reprinted "(Original Play: ...)" can carry the overturned clock
    ruled = text.str.replace(r"(?s)\s*(?:The previous play is under|\(Original Play:).*", "")
    trailing = [ruled.str.extract(r"(?i)clock (\d+):(\d+)", g).cast(pl.Int64) for g in (1, 2)]
    printed = pl.when(p <= 4).then(pl.coalesce(60 * trailing[0] + trailing[1], clock))
    total = pl.col("_home_after") + pl.col("_away_after")
    # a penalty-only row between a touchdown and its try leaves the try waiting
    snap = ~pt.is_in([*_STOPPAGES, "Penalty"]).fill_null(False)
    # a try on the touchdown's own row, made (7 or 8 on the board) or not (its text)
    try_on_row = (total - total.shift(1).fill_null(0)).is_in([7, 8]) | text.str.contains(
        f"(?i){_TRY_ON_ROW_RE.pattern}"
    )
    # the last snap a regulation touchdown whose try is not on the page yet (an overtime
    # touchdown that wins it has no try)
    try_due = (
        (p.filter(snap).last() <= 4)
        & pt.filter(snap).last().str.contains("Touchdown")
        & ~try_on_row.fill_null(False).filter(snap).last()
    )
    done = (
        (p.filter(printed.is_not_null()).last() >= 4)
        & (printed.drop_nulls().last() == 0)
        & (pl.col("_home_after").last() != pl.col("_away_after").last())
        & ~try_due.fill_null(False)
    ).over("game_id")
    if "game_completed" in df.columns:
        done = done | (pl.col("game_completed") == True).any().over("game_id")
    return done


def _model_state(out: pl.DataFrame) -> pl.DataFrame:
    """The model inputs: score margin, points on the play, clock features, timeouts, down / distance / spot."""
    p = pl.col("period")
    sign = pl.when(pl.col("_is_home") == True).then(1).when(pl.col("_is_home") == False).then(-1)
    home_before = pl.col("_home_after").shift(1).over("game_id").fill_null(0)
    away_before = pl.col("_away_after").shift(1).over("game_id").fill_null(0)
    # the opening kickoff's kicker receives the second-half kickoff; a kickoff row's pos_team
    # is the receiver (cfbfastR / ESPN convention), so the kicker is its def_pos_team (and,
    # with no opening kickoff on the page, the third quarter's receiver; a first-quarter kickoff
    # after a score is not the opener)
    kick = pl.col("_kick") == True
    opener = pl.coalesce(
        pl.col("def_pos_team").filter(kick & (p == 1) & (home_before + away_before == 0)).first().over("game_id"),
        pl.col("pos_team").filter(kick & (p == 3)).first().over("game_id"),
    )
    tb = cfb_touchback_yardline_expr(pl.col("season").cast(pl.Int64))
    kick_or_synth = (pl.col("_kick") == True) | (pl.col("_synth") == True)
    home_view = pl.col("_is_home") == True
    return out.with_columns(
        _psd=sign * (home_before - away_before),
        _pts=sign * ((pl.col("_home_after") - home_before) - (pl.col("_away_after") - away_before)),
        _final=sign * (pl.col("_home_after").last() - pl.col("_away_after").last()).over("game_id"),
        _tsr=pl.when(p.is_in([1, 3])).then(900 + pl.col("_clock")).when(p <= 4).then(pl.col("_clock")).otherwise(0),
        _adj=pl.when(p == 1)
        .then(2700 + pl.col("_clock"))
        .when(p == 2)
        .then(1800 + pl.col("_clock"))
        .when(p == 3)
        .then(900 + pl.col("_clock"))
        .when(p == 4)
        .then(pl.col("_clock"))
        .otherwise(0),
        _r2h=((p <= 2) & (pl.col("pos_team") == opener)).fill_null(False),
        _to=pl.when(home_view).then(pl.col("_home_to")).otherwise(pl.col("_away_to")),
        _to_def=pl.when(home_view).then(pl.col("_away_to")).otherwise(pl.col("_home_to")),
        # kickoffs score from the touchback spot; a synthesized OT possession from the 25
        _down=pl.when(kick_or_synth).then(1).otherwise(pl.col("down")),
        # the page prints "& goal" as distance 0; the ESPN processor reads it as the yards to go
        _dist=pl.when(kick_or_synth)
        .then(10)
        .when(pl.col("distance") <= 0)
        .then(pl.col("yards_to_goal"))
        .otherwise(pl.col("distance")),
        _ytg=pl.when(kick)
        .then(tb)
        .when(pl.col("_synth") == True)
        .then(pl.coalesce(pl.col("yards_to_goal"), pl.lit(_OT_YTG)))
        .otherwise(pl.col("yards_to_goal")),
    )


def _dead_balls(out: pl.DataFrame) -> pl.DataFrame:
    """``_live``: a snap with a usable state, not a stoppage, a flag in front of a try or a flag between a score and the kickoff."""
    pt = pl.col("play_type")
    stop = pt.is_in(_STOPPAGES).fill_null(False) & (pl.col("_synth") == False)
    pen = (pt == "Penalty").fill_null(False)
    anchor = (stop == False) & (pen == False)
    next_anchor_try = pl.when(anchor).then(pl.col("_try")).shift(-1).backward_fill().over("game_id")
    next_anchor_kick = pl.when(anchor).then(pl.col("_kick")).shift(-1).backward_fill().over("game_id")
    prev_anchor_scored = (
        pl.when(anchor).then(pl.col("_try") | (pl.col("_pts") != 0)).shift(1).forward_fill().over("game_id")
    )
    dead = (
        stop | (pen & next_anchor_try.fill_null(False)) | (pen & next_anchor_kick & prev_anchor_scored).fill_null(False)
    )
    has_state = pl.all_horizontal(
        pl.col(c).is_not_null() for c in ("pos_team", "_is_home", "_down", "_dist", "_ytg", "_clock", "_psd")
    )
    return out.with_columns(_live=(dead == False) & has_state)


def _ep(features: pl.DataFrame) -> np.ndarray:
    """Expected points from ``ep_model`` (class probabilities times their point values)."""
    probs = np.asarray(predict_from_card(features, "ep_model", _booster_for("ep_model")))
    probs = probs.reshape(len(features), -1)
    scores = np.array([ep_class_to_score_mapping[i] for i in range(probs.shape[1])], dtype=float)
    return probs @ scores


def _ep_features(df: pl.DataFrame) -> pl.DataFrame:
    return df.select(
        pl.col("_tsr").cast(pl.Float64).alias("TimeSecsRem"),
        pl.col("_ytg").cast(pl.Float64).alias("yards_to_goal"),
        pl.col("_dist").cast(pl.Float64).alias("distance"),
        *[(pl.col("_down") == d).cast(pl.Float64).alias(f"down_{d}") for d in (1, 2, 3, 4)],
        pl.col("_psd").cast(pl.Float64).alias("pos_score_diff_start"),
        # always built; predict_from_card reads it only when the card lists it (cfbfastR-cfb-data ACC-2026-0311)
        (pl.col("period") >= 3).cast(pl.Float64).alias(ep_half_feature),
    )


def _wp_features(df: pl.DataFrame, psd: pl.Expr, ep: pl.Expr) -> pl.DataFrame:
    """The ``wp_naive`` feature frame, with the score margin and EP the caller supplies."""
    return df.select(
        pl.col("_r2h").cast(pl.Float64).alias("pos_team_receives_2H_kickoff"),
        pl.col("_tsr").cast(pl.Float64).alias("TimeSecsRem"),
        pl.col("_adj").cast(pl.Float64).alias("adj_TimeSecsRem"),
        ((psd + ep) / (pl.col("_adj") + 1)).cast(pl.Float64).alias("ExpScoreDiff_Time_Ratio"),
        psd.cast(pl.Float64).alias("pos_score_diff_start"),
        pl.col("_down").cast(pl.Float64).alias("down"),
        pl.col("_dist").cast(pl.Float64).alias("distance"),
        pl.col("_ytg").cast(pl.Float64).alias("yards_to_goal"),
        pl.col("_is_home").cast(pl.Float64).alias("is_home"),
        pl.col("_to").cast(pl.Float64).alias("pos_team_timeouts_rem_before"),
        pl.col("_to_def").cast(pl.Float64).alias("def_pos_team_timeouts_rem_before"),
        pl.col("period").cast(pl.Float64).alias("period"),
    ).select(card_features("wp_naive"))


def _wp(features: pl.DataFrame, second: np.ndarray, forced: np.ndarray) -> np.ndarray:
    """``wp_naive`` through the ESPN path's overtime correction."""
    raw = predict_from_card(features, "wp_naive", _booster_for("wp_naive"))
    return adjust_wp(raw, features, second=second, forced=forced)


def _ot_try_wp(s: pl.DataFrame, live: pl.Expr, second: np.ndarray, forced: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """Overtime tries, valued by the overtime rules as the ESPN processor values them: ``(before, after)``.

    No kickoff follows an overtime try, so the regulation board does not apply, and reading the
    next row's WP put a two-point shootout's swings one attempt late. A two-point shootout
    attempt (:data:`~sportsdataverse.cfb.model_vars.OT_SHOOTOUT_FROM_PERIOD`) is one attempt
    each: the first of the period hands the other team one attempt of its own, the second ends
    the period (the attempt's place in the period comes from the row order, and a second
    attempt filed under the first team is the other team's, as the ESPN processor reads it). A
    touchdown's try in a possession period starts where the touchdown left it
    (:func:`~sportsdataverse.cfb.cfb_wp_overtime.ot_touchdown_wp` at the margin before the six)
    and ends a finished possession. NaN on every other row.
    """
    shootout_from = pl.lit(None, dtype=pl.Int64)
    for first_season, first_period in OT_SHOOTOUT_FROM_PERIOD:
        shootout_from = pl.when(pl.col("season") >= first_season).then(first_period).otherwise(shootout_from)
    ot_try = ((pl.col("_ot") == True) & (pl.col("_try") == True) & live).fill_null(False)
    shoot = (ot_try & (pl.col("period") >= shootout_from)).fill_null(False)
    f = s.select(
        ot_try.alias("ot_try"),
        shoot.alias("shoot"),
        pl.col("_psd").cast(pl.Float64).alias("m0"),
        (pl.col("_psd") + pl.col("_pts")).cast(pl.Float64).alias("m1"),
        (shoot & (shoot.cast(pl.Int32).cum_sum().over("game_id", "period") >= 2)).alias("so_second"),
        pl.col("pos_team").filter(shoot).first().over("game_id", "period").alias("so_first"),
        pl.col("pos_team"),
    ).with_columns(
        so_flip=((pl.col("so_second") == True) & (pl.col("pos_team") == pl.col("so_first"))).fill_null(False)
    )
    half = np.full(f.height, 0.5)  # the spread-free tie value
    m0, m1 = f["m0"].fill_null(np.nan).to_numpy(), f["m1"].fill_null(np.nan).to_numpy()
    so_second, so_flip = f["so_second"].to_numpy(), f["so_flip"].to_numpy()
    sign = np.where(so_flip, -1.0, 1.0)
    so_b = ot_shootout_attempt_wp(sign * m0, half, so_second)
    so_a = ot_shootout_wp(sign * m1, half, so_second)
    so_b, so_a = (
        np.where(so_flip, 1.0 - so_b, so_b),
        np.where(so_flip, 1.0 - so_a, so_a),
    )
    sec = np.nan_to_num(second, nan=0.0) > 0
    td_b = ot_touchdown_wp(m0 - 6, half, sec, forced)
    td_a = ot_possession_over_wp(m1, half, sec, forced)
    shoot_np, ot_np = f["shoot"].to_numpy(), f["ot_try"].to_numpy()
    before = np.where(shoot_np, so_b, np.where(ot_np, td_b, np.nan))
    after = np.where(shoot_np, so_a, np.where(ot_np, td_a, np.nan))
    return before, after


def add_ep_wp(
    df: Union[pl.DataFrame, "pd.DataFrame"],
    *,
    completed: bool | None = None,
    return_as_pandas: bool = False,
) -> Union[pl.DataFrame, "pd.DataFrame"]:
    """Add expected points and win probability to the NCAA cfbfastR play frame.

    Scores :func:`~sportsdataverse.cfb.cfb_ncaa_cfbfastr.to_cfbfastr` output with the
    bundled CFB ``ep_model`` and the spread-free ``wp_naive`` booster (stats.ncaa.org has no
    betting line), unchanged, through the same overtime correction the ESPN processor
    applies (:func:`~sportsdataverse.cfb.cfb_wp_overtime.adjust_wp`). A play's end state is
    the next live play's start state in the same game; scoring plays, tries, kickoffs, the
    end of a half and the end of the game follow the ESPN processor's rules (module
    docstring). Rows keep their order; several games may be passed at once.

    **Timeouts.** stats.ncaa.org publishes no timeouts-remaining, so they are counted from the
    "Timeout <team>" rows the way the ESPN processor counts ESPN's: 3 per team per half and 1
    per overtime window (:data:`~sportsdataverse.cfb.model_vars.OT_SHARED_TIMEOUT_FROM`), an
    adjacent repeat of the same row counted once, never below 0. The team comes from
    ``timeout_team`` when the frame has it, else from ``play_text``; a row naming neither
    team ("Timeout Other") is not charged.

    Args:
        df (pl.DataFrame | pd.DataFrame): ``to_cfbfastr`` output for one or more games, in
            game order. Needs ``game_id``, ``season``, ``period``, ``clock.minutes``,
            ``clock.seconds``, ``pos_team``, ``def_pos_team``, ``home``, ``down``,
            ``distance``, ``yards_to_goal``, ``pos_team_score``, ``def_pos_team_score``
            (both after the play), ``play_type`` and ``kickoff_play``; ``ot_synthesized``,
            ``game_completed``, ``timeout_team`` and ``play_text`` are read when present.
        completed (bool | None): Whether every game in ``df`` is over. ``None`` (the
            default) decides per game: over when ``game_completed`` is set (see
            ``to_cfbfastr``), or, with the score not tied, the last printed clock reads 0:00 in
            the fourth quarter or later and no touchdown waits on its try. A game still in
            overtime, or owed an untimed down at 0:00, can read over: pass ``False`` while it
            is live. A completed game's last play settles on the final score; in a game in
            progress an unresolved transition (no later live play yet) leaves ``ep_after`` /
            ``wp_after`` (and EPA / WPA) null, though a scoring play keeps its points and an
            overtime try its overtime value, and the latest clock stays where it stood.
        return_as_pandas (bool): Return a pandas DataFrame instead of polars.

    Returns:
        ``df`` with these columns added (named as the cfbfastR / ESPN-path release names
        them; the WP columns are the ESPN processor's ``*_naive`` quantities). A row with no
        usable state (no offense, or no down / distance / yards to goal) carries the play
        before it with EPA and WPA 0; an empty frame returns with the columns added and zero
        rows.

    Raises:
        ValueError: When a required column is missing; every missing one is named.

    See Also:
        * :func:`sportsdataverse.cfb.cfb_pbp.CFBPlayProcess` -- the ESPN processor these
          rules mirror
        * `cfbfastR <https://cfbfastR.sportsdataverse.org/>`_ -- the R package whose column
          names the frame uses

    Example:
        Quick start::

            from sportsdataverse.cfb import add_ep_wp, parse_cfb_ncaa_pbp, to_cfbfastr
            pbp = parse_cfb_ncaa_pbp(open("play_by_play_5362431.html").read(), contest_id=5362431)
            plays = add_ep_wp(to_cfbfastr(pbp, season=2024))
            print(plays.select("play_type", "ep_before", "EPA", "wp_before", "wpa").head())

        Offense EPA per play::

            import polars as pl
            plays.group_by("pos_team").agg(pl.col("EPA").mean())
    """
    if not isinstance(df, pl.DataFrame):
        df = pl.from_pandas(df)
    missing = [c for c in _REQUIRED if c not in df.columns]
    if missing:
        raise ValueError(f"add_ep_wp needs column(s) not present: {', '.join(missing)}")
    s = _finish(_score_wp(_score_ep(_state(df, completed))))
    out = df.drop([c for c in _ADDED if c in df.columns]).hstack(s.select(pl.col(_ADDED).cast(pl.Float64)))
    return out.to_pandas() if return_as_pandas else out


_LIVE = pl.col("_live")
_ADDED = (
    "ep_before",
    "ep_after",
    "EPA",
    "wp_before",
    "wp_after",
    "wpa",
    "def_wp_before",
    "def_wp_after",
    "home_wp_before",
    "away_wp_before",
    "home_wp_after",
    "away_wp_after",
)


def _same_team() -> pl.Expr:
    """The next live play has this play's offense (true when there is none)."""
    return (pl.col("pos_team") == _next_live("pos_team", _LIVE)).fill_null(True)


def _game_over() -> pl.Expr:
    """The game's latest play: settled on the final score once the game is complete, unknown before."""
    return _next_live("_half", _LIVE).is_null()


def _score_ep(s: pl.DataFrame) -> pl.DataFrame:
    """``_ep_b`` / ``_ep_a``: expected points at the snap and after the play."""
    live = _LIVE
    flip = pl.when(_same_team() == True).then(1.0).otherwise(-1.0)
    is_try = pl.col("_try") == True
    ep_start = _ep(_ep_features(s)) if s.height else np.empty(0)
    # an overtime snap has no clock for the EP model: the overtime drive model values the possession
    ot_ep = ot_drive_ep(*(s[c].cast(pl.Float64).to_numpy() for c in ("_ytg", "_down", "_dist")))
    s = s.with_columns(
        _ep_b=pl.when(is_try)
        .then(pl.lit(_TRY_EP))
        .when(ot_drive_rows(pl.col("period"), pl.col("season")))
        .then(pl.Series(ot_ep, dtype=pl.Float64))
        .otherwise(pl.Series(ep_start, dtype=pl.Float64))
    )
    nxt_try = _next_live("_try", live).fill_null(False)
    try_adj = pl.when(nxt_try == True).then(_TRY_EP * flip).otherwise(0.0)
    scored = pl.col("_pts") != 0
    ep_after = (
        pl.when(is_try)
        .then(pl.col("_pts").cast(pl.Float64))
        .when(scored)
        .then(pl.col("_pts") + try_adj)
        .when(pl.col("_synth") == True)
        .then(0.0)
        .when(_game_over())
        .then(pl.when(pl.col("_done") == True).then(0.0))
        # end of a half, of regulation, or of an overtime period / possession
        .when((_next_live("_half", live) != pl.col("_half")) | ((pl.col("_ot") == True) & (_same_team() == False)))
        .then(0.0)
        .otherwise(flip * _next_live("_ep_b", live))
    )
    return s.with_columns(_ep_a=ep_after)


def _score_wp(s: pl.DataFrame) -> pl.DataFrame:
    """``_wp_b`` / ``_wp_a``: win probability at the snap and after the play."""
    live, same_team, is_try = _LIVE, _same_team(), pl.col("_try") == True
    ot = pl.col("_ot") == True
    ot_first = pl.col("pos_team").filter(ot & live).first().over("game_id", "period")
    second = s.select(pl.when(ot).then((pl.col("pos_team") != ot_first).cast(pl.Float64)).otherwise(None)).to_series()
    second_np = second.fill_null(np.nan).to_numpy()
    forced = ot_forced_two_point(
        s["season"].cast(pl.Float64).fill_null(np.nan).to_numpy(),
        s["period"].cast(pl.Float64).to_numpy(),
    )
    wp_start = _wp(_wp_features(s, pl.col("_psd"), pl.col("_ep_b")), second_np, forced) if s.height else np.empty(0)
    ot_b, ot_a = _ot_try_wp(s, live, second_np, forced) if s.height else (np.empty(0), np.empty(0))
    s = s.with_columns(
        _wp_raw=pl.Series(wp_start, dtype=pl.Float64),
        _ot_b=pl.Series(ot_b, dtype=pl.Float64).fill_nan(None),
        _ot_a=pl.Series(ot_a, dtype=pl.Float64).fill_nan(None),
    )
    s = s.with_columns(_board=pl.Series(_try_board(s), dtype=pl.Float64).fill_nan(None))
    final = pl.when(pl.col("_final") > 0).then(1.0).when(pl.col("_final") < 0).then(0.0).otherwise(0.5)

    def _wp_after(before: str) -> pl.Expr:
        nxt_wp = _next_live(before, live)
        over = _game_over()
        # a finished game settles on its final score, even on an overtime try
        return (
            pl.when(over & (pl.col("_done") == True))
            .then(final)
            .otherwise(
                pl.coalesce(
                    pl.col("_ot_a"),
                    pl.when(~over).then(pl.when(same_team == True).then(nxt_wp).otherwise(1 - nxt_wp)),
                )
            )
        )

    # a regulation try with no kickoff after it (the end of a half) takes its result, so the
    # touchdown in front of it is valued after the try (two passes: a try reads the row after it)
    return (
        s.with_columns(_wp_b0=pl.coalesce(pl.col("_ot_b"), pl.col("_board"), pl.col("_wp_raw")))
        .with_columns(_wp_a0=_wp_after("_wp_b0"))
        .with_columns(
            _wp_b=pl.when(is_try & pl.col("_board").is_null() & pl.col("_ot_b").is_null())
            # a try with nothing after it yet (a game in progress) keeps its own state's WP
            .then(pl.coalesce(pl.col("_wp_a0"), pl.col("_wp_b0")))
            .otherwise(pl.col("_wp_b0"))
        )
        .with_columns(_wp_a=_wp_after("_wp_b"))
    )


def _try_board(s: pl.DataFrame) -> np.ndarray:
    """A try's board: the ensuing kickoff valued at each try result, weighted by the make rate (NaN elsewhere)."""
    live = _LIVE
    kick_next = (_next_live("_kick", live) & (_next_live("_half", live) == pl.col("_half"))).fill_null(False)
    s = s.with_columns(_board_rows=(pl.col("_try") == True) & kick_next & live)
    board = np.full(s.height, np.nan)
    rows = s["_board_rows"].to_numpy()
    if not rows.any():
        return board
    nxt = s.with_columns(
        *[_next_live(c, live).alias(c) for c in ("_r2h", "_tsr", "_adj", "_down", "_dist", "_ytg", "_is_home")],
        _to=_next_live("_to", live),
        _to_def=_next_live("_to_def", live),
        period=_next_live("period", live),
        _k_same=_same_team(),
    ).filter(pl.col("_board_rows") == True)
    k_sign = pl.when(pl.col("_k_same") == True).then(1.0).otherwise(-1.0)

    def _w(pts: float) -> np.ndarray:
        # the kickoff's offense, with the try team's lead after making ``pts``; EP depends
        # on the margin too, so it is re-scored at the hypothetical score
        k = nxt.with_columns(_psd=k_sign * (pl.col("_psd") + pts))
        k = k.with_columns(_k_ep=pl.Series(_ep(_ep_features(k)), dtype=pl.Float64))
        w = _wp(_wp_features(k, pl.col("_psd"), pl.col("_k_ep")), np.full(k.height, np.nan), np.zeros(k.height))
        return np.where(k["_k_same"].to_numpy(), w, 1.0 - w)

    two = nxt["play_type"].is_in(_TWO_POINT_TYPES).to_numpy()
    w0 = _w(0.0)
    board[rows] = np.where(two, _P_2PT * _w(2.0) + (1 - _P_2PT) * w0, _P_XP * _w(1.0) + (1 - _P_XP) * w0)
    return board


def _finish(s: pl.DataFrame) -> pl.DataFrame:
    """The output columns: dead balls carry the play before them (the one after, at the start of a game)."""
    live = _LIVE

    def _carry(after: str, before: str, complement: bool) -> pl.Expr:
        prev_same = (pl.col("pos_team") == _prev_live("pos_team", live)).fill_null(True)
        nxt_same = (pl.col("pos_team") == _next_live("pos_team", live)).fill_null(True)
        prev, nx = _prev_live(after, live), _next_live(before, live)
        if complement:
            prev = pl.when(prev_same == True).then(prev).otherwise(1 - prev)
            nx = pl.when(nxt_same == True).then(nx).otherwise(1 - nx)
        else:
            prev = pl.when(prev_same == True).then(prev).otherwise(-prev)
            nx = pl.when(nxt_same == True).then(nx).otherwise(-nx)
        return pl.coalesce(prev, nx)

    ep_carry, wp_carry = _carry("_ep_a", "_ep_b", False), _carry("_wp_a", "_wp_b", True)
    # whose view a row's WP is in: its offense's, or (no offense) the play it carries
    view_home = pl.coalesce(pl.col("_is_home"), _prev_live("_is_home", live), _next_live("_is_home", live)) == True
    return s.with_columns(
        ep_before=pl.when(live).then(pl.col("_ep_b")).otherwise(ep_carry),
        ep_after=pl.when(live).then(pl.col("_ep_a")).otherwise(ep_carry),
        wp_before=pl.when(live).then(pl.col("_wp_b")).otherwise(wp_carry),
        wp_after=pl.when(live).then(pl.col("_wp_a")).otherwise(wp_carry),
    ).with_columns(
        # 0 on a dead ball, even one carrying a play still in progress (a null after-state)
        EPA=pl.when(live).then(pl.col("ep_after") - pl.col("ep_before")).otherwise(0.0),
        wpa=pl.when(live).then(pl.col("wp_after") - pl.col("wp_before")).otherwise(0.0),
        def_wp_before=1 - pl.col("wp_before"),
        def_wp_after=1 - pl.col("wp_after"),
        home_wp_before=pl.when(view_home).then(pl.col("wp_before")).otherwise(1 - pl.col("wp_before")),
        away_wp_before=pl.when(view_home).then(1 - pl.col("wp_before")).otherwise(pl.col("wp_before")),
        home_wp_after=pl.when(view_home).then(pl.col("wp_after")).otherwise(1 - pl.col("wp_after")),
        away_wp_after=pl.when(view_home).then(1 - pl.col("wp_after")).otherwise(pl.col("wp_after")),
    )

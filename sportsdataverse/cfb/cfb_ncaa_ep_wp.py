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
* the last play of a half (and of regulation) ends at 0 expected points; the last play of
  the game ends at win probability 1 or 0 from the final score;
* a try's win probability is the expected board at the ensuing kickoff (0.92 / 0.08 for a
  kick, 0.46 / 0.54 for a two-point try, the ESPN processor's weights), so the
  touchdown's WPA holds the try's expectation and the try's WPA its execution;
* timeouts, period markers, a penalty row in front of a try, and a penalty row between a
  score and the ensuing kickoff are dead balls: EPA and WPA 0, carrying the state of the
  play before them.

stats.ncaa.org publishes no timeouts-remaining. Both teams are imputed 3 per half (reset at
halftime, never decremented) and 1 in each overtime period: the ESPN path allots one per
overtime window (one per period, or one shared from the third overtime from 2025,
:data:`~sportsdataverse.cfb.model_vars.OT_SHARED_TIMEOUT_FROM`), and a count that is never
decremented is 1 either way. NCAA also publishes no overtime snaps: ``to_cfbfastr``
synthesizes one row per overtime possession (``ot_synthesized``), scored here as a
possession from the 25.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Union

import numpy as np
import polars as pl

from sportsdataverse.cfb.cfb_wp_overtime import adjust_wp, ot_forced_two_point
from sportsdataverse.cfb.model_calculators import _booster_for, predict_from_card
from sportsdataverse.cfb.model_cards import card_features
from sportsdataverse.cfb.model_vars import ep_class_to_score_mapping, cfb_touchback_yardline_expr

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
#: Imputed timeouts: per team per half in regulation, per overtime period after.
_TIMEOUTS_HALF, _TIMEOUTS_OT = 3, 1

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
    """The value on the first live row after this one in the game (null when none)."""
    c = pl.col(col) if isinstance(col, str) else col
    return pl.when(live).then(c).shift(-1).backward_fill().over("game_id")


def _prev_live(col: Union[str, pl.Expr], live: pl.Expr) -> pl.Expr:
    """The value on the last live row before this one in the game (null when none)."""
    c = pl.col(col) if isinstance(col, str) else col
    return pl.when(live).then(c).shift(1).forward_fill().over("game_id")


def _state(df: pl.DataFrame) -> pl.DataFrame:
    """Add the pre-snap model state (``_``-prefixed) and the live / dead-ball flags."""
    pt = pl.col("play_type")
    p = pl.col("period")
    home = pl.col("pos_team") == pl.col("home")
    # running score after each row, by side; the row's start score is the row before's
    home_after = pl.when(home).then(pl.col("pos_team_score")).otherwise(pl.col("def_pos_team_score"))
    away_after = pl.when(home).then(pl.col("def_pos_team_score")).otherwise(pl.col("pos_team_score"))
    clock = 60 * pl.col("clock.minutes") + pl.col("clock.seconds")
    out = df.with_columns(
        _is_home=home,
        _home_after=home_after.forward_fill().over("game_id").fill_null(0),
        _away_after=away_after.forward_fill().over("game_id").fill_null(0),
        # Many pages print the clock only on some snaps: the rest are interpolated by row
        # between the printed ones, a period opening at 15:00 and its tail holding the last
        # printed clock. Overtime has no clock (the ESPN processor reads 0 there).
        _clock=pl.when(p >= 5)
        .then(0)
        .otherwise(
            pl.when(pl.int_range(pl.len()).over("game_id", "period") == 0)
            .then(pl.coalesce(clock, pl.lit(900)))
            .otherwise(clock)
            .cast(pl.Float64)
            .interpolate()
            .forward_fill()
            .over("game_id", "period")
        ),
        _half=pl.when(p <= 2).then(1).when(p <= 4).then(2).otherwise(p),
        _kick=pl.col("kickoff_play").fill_null(False),
        _try=pt.is_in(_TRY_TYPES).fill_null(False),
        _ot=p >= 5,
        _synth=(pl.col("ot_synthesized") if "ot_synthesized" in df.columns else pl.lit(False)).fill_null(False),
    )
    sign = pl.when(pl.col("_is_home")).then(1).otherwise(-1)
    home_before = pl.col("_home_after").shift(1).over("game_id").fill_null(0)
    away_before = pl.col("_away_after").shift(1).over("game_id").fill_null(0)
    # the opening kickoff's kicker receives the second-half kickoff; a kickoff row's pos_team
    # is the receiver (cfbfastR / ESPN convention), so the kicker is its def_pos_team
    opener = pl.col("def_pos_team").filter(pl.col("_kick") & (p == 1)).first().over("game_id")
    tb = cfb_touchback_yardline_expr(pl.col("season").cast(pl.Int64))
    out = out.with_columns(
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
        _to=pl.when(p <= 4).then(_TIMEOUTS_HALF).otherwise(_TIMEOUTS_OT),
        # kickoffs score from the touchback spot; a synthesized OT possession from the 25
        _down=pl.when(pl.col("_kick") | pl.col("_synth")).then(1).otherwise(pl.col("down")),
        # the page prints "& goal" as distance 0; the ESPN processor reads it as the yards to go
        _dist=pl.when(pl.col("_kick") | pl.col("_synth"))
        .then(10)
        .when(pl.col("distance") <= 0)
        .then(pl.col("yards_to_goal"))
        .otherwise(pl.col("distance")),
        _ytg=pl.when(pl.col("_kick"))
        .then(tb)
        .when(pl.col("_synth"))
        .then(pl.coalesce(pl.col("yards_to_goal"), pl.lit(_OT_YTG)))
        .otherwise(pl.col("yards_to_goal")),
    )
    # dead balls: stoppages, a flag in front of a try, a flag between a score and the kickoff
    stop = pt.is_in(_STOPPAGES).fill_null(False) & ~pl.col("_synth")
    pen = (pt == "Penalty").fill_null(False)
    anchor = ~stop & ~pen
    next_anchor_try = pl.when(anchor).then(pl.col("_try")).shift(-1).backward_fill().over("game_id")
    next_anchor_kick = pl.when(anchor).then(pl.col("_kick")).shift(-1).backward_fill().over("game_id")
    prev_anchor_scored = (
        pl.when(anchor).then(pl.col("_try") | (pl.col("_pts") != 0)).shift(1).forward_fill().over("game_id")
    )
    dead = (
        stop | (pen & next_anchor_try.fill_null(False)) | (pen & next_anchor_kick & prev_anchor_scored).fill_null(False)
    )
    has_state = pl.all_horizontal(
        pl.col(c).is_not_null() for c in ("pos_team", "_down", "_dist", "_ytg", "_clock", "_psd")
    )
    return out.with_columns(_live=~dead & has_state)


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
        pl.col("_to").cast(pl.Float64).alias("def_pos_team_timeouts_rem_before"),
        pl.col("period").cast(pl.Float64).alias("period"),
    ).select(card_features("wp_naive"))


def _wp(features: pl.DataFrame, second: np.ndarray, forced: np.ndarray) -> np.ndarray:
    """``wp_naive`` through the ESPN path's overtime correction."""
    raw = predict_from_card(features, "wp_naive", _booster_for("wp_naive"))
    return adjust_wp(raw, features, second=second, forced=forced)


def add_ep_wp(
    df: Union[pl.DataFrame, "pd.DataFrame"], *, return_as_pandas: bool = False
) -> Union[pl.DataFrame, "pd.DataFrame"]:
    """Add expected points and win probability to the NCAA cfbfastR play frame.

    Scores :func:`~sportsdataverse.cfb.cfb_ncaa_cfbfastr.to_cfbfastr` output with the
    bundled CFB ``ep_model`` and the spread-free ``wp_naive`` booster (stats.ncaa.org has no
    betting line), unchanged, through the same overtime correction the ESPN processor
    applies (:func:`~sportsdataverse.cfb.cfb_wp_overtime.adjust_wp`). A play's end state is
    the next live play's start state in the same game; scoring plays, tries, kickoffs, the
    end of a half and the end of the game follow the ESPN processor's rules (module
    docstring). Rows keep their order; several games may be passed at once.

    **Imputed timeouts.** stats.ncaa.org publishes no timeouts-remaining, so both teams
    hold 3 in each half of regulation (reset at halftime, never decremented) and 1 in every
    overtime period, the ESPN path's overtime allotment
    (:data:`~sportsdataverse.cfb.model_vars.OT_SHARED_TIMEOUT_FROM` changes only how a
    spent overtime timeout carries, and none is ever spent here).

    Args:
        df: ``to_cfbfastr`` output for one or more games (polars or pandas), in game order.
            Needs ``game_id``, ``season``, ``period``, ``clock.minutes``,
            ``clock.seconds``, ``pos_team``, ``def_pos_team``, ``home``, ``down``,
            ``distance``, ``yards_to_goal``, ``pos_team_score``, ``def_pos_team_score``
            (both after the play), ``play_type`` and ``kickoff_play``; ``ot_synthesized``
            is read when present.
        return_as_pandas: Return a pandas DataFrame instead of polars.

    Returns:
        ``df`` with these columns added (named as the cfbfastR / ESPN-path release names
        them; the WP columns are the ESPN processor's ``*_naive`` quantities). A row with no
        usable state (no offense, or no down / distance / yards to goal) carries the play
        before it with EPA and WPA 0; an empty frame returns with the columns added and zero
        rows.

        | col_name | type | description |
        |---|---|---|
        | ep_before | Float64 | Expected points of the offense at the snap (kickoff: from the touchback spot; try: 0.92). |
        | ep_after | Float64 | Expected points of the same offense after the play: the next live play's EP (negated on a change of possession), the points scored on a scoring play or try, 0 at the end of a half. |
        | EPA | Float64 | ``ep_after - ep_before``; 0 on a timeout, period marker or other dead ball. |
        | wp_before | Float64 | Offense win probability at the snap (``wp_naive``; timeouts imputed at 3 per team per half, 1 per overtime period, never decremented; a try: the expected board at the ensuing kickoff). |
        | wp_after | Float64 | Offense win probability after the play (next live play's WP from this offense's view; 1 or 0 on the game's last play). |
        | wpa | Float64 | ``wp_after - wp_before``. |
        | def_wp_before | Float64 | ``1 - wp_before``. |
        | def_wp_after | Float64 | ``1 - wp_after``. |
        | home_wp_before | Float64 | Home team win probability at the snap. |
        | away_wp_before | Float64 | Away team win probability at the snap. |
        | home_wp_after | Float64 | Home team win probability after the play. |
        | away_wp_after | Float64 | Away team win probability after the play. |

    Raises:
        ValueError: When a required column is missing; every missing one is named.

    Example:
        Quick start::

            from sportsdataverse.cfb import add_ep_wp, parse_cfb_ncaa_pbp, to_cfbfastr
            pbp = parse_cfb_ncaa_pbp(open("play_by_play_5362431.html").read(), contest_id=5362431)
            plays = add_ep_wp(to_cfbfastr(pbp, season=2024))
            print(plays.select("play_type", "ep_before", "EPA", "wp_before", "wpa").head())

        Offense EPA per play::

            import polars as pl
            plays.group_by("pos_team").agg(pl.col("EPA").mean())

        See Also:
            * :func:`sportsdataverse.cfb.cfb_pbp.CFBPlayProcess` -- the ESPN processor these
              rules mirror
            * `cfbfastR`_ -- the R package whose column names the frame uses

        .. _cfbfastR: https://cfbfastr.sportsdataverse.org/
    """
    if not isinstance(df, pl.DataFrame):
        df = pl.from_pandas(df)
    missing = [c for c in _REQUIRED if c not in df.columns]
    if missing:
        raise ValueError(f"add_ep_wp needs column(s) not present: {', '.join(missing)}")

    s = _state(df)
    live = pl.col("_live")
    same_team = (pl.col("pos_team") == _next_live("pos_team", live)).fill_null(True)
    flip = pl.when(same_team).then(1.0).otherwise(-1.0)

    # ---- expected points ----
    ep_start = _ep(_ep_features(s)) if s.height else np.empty(0)
    s = s.with_columns(
        _ep_b=pl.when(pl.col("_try")).then(pl.lit(_TRY_EP)).otherwise(pl.Series(ep_start, dtype=pl.Float64))
    )
    nxt_try = _next_live("_try", live).fill_null(False)
    try_adj = pl.when(nxt_try).then(_TRY_EP * flip).otherwise(0.0)
    scored = pl.col("_pts") != 0
    ep_after = (
        pl.when(pl.col("_try"))
        .then(pl.col("_pts").cast(pl.Float64))
        .when(scored)
        .then(pl.col("_pts") + try_adj)
        .when(pl.col("_synth"))
        .then(0.0)
        # end of a half, of regulation, of an overtime period, or of the game
        .when(_next_live("_half", live).is_null() | (_next_live("_half", live) != pl.col("_half")))
        .then(0.0)
        .otherwise(flip * _next_live("_ep_b", live))
    )
    s = s.with_columns(_ep_a=ep_after)

    # ---- win probability ----
    ot_first = pl.col("pos_team").filter(pl.col("_ot") & live).first().over("game_id", "period")
    second = s.select(
        pl.when(pl.col("_ot")).then((pl.col("pos_team") != ot_first).cast(pl.Float64)).otherwise(None)
    ).to_series()
    second_np = second.fill_null(np.nan).to_numpy()
    forced = ot_forced_two_point(
        s["season"].cast(pl.Float64).fill_null(np.nan).to_numpy(), s["period"].cast(pl.Float64).to_numpy()
    )
    wp_start = _wp(_wp_features(s, pl.col("_psd"), pl.col("_ep_b")), second_np, forced) if s.height else np.empty(0)
    s = s.with_columns(_wp_raw=pl.Series(wp_start, dtype=pl.Float64))

    # a try's board: the ensuing kickoff valued at each try result, weighted by the make rate
    kick_next = (_next_live("_kick", live) & (_next_live("_half", live) == pl.col("_half"))).fill_null(False)
    s = s.with_columns(_board_rows=pl.col("_try") & kick_next & live)
    board = np.full(s.height, np.nan)
    rows = s["_board_rows"].to_numpy()
    if rows.any():
        nxt = s.with_columns(
            *[_next_live(c, live).alias(c) for c in ("_r2h", "_tsr", "_adj", "_down", "_dist", "_ytg", "_is_home")],
            _to=_next_live("_to", live),
            period=_next_live("period", live),
            _k_same=same_team,
        ).filter(pl.col("_board_rows"))
        k_sign = pl.when(pl.col("_k_same")).then(1.0).otherwise(-1.0)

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
    s = s.with_columns(_board=pl.Series(board, dtype=pl.Float64).fill_nan(None))

    final = pl.when(pl.col("_final") > 0).then(1.0).when(pl.col("_final") < 0).then(0.0).otherwise(0.5)

    def _wp_after(before: str) -> pl.Expr:
        nxt_wp = _next_live(before, live)
        return (
            pl.when(_next_live("_half", live).is_null())
            .then(final)
            .otherwise(pl.when(same_team).then(nxt_wp).otherwise(1 - nxt_wp))
        )

    # a try with no kickoff after it (the end of a half) takes its result, so the
    # touchdown in front of it is valued after the try (two passes: a try reads the row after it)
    s = (
        s.with_columns(_wp_b0=pl.coalesce(pl.col("_board"), pl.col("_wp_raw")))
        .with_columns(_wp_a0=_wp_after("_wp_b0"))
        .with_columns(
            _wp_b=pl.when(pl.col("_try") & pl.col("_board").is_null())
            .then(pl.col("_wp_a0"))
            .otherwise(pl.col("_wp_b0"))
        )
        .with_columns(_wp_a=_wp_after("_wp_b"))
    )

    # ---- dead balls carry the play before them (the one after, at the start of a game) ----
    def _carry(after: str, before: str, complement: bool) -> pl.Expr:
        prev_same = pl.col("pos_team") == _prev_live("pos_team", live)
        nxt_same = pl.col("pos_team") == _next_live("pos_team", live)
        prev, nx = _prev_live(after, live), _next_live(before, live)
        if complement:
            prev = pl.when(prev_same.fill_null(True)).then(prev).otherwise(1 - prev)
            nx = pl.when(nxt_same.fill_null(True)).then(nx).otherwise(1 - nx)
        else:
            prev = pl.when(prev_same.fill_null(True)).then(prev).otherwise(-prev)
            nx = pl.when(nxt_same.fill_null(True)).then(nx).otherwise(-nx)
        return pl.coalesce(prev, nx)

    ep_carry, wp_carry = _carry("_ep_a", "_ep_b", False), _carry("_wp_a", "_wp_b", True)
    s = s.with_columns(
        ep_before=pl.when(live).then(pl.col("_ep_b")).otherwise(ep_carry),
        ep_after=pl.when(live).then(pl.col("_ep_a")).otherwise(ep_carry),
        wp_before=pl.when(live).then(pl.col("_wp_b")).otherwise(wp_carry),
        wp_after=pl.when(live).then(pl.col("_wp_a")).otherwise(wp_carry),
    ).with_columns(
        EPA=pl.col("ep_after") - pl.col("ep_before"),
        wpa=pl.col("wp_after") - pl.col("wp_before"),
        def_wp_before=1 - pl.col("wp_before"),
        def_wp_after=1 - pl.col("wp_after"),
        home_wp_before=pl.when(pl.col("_is_home")).then(pl.col("wp_before")).otherwise(1 - pl.col("wp_before")),
        away_wp_before=pl.when(pl.col("_is_home")).then(1 - pl.col("wp_before")).otherwise(pl.col("wp_before")),
        home_wp_after=pl.when(pl.col("_is_home")).then(pl.col("wp_after")).otherwise(1 - pl.col("wp_after")),
        away_wp_after=pl.when(pl.col("_is_home")).then(1 - pl.col("wp_after")).otherwise(pl.col("wp_after")),
    )
    added = [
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
    ]
    out = df.drop([c for c in added if c in df.columns]).hstack(s.select(pl.col(added).cast(pl.Float64)))
    return out.to_pandas() if return_as_pandas else out

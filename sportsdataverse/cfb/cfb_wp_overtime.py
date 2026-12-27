"""Overtime-aware win probability for college football.

The regulation win-probability boosters (``wp_spread`` / ``wp_naive``) were trained
on a frame that drops every game that reached overtime (cfbfastR-cfb-data
``model_training/ingest.py::clean_plays``). What they estimate is therefore
P(win | state, game settled in regulation):

* a tied game late in the fourth quarter is learned only from games somebody won in
  regulation, so the team with the ball is overrated (2022-25, in-sample for wp_spread; tied with two
  minutes or less left: 0.77 predicted against 0.64 won);
* an overtime state was never seen at all. The clock reads 0, so it scores as the
  last snap of a tied regulation game that someone won (tied overtime: 0.94
  predicted against 0.54 won).

Two corrections turn that into P(win | state), both fitted by
``tools/fit_cfb_wp_overtime.py`` and read from ``models/wp_ot_reach.card.json``:

* **Regulation:** ``(1 - q) * wp + q * tie_value``, where ``q`` is P(the game reaches
  overtime | state) (``wp_ot_reach.ubj``) and ``tie_value`` is P(win | overtime
  reached), a logistic in the pregame spread.
* **Overtime:** the booster is not used. The possession is rolled through the
  overtime rules: the drive ends in a touchdown, a field goal or nothing (a
  multinomial logistic on yards to goal, down, distance and the team's pregame
  spread), the team that had the ball first is answered by the other from the 25,
  and a tie after both possessions is worth ``tie_value`` again. The spread term
  makes the roll at the first overtime snap agree with ``tie_value``, the value
  regulation ends on (sdv-py #633 / ACC-0304: without it a 39.5-point favorite's
  0.80 at the horn read 0.53 at the first overtime snap). Who had the ball first in the period matters (the
  same tie is a coin flip for the first team and a near-win for the second), so
  callers pass it when they know it; otherwise a non-zero margin implies the second
  possession and a tie implies the first.
* **States the rules can't produce** are valued at ``tie_value``: anyone ahead at a
  live overtime snap, the first team not level, or the second team level after the
  first team has already scored in the period (``first_scored``). They are ESPN feed
  defects -- a score posted late, a second overtime filed under the first -- and the
  rules' value for them was confidently wrong: the second team "level" after a first-team
  score read about 0.88 and won 0.54 (2004-21, 589 snaps) and 0.65 (2022-25, 69).

The correction is only valid for the boosters it was fitted against: the card pins
their sha256, and a test fails when either is swapped, so a WP retrain (above all one
that stops dropping overtime games) must refit or retire this module.

A two-point shootout period (2019-20 from the fifth overtime, 2021+ from the third) is
one attempt each: :func:`ot_shootout_wp` values an attempt's result by the other team's
single attempt, not a drive from the 25.

Some possession periods force a two-point try after a touchdown
(:data:`OT_TWO_POINT_FORCED_FROM`: the third overtime on before 2021, the second from
2021). Every function that values a touchdown takes a per-row ``forced`` flag
(:func:`ot_forced_two_point` derives it from season and period); where the kick is
allowed the first team kicks (``p_extra_point``) and the second team takes the better
of kick and two, where the try is forced both convert at ``p_two_point``. ``forced``
left ``None`` means the kick is allowed, which is also what an older feed that files
every overtime period as period 5 gets (``ponytail``: no overtime number, no rule).
"""

from __future__ import annotations

from functools import lru_cache
from typing import Any, TypedDict

import numpy as np
import numpy.typing as npt
import pandas as pd
import polars as pl
from xgboost import Booster, DMatrix

from sportsdataverse._xgb import xgb_threads as _xgb_threads
from sportsdataverse.cfb.model_cards import _MODEL_DIR, load_model_card
from sportsdataverse.cfb.model_vars import OT_SHOOTOUT_FROM_PERIOD, ep_class_to_score_mapping

__all__ = [
    "DRIVE_DESIGN_COLUMNS",
    "NOT_A_SNAP",
    "OT_TWO_POINT_FORCED_FROM",
    "adjust_wp",
    "drive_design",
    "infer_second_possession",
    "ot_drive_ep",
    "ot_drive_rows",
    "ot_first_scored",
    "ot_first_team",
    "ot_forced_two_point",
    "ot_live_wp",
    "ot_possession_over_wp",
    "ot_shootout_attempt_wp",
    "ot_shootout_wp",
    "ot_state_impossible",
    "ot_touchdown_wp",
    "reach_overtime_prob",
    "regulation_final_wp",
    "tie_value",
]

_CARD = "wp_ot_reach"
#: Row types that don't say who has the ball: ESPN credits a stoppage or a flag to
#: either team (a period can open with "Timeout <the other team>").
NOT_A_SNAP = ("Timeout", "End Period", "Penalty")
#: ``(first season, first overtime period)`` from which a touchdown must be followed by a
#: two-point try (NCAA football overtime rules): from 1996 the third overtime on
#: (``cfb-1996-overtime-introduced``); 2019-20 still the third and fourth, the fifth on being
#: a two-point shootout (``cfb-2019-overtime-shootout-from-fifth``); from 2021 the second,
#: the third on being a shootout (``cfb-2021-overtime-shootout-from-third``).
OT_TWO_POINT_FORCED_FROM: tuple[tuple[int, int], ...] = ((1996, 3), (2019, 3), (2021, 2))
#: The drive model's design, in the card's coefficient order (see :func:`drive_design`).
DRIVE_DESIGN_COLUMNS = [
    "ytg/25",
    "(ytg/25)^2",
    "down==2",
    "down==3",
    "down==4",
    "log1p(distance)",
    "(down==4)*log1p(distance)",
    "spread/10",
]


class _OvertimeParams(TypedDict):
    features: list[str]
    slope: float
    p_xp: float
    p_2pt: float
    coef: npt.NDArray[np.float64]
    intercept: npt.NDArray[np.float64]
    bound: float


@lru_cache(maxsize=1)
def _params() -> _OvertimeParams:
    card = load_model_card(_CARD)
    ot = card["overtime"]
    return {
        "features": list(card["features"]),
        "slope": float(ot["spread_slope"]),
        "p_xp": float(ot["p_extra_point"]),
        "p_2pt": float(ot["p_two_point"]),
        "coef": _pad(_f(ot["drive_model"]["coef"])),
        "intercept": _f(ot["drive_model"]["intercept"]),
        "bound": float(ot.get("live_bound", 0.0)),
    }


def _pad(coef: npt.NDArray[np.float64]) -> npt.NDArray[np.float64]:
    """Drive coefficients padded to :data:`DRIVE_DESIGN_COLUMNS`.

    A card fitted before a design column was added reads that column's coefficients as 0, which is the
    model it was fitted as (the 2026-12-01 card has no ``spread/10`` column).
    """
    width = len(DRIVE_DESIGN_COLUMNS) - coef.shape[1]
    padded: npt.NDArray[np.float64] = np.pad(coef, ((0, 0), (0, width)))
    return padded


@lru_cache(maxsize=1)
def _q_model() -> Booster:
    booster = Booster({"nthread": _xgb_threads()})
    booster.load_model(str(_MODEL_DIR / f"{_CARD}.ubj"))
    return booster


def _f(x: npt.ArrayLike) -> npt.NDArray[np.float64]:
    """Keep scalar inputs zero-dimensional and preserve vector and matrix shapes."""
    result: npt.NDArray[np.float64] = np.asarray(x, dtype=np.float64)
    return result


def _mask(x: npt.ArrayLike) -> npt.NDArray[np.bool_]:
    result: npt.NDArray[np.bool_] = np.asarray(x, dtype=np.bool_)
    return result


def ot_first_team(columns: Any, keys: list[str] | None = None) -> pl.Expr:
    """The team with the first possession of each overtime period (null in regulation).

    It is the team of the period's first row that is a play (not a :data:`NOT_A_SNAP` row) and has a
    team, whatever its down. ESPN files some overtime periods as scoring rows only, at down 0: a
    ``Field Goal Good`` then the other team's winning touchdown (401634108), a two-point shootout's
    attempts, or the summary rows ahead of the drives (401525464). Reading only downs 1-4 skipped the
    field goal and named the touchdown's team first in 12 such 2022-25 periods, and left the period
    with no first team in 26 more (2019-25).

    Args:
        columns: The frame's column names (``type.text`` is used when present).
        keys: Grouping columns; defaults to ``game_id`` (when present) and ``period``.
    """
    cols = set(columns)
    keys = keys or [c for c in ("game_id",) if c in cols] + ["period"]
    play = pl.col("start.pos_team.id").is_not_null()
    if "type.text" in cols:
        play = play & ~pl.col("type.text").is_in(NOT_A_SNAP).fill_null(False)
    return pl.col("start.pos_team.id").filter(play).first().over(keys)


def ot_first_scored(columns: Any, keys: list[str] | None = None, inclusive: bool = False) -> pl.Expr:
    """Whether the first team of the overtime period has scored on an earlier row of it (False in regulation).

    A touchdown (any ``type.text`` naming one) or a ``Field Goal Good`` filed under
    :func:`ot_first_team`. Rows must be in play order within each group.

    Args:
        columns: The frame's column names (``type.text`` is used when present).
        keys: Grouping columns; defaults to ``game_id`` (when present) and ``period``.
        inclusive: Count this row's own score too (an end state).

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.cfb.cfb_wp_overtime import ot_first_scored

            f = pl.DataFrame(
                {
                    "period": [5, 5, 5],
                    "start.pos_team.id": [1, 1, 2],
                    "type.text": ["Rush", "Rushing Touchdown", "Rush"],
                }
            )
            f.select(ot_first_scored(f.columns))  # False, False, True
    """
    cols = set(columns)
    keys = keys or [c for c in ("game_id",) if c in cols] + ["period"]
    scored = (
        (pl.col("period") >= 5)
        & (pl.col("start.pos_team.id") == ot_first_team(columns, keys))
        & (pl.col("type.text").str.contains("(?i)touchdown") | (pl.col("type.text") == "Field Goal Good"))
    ).fill_null(False)
    n = scored.cast(pl.Int32).cum_sum().over(keys)
    return ((n if inclusive else n - scored.cast(pl.Int32)) > 0).fill_null(False)


def ot_forced_two_point(season: npt.ArrayLike, period: npt.ArrayLike) -> npt.NDArray[np.bool_]:
    """Whether a touchdown in this period must be followed by a two-point try.

    Args:
        season: The season (the rule table :data:`OT_TWO_POINT_FORCED_FROM` is keyed on it).
        period: ESPN's period number (5 is the first overtime).

    Returns:
        A boolean array; regulation, a null season or a null period is ``False`` (the
        kick is allowed).

    Example:
        Quick start::

            from sportsdataverse.cfb.cfb_wp_overtime import ot_forced_two_point
            ot_forced_two_point([2018, 2020, 2021], [6, 7, 6])  # False, True, True
    """
    s, p = np.broadcast_arrays(_f(season), _f(period))
    cut = np.full(s.shape, np.inf)
    for first_season, first_overtime in OT_TWO_POINT_FORCED_FROM:
        cut = np.where(s >= first_season, float(first_overtime), cut)
    return _mask(p - 4 >= cut)


def tie_value(spread: npt.ArrayLike | None = None, n: int | None = None) -> npt.NDArray[np.float64]:
    """P(win | the game reaches overtime) for the team whose pregame spread is given.

    ``None`` (the spread-free model) or a null spread is a coin flip.
    """
    if spread is None:
        return _f(np.full(n or 0, 0.5))
    s = np.nan_to_num(_f(spread), nan=0.0)
    return _f(1.0 / (1.0 + np.exp(-_params()["slope"] * s)))


def reach_overtime_prob(X: pd.DataFrame) -> npt.NDArray[np.float64]:
    """P(the game reaches overtime | regulation state), on a WP feature frame."""
    return _f(_q_model().predict(DMatrix(X[_params()["features"]].astype(float))))


def infer_second_possession(second: npt.ArrayLike | None, diff: npt.ArrayLike) -> npt.NDArray[np.bool_]:
    """Whether the team with the ball is second in its overtime period.

    Known values pass through; unknown ones (null, or no column at all) fall back
    on the margin: only the second team can be behind or ahead at the snap.
    """
    fallback: npt.NDArray[np.bool_] = _f(diff) != 0
    if second is None:
        return fallback
    s = pd.to_numeric(pd.Series(np.asarray(second, dtype=object)), errors="coerce").to_numpy(dtype=float)
    return _mask(np.where(np.isnan(s), fallback, s > 0))


def drive_design(
    ytg: npt.ArrayLike, down: npt.ArrayLike, distance: npt.ArrayLike, spread: npt.ArrayLike | None = None
) -> npt.NDArray[np.float64]:
    """The overtime drive model's design matrix (:data:`DRIVE_DESIGN_COLUMNS`), shared with the fit.

    ``spread`` is the offense's pregame spread (positive when favored, clipped to +-50); ``None`` or
    a null spread is 0, a pick'em.
    """
    y, dn, dist, sp = np.broadcast_arrays(
        _f(ytg), _f(down), _f(distance), np.zeros(()) if spread is None else np.nan_to_num(_f(spread))
    )
    y = np.clip(y, 1, 99) / 25.0
    ld = np.log1p(np.clip(dist, 1, 99))
    columns = [y, y**2, dn == 2, dn == 3, dn == 4, ld, (dn == 4) * ld, np.clip(sp, -50, 50) / 10]
    return _f(np.column_stack(columns))


def _drive_probs(
    ytg: npt.ArrayLike, down: npt.ArrayLike, distance: npt.ArrayLike, spread: npt.ArrayLike | None = None
) -> npt.NDArray[np.float64]:
    """(n, 3) P(touchdown, field goal, no score) for the current overtime drive."""
    p = _params()
    z = drive_design(ytg, down, distance, spread) @ p["coef"].T + p["intercept"]
    z = np.exp(z - z.max(axis=1, keepdims=True))
    return _f(z / z.sum(axis=1, keepdims=True))


def _spread_of(tie: npt.ArrayLike) -> npt.NDArray[np.float64]:
    """The pregame spread a tie value was computed from (:func:`tie_value` inverted; 0.5 is 0)."""
    t = np.clip(_f(tie), 1e-9, 1 - 1e-9)
    slope = _params()["slope"]
    return _f(np.log(t / (1 - t)) / slope if slope else np.zeros(t.shape))


def _p25(spread: float = 0.0) -> npt.NDArray[np.float64]:
    """Drive outcome from a fresh overtime possession: 1st and 10 at the 25."""
    return _f(_drive_probs([25], [1], [10], [spread])[0])


def ot_drive_ep(ytg: npt.ArrayLike, down: npt.ArrayLike, distance: npt.ArrayLike) -> npt.NDArray[np.float64]:
    """Expected points of the offense's overtime possession at a live snap.

    Overtime has no clock, so the EP model, which reads the time left in the half, scores
    every overtime snap as the half's last (about 1.6 at 1st and 10 from the 25). The
    possession instead ends in a touchdown, a field goal or nothing, with the probabilities of
    the drive model the overtime win probability rolls, and those are worth 7, 3 and 0, the EP
    model's own class values (``model_vars.ep_class_to_score_mapping``). The drive model
    reads down, distance and yards to goal, so the value moves snap by snap: 4.67 at 1st and
    10 from the 25, 3.58 at 3rd and 10 from the 25, 5.97 at 1st and goal from the 3. The
    fit's curve in yards turns back up past midfield, where an overtime snap is almost always
    a mirrored or degenerate ESPN spot (in the 37 ESPN overtime fixtures 19 of 684 drive rows
    start there, 13 timeouts, 5 tries and 1 snap, 243040130's "1st & 10 at 75", a mirrored 25:
    1 of 541 snaps), so the yards are held at 50 there. A missing down reads as 1st, and a
    missing distance or one of 0 or less (ESPN's "& 0") as 10, or goal to go inside the 10;
    only a missing yards to goal returns NaN.

    The value is gross: it has no class for a defensive score, so a pick-six books about
    -11.7 (minus the drive EP, then the return touchdown), and in a forced two-point period a
    touchdown with its try is worth about 6.9, not the 7 used here, as in regulation.

    Args:
        ytg: Yards to the goal line.
        down: The down (1-4); NaN reads as 1st.
        distance: Yards to go for a first down; NaN or 0 and less reads as 10 or goal to go.

    Returns:
        Expected points per row, from the offense's side.

    Example:
        Quick start::

            from sportsdataverse.cfb.cfb_wp_overtime import ot_drive_ep
            ot_drive_ep([25], [1], [10])  # array([4.67])
    """
    y, dn, dist = np.broadcast_arrays(_f(ytg), _f(down), _f(distance))
    dist = np.where(np.isnan(dist) | (dist <= 0), np.minimum(10.0, y), dist)
    # a NaN down sets no down dummy in drive_design, which is 1st down
    p = _drive_probs(np.minimum(y, 50.0), dn, dist)
    return _f(ep_class_to_score_mapping[0] * p[:, 0] + ep_class_to_score_mapping[2] * p[:, 1])


def ot_drive_rows(period: pl.Expr, season: pl.Expr) -> pl.Expr:
    """Rows of an overtime period played as possessions from the 25, which :func:`ot_drive_ep` values.

    A two-point shootout period (:data:`~sportsdataverse.cfb.model_vars.OT_SHOOTOUT_FROM_PERIOD`)
    is one attempt each, not a drive, and is left out. A try inside a drive period keeps its own
    value (0.92).

    Args:
        period: The period number (5 and up is overtime).
        season: The season, which picks the shootout era.

    Returns:
        A boolean expression, False on a null period or season.

    Example:
        Quick start::

            import polars as pl
            from sportsdataverse.cfb.cfb_wp_overtime import ot_drive_rows

            pl.DataFrame({"period": [4, 5, 7], "season": [2024] * 3}).select(
                ot_drive_rows(pl.col("period"), pl.col("season"))
            )  # False, True, False
    """
    shootout_from = pl.lit(None, dtype=pl.Int64)
    for first_season, first_period in OT_SHOOTOUT_FROM_PERIOD:
        shootout_from = pl.when(season >= first_season).then(first_period).otherwise(shootout_from)
    return ((period >= 5) & season.is_not_null() & ~(period >= shootout_from).fill_null(False)).fill_null(False)


def _g(margin: npt.NDArray[np.float64], tie: npt.ArrayLike) -> npt.NDArray[np.float64]:
    """Win probability once both teams have had the ball: ahead, behind, or level (NaN stays NaN)."""
    v = (margin > 0).astype(float) + tie * (margin == 0)
    return _f(np.where(np.isnan(margin), np.nan, v))


def _forced(forced: npt.ArrayLike | None) -> bool | npt.NDArray[np.bool_]:
    """The per-row forced-two-point flag, ``False`` (the kick is allowed) when not given."""
    return False if forced is None else _mask(forced)


def _after_td(
    margin: npt.NDArray[np.float64], tie: npt.ArrayLike, forced: npt.ArrayLike | None = None
) -> npt.NDArray[np.float64]:
    """Second team's touchdown at ``margin`` (six counted): the better of kick and go for two,
    or the two-point try where the period forces it."""
    p = _params()
    kick = p["p_xp"] * _g(margin + 1, tie) + (1 - p["p_xp"]) * _g(margin, tie)
    two = p["p_2pt"] * _g(margin + 2, tie) + (1 - p["p_2pt"]) * _g(margin, tie)
    return _f(np.where(_forced(forced), two, np.maximum(kick, two)))


def _answer(
    need: npt.ArrayLike, tie_other: npt.ArrayLike, forced: npt.ArrayLike | None = None
) -> npt.NDArray[np.float64]:
    """The other team's win probability, second in the period, from its 25 at ``need``."""
    need, tie_other = np.broadcast_arrays(_f(need), _f(tie_other))
    s = _spread_of(tie_other).ravel()
    p25 = _drive_probs(np.full(s.shape, 25.0), np.ones(s.shape), np.full(s.shape, 10.0), s).T.reshape((3, *need.shape))
    return _f(
        p25[0] * _after_td(need + 6, tie_other, forced)
        + p25[1] * _g(need + 3, tie_other)
        + p25[2] * _g(need, tie_other),
    )


def ot_possession_over_wp(
    margin: npt.ArrayLike, tie: npt.ArrayLike, second: npt.ArrayLike, forced: npt.ArrayLike | None = None
) -> npt.NDArray[np.float64]:
    """Win probability when the possession has just ended at ``margin`` (points counted).

    The second team's possession ends the period; the first team's hands the other
    team its turn from the 25. ``forced`` (:func:`ot_forced_two_point`) says whether a
    touchdown on that turn must be followed by a two-point try.
    """
    m, t = _f(margin), _f(tie)
    return _f(np.where(second, _g(m, t), 1.0 - _answer(-m, 1.0 - t, forced)))


def ot_shootout_wp(margin: npt.ArrayLike, tie: npt.ArrayLike, second: npt.ArrayLike) -> npt.NDArray[np.float64]:
    """Win probability once a two-point shootout attempt has ended at ``margin`` (points counted).

    The second attempt ends the period; the first leaves the other team one attempt of
    its own, not a drive from the 25.
    """
    m, t = _f(margin), _f(tie)
    p = _params()["p_2pt"]
    other = p * _g(-m + 2, 1.0 - t) + (1 - p) * _g(-m, 1.0 - t)
    return _f(np.where(second, _g(m, t), 1.0 - other))


def ot_shootout_attempt_wp(margin: npt.ArrayLike, tie: npt.ArrayLike, second: npt.ArrayLike) -> npt.NDArray[np.float64]:
    """Win probability before a two-point shootout attempt at ``margin``: make or miss."""
    m, p = _f(margin), _params()["p_2pt"]
    return _f(p * ot_shootout_wp(m + 2, tie, second) + (1 - p) * ot_shootout_wp(m, tie, second))


def ot_touchdown_wp(
    margin: npt.ArrayLike, tie: npt.ArrayLike, second: npt.ArrayLike, forced: npt.ArrayLike | None = None
) -> npt.NDArray[np.float64]:
    """Win probability right after a touchdown, ``margin`` being the margin before it.

    The first team kicks where the kick is allowed and takes the forced two-point try
    where it is not (``forced``, :func:`ot_forced_two_point`); the second team's try is
    valued by :func:`_after_td` under the same rule.
    """
    m, t = _f(margin), _f(tie)
    p = _params()
    p_xp, p_2pt = p["p_xp"], p["p_2pt"]
    miss = 1.0 - _answer(-(m + 6), 1.0 - t, forced)
    kick = p_xp * (1.0 - _answer(-(m + 7), 1.0 - t, forced)) + (1 - p_xp) * miss
    two = p_2pt * (1.0 - _answer(-(m + 8), 1.0 - t, forced)) + (1 - p_2pt) * miss
    first = np.where(_forced(forced), two, kick)
    return _f(np.where(second, _after_td(m + 6, t, forced), first))


def ot_live_wp(
    margin: npt.ArrayLike,
    down: npt.ArrayLike,
    distance: npt.ArrayLike,
    ytg: npt.ArrayLike,
    tie: npt.ArrayLike,
    second: npt.ArrayLike,
    forced: npt.ArrayLike | None = None,
    first_scored: npt.ArrayLike | None = None,
) -> npt.NDArray[np.float64]:
    """Win probability of the team with the ball at a live overtime snap.

    Bounded to ``[live_bound, 1 - live_bound]`` (card): the rules make some snaps
    certain, but ESPN's overtime feed has possession and score errors that turn a
    certain call into a miss, so the bound is fitted on 2004-21 like everything else.
    ``forced`` (:func:`ot_forced_two_point`) marks the periods whose touchdowns must be
    followed by a two-point try. A state the rules can't produce (:func:`ot_state_impossible`;
    ``first_scored`` from :func:`ot_first_scored`) is worth ``tie``.
    """
    m, t = np.broadcast_arrays(_f(margin), _f(tie))
    p = _drive_probs(ytg, down, distance, _spread_of(t))
    v = (
        p[:, 0] * ot_touchdown_wp(m, tie, second, forced)
        + p[:, 1] * ot_possession_over_wp(m + 3, tie, second, forced)
        + p[:, 2] * ot_possession_over_wp(m, tie, second, forced)
    )
    v = np.where(ot_state_impossible(m, second, first_scored), t, v)
    b = _params()["bound"]
    return _f(np.clip(v, b, 1.0 - b))


def ot_state_impossible(
    margin: npt.ArrayLike, second: npt.ArrayLike, first_scored: npt.ArrayLike | None = None
) -> npt.NDArray[np.bool_]:
    """Live overtime snaps whose margin the possession order can't have.

    Within a period the first team snaps level (it scores and the possession is over), and the
    second team never snaps ahead (the period is over). After the first team has scored, the second
    team can't snap level either: it trails by the score. ESPN's overtime feed produces all three
    (a score posted late, a second overtime filed under the first, a possession credited to the
    wrong team): 18% of 2004-25 live overtime snaps (1,619 of 9,037; 15% in 2022-25).

    Args:
        margin: The offense's margin at the snap.
        second: Whether the offense is second in its period; a null or NaN is inferred from the margin
            (:func:`infer_second_possession`).
        first_scored: Whether the first team has scored earlier in the period
            (:func:`ot_first_scored`); ``None`` skips that check, and a null or NaN flag reads False
            (booleans or numbers; a string flag reads False).

    Returns:
        A boolean array; a NaN margin is never impossible.

    Example:
        Quick start::

            from sportsdataverse.cfb.cfb_wp_overtime import ot_state_impossible
            ot_state_impossible([0, -3, 7, 0], [False, False, True, True], [False, False, False, True])
            # False, True, True, True
    """
    m = _f(margin)
    sec = infer_second_possession(np.broadcast_to(np.asarray(second, dtype=object), m.shape).ravel(), m.ravel())
    m, sec = np.broadcast_arrays(m, sec.reshape(m.shape))
    bad = (m > 0) | (~sec & (m != 0) & ~np.isnan(m))
    if first_scored is not None:
        flag = pd.to_numeric(pd.Series(np.asarray(first_scored, dtype=object).ravel()), errors="coerce")
        scored = (flag.fillna(0).to_numpy() != 0).reshape(np.shape(first_scored))
        m, sec, scored = np.broadcast_arrays(m, sec, scored)
        bad = np.broadcast_to(bad, m.shape) | (sec & (m == 0) & scored)
    return _mask(bad)


def regulation_final_wp(
    wp: npt.ArrayLike, margin: npt.ArrayLike, adj_secs: npt.ArrayLike, period: npt.ArrayLike, tie: npt.ArrayLike
) -> npt.NDArray[np.float64]:
    """A state with no regulation time left (after the play) is decided: win, loss, or overtime."""
    m = _f(margin)
    final = (_f(period) == 4) & (_f(adj_secs) <= 0)
    return _f(np.where(final, np.where(m > 0, 1.0, np.where(m < 0, 0.0, _f(tie))), _f(wp)))


def adjust_wp(
    wp: npt.ArrayLike,
    X: pd.DataFrame | pl.DataFrame,
    second: npt.ArrayLike | None = None,
    forced: npt.ArrayLike | None = None,
    first_scored: npt.ArrayLike | None = None,
) -> npt.NDArray[np.float64]:
    """Turn a regulation booster's output into P(win | state).

    Args:
        wp: The booster's prediction on ``X`` (the team with the ball).
        X: The WP feature frame the booster scored (``wp_final_names`` or the naive
            set). The pregame spread is recovered from ``spread_time`` when the frame
            has it; the spread-free frame uses a coin-flip overtime.
        second: Optional per-row "second possession of the overtime period" flags.
        forced: Optional per-row "a touchdown here must be followed by a two-point try"
            flags (:func:`ot_forced_two_point` from season and period; the feature
            frame carries no season). ``None`` allows the kick everywhere.
        first_scored: Optional per-row "the period's first team has already scored" flags
            (:func:`ot_first_scored`); ``None`` skips that consistency check. ``cfb_pbp`` (ESPN) passes
            them; the NCAA (``cfb_ncaa_ep_wp``) and player-WAR paths score rows without the period's
            scoring rows and apply only the margin checks of :func:`ot_state_impossible`.

    Returns:
        Regulation rows mixed with the overtime they may reach; overtime rows valued
        by the overtime rules.
    """
    if hasattr(X, "to_pandas"):  # polars
        X = X.to_pandas()
    w = _f(wp)
    period = _f(X["period"])
    adj = _f(X["adj_TimeSecsRem"])
    if "spread_time" in X.columns:
        # spread_time = pos_team_spread * exp(-4 * (3600 - adj) / 3600) (cfb_pbp __add_spread_time)
        tie = tie_value(_f(X["spread_time"]) * np.exp(4.0 * np.clip((3600.0 - adj) / 3600.0, 0.0, None)))
    else:
        tie = tie_value(None, n=len(X))
    q = reach_overtime_prob(X)
    out = (1.0 - q) * w + q * tie
    ot = period >= 5
    if ot.any():
        margin = _f(X["pos_score_diff_start"])
        sec = infer_second_possession(second, margin)
        live = ot_live_wp(margin, X["down"], X["distance"], X["yards_to_goal"], tie, sec, forced, first_scored)
        out = np.where(ot, live, out)
    return _f(out)

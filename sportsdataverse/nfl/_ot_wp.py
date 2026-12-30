"""Overtime win probability: a port of nflfastR's rule-aware overtime model.

nflfastR scores overtime (``qtr > 4``) with a separate model, not with the regulation WP
boosters (``R/helper_add_ot_wp.R``, nflfastR #644; the regulation models know nothing about the
overtime rules):

1. A drive model (``ot_wp_out.ubj``, xgboost) predicts how the current drive ends from the play
   state (yardline, down, distance, spread, season): touchdown / field goal / safety against /
   defensive touchdown / stop, with punts as a sixth class folded into stop. A second model
   (``ot_wp_dur.ubj``) predicts how long the rest of the drive takes for each outcome; the time
   is gamma distributed over 5 second nodes.
2. A dynamic program (``ot_wp_tables.npz``) values the game at the start of each possession by
   rule (sudden death ``SD``, modified sudden death ``MSD``, both teams possess ``BOTH``), period
   length, kickoff regime, possession number, score and spread.
3. The WP of a play is the probability weighted value of the drive outcomes under the rules of
   that game. ``wp`` ignores the spread, ``vegas_wp`` uses it.

Everything here follows the R code line by line (the R function each helper ports is named in its
docstring). The boosters and tables are nflfastR's, exported byte for byte by
``tools/models/nfl_ot_wp/``. R is 1-based: the possession number ``p`` and the table index ``ty``
stay 1-based as in R and are shifted where they index an array; the score index ``di`` is
0-based throughout.
"""

from __future__ import annotations

import warnings
from collections.abc import Sequence
from functools import lru_cache
from pathlib import Path
from typing import NamedTuple, Optional

import numpy as np
import polars as pl
from scipy.special import gammainc

from sportsdataverse.nfl.model_vars import (
    FIRST_18_WEEK_SEASON,
    OT_BOTH_POSSESS,
    OT_MODIFIED_SUDDEN_DEATH,
    OVERTIME_FORMATS,
    PAT_FIRST_SEASON_FROM_15,
    clock_stoppage_vec,
    kickoff_vec,
)

# helper_add_ot_wp.R constants
OT_S_GRID = np.arange(-14.0, 15.0, 2.0)  # spread grid (posteam perspective), also the stored one
OT_STEP = 5.0  # seconds per time node
OT_N = 180  # nodes: 0 ... 900 seconds
OT_T_STRIDE = 2.0  # the tables keep every 2nd time node
OT_D_SET = np.array([0.0, -3.0, -6.0, -7.0, -8.0])  # score differentials of the receiving team
OT_OUTCOMES = ("TD", "FG", "SAF", "OPPTD", "STOP")
OT_GO_AVG = 0.45  # average 4th down conversion rate when going for it
OT_KICK_FIRST = np.array([2011.0, 2016.0, 2024.0, 2025.0])  # first season of kickoff regimes 2-5
TWO_POINT_PROB_FROM_2 = 0.49  # helper_add_ep_wp.R two_point_prob_from_2


def _first_season(season_type: str, name: str) -> int:
    """First season of an overtime format in the catalogued :data:`OVERTIME_FORMATS`."""
    return min(r.first_season for r in OVERTIME_FORMATS[season_type] if r.name == name)


# ot_rule(): both possess from 2022 (postseason) / 2025 (regular season); modified sudden death from
# 2010 / 2012; 10-minute regular-season periods from 2017
_BOTH_POST_FROM = _first_season("POST", OT_BOTH_POSSESS)
_BOTH_REG_FROM = _first_season("REG", OT_BOTH_POSSESS)
_MSD_POST_FROM = _first_season("POST", OT_MODIFIED_SUDDEN_DEATH)
_MSD_REG_FROM = _first_season("REG", OT_MODIFIED_SUDDEN_DEATH)
_TEN_MINUTES_FROM = min(r.first_season for r in OVERTIME_FORMATS["REG"] if r.period_seconds == 600)
FG_ERA_BREAKS = np.array([2004.0, 2009.0, 2014.0, 2023.0])  # helper_fg_model.R fg_era()

OUT_FEATURES = ["yardline_100", "down", "ydstogo", "posteam_spread", "season_c"]
DUR_FEATURES = [*OUT_FEATURES, *OT_OUTCOMES]

#: Columns the overtime model needs. ``fixed_drive`` may stand in for ``drive``.
OT_REQUIRED_COLUMNS: tuple[str, ...] = (
    "qtr",
    "season",
    "game_id",
    "posteam",
    "down",
    "ydstogo",
    "yardline_100",
    "game_seconds_remaining",
    "score_differential",
)

_MODELS = Path(__file__).resolve().parent / "models"


class _Tables(NamedTuple):
    dp: dict[str, np.ndarray]  # key -> Q[ty, p, di, spread, time]
    fg_prob_table: np.ndarray  # [99 yardlines x era/roof]
    fg_cols: tuple[str, ...]
    kick_start: np.ndarray
    shape: dict[str, float]
    dur_unit: float


@lru_cache(maxsize=1)
def _tables() -> _Tables:
    with np.load(_MODELS / "ot_wp_tables.npz", allow_pickle=False) as z:
        keys = [str(k) for k in z["dp_keys"]]
        dp_q = z["dp_q"]
        return _Tables(
            dp={k: dp_q[i] for i, k in enumerate(keys)},
            fg_prob_table=z["fg_prob_table"],
            fg_cols=tuple(str(c) for c in z["fg_cols"]),
            kick_start=z["kick_start"],
            shape=dict(zip(OT_OUTCOMES, (float(x) for x in z["shape"]), strict=True)),
            dur_unit=float(z["dur_unit"]),
        )


def _find_interval(x: np.ndarray, breaks: np.ndarray) -> np.ndarray:
    """R ``findInterval(x, breaks)``: how many breaks are <= x (NaN stays NaN)."""
    out: np.ndarray = np.searchsorted(breaks, x, side="right").astype(np.float64)
    out[np.isnan(x)] = np.nan
    return out


def _ot_rule(season: np.ndarray, post: np.ndarray) -> np.ndarray:
    """``ot_rule()``: the overtime rule of each game (a missing season is ``SD``)."""
    with np.errstate(invalid="ignore"):
        both = (post & (season >= _BOTH_POST_FROM)) | (~post & (season >= _BOTH_REG_FROM))
        msd = (post & (season >= _MSD_POST_FROM)) | (~post & (season >= _MSD_REG_FROM))
    return np.where(both, "BOTH", np.where(msd, "MSD", "SD"))


def _ot_rule_key(season: np.ndarray, post: np.ndarray) -> np.ndarray:
    """``ot_rule_key()``: ``rule|period length|kickoff regime``; ``None`` without a season."""
    rule = _ot_rule(season, post)
    with np.errstate(invalid="ignore"):
        length = np.where(~post & (season >= _TEN_MINUTES_FROM), 600, 900)
    kick: np.ndarray = _find_interval(season, OT_KICK_FIRST) + 1
    return np.array(
        [None if np.isnan(k) else f"{r}|{n}|{int(k)}" for r, n, k in zip(rule, length, kick, strict=True)],
        dtype=object,
    )


def _ot_season_type(game_id: pl.Series, season: np.ndarray) -> np.ndarray:
    """``ot_season_type()``: ``POST`` when the week in the game id is past the regular season."""
    wk = game_id.cast(pl.Utf8).str.slice(5, 2).cast(pl.Float64, strict=False).to_numpy()
    with np.errstate(invalid="ignore"):
        last = np.where(season >= FIRST_18_WEEK_SEASON, 18, 17)
        return np.where(wk > last, "POST", "REG")


def _ot_map_d(x: np.ndarray) -> np.ndarray:
    """``ot_map_d()``: index (0-based) of the nearest value of ``OT_D_SET``; ties go up; -1 for NaN."""
    x = np.asarray(x, dtype=np.float64)
    dist = np.abs(x[:, None] - OT_D_SET[None, :]) - 1e-6 * OT_D_SET[None, :]
    out = np.argmin(np.where(np.isnan(dist), np.inf, dist), axis=1)
    out[np.isnan(x)] = -1
    return out


def _ot_end_value(d: float) -> float:
    """``ot_end_value()``: 1 ahead, 0 behind, 0.5 tied."""
    return 1.0 if d > 0 else 0.0 if d < 0 else 0.5


_Trans = list[tuple[float, Optional[float], int, int, int]]


def _term(v: float, w: float = 1.0) -> tuple[float, Optional[float], int, int, int]:
    return (w, v, 0, 0, 0)


def _cont(ty: int, p2: int, d2: float, w: float = 1.0) -> tuple[float, Optional[float], int, int, int]:
    return (w, None, ty, p2, int(_ot_map_d(np.array([d2]))[0]))


def _ot_trans(rule: str, p: int, d: float, kind: str) -> _Trans:
    """``ot_trans()``: the results of a finished possession for the team that had the ball.

    Each component is ``(weight, terminal value or None, ty, p, di)``; a component without a
    terminal value continues with the other team's possession in table ``ty`` (1-based), number
    ``p`` (1-based), score index ``di`` (0-based).
    """
    if kind == "STOP":
        if rule == "SD":
            return [_cont(2, 3, 0.0)]
        if p == 2 and d < 0:
            return [_term(0.0)]
        return [_cont(2, min(p + 1, 3), -d)]
    pts = 7.0 if kind == "TD" else 3.0
    if rule == "SD":
        return [_term(1.0)]
    if p == 1:
        if rule == "MSD" and pts == 7:
            return [_term(1.0)]
        return [_cont(1, 2, -(d + pts))]
    if p == 2:
        return _ot_trans_answer(d + pts)
    return [_term(1.0)]


def _ot_trans_answer(d2: float) -> _Trans:
    """The second possession scored and now leads, trails or is level by ``d2``."""
    if d2 > 0:
        return [_term(1.0)]
    if d2 == 0:
        return [_cont(1, 3, 0.0)]
    if d2 == -1:
        # TD but still trailing by one after a team scored TD + 2: go for two from the 2
        return [_cont(1, 3, 0.0, w=TWO_POINT_PROB_FROM_2), _term(0.0, w=1 - TWO_POINT_PROB_FROM_2)]
    return [_term(0.0)]


def _ot_q_interp_rows(qm: np.ndarray, s: np.ndarray, tn: np.ndarray) -> np.ndarray:
    """``ot_q_interp_rows()``: interpolate a stored [spread x time] table at spread ``s[r]`` and the times of row r of ``tn``."""
    n_s = OT_S_GRID.size
    sc = np.minimum(np.maximum(s, OT_S_GRID[0]), OT_S_GRID[-1])
    pos = (sc - OT_S_GRID[0]) / (OT_S_GRID[1] - OT_S_GRID[0]) + 1
    i0 = np.minimum(np.floor(pos), n_s - 1)  # 1-based as in R
    fs = pos - i0
    i0i = i0.astype(np.intp) - 1
    rows = qm[i0i, :] * (1 - fs)[:, None] + qm[i0i + 1, :] * fs[:, None]
    nt = qm.shape[1]
    tp = np.minimum(np.maximum(tn / OT_T_STRIDE, 0), nt - 1) + 1
    k0 = np.minimum(np.floor(tp), nt - 1)
    ft = tp - k0
    k0i = k0.astype(np.intp) - 1
    return np.take_along_axis(rows, k0i, axis=1) * (1 - ft) + np.take_along_axis(rows, k0i + 1, axis=1) * ft


def _ot_q_interp(qm: np.ndarray, s: float, tn: float) -> float:
    """``ot_q_interp()`` for one spread and one time."""
    return float(_ot_q_interp_rows(qm, np.array([s]), np.array([[tn]]))[0, 0])


def _ot_tempo(secs: np.ndarray) -> np.ndarray:
    """``ot_tempo()``: the share of its normal time a possession takes with ``secs`` left."""
    return np.interp(
        secs,
        [0.0, 45.0, 75.0, 105.0, 150.0, 210.0, 270.0, 330.0],
        [0.17, 0.17, 0.28, 0.39, 0.48, 0.65, 0.82, 1.0],
    )


_UPPER = (np.arange(1, OT_N + 1) + 0.5) * OT_STEP


def _ot_pmf(mu: np.ndarray, shape: float) -> np.ndarray:
    """``ot_pmf()``: probability that a possession with mean time ``mu`` ends at each node (gamma)."""
    scale = np.maximum(mu, 3) / shape
    cdf = gammainc(shape, _UPPER[None, :] / scale[:, None])  # R pgamma(up, shape, scale = scale)
    return np.diff(cdf, axis=1, prepend=0.0)


def _ot_go_prob(ydstogo: np.ndarray) -> np.ndarray:
    """``ot_go_prob()``: 4th down conversion probability for a team that has to go for it."""
    x = 0.75 - 0.17 * np.minimum(ydstogo, 30)
    return 1 / (1 + np.exp(-x))


def _ot_apply_must_score(p: np.ndarray, pun: np.ndarray, c: np.ndarray, r1: np.ndarray, r2: np.ndarray) -> np.ndarray:
    """``ot_apply_must_score()``: a team that must score converts instead of punting."""
    gain1 = pun * c * r1
    gain2 = pun * c * r2
    p = p.copy()
    p[:, 0] += gain1
    p[:, 1] += gain2
    p[:, 4] -= gain1 + gain2
    return p


class _DrivePreds(NamedTuple):
    p: np.ndarray  # [n x 5] TD, FG, SAF, OPPTD, STOP
    pun: np.ndarray
    mu: np.ndarray  # [n x 5] expected remaining drive time per outcome
    r1: np.ndarray
    r2: np.ndarray


def _collapse(p6: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """``ot_collapse_preds()``: fold the punt class into STOP."""
    return np.column_stack([p6[:, :4], p6[:, 4] + p6[:, 5]]), p6[:, 5]


def _ot_drive_preds(feat: np.ndarray, cont_feat: np.ndarray) -> _DrivePreds:
    """``ot_drive_preds()``: drive outcome probabilities and remaining drive time per outcome."""
    from xgboost import DMatrix

    from sportsdataverse.nfl.ep_wp import _load_model

    n = feat.shape[0]
    # xgboost predicts in float32; R hands back doubles, so do every product in float64
    p6 = (
        _load_model("ot_wp_out.ubj")
        .predict(DMatrix(np.vstack([feat, cont_feat]), feature_names=OUT_FEATURES))
        .astype(np.float64)
        .reshape(2 * n, 6)
    )
    p, pun = _collapse(p6[:n])
    r, _ = _collapse(p6[n:])
    k = len(OT_OUTCOMES)
    onehot = np.repeat(np.eye(k), n, axis=0)
    dur = (
        _load_model("ot_wp_dur.ubj")
        .predict(DMatrix(np.hstack([np.tile(feat, (k, 1)), onehot]), feature_names=DUR_FEATURES))
        .astype(np.float64)
    )
    # the duration model predicts in units of `dur_unit` seconds; R fills the matrix column-wise
    mu = np.maximum(dur * _tables().dur_unit - 5, 3).reshape(k, n).T
    return _DrivePreds(p=p, pun=pun, mu=mu, r1=r[:, 0], r2=r[:, 1])


def _ot_rows_scrimmage(
    q: np.ndarray,
    rule: str,
    p: int,
    di: int,
    secs: np.ndarray,
    s: np.ndarray,
    probs: np.ndarray,
    mu: np.ndarray,
) -> np.ndarray:
    """``ot_rows_scrimmage()``: value to the team with the ball in the middle of a possession.

    The rows share the rules, possession number and score; they differ in clock, spread,
    outcome probabilities and drive times.
    """
    shape = _tables().shape
    d = float(OT_D_SET[di])
    j = np.arange(1, OT_N + 1)[None, :]
    # the last snap has to happen before the clock expires, so a possession can still finish up
    # to one play after time has run out
    tt = secs[:, None] / OT_STEP - j
    tleft = np.maximum(tt, 0)
    past = tt <= -1
    tempo = _ot_tempo(secs)
    val = np.zeros(secs.size)
    for o in (0, 1, 4):
        kind = OT_OUTCOMES[o]
        pm = _ot_pmf(mu[:, o] * tempo, shape[kind])
        pm_sum = np.where(past, 0.0, pm).sum(axis=1)
        v = np.zeros(secs.size)
        for w, term_val, ty, p2, di2 in _ot_trans(rule, p, d, kind):
            if term_val is None:
                qv = _ot_q_interp_rows(q[ty - 1, p2 - 1, di2], -s, tleft)
                v = v + w * np.where(past, 0.0, pm * (1 - qv)).sum(axis=1)
            else:
                v = v + w * term_val * pm_sum
        val = val + probs[:, o] * (v + (1 - pm_sum) * _ot_end_value(d))
    # SAF / OPPTD: the other team scored and wins
    return val


def _ot_row_post_score(q: np.ndarray, rule: str, p: int, d2: float, secs: float, s: float) -> float:
    """``ot_row_post_score()``: value to the scoring team once the try is resolved."""
    if d2 > 0:
        if p == 1 and rule == "BOTH":
            return 1 - _ot_q_interp(q[0, 1, int(_ot_map_d(np.array([-d2]))[0])], -s, secs / OT_STEP)
        return 1.0
    if d2 == 0 and p == 2:
        return 1 - _ot_q_interp(q[0, 2, 0], -s, secs / OT_STEP)
    if d2 < 0:
        return 0.0
    return 0.5


def _two_point_prob(yardline_100: np.ndarray) -> np.ndarray:
    """``two_point_prob()`` (helper_add_ep_wp.R): make probability of a try lined up at ``yardline_100``."""
    with np.errstate(invalid="ignore"):
        return np.where(yardline_100 <= 1, 0.58, np.where(yardline_100 >= 6, 0.20, TWO_POINT_PROB_FROM_2))


def _wp_kickoff_start(season: np.ndarray) -> np.ndarray:
    """``wp_kickoff_start()`` (helper_add_vegas_wp.R): the receiving team's typical first snap."""
    kick_start = _tables().kick_start
    regime: np.ndarray = _find_interval(season, OT_KICK_FIRST) + 1
    regime[np.isnan(regime)] = kick_start.size  # without a season use the current rules
    return kick_start[regime.astype(np.intp) - 1]


def fg_make_prob(season: np.ndarray, roof: np.ndarray | Sequence[str | None], yardline_100: np.ndarray) -> np.ndarray:
    """``fg_make_prob()`` (helper_fg_model.R): probability that a field goal from ``yardline_100`` is good.

    A missing season is the most recent kicking era, a missing roof is outdoors.
    """
    t = _tables()
    era: np.ndarray = _find_interval(season, FG_ERA_BREAKS) + 1
    era[np.isnan(era)] = FG_ERA_BREAKS.size + 1
    outdoors = np.array([r is None or r == "outdoors" for r in roof])
    names = [f"era{int(e)}_{'outdoors' if o else 'indoors'}" for e, o in zip(era, outdoors, strict=True)]
    col = np.array([t.fg_cols.index(nm) for nm in names], dtype=np.intp)
    row = np.minimum(np.maximum(np.round(yardline_100), 1), 99)
    out = np.full(row.size, np.nan)
    ok = ~np.isnan(row)
    out[ok] = t.fg_prob_table[row[ok].astype(np.intp) - 1, col[ok]]
    return out


def pat_make_prob(season: np.ndarray, roof: Sequence[Optional[str]]) -> np.ndarray:
    """``make_pat_prob`` of ``add_wp_variables()``: a one point kick is a field goal from the 15 since 2015, the 2 before.

    A missing season has no spot, so its make probability is NaN (R's ``fifelse()`` keeps the NA).
    """
    with np.errstate(invalid="ignore"):
        pat_spot = np.where(season >= PAT_FIRST_SEASON_FROM_15, 15.0, np.where(np.isnan(season), np.nan, 2.0))
    return fg_make_prob(season, roof, pat_spot)


def ot_possession_number(df: pl.DataFrame, *, prefer_fixed_drive: bool = False) -> np.ndarray:
    """``ot_possession_number()``: possession number of each overtime row (NaN outside overtime).

    A possession starts when the drive changes, or when the team with the ball changes inside a
    drive (a turnover recovered right away). Kickoff rows carry the kicking team, so they don't
    change possession; rows without a team (timeouts, end of period) don't either.

    nflfastR's function reads ``fixed_drive`` when the frame has it, else ``drive``. Its pbp path
    adds wp and air WPA before ``fixed_drive`` exists, so there it reads ``drive``; its calculator
    runs on a finished frame and reads ``fixed_drive``. The two differ on some published games
    (2015_06_DEN_CLE), so the pbp callers keep the default and the calculator passes
    ``prefer_fixed_drive=True``.

    Args:
        df: The frame, with ``game_id``, ``qtr``, ``posteam`` and ``drive`` or ``fixed_drive``.
        prefer_fixed_drive: Read ``fixed_drive`` when present (the calculator); else ``drive``
            when present (the pbp path).

    Returns:
        The possession number of each row, NaN outside overtime.
    """
    n = df.height
    if prefer_fixed_drive and "fixed_drive" in df.columns:
        drive_col = "fixed_drive"
    else:
        drive_col = "drive" if "drive" in df.columns else "fixed_drive"
    dr = df[drive_col].cast(pl.Float64).to_numpy().copy()
    ot = (df["qtr"].cast(pl.Float64) > 4).fill_null(False).to_numpy()
    is_kick = (
        (df["kickoff_attempt"].cast(pl.Float64) == 1).fill_null(False).to_numpy()
        if "kickoff_attempt" in df.columns
        else np.zeros(n, dtype=bool)
    )
    team = df["posteam"].cast(pl.Utf8).to_list()
    games = df["game_id"].cast(pl.Utf8).to_list()
    dr[~ot] = np.nan
    seg_state: dict[tuple[str, float], list] = {}  # (game, drive) -> [last team, segment]
    ids = np.full(n, np.nan)
    for i in range(n):
        if np.isnan(dr[i]):
            continue
        state = seg_state.setdefault((games[i], dr[i]), [None, 0])
        tm = None if (not ot[i] or is_kick[i]) else team[i]
        if tm is not None:
            if state[0] is not None and tm != state[0]:
                state[1] += 1
            state[0] = tm
        ids[i] = dr[i] + state[1] / 1000
    out = np.full(n, np.nan)
    by_game: dict[str, list[int]] = {}
    for idx in np.flatnonzero(~np.isnan(ids)):
        by_game.setdefault(games[idx], []).append(int(idx))
    for rows in by_game.values():
        uniq = np.unique(ids[rows])
        out[rows] = np.searchsorted(uniq, ids[rows]) + 1
    return out


class _OtState(NamedTuple):
    """The sanitized states ``_ot_wp_states`` values (one entry per row)."""

    key: np.ndarray
    rule: np.ndarray
    s: np.ndarray
    secs: np.ndarray
    di: np.ndarray
    p: np.ndarray
    kind: np.ndarray
    yardline: np.ndarray
    down: np.ndarray
    ydstogo: np.ndarray
    p_fg: np.ndarray


def _ot_sanitize(st: dict[str, np.ndarray], use_spread: bool) -> _OtState:
    """The state as ``ot_wp_states()`` cleans it: clamped spread and clock, mapped score, possession."""
    n = st["season"].size
    post = st["post"]
    rule = _ot_rule(st["season"], post)
    s = st["spread"].copy() if use_spread else np.zeros(n)
    s[np.isnan(s)] = 0
    s = np.minimum(np.maximum(s, OT_S_GRID[0]), OT_S_GRID[-1])
    secs = np.minimum(np.maximum(st["secs"], 0), OT_N * OT_STEP)
    # Postseason periods are repeated until there is a winner, so the end of a period has no value
    # of its own: value those states as if there were lots of time left.
    secs[post] = OT_N * OT_STEP
    di = _ot_map_d(st["d"])
    p = np.minimum(np.maximum(st["phase"], 1), 3)
    p[rule == "SD"] = 3
    di[(rule == "SD") & (di >= 0)] = 0
    p[(p == 1) & (di != 0)] = 2
    p[(p == 3) & (di != 0)] = 2

    kind = st["kind"].copy()
    yardline: np.ndarray = st["yardline_100"].astype(np.float64).copy()
    down: np.ndarray = st["down"].astype(np.float64).copy()
    ydstogo: np.ndarray = st["ydstogo"].astype(np.float64).copy()
    p_fg: np.ndarray = st["p_fg"].astype(np.float64).copy()
    # A kickoff is valued as the receiving team's 1st and 10 at the typical start after a kickoff.
    ko = kind == "kickoff"
    if ko.any():
        kind[ko] = "scrimmage"
        yardline[ko] = _wp_kickoff_start(st["season"][ko])
        down[ko] = 1
        ydstogo[ko] = 10
        p_fg[ko] = np.nan
    return _OtState(_ot_rule_key(st["season"], post), rule, s, secs, di, p, kind, yardline, down, ydstogo, p_fg)


def _ot_scrimmage_outcomes(
    x: _OtState, season: np.ndarray, scrim: np.ndarray
) -> tuple[Optional[np.ndarray], Optional[np.ndarray]]:
    """Drive outcome probabilities and mean durations of the scrimmage rows, with the 4th-down and late kicks."""
    if scrim.size == 0:
        return None, None
    feat = np.column_stack(
        [
            np.minimum(np.maximum(x.yardline[scrim], 1), 99),
            x.down[scrim],
            np.minimum(x.ydstogo[scrim], 30),
            x.s[scrim],
            np.minimum(np.maximum(season[scrim], 2006), 2026),
        ]
    )
    # state of a fresh drive after a conversion
    y_new = np.maximum(feat[:, 0] - np.where(feat[:, 1] == 4, feat[:, 2], 8), 1)
    cont_feat = feat.copy()
    cont_feat[:, 0] = y_new
    cont_feat[:, 1] = 1
    cont_feat[:, 2] = np.minimum(y_new, 10)
    dpred = _ot_drive_preds(feat, cont_feat)
    probs, mu = dpred.p, dpred.mu.copy()
    # teams that have to score do not punt
    must = (x.p[scrim] == 2) & (x.di[scrim] > 0)
    cc = np.where(feat[:, 1] == 4, _ot_go_prob(feat[:, 2]), OT_GO_AVG)
    # 4th down with a short clock: nobody punts. In range the offense kicks a field goal (if that
    # helps), otherwise it goes for it.
    sc = x.secs[scrim]
    dd = x.di[scrim]
    pf = x.p_fg[scrim]
    fourth = feat[:, 1] == 4
    with np.errstate(invalid="ignore"):
        kick = (
            fourth
            & ~np.isnan(pf)
            & np.isin(dd, (0, 1))
            & (((sc <= 45) & (pf >= 0.1)) | ((x.p[scrim] == 2) & (dd == 1) & (pf >= 0.55)))
        )
    late_go = fourth & (sc <= 45) & ~kick
    must = (must | late_go) & ~kick
    if must.any():
        probs[must] = _ot_apply_must_score(probs[must], dpred.pun[must], cc[must], dpred.r1[must], dpred.r2[must])
    if kick.any():
        probs[kick] = np.column_stack(
            [np.zeros(kick.sum()), pf[kick], np.zeros(kick.sum()), np.zeros(kick.sum()), 1 - pf[kick]]
        )
        mu[kick] = 4
    return probs, mu


def _ot_value_scrimmage(out: np.ndarray, x: _OtState, valid: np.ndarray, scrim: np.ndarray, st: dict) -> None:
    """Value the scrimmage rows in place, in groups that share the rules, possession and score."""
    t = _tables()
    probs, mu = _ot_scrimmage_outcomes(x, st["season"], scrim)
    if probs is None or mu is None:
        return  # no scrimmage rows
    pos_in_scrim: np.ndarray = np.full(out.size, -1, dtype=np.intp)
    pos_in_scrim[scrim] = np.arange(scrim.size)
    groups: dict[tuple[str, int, int], list[int]] = {}
    for i in np.flatnonzero(valid & (x.kind == "scrimmage")):
        groups.setdefault((x.key[i], int(x.p[i]), int(x.di[i])), []).append(int(i))
    for (k, pp, dd_), rows in groups.items():
        for start in range(0, len(rows), 2000):  # bound the [rows x time nodes] matrices
            i = np.array(rows[start : start + 2000])
            q = t.dp[k]
            ii = pos_in_scrim[i]
            out[i] = _ot_rows_scrimmage(q, x.rule[i[0]], pp, dd_, x.secs[i], x.s[i], probs[ii], mu[ii])
            # The offense can always kick a field goal instead: on 4th down that is the usual
            # choice, and with a play or two left it is the choice on any down. Never go below it.
            kk = i[~np.isnan(x.p_fg[i]) & ((x.down[i] == 4) | (x.secs[i] <= 12))]
            if kk.size > 0:
                m = kk.size
                kick_probs = np.column_stack([np.zeros(m), x.p_fg[kk], np.zeros(m), np.zeros(m), 1 - x.p_fg[kk]])
                kick_val = _ot_rows_scrimmage(
                    q, x.rule[i[0]], pp, dd_, x.secs[kk], x.s[kk], kick_probs, np.full((m, 5), 4.0)
                )
                out[kk] = np.maximum(out[kk], kick_val)


def _ot_wp_states(st: dict[str, np.ndarray], use_spread: bool) -> np.ndarray:
    """``ot_wp_states()``: overtime WP of the team with the ball for each state in ``st``.

    ``st`` holds equal-length arrays: season, post (bool), kind ("scrimmage", "kickoff", "pat",
    "twopt" or None), yardline_100, down, ydstogo, secs, d, spread, phase, p_make, p_fg.
    """
    t = _tables()
    n = st["season"].size
    out = np.full(n, np.nan)
    if n == 0:
        return out
    x = _ot_sanitize(st, use_spread)
    has_dp = np.array([k is not None and k in t.dp for k in x.key])
    valid = has_dp & ~np.isnan(x.secs) & (x.di >= 0)
    _ot_value_scrimmage(out, x, valid, np.flatnonzero(x.kind == "scrimmage"), st)
    for i in np.flatnonzero(valid & np.isin(x.kind, ("pat", "twopt"))):
        q = t.dp[x.key[i]]
        add = 1.0 if x.kind[i] == "pat" else 2.0
        pm = st["p_make"][i] if x.kind[i] == "pat" else float(_two_point_prob(x.yardline[i : i + 1])[0])
        d = float(st["d"][i])
        made = _ot_row_post_score(q, x.rule[i], int(x.p[i]), d + add, x.secs[i], x.s[i])
        missed = _ot_row_post_score(q, x.rule[i], int(x.p[i]), d, x.secs[i], x.s[i])
        out[i] = pm * made + (1 - pm) * missed
    return out


def _f64(df: pl.DataFrame, col: str) -> np.ndarray:
    if col not in df.columns:
        return np.full(df.height, np.nan)
    return df[col].cast(pl.Float64, strict=False).to_numpy().astype(np.float64)


def _contains(df: pl.DataFrame, col: str, text: str) -> pl.Expr:
    return (
        pl.col(col).cast(pl.Utf8).str.contains(text, literal=True)
        if col in df.columns
        else pl.lit(None, dtype=pl.Boolean)
    )


def _not_null(df: pl.DataFrame, col: str) -> pl.Expr:
    return pl.col(col).is_not_null() if col in df.columns else pl.lit(False)


def _try_kind_exprs(df: pl.DataFrame) -> tuple[pl.Expr, pl.Expr, pl.Expr]:
    """The kickoff, one point try and two point try rows of :func:`_try_kinds`, as boolean expressions.

    A missing value is ``False`` (R's ``which()``); a row can be both a one and a two point try here.
    nflfastR's try text and try result tests carry no down guard. Here they need a row without a down:
    on nflverse's play-by-play no row with a down matches them (1999-2025), but ESPN's text folds the
    try into the touchdown row ("... TOUCHDOWN.M.Prater extra point is GOOD"), which
    :func:`~sportsdataverse.nfl.espn_nfl_pbp_nflverse` keeps as the touchdown's ``desc``.
    """
    kick_att = (
        pl.col("kickoff_attempt").cast(pl.Float64)
        if "kickoff_attempt" in df.columns
        else pl.lit(None, dtype=pl.Float64)
    )
    play_type = pl.col("play_type").cast(pl.Utf8) if "play_type" in df.columns else pl.lit(None, dtype=pl.Utf8)
    no_down = pl.col("down").is_null()
    pat_formation = (kick_att == 0) & ~_contains(df, "desc", "Onside Kick") & no_down
    pat = (pat_formation & _contains(df, "desc", "Kick formation")) | (
        no_down & (_contains(df, "desc", "extra point") | _not_null(df, "extra_point_result"))
    )
    two_pt = (pat_formation & _contains(df, "desc", "Pass formation")) | (
        no_down & (_contains(df, "desc", "TWO-POINT CONVERSION ATTEMPT") | _not_null(df, "two_point_conv_result"))
    )
    kickoff = (play_type == "kickoff") | (kick_att == 1)
    return kickoff.fill_null(False), pat.fill_null(False), two_pt.fill_null(False)


def _try_kinds(df: pl.DataFrame) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """The kickoff, one point try and two point try rows as ``add_wp_variables`` finds them.

    While scoring WP nflfastR briefly sets ``kickoff_attempt = 1`` on the row before a re-kicked
    kickoff (``helper_add_nflscrapr_mutations.R``) and restores it afterward; the published flag,
    which is what this reads, is the restored one.
    """
    kickoff, pat, two_pt = _try_kind_exprs(df)
    flags = df.select(kickoff.alias("ko"), pat.alias("pat"), two_pt.alias("two"))
    two = flags["two"].to_numpy()
    return flags["ko"].to_numpy(), flags["pat"].to_numpy() & ~two, two


def ot_win_probability(df: pl.DataFrame) -> tuple[np.ndarray, np.ndarray]:
    """Overtime ``wp`` / ``vegas_wp`` for every row of an nflverse-shape frame (``add_ot_wp_vectors()``).

    Rows outside overtime, and overtime rows that have no state to value (no team with the ball,
    no possession number: timeouts, end of period), get NaN.

    Args:
        df: nflverse-shape play-by-play with :data:`OT_REQUIRED_COLUMNS` plus ``drive`` or
            ``fixed_drive``. Optional: ``kickoff_attempt``, ``play_type``, ``desc``,
            ``extra_point_result``, ``two_point_conv_result`` (the kickoff and try rows),
            ``roof`` (field goal make probability; missing is outdoors), ``spread_line`` and
            ``home_team`` (``vegas_wp``; a missing spread line is 1.5 for the home team, as
            nflfastR's ``prepare_wp_data()``) and ``season_type`` (else read from the week in
            ``game_id``).

    Returns:
        ``(wp, vegas_wp)``: float arrays of length ``df.height``.
    """
    n = df.height
    wp = np.full(n, np.nan)
    vegas = np.full(n, np.nan)
    qtr = _f64(df, "qtr")
    with np.errstate(invalid="ignore"):
        ot = qtr > 4
    if not ot.any():
        return wp, vegas

    season = _f64(df, "season")
    post = _is_post(df, season)
    posteam = df["posteam"].cast(pl.Utf8)
    has_team = posteam.is_not_null().to_numpy()
    down = _f64(df, "down")
    ko, pat, two = _try_kinds(df)
    kind = np.full(n, None, dtype=object)
    kind[~np.isnan(down) & has_team] = "scrimmage"
    kind[ko & ot] = "kickoff"
    kind[pat & ot] = "pat"
    kind[two & ot] = "twopt"
    kind[~has_team] = None

    roof = df["roof"].cast(pl.Utf8).to_list() if "roof" in df.columns else [None] * n
    yardline = _f64(df, "yardline_100")
    p_make = pat_make_prob(season, roof)
    p_fg = fg_make_prob(season, roof, yardline)

    if "spread_line" in df.columns and "home_team" in df.columns:
        spread_line = _f64(df, "spread_line")
        spread_line[np.isnan(spread_line)] = 1.5
        # R: fifelse(home == 1, spread_line, -spread_line), so an unknown home team leaves no spread
        home = (posteam == df["home_team"].cast(pl.Utf8)).to_numpy().astype(float)
        spread = np.where(has_team & ~np.isnan(home), np.where(home == 1, spread_line, -spread_line), np.nan)
    else:
        spread = np.full(n, np.nan)

    phase = ot_possession_number(df)
    keep = np.flatnonzero(ot & np.array([k is not None for k in kind]) & ~np.isnan(phase))
    if keep.size == 0:
        return wp, vegas
    st = {
        "season": season[keep],
        "post": post[keep],
        "kind": kind[keep],
        "yardline_100": yardline[keep],
        "down": down[keep],
        "ydstogo": _f64(df, "ydstogo")[keep],
        "secs": _f64(df, "game_seconds_remaining")[keep],
        "d": _f64(df, "score_differential")[keep],
        "spread": spread[keep],
        "phase": phase[keep],
        "p_make": p_make[keep],
        "p_fg": p_fg[keep],
    }
    wp[keep] = _ot_wp_states(st, use_spread=False)
    vegas[keep] = _ot_wp_states(st, use_spread=True)
    return wp, vegas


def ot_air_wp(pass_df: pl.DataFrame, phase: np.ndarray, pass_time: float) -> np.ndarray:
    """Air WP of overtime passes: the value of the state the ball reaches (``add_ot_air_wp()``).

    The ball moves by ``air_yards``: reaching the line to gain is a first down, else the next
    down; a 4th down throw short of it is a turnover on downs, valued from the other team (whose
    possession it starts) and flipped back. A turnover on the second possession while trailing
    loses the game, and a regular-season pass at the end of the period is decided by the score.
    ``wp`` (and with it air WPA) ignores the spread, so air WP does too.

    Args:
        pass_df: The pass rows (``air_yards`` not null) with ``qtr``, ``season``, ``game_id``,
            ``down``, ``ydstogo``, ``yardline_100``, ``air_yards``, ``game_seconds_remaining``
            and ``score_differential``; ``season_type`` is optional.
        phase: The overtime possession number of each pass row
            (:func:`ot_possession_number` of the whole frame, at the pass rows).
        pass_time: Seconds the pass takes off the clock.

    Returns:
        Air WP per pass row; NaN outside overtime and without a down or possession number.
    """
    air_wp = np.full(pass_df.height, np.nan)
    qtr = _f64(pass_df, "qtr")
    down = _f64(pass_df, "down")
    with np.errstate(invalid="ignore"):
        idx = np.flatnonzero((qtr > 4) & ~np.isnan(phase) & ~np.isnan(down))
    if idx.size == 0:
        return air_wp
    season = _f64(pass_df, "season")[idx]
    post = _is_post(pass_df, _f64(pass_df, "season"))[idx]
    down = down[idx]
    ph = phase[idx]
    air = _f64(pass_df, "air_yards")[idx]
    ytg = _f64(pass_df, "ydstogo")[idx]
    sd = _f64(pass_df, "score_differential")[idx]
    secs = _f64(pass_df, "game_seconds_remaining")[idx] - pass_time
    with np.errstate(invalid="ignore"):
        to = (down == 4) & (air < ytg)
        first = air >= ytg
    new_y = _f64(pass_df, "yardline_100")[idx] - air
    rule = _ot_rule(season, post)
    m = idx.size
    st = {
        "season": season,
        "post": post,
        "kind": np.full(m, "scrimmage", dtype=object),
        "yardline_100": np.minimum(np.maximum(np.where(to, 100 - new_y, new_y), 1), 99),
        "down": np.where(to | first, 1.0, down + 1),
        "ydstogo": np.where(to | first, 10.0, ytg - air),
        "secs": secs,
        "d": np.where(to, -sd, sd),
        "spread": np.full(m, np.nan),
        "phase": np.where(to, np.where(rule == "SD", 3.0, np.minimum(ph + 1, 3)), ph),
        "p_make": np.full(m, np.nan),
        "p_fg": np.full(m, np.nan),
    }
    w = _ot_wp_states(st, use_spread=False)
    # a turnover in the second possession while trailing ends the game
    with np.errstate(invalid="ignore"):
        lost = to & (ph == 2) & (sd < 0) & (rule != "SD")
        over = (secs <= 0) & ~post  # the game is over when the clock runs out in the regular season
    w = np.where(to, 1 - w, w)
    w[lost] = 0.0
    w[over] = [_ot_end_value(x) for x in sd[over]]
    air_wp[idx] = w
    return air_wp


def _is_post(df: pl.DataFrame, season: np.ndarray) -> np.ndarray:
    """Postseason rows: the ``season_type`` column, else (also for a null cell) the week in ``game_id``.

    nflfastR's pbp path reads only the ``game_id`` week (``ot_season_type()``); the column comes first here
    because a frame's ids need not be nflverse ``game_id`` strings. On nflverse pbp the two agree.
    """
    from_id = _ot_season_type(df["game_id"], season) == "POST"
    if "season_type" not in df.columns:
        return from_id
    col = df["season_type"].cast(pl.Utf8).str.to_uppercase()
    return np.where(col.is_null().to_numpy(), from_id, (col == "POST").fill_null(False).to_numpy())


def _calculator_post_and_phase(df: pl.DataFrame, rows: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """The calculator's season type (``season_type``, else the ``game_id`` week, else regular season) and
    possession number (``ot_possession``, else from ``game_id`` and ``drive``, else NaN) of ``rows``."""
    n = rows.size
    if "season_type" in df.columns:
        post = (df["season_type"].cast(pl.Utf8).str.to_uppercase() == "POST").fill_null(False).to_numpy()[rows]
    elif "game_id" in df.columns:
        post = _ot_season_type(df["game_id"], _f64(df, "season"))[rows] == "POST"
    else:
        post = np.zeros(n, dtype=bool)
    if "ot_possession" in df.columns:
        phase = _f64(df, "ot_possession")[rows]
    elif "game_id" in df.columns and "drive" in df.columns:
        phase = ot_possession_number(df, prefer_fixed_drive=True)[rows]
    else:
        phase = np.full(n, np.nan)
    return post, phase


def ot_calculator_win_probability(df: pl.DataFrame) -> Optional[tuple[np.ndarray, np.ndarray, np.ndarray]]:
    """Overtime rows of ``calculate_win_probability()`` (``calculate_ot_win_probability()``).

    Every overtime row is valued as a snap; there is no kickoff or try detection here (that is
    :func:`ot_win_probability`, the full-pbp path). The possession number comes from an
    ``ot_possession`` column, else from the drives (``game_id`` and ``drive``); the season type
    from ``season_type``, else from the week in ``game_id``, else regular season. ``vegas_wp``
    uses ``spread_line`` from the team with the ball.

    Args:
        df: The calculator's frame.

    Returns:
        ``None`` without overtime rows, else ``(rows, wp, vegas_wp)``: the overtime row indices
        and their values, NaN where a row has no state to value.

    Raises:
        ValueError: The frame has overtime rows but no ``season`` column.
    """
    if "qtr" not in df.columns:
        return None
    with np.errstate(invalid="ignore"):
        rows = np.flatnonzero(_f64(df, "qtr") > 4)
    if rows.size == 0:
        return None
    if "season" not in df.columns:
        raise ValueError("calculate_win_probability needs a season column to value overtime rows.")
    n = rows.size
    season = _f64(df, "season")[rows]
    post, phase = _calculator_post_and_phase(df, rows)
    down = _f64(df, "down")[rows]
    has_team = df["posteam"].is_not_null().to_numpy()[rows] if "posteam" in df.columns else np.zeros(n, dtype=bool)
    no_poss = np.isnan(phase) & ~np.isnan(down) & has_team
    if no_poss.any():
        warnings.warn(
            f"Can't value {int(no_poss.sum())} overtime row(s) without a possession number; add an "
            "ot_possession column (1, 2 or 3 for later possessions).",
            RuntimeWarning,
            stacklevel=3,
        )
    roof = df["roof"].cast(pl.Utf8).to_list() if "roof" in df.columns else [None] * df.height
    yardline = _f64(df, "yardline_100")[rows]
    if "spread_line" in df.columns and "posteam" in df.columns and "home_team" in df.columns:
        home = (df["posteam"].cast(pl.Utf8) == df["home_team"].cast(pl.Utf8)).to_numpy().astype(float)[rows]
        spread_line = _f64(df, "spread_line")[rows]
        # R: fifelse(home == 1, 1, -1) * spread_line, so an unknown home team leaves no spread
        spread = np.where(has_team & ~np.isnan(home), np.where(home == 1, spread_line, -spread_line), np.nan)
    else:
        spread = np.full(n, np.nan)
    st = {
        "season": season,
        "post": post,
        "kind": np.where(~np.isnan(down) & has_team, "scrimmage", None).astype(object),
        "yardline_100": yardline,
        "down": down,
        "ydstogo": _f64(df, "ydstogo")[rows],
        "secs": _f64(df, "game_seconds_remaining")[rows],
        "d": _f64(df, "score_differential")[rows],
        "spread": spread,
        "phase": phase,
        "p_make": np.full(n, np.nan),
        "p_fg": fg_make_prob(season, [roof[i] for i in rows], yardline),
    }
    wp = np.full(n, np.nan)
    vegas = np.full(n, np.nan)
    ok = np.flatnonzero(
        (st["kind"] != None) & ~np.isnan(phase) & ~np.isnan(st["d"]) & ~np.isnan(st["secs"])  # noqa: E711
    )
    if ok.size:
        sub = {k: v[ok] for k, v in st.items()}
        wp[ok] = _ot_wp_states(sub, use_spread=False)
        vegas[ok] = _ot_wp_states(sub, use_spread=True)
    return rows, wp, vegas


def missing_ot_inputs(df: pl.DataFrame) -> list[str]:
    """The :data:`OT_REQUIRED_COLUMNS` (and drive) a frame lacks."""
    missing = [c for c in OT_REQUIRED_COLUMNS if c not in df.columns]
    if "drive" not in df.columns and "fixed_drive" not in df.columns:
        missing.append("drive")
    return missing


def warn_missing(missing: list[str], n_ot: int) -> None:
    """Warn that ``n_ot`` overtime rows get no WP because of ``missing`` columns."""
    warnings.warn(
        f"overtime WP: missing {missing!r}; the {n_ot} overtime rows get null wp / vegas_wp.",
        RuntimeWarning,
        stacklevel=3,
    )


# --- the ESPN play frame (NFLPlayProcess) --------------------------------------------------------
# ESPN's plays are read as the states above, so ``wp`` / ``vegas_wp`` and ``wp_before`` / ``wp_after`` of a game's
# overtime come from the same model as nflverse's. A game without overtime has no rows here and keeps every value.

#: A touchdown row that already tells its try failed: "TWO-POINT CONVERSION ATTEMPT. ... ATTEMPT FAILS.",
#: "extra point is No Good" / "is Blocked", ESPN's "(Two-Point Run Conversion Failed)" / "(... PAT failed)".
_FAILED_TRY = r"(?i)\battempt fails\b|\b(?:extra point|pat|kick|conversion)\b[^.]*\b(?:no good|blocked|failed|missed)\b"
_TOUCHDOWN = 6.0
_FIELD_GOAL = 3.0


def _column(plays: pl.DataFrame, name: str) -> np.ndarray:
    return plays[name].cast(pl.Float64, strict=False).to_numpy().astype(np.float64)


def _flag(plays: pl.DataFrame, name: str) -> np.ndarray:
    if name not in plays.columns:
        return np.zeros(plays.height, dtype=bool)
    return (plays[name] == True).fill_null(False).to_numpy()  # noqa: E712


def _fill_from_neighbor(values: np.ndarray, home: np.ndarray, last: Optional[float] = None) -> np.ndarray:
    """Give a row without a state (a timeout, a try, the end of a period) the next row's value.

    With no later row to read, as on a timeout that is the newest row of a live game, it takes ``last``, the home
    team's value once the last play was over, or else the last row's. A value is restated for the row's own team.
    ``values`` and ``home`` hold the overtime rows in play order.
    """
    home_wp = pl.Series(np.where(home, values, 1 - values)).fill_nan(None).fill_null(strategy="backward")
    if last is not None and np.isfinite(last):
        home_wp = home_wp.fill_null(last)
    filled = home_wp.fill_null(strategy="forward").cast(pl.Float64).to_numpy()
    return np.where(home, filled, 1 - filled)


class _EspnOvertime:
    """The overtime rows of one game's ESPN play frame, valued by nflfastR's overtime model.

    Args:
        plays: ``NFLPlayProcess``'s play frame, in play order.
        possession: The overtime possession number of every play (NaN in regulation), as
            :func:`ot_possession_number` counts it; ``None`` without overtime.
    """

    def __init__(self, plays: pl.DataFrame, possession: Optional[np.ndarray]) -> None:
        self._plays = plays
        ot = (plays["period"].cast(pl.Float64) > 4).fill_null(False).to_numpy()
        self.rows: np.ndarray = np.flatnonzero(ot) if possession is not None else np.empty(0, dtype=np.intp)
        if self.rows.size == 0 or possession is None:
            return
        self._phase = possession
        self._season = _column(plays, "season")
        self._post = (
            (plays["seasonType"].cast(pl.Int64, strict=False) == 3).fill_null(False).to_numpy()
            if "seasonType" in plays.columns
            else np.zeros(plays.height, dtype=bool)
        )
        self._home_spread = np.nan_to_num(_column(plays, "homeTeamSpread"), nan=1.5)
        self._roof = plays["roof"].cast(pl.Utf8).to_list() if "roof" in plays.columns else [None] * plays.height
        self._start_home = _flag(plays, "start.is_home")
        self._kickoff = plays["type.text"].is_in(kickoff_vec).fill_null(False).to_numpy()

    def _value(
        self,
        rows: np.ndarray,
        *,
        kind: np.ndarray,
        home: np.ndarray,
        margin: np.ndarray,
        secs: np.ndarray,
        phase: np.ndarray,
        yardline: np.ndarray,
        down: np.ndarray,
        distance: np.ndarray,
        p_make: Optional[np.ndarray] = None,
        use_spread: bool = True,
    ) -> np.ndarray:
        """The model's value of each state for the team ``home`` names; NaN for a row with no state."""
        out = np.full(rows.size, np.nan)
        keep = np.flatnonzero(
            (kind != None) & np.isfinite(phase) & np.isfinite(margin) & np.isfinite(secs)  # noqa: E711
        )
        if keep.size == 0:
            return out
        at = rows[keep]
        spread = self._home_spread[at]
        roof = [self._roof[i] for i in at]
        states = {
            "season": self._season[at],
            "post": self._post[at],
            "kind": kind[keep],
            "yardline_100": yardline[keep],
            "down": down[keep],
            "ydstogo": distance[keep],
            "secs": secs[keep],
            "d": margin[keep],
            "spread": np.where(home[keep], spread, -spread),
            "phase": phase[keep],
            "p_make": np.full(keep.size, np.nan) if p_make is None else p_make[keep],
            "p_fg": fg_make_prob(self._season[at], roof, yardline[keep]),
        }
        out[keep] = _ot_wp_states(states, use_spread=use_spread)
        return out

    def put(self, scored: np.ndarray, values: np.ndarray) -> None:
        """Write the overtime rows' ``values`` into ``scored``, a regulation model's score of every play.

        A play without a state of its own holds a neighbor's value by now. Where no overtime play has one (a feed
        that names no drive), all of them keep their regulation scores.
        """
        valued = np.isfinite(values)
        scored[self.rows[valued]] = values[valued]

    def start(self, end_margin: np.ndarray, *, use_spread: bool = True) -> np.ndarray:
        """The start-of-play value of every overtime row, for the team that starts it with the ball.

        A kickoff is the receiving team's, valued at the usual start after a kickoff. A play that was run had time
        for it: ESPN stamps a last-second field goal 0:00, where the model sees a period already over.

        Args:
            end_margin: The end team's margin after each play of the whole frame, as :meth:`end` takes it.
            use_spread: ``False`` ignores the betting line (nflverse's ``wp``, not its ``vegas_wp``).
        """
        rows = self.rows
        down = _column(self._plays, "start.down")[rows]
        kind = np.where((down >= 1) & (down <= 4), "scrimmage", None).astype(object)
        kind[self._kickoff[rows]] = "kickoff"
        stoppage = self._plays["type.text"].is_in(clock_stoppage_vec).fill_null(False).to_numpy()[rows]
        values = self._value(
            rows,
            kind=kind,
            home=self._start_home[rows],
            margin=_column(self._plays, "pos_score_diff_start")[rows],
            secs=np.maximum(_column(self._plays, "start.TimeSecsRem")[rows], 1.0),
            phase=self._phase[rows],
            yardline=_column(self._plays, "start.yardsToEndzone")[rows],
            down=down,
            distance=_column(self._plays, "start.distance")[rows],
            use_spread=use_spread,
        )
        values = np.where(stoppage, np.nan, values)
        # a stoppage with nothing after it stands where the play before it ended (a score, say, not its snap)
        played = np.flatnonzero(~stoppage)
        last = None
        if played.size and played[-1] < rows.size - 1:
            ended = self.end(end_margin, use_spread=use_spread)[played[-1]]
            last = float(ended if _flag(self._plays, "end.is_home")[rows[played[-1]]] else 1 - ended)
        return _fill_from_neighbor(values, self._start_home[rows], last)

    def kickoff(self, rows: np.ndarray, margin: np.ndarray) -> np.ndarray:
        """The receiving team's value of the kickoffs ``rows`` at ``margin``; NaN for a row outside overtime."""
        blank = np.full(rows.size, np.nan)
        if self.rows.size == 0 or rows.size == 0:
            return blank
        return self._value(
            rows,
            kind=np.where(np.isin(rows, self.rows), "kickoff", None).astype(object),
            home=self._start_home[rows],
            margin=margin,
            secs=_column(self._plays, "start.TimeSecsRem")[rows],
            phase=self._phase[rows],
            yardline=blank,
            down=blank,
            distance=blank,
        )

    def _field_goal(
        self, rows: np.ndarray, lead: np.ndarray, before: np.ndarray, secs: np.ndarray, use_spread: bool
    ) -> np.ndarray:
        """The value of a field goal just made to the team that made it, ``lead`` ahead after it.

        By the game's rule it wins, loses, or kicks off to the other team.
        """
        phase = np.clip(self._phase[rows], 1, 3)
        out, onward = np.full(rows.size, np.nan), np.full(rows.size, np.nan)
        rules = _ot_rule(self._season[rows], self._post[rows])
        for i in np.flatnonzero(np.isfinite(phase) & np.isfinite(lead)):
            _, decided, _, possession, _ = _ot_trans(str(rules[i]), int(phase[i]), float(before[i]), "FG")[0]
            if decided is None:
                onward[i] = possession
            else:
                out[i] = decided
        blank = np.full(rows.size, np.nan)
        receiver = self._value(
            rows,
            kind=np.full(rows.size, "kickoff", dtype=object),
            home=~self._start_home[rows],
            margin=-lead,
            secs=secs,
            phase=onward,
            yardline=blank,
            down=blank,
            distance=blank,
            use_spread=use_spread,
        )
        return np.where(np.isfinite(receiver), 1 - receiver, out)

    def _touchdown(
        self, rows: np.ndarray, lead: np.ndarray, gain: np.ndarray, secs: np.ndarray, use_spread: bool
    ) -> np.ndarray:
        """The value of the offense's touchdown or try to it, ``lead`` ahead with the points on the board.

        A touchdown worth six still has its try to come, unless its text says the try failed: for two when the text
        says so or when that ties (a team that trailed by eight). NaN for a row that is neither.
        """
        types = self._plays["type.text"][rows]
        from sportsdataverse.nfl.ep_wp import _TRY_TYPES  # ep_wp imports this module

        is_try = types.is_in(_TRY_TYPES).fill_null(False).to_numpy()
        text = self._plays["text"][rows].cast(pl.Utf8)
        failed = text.str.contains(_FAILED_TRY).fill_null(False).to_numpy()
        for_two = text.str.contains(r"(?i)\btwo-point conversion\b").fill_null(False).to_numpy()
        pending = (gain == _TOUCHDOWN) & ~failed & ~is_try
        kick = pat_make_prob(self._season[rows], [self._roof[i] for i in rows])
        blank = np.full(rows.size, np.nan)
        kind = np.where((gain > 0) | is_try, "pat", None).astype(object)
        kind[pending & (for_two | (lead == -2))] = "twopt"
        return self._value(
            rows,
            kind=kind,
            home=self._start_home[rows],
            margin=np.where(pending, lead, lead - 1),  # a settled try is a kick sure to bring the last point
            secs=secs,
            phase=self._phase[rows],
            yardline=np.full(rows.size, 2.0),
            down=blank,
            distance=blank,
            p_make=np.where(pending, kick, 1.0),
            use_spread=use_spread,
        )

    def end(self, end_margin: np.ndarray, *, use_spread: bool = True) -> np.ndarray:
        """The end-of-play value of every overtime row, for the team ESPN's end state names.

        :func:`~sportsdataverse.nfl.ep_wp.calculate_wpa` ends a play at the next play's start or at the game's
        result; this is what stands where neither exists, above all on the newest play of a live game.

        Args:
            end_margin: The end team's margin after each play of the whole frame.
            use_spread: ``False`` ignores the betting line.
        """
        rows, plays = self.rows, self._plays
        home, start_home = _flag(plays, "end.is_home")[rows], self._start_home[rows]
        margin = end_margin[rows].astype(np.float64)
        secs, phase = _column(plays, "end.TimeSecsRem")[rows], self._phase[rows]
        yardline = _column(plays, "end.yardsToEndzone")[rows]
        down, distance = _column(plays, "end.down")[rows], _column(plays, "end.distance")[rows]
        fresh = ~((down >= 1) & (down <= 4))  # ESPN gives a new possession no down: it is 1st and 10
        value = self._value(
            rows,
            kind=np.full(rows.size, "scrimmage", dtype=object),
            home=home,
            margin=margin,
            secs=secs,
            phase=phase + (home != start_home),
            yardline=yardline,
            down=np.where(fresh, 1.0, down),
            distance=np.where(fresh, np.minimum(yardline, 10.0), distance),
            use_spread=use_spread,
        )
        # A score: the scorer's lead decides the game or hands the other team the ball, by the game's rule. Points
        # the offense scored count as its possession's; the defense's end the game.
        before = _column(plays, "pos_score_diff_start")[rows]
        lead = np.where(home == start_home, margin, -margin)
        gain = lead - before
        points = self._touchdown(rows, lead, gain, secs, use_spread)
        scored = np.isfinite(points) | (np.isfinite(gain) & (gain != 0))
        after = np.where(gain == _FIELD_GOAL, self._field_goal(rows, lead, before, secs, use_spread), points)
        # the defense's points win it, and so does its stop of a team that had to answer a score
        lost = (scored & (gain < 0)) | (~scored & (home != start_home) & (lead < 0))
        after = np.where(lost, 0.0, after)
        value = np.where(scored | lost, np.where(home == start_home, after, 1 - after), value)
        return np.where(np.isfinite(value), value, _fill_from_neighbor(value, home))

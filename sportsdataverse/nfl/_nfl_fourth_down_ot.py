"""Overtime branches of the nfl4th 4th-down decision surface (:mod:`sportsdataverse.nfl.nfl_fourth_down`).

Every overtime branch is valued with nflfastR's overtime model (:mod:`sportsdataverse.nfl._ot_wp`), not the
regulation boosters, which know nothing about the overtime rules. :func:`_add_ot_snap_columns` adds each
overtime snap's model inputs to the prepared frame; :func:`_ot_branch_wp` values one branch per row; the
``_ot_*_override`` helpers replace the go / field goal / punt paths' overtime values with it.
"""

from __future__ import annotations

import warnings

import numpy as np
import pandas as pd
import polars as pl

from sportsdataverse.nfl import _ot_wp
from sportsdataverse.nfl.model_vars import PAT_FIRST_SEASON_FROM_15

#: What a branch does to the possession, as the overtime model's transitions see it.
_OT_KEEP = "keep"  # the deciding team keeps the ball (a conversion short of the end zone)
_OT_STOP = "stop"  # the possession ends without a score; the other team takes over at the spot
_OT_FG = "fg"  # a made field goal; the other team receives the kickoff
_OT_TD = "td"  # a touchdown; the try follows
_OT_LOSS = "loss"  # the other team scores a touchdown (a punt return), which ends the game
_OT_RECOVER = "recover"  # the deciding team gets the ball back on a new possession (a muffed punt)

#: nfl4th runs 6 seconds off the clock on every branch (``flip_team``, ``get_go_wp``).
_OT_RUNOFF = 6.0


def _add_ot_snap_columns(d: pd.DataFrame, *, fourth_downs_only: bool = False, what: str = "fourth down(s)") -> None:
    """Add the overtime model's inputs of each overtime snap to the prepared frame, in place.

    ``_ot`` flags the overtime rows (``qtr > 4``); only they get values. ``_ot_secs`` is the clock left in
    the overtime period (the period clock: nfl4th's ``game_seconds_remaining`` adds 900 there),
    ``_ot_d0`` the deciding team's lead at the snap, ``_ot_post`` the postseason flag (``season_type``,
    else the week in ``game_id``) and ``_ot_phase`` the possession number: an ``ot_possession``
    column when the frame has one (the enrich path derives it on the full game), else from ``game_id``
    and ``drive`` (read as ``fixed_drive`` when both are present), as
    :func:`~sportsdataverse.nfl.ep_wp.calculate_win_probability` does. An overtime
    row without a possession number can't be valued; its decision columns are NaN, with a warning that names
    the rows as ``what``. ``fourth_downs_only``: the caller's overtime rows were all fourth downs (or all
    tries), so a number derived from the drives here misses the possessions between them; that warns too.
    """
    qtr = d["qtr"].to_numpy().astype(float)
    with np.errstate(invalid="ignore"):
        ot = qtr > 4
    d["_ot"] = ot
    if not ot.any():
        return
    n = len(d)
    rows = np.flatnonzero(ot)
    cols = [
        c
        for c in ("game_id", "season", "season_type", "drive", "fixed_drive", "posteam", "qtr", "ot_possession")
        if c in d
    ]
    frame = pl.from_pandas(d[cols])
    post, phase = _ot_wp._calculator_post_and_phase(frame, rows)
    secs = np.full(n, np.nan)
    secs[rows] = d["quarter_seconds_remaining"].to_numpy().astype(float)[rows]
    d["_ot_secs"] = secs
    d["_ot_d0"] = np.where(ot, d["score_differential"].to_numpy().astype(float), np.nan)
    ot_post: np.ndarray = np.zeros(n, dtype=bool)
    ot_post[rows] = post
    d["_ot_post"] = ot_post
    ot_phase = np.full(n, np.nan)
    ot_phase[rows] = phase
    d["_ot_phase"] = ot_phase
    if fourth_downs_only and "ot_possession" not in d and not np.isnan(phase).all():
        warnings.warn(
            f"Overtime possession numbers counted on the {what.replace('(s)', 's')} alone miss the possessions between "
            "them; "
            "add an ot_possession column numbered on the whole game (enrich_nfl_pbp does).",
            RuntimeWarning,
            stacklevel=3,
        )
    missing = int(np.isnan(phase).sum())
    if missing:
        warnings.warn(
            f"Can't value {missing} overtime {what} without a possession number; add an ot_possession "
            "column (1, 2 or 3 for later possessions) or game_id and drive. Their decision columns are NaN.",
            RuntimeWarning,
            stacklevel=3,
        )


def _ot_spread(team: np.ndarray, d: pd.DataFrame) -> np.ndarray:
    """``team``'s spread (positive when it is favored); NaN without a spread line or home team, which the model
    reads as 0 (the calculator's rule; nflfastR's pbp path gives the home team 1.5 instead)."""
    sl = d["spread_line"].to_numpy().astype(float)
    home = d["home_team"].to_numpy()
    return np.where(team == home, sl, -sl)


def _ot_states(
    d: pd.DataFrame,
    *,
    kind: np.ndarray,
    team: np.ndarray,
    phase: np.ndarray,
    lead: np.ndarray,
    yardline: np.ndarray,
    ydstogo: np.ndarray,
) -> np.ndarray:
    """The overtime model's ``vegas_wp`` of ``team`` in each state (``_ot_wp._ot_wp_states``)."""
    n = len(d)
    season = d["season"].to_numpy().astype(float)
    roof = d["roof"].to_list()
    yl = np.asarray(yardline, dtype=float)
    with np.errstate(invalid="ignore"):
        pat_spot = np.where(season >= PAT_FIRST_SEASON_FROM_15, 15.0, 2.0)
    st = {
        "season": season,
        "post": d["_ot_post"].to_numpy().astype(bool),
        "kind": np.asarray(kind, dtype=object),
        "yardline_100": yl,
        "down": np.ones(n),
        "ydstogo": np.asarray(ydstogo, dtype=float),
        "secs": np.maximum(d["_ot_secs"].to_numpy().astype(float) - _OT_RUNOFF, 0.0),
        "d": np.asarray(lead, dtype=float),
        "spread": _ot_spread(np.asarray(team), d),
        "phase": np.asarray(phase, dtype=float),
        "p_make": _ot_wp.fg_make_prob(season, roof, pat_spot),
        "p_fg": _ot_wp.fg_make_prob(season, roof, yl),
    }
    return _ot_wp._ot_wp_states(st, use_spread=True)


def _ot_snap(d: pd.DataFrame, ok: np.ndarray, d0: np.ndarray, p0: np.ndarray) -> _ot_wp._OtState:
    """The deciding team's possession number and the rule, as the model reads them at the snap.

    Rows that can't be valued (``~ok``) get a placeholder state (level score, first possession).
    """
    n = len(d)
    return _ot_wp._ot_sanitize(
        {
            "season": d["season"].to_numpy().astype(float),
            "post": d["_ot_post"].to_numpy().astype(bool),
            "spread": np.zeros(n),
            "secs": np.zeros(n),
            "d": np.where(ok, d0, 0.0),
            "phase": np.where(ok, p0, 1.0),
            "kind": np.full(n, "scrimmage", dtype=object),
            "yardline_100": np.ones(n),
            "down": np.ones(n),
            "ydstogo": np.ones(n),
            "p_fg": np.full(n, np.nan),
        },
        use_spread=False,
    )


def _ot_finished(snap: _ot_wp._OtState, kind: str, idx: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """``(terminal value, weight that continues with the other team)`` of each row's finished possession."""
    term = np.zeros(idx.size)
    cont = np.zeros(idx.size)
    for j, i in enumerate(idx):
        # the model's transitions read the lead as its mapped score state (_ot_rows_scrimmage)
        lead = float(_ot_wp.OT_D_SET[snap.di[i]])
        for w, v, _ty, _p2, _di in _ot_wp._ot_trans(str(snap.rule[i]), int(snap.p[i]), lead, kind):
            if v is None:
                cont[j] += w
            else:
                term[j] += w * v
    return term, cont


def _ot_branch_wp(d: pd.DataFrame, event: np.ndarray, yardline: np.ndarray, ydstogo: np.ndarray) -> np.ndarray:
    """Overtime WP of the deciding team (``original_posteam``) after each branch, from nflfastR's overtime model.

    ``d`` holds overtime rows carrying the snap's ``_ot_*`` columns (:func:`_add_ot_snap_columns`);
    ``event`` is what the branch does to the possession (``_OT_*``); ``yardline`` / ``ydstogo`` place the
    ball for the team that has it after the play (1st down). A finished possession goes through the
    model's own transition (``_ot_wp._ot_trans``), so a stop or a field goal that ends the game is worth
    0 or 1 under the game's overtime rule, and one that doesn't hands the other team the ball on the next
    possession: at the spot after a stop, at the kickoff after a field goal. A touchdown is valued as the
    try that follows (the better of the kick and the two-point try). 6 seconds come off the clock, as on
    nfl4th's branches.
    """
    n = len(d)
    out = np.full(n, np.nan)
    if n == 0:
        return out
    event = np.asarray(event, dtype=object)
    yl = np.asarray(yardline, dtype=float)
    ytg = np.asarray(ydstogo, dtype=float)
    me = d["original_posteam"].to_numpy()
    opp = np.where(me == d["home_team"].to_numpy(), d["away_team"].to_numpy(), d["home_team"].to_numpy())
    p0 = d["_ot_phase"].to_numpy().astype(float)
    d0 = d["_ot_d0"].to_numpy().astype(float)
    ok = ~np.isnan(p0) & ~np.isnan(d0) & ~np.isnan(d["_ot_secs"].to_numpy().astype(float))
    snap = _ot_snap(d, ok, d0, p0)

    keep = ok & ((event == _OT_KEEP) | (event == _OT_RECOVER))
    if keep.any():
        idx = np.flatnonzero(keep)
        sub = d.iloc[idx]
        out[idx] = _ot_states(
            sub,
            kind=np.full(idx.size, "scrimmage", dtype=object),
            team=me[idx],
            phase=p0[idx] + (event[idx] == _OT_RECOVER),
            lead=d0[idx],
            yardline=yl[idx],
            ydstogo=ytg[idx],
        )

    stop = ok & (event == _OT_STOP)
    if stop.any():
        idx = np.flatnonzero(stop)
        term, cont = _ot_finished(snap, "STOP", idx)
        sub = d.iloc[idx]
        v_opp = _ot_states(
            sub,
            kind=np.full(idx.size, "scrimmage", dtype=object),
            team=opp[idx],
            phase=p0[idx] + 1,
            lead=-d0[idx],
            yardline=yl[idx],
            ydstogo=ytg[idx],
        )
        out[idx] = np.where(cont > 0, term + cont * (1.0 - v_opp), term)

    fg = ok & (event == _OT_FG)
    if fg.any():
        idx = np.flatnonzero(fg)
        term, cont = _ot_finished(snap, "FG", idx)
        sub = d.iloc[idx]
        v_opp = _ot_states(
            sub,
            kind=np.full(idx.size, "kickoff", dtype=object),
            team=opp[idx],
            phase=p0[idx] + 1,
            lead=-(d0[idx] + 3.0),
            yardline=np.full(idx.size, np.nan),
            ydstogo=np.full(idx.size, 10.0),
        )
        out[idx] = np.where(cont > 0, term + cont * (1.0 - v_opp), term)

    td = ok & (event == _OT_TD)
    if td.any():
        idx = np.flatnonzero(td)
        sub = d.iloc[idx]
        common = {"team": me[idx], "phase": p0[idx], "lead": d0[idx] + 6.0, "ydstogo": np.full(idx.size, 2.0)}
        kick = _ot_states(sub, kind=np.full(idx.size, "pat", dtype=object), yardline=np.full(idx.size, 15.0), **common)
        two = _ot_states(sub, kind=np.full(idx.size, "twopt", dtype=object), yardline=np.full(idx.size, 2.0), **common)
        out[idx] = np.fmax(kick, two)

    out[ok & (event == _OT_LOSS)] = 0.0
    return out


def _ot_try_values(d: pd.DataFrame) -> np.ndarray:
    """Overtime WP of the scoring team once its try adds 0, 1 or 2 points: one ``(n, 3)`` row per touchdown.

    ``d`` holds post-touchdown overtime states (``posteam`` scored, ``score_differential`` is its lead after the
    six points) carrying the ``_ot_*`` columns (:func:`_add_ot_snap_columns`). Each column is nflfastR's overtime
    model at the try (``ot_wp_states()``'s one and two point try rows, ``_ot_wp._ot_row_post_score``): a touchdown
    that ends the game is worth 1 whatever the try does, a first-possession touchdown under the both-possess rule is
    worth the other team's answer, and a second-possession touchdown that ties or leads by one sends the game on.
    NaN where the state can't be valued (no possession number, no season, no clock).
    """
    n = len(d)
    out = np.full((n, 3), np.nan)
    if n == 0:
        return out
    team = d["posteam"].to_numpy()
    lead = d["score_differential"].to_numpy().astype(float)
    phase = d["_ot_phase"].to_numpy().astype(float)
    x = _ot_wp._ot_sanitize(
        {
            "season": d["season"].to_numpy().astype(float),
            "post": d["_ot_post"].to_numpy().astype(bool),
            "spread": _ot_spread(team, d),
            "secs": d["_ot_secs"].to_numpy().astype(float),
            "d": lead,
            "phase": np.where(np.isnan(phase), 1.0, phase),
            "kind": np.full(n, "pat", dtype=object),
            "yardline_100": np.full(n, 15.0),
            "down": np.ones(n),
            "ydstogo": np.ones(n),
            "p_fg": np.full(n, np.nan),
        },
        use_spread=True,
    )
    tables = _ot_wp._tables()
    ok = ~np.isnan(phase) & ~np.isnan(lead) & ~np.isnan(x.secs) & (x.di >= 0)
    # overtime starts level, and a third or later possession starts level too: a touchdown there leads by exactly
    # six. Any other lead means the possession number is wrong (numbered on part of the overtime), so it isn't valued
    impossible = ok & (phase != 2) & (lead != 6)
    if impossible.any():
        warnings.warn(
            f"{int(impossible.sum())} overtime row(s) on a possession other than the second don't lead by six after "
            "the touchdown, as every try does: either the possession number is wrong (number them on the whole game, "
            "an ot_possession column) or the rows are not post-touchdown states. Their columns are NaN.",
            RuntimeWarning,
            stacklevel=3,
        )
        ok &= ~impossible
    for i in np.flatnonzero(ok):
        q = tables.dp.get(x.key[i]) if x.key[i] is not None else None
        if q is None:
            continue
        for k in range(3):
            out[i, k] = _ot_wp._ot_row_post_score(
                q, str(x.rule[i]), int(x.p[i]), lead[i] + k, float(x.secs[i]), float(x.s[i])
            )
    return out


def _ot_mask(d: pd.DataFrame) -> np.ndarray:
    """The overtime rows of a prepared frame (none when it carries no ``_ot`` column)."""
    return d["_ot"].to_numpy().astype(bool) if "_ot" in d.columns else np.zeros(len(d), dtype=bool)


def _ot_go_override(long: pd.DataFrame, wp: np.ndarray) -> np.ndarray:
    """Value the overtime outcomes of ``get_go_wp``'s long frame in ``wp`` (in place); return their mask.

    The overtime model values each outcome under the game's overtime rule (its clock handling replaces
    the kneel-out clamps): a conversion keeps the ball, a touchdown goes to the try, a failure hands the
    other team the ball at the spot, and a loss behind the goal line (a safety) ends the game.
    """
    ot = _ot_mask(long)
    if ot.any():
        sub = long[ot]
        tov = sub["turnover"].to_numpy() == 1
        yl_after = sub["yardline_100"].to_numpy()
        # a loss behind the goal line is a safety, which ends the game under every overtime rule
        event = np.where(
            tov & (yl_after <= 0), _OT_LOSS, np.where(tov, _OT_STOP, np.where(yl_after == 0, _OT_TD, _OT_KEEP))
        )
        wp[ot] = _ot_branch_wp(sub, event, sub["yardline_100"].to_numpy(), sub["ydstogo"].to_numpy())
    return ot


def _ot_fg_override(
    d: pd.DataFrame, make_wp: np.ndarray, miss_wp: np.ndarray, miss_yl: np.ndarray
) -> tuple[np.ndarray, np.ndarray]:
    """``get_fg_wp``'s ``(make_wp, miss_wp)`` with the overtime rows valued by the overtime model.

    A made kick hands the other team the kickoff (or ends the game), a miss hands it the ball at the
    spot, ``miss_yl`` (or ends the game for a team that had to score).
    """
    ot = _ot_mask(d)
    if ot.any():
        sub = d[ot]
        m = int(ot.sum())
        make_wp = np.where(ot, np.nan, make_wp)
        miss_wp = np.where(ot, np.nan, miss_wp)
        make_wp[ot] = _ot_branch_wp(sub, np.full(m, _OT_FG, dtype=object), np.full(m, np.nan), np.full(m, 10.0))
        miss_wp[ot] = _ot_branch_wp(
            sub, np.full(m, _OT_STOP, dtype=object), miss_yl[ot], np.where(miss_yl[ot] < 10, miss_yl[ot], 10.0)
        )
    return make_wp, miss_wp


def _ot_punt_override(
    f: pd.DataFrame, wp: np.ndarray, ya: np.ndarray, muff: np.ndarray, yl100: np.ndarray
) -> tuple[np.ndarray, np.ndarray]:
    """``get_punt_wp``'s landing-spot ``wp`` with the overtime rows valued by the overtime model, and their mask.

    The receiving team takes over at the landing spot ``yl100``; a muff gives the punting team a new
    possession there, a return touchdown (``ya == 100``) ends the game.
    """
    ot = _ot_mask(f)
    if ot.any():
        event = np.where(ya == 100, _OT_LOSS, np.where(muff == 1, _OT_RECOVER, _OT_STOP))
        wp = np.where(ot, np.nan, wp)
        wp[ot] = _ot_branch_wp(f[ot], event[ot], yl100[ot], f["ydstogo"].to_numpy()[ot])
    return wp, ot

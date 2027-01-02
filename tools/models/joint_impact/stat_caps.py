"""The memory of each stat when one gap between games counts for a limited number of days: ``NBA_PACE_DECAY`` and its twin.

A player who is away for months has not forgotten how to shoot, but in a memory that fades by the day a long absence
fades his past as much as that many days of games do. A limit on the gap only helps together with a faster fade, so the
settings of each form are searched again with the limit among them, and once without it for comparison. They forecast
every next game of the seasons 2000 to 2007, before the first season ``every_step.py`` predicts, and are checked on 2008
to 2013. ``GAMES`` is the ``adjusted_games.parquet`` of ``every_step.py``::

    uv run python tools/models/joint_impact/stat_caps.py GAMES

Prints each memory and, with and without the limit, how much better it forecasts than the one in use, in percent.
With the limit every stat but ``fg3_pct`` is forecast better in the later seasons too when it fades, and every stat but
``tov`` and ``fg3_pct`` under the Kalman filter. The gains are small: 0.02% to 0.6% of the error, 3% for minutes.
"""

from __future__ import annotations

import dataclasses
import multiprocessing as mp
import sys

import numpy as np
import polars as pl
from scipy.optimize import minimize

from sportsdataverse.nba.nba_stat_combine import NBA_STAT_DECAY, NBA_STAT_KALMAN
from sportsdataverse.nba.nba_stat_memory import STAT_EXPOSURE, GameSequence, StatMemory, stat_rate, stat_state

CHOOSE, CHECK = (2000, 2007), (2008, 2013)
FIRST_LIMIT = 60.0


def one_stat(job: tuple[str, str, str]) -> str:
    """The best memory of a stat in one form, with and without the limit."""
    path, form, s = job
    games = pl.read_parquet(path).filter(pl.col("season") <= CHECK[1])
    seq = GameSequence(games)
    x, n = (games[f"{s}_{k}"].to_numpy().astype(np.float64) for k in "xn")
    again = np.r_[False, seq.pid[1:] == seq.pid[:-1]] & (seq.season >= CHOOSE[0]) & (n > 0)
    rows = np.flatnonzero(again)
    early = seq.season[rows] <= CHOOSE[1]
    used = (NBA_STAT_DECAY if form == "decay" else NBA_STAT_KALMAN)[s]

    def errors(memory: StatMemory) -> np.ndarray:
        state = stat_state(seq, x, n, memory)
        rate = stat_rate(seq, state, rows - 1, seq.day[rows], seq.season[rows], memory)
        miss = n[rows] * (x[rows] / n[rows] - rate) ** 2
        return np.array([miss[early].sum(), miss[~early].sum()])

    def memory(v: np.ndarray) -> StatMemory:
        cap = float(np.exp(v[3])) if len(v) > 3 else float("inf")
        pad = float(np.exp(v[0]))
        if form == "decay":
            season = float(1.0 / (1.0 + np.exp(-v[2])))
            return dataclasses.replace(used, pad=pad, half_life=float(np.exp(v[1])), season=season, cap=cap)
        return dataclasses.replace(used, pad=pad, drift=float(np.exp(v[1])), season=float(np.exp(v[2])), cap=cap)

    base = errors(used)
    if form == "decay":
        start = [np.log(used.pad), np.log(used.half_life), np.log(max(used.season, 1e-3) / max(1 - used.season, 1e-3))]
        faster = np.array([0.0, -0.7, 0.0, 0.0])
    else:
        start = [np.log(used.pad), np.log(used.drift), np.log(max(used.season, 1e-9))]
        faster = np.array([0.0, 0.7, 0.0, 0.0])
    found = []
    for v in (np.array(start), np.r_[start, np.log(FIRST_LIMIT)] + faster):
        simplex = np.vstack([v, v + 0.5 * np.eye(len(v))])
        how = {"maxfev": 160, "xatol": 0.02, "fatol": 1e-6, "initial_simplex": simplex}
        best = minimize(lambda t: errors(memory(t))[0] / base[0], v, method="Nelder-Mead", options=how)
        m = memory(best.x)
        found.append((m, 100.0 * (errors(m) / base - 1.0)))
    (_, free), (m, held) = found
    rate = f"half_life={m.half_life:.4g}" if form == "decay" else f"drift={m.drift:.4g}"
    text = f'StatMemory("{form}", {m.pad:.4g}, {rate}, season={m.season:.4g}, team={m.team:.4g}, cap={m.cap:.3g})'
    return f'    "{s}": {text},  # without {free[0]:+.3f} {free[1]:+.3f}, with {held[0]:+.3f} {held[1]:+.3f}'


def main(path: str) -> None:
    """Print both tables."""
    jobs = [(path, form, s) for form in ("decay", "kalman") for s in STAT_EXPOSURE]
    with mp.get_context("spawn").Pool(4) as pool:
        for line in pool.imap(one_stat, jobs, chunksize=1):
            print(line, flush=True)


if __name__ == "__main__":
    main(sys.argv[1])

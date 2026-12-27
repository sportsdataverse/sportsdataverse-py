"""Choose each box stat's memory for :mod:`sportsdataverse.nba.nba_stat_memory` on seasons 2007-2013.

Per stat of ``STAT_EXPOSURE`` this fits both forms of ``StatMemory`` (decay, Kalman) by Nelder-Mead on the
28-day forward error: at every evaluation date (opening night, then weekly) each player's filtered rate
predicts his rate over the next 28 days of the same season, weighted by the exposure he then had. The baseline
is today's rule, a 365-day window, with its padding tuned on the same seasons. The settings are fitted twice:

* ``check``: chosen on 2007-2010 and scored on 2011-2013, which is the evidence that a form generalizes;
* ``memories``: chosen on all of 2007-2013, the settings a rating would use, in the form with the lower
  ``check`` error.

No season after 2013 is read: 2014-2026 is the rating's holdout (``tools/fit_current_impact.py``). This says how
well stats are forecast, not whether the rating improves. ``--league wnba`` runs the same fit, on the same
seasons, from the WNBA's own games.

Usage::

    uv run --frozen python tools/fit_stat_memory.py OUT.json --poss-dir DIR --raw DIR
    uv run --frozen python tools/fit_stat_memory.py OUT.json --league wnba
"""

from __future__ import annotations

import argparse
import datetime as dt
import importlib.util
import json
import sys
from concurrent.futures import ProcessPoolExecutor
from dataclasses import asdict
from pathlib import Path

import numpy as np
import polars as pl
from scipy.optimize import minimize

from sportsdataverse.nba.nba_stat_memory import (
    STAT_EXPOSURE,
    GameSequence,
    StatMemory,
    player_stat_games,
    stat_rate,
    stat_state,
)

_spec = importlib.util.spec_from_file_location("fit_box_prior_v2", Path(__file__).with_name("fit_box_prior_v2.py"))
_d38 = importlib.util.module_from_spec(_spec)  # type: ignore[arg-type]
_spec.loader.exec_module(_d38)  # type: ignore[union-attr]

WARMUP = 2004  # the first season read; the first evaluated is FIT[0]
FIT = range(2007, 2014)
TUNE, CHECK = range(2007, 2011), range(2011, 2014)
STEP_DAYS, HORIZON_DAYS, WINDOW_DAYS = 7, 28, 365
#: Nelder-Mead starts: (half-life in days) for decay, (drift per day as a share of 1 / pad) for Kalman.
STARTS_DAYS = (60.0, 365.0)
MAXFEV = 160
_EPOCH = dt.date(1970, 1, 1)


def load_games(poss_dir: str | None, raw: str, seasons: range) -> pl.DataFrame:
    """:func:`player_stat_games` over ``seasons`` (each season centered on its own league rates)."""
    out = []
    for s in seasons:
        logs, _ = _d38._logs(s, raw)
        poss = _d38._poss(s, poss_dir).with_columns(pl.lit(s, pl.Int64).alias("season"))
        out.append(player_stat_games(logs, poss))
    return pl.concat(out).sort("player_id", "game_date", "game_id")


class Pairs:
    """Every (player, evaluation date) with a game in the past :data:`WINDOW_DAYS` and one in the next 28 days."""

    def __init__(self, games: pl.DataFrame, seasons: range) -> None:
        self.seq = seq = GameSequence(games)
        code = np.unique(seq.pid, return_inverse=True)[1].astype(np.int64)
        key = code * 100_000 + seq.day
        rows, lo, hi, day, season = [], [], [], [], []
        for s in seasons:
            d = seq.day[seq.season == s]
            for t in range(int(d.min()), int(d.max()) + 1, STEP_DAYS):
                r = seq.last_before(_EPOCH + dt.timedelta(days=t))
                r = r[seq.day[r] >= t - WINDOW_DAYS]
                rows.append(r)
                lo.append(np.searchsorted(key, code[r] * 100_000 + t - WINDOW_DAYS))
                hi.append(np.searchsorted(key, code[r] * 100_000 + min(t + HORIZON_DAYS, int(d.max()) + 1)))
                day.append(np.full(r.size, t))
                season.append(np.full(r.size, s))
        self.rows, self.lo, self.hi, self.day, self.season = map(np.concatenate, (rows, lo, hi, day, season))

    def target(self, x: np.ndarray, n: np.ndarray) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
        """``(future total, future exposure, window total, window exposure)`` per pair."""
        cx, cn = np.r_[0.0, np.cumsum(x)], np.r_[0.0, np.cumsum(n)]
        now = self.rows + 1
        return cx[self.hi] - cx[now], cn[self.hi] - cn[now], cx[now] - cx[self.lo], cn[now] - cn[self.lo]


def _memory(form: str, z: np.ndarray) -> StatMemory:
    """A :class:`StatMemory` from the optimizer's unbounded vector: log pad, log time scale, two shocks."""
    pad, scale = float(np.exp(z[0])), float(np.exp(z[1]))
    if form == "decay":
        keep = 1.0 / (1.0 + np.exp(-z[2:]))
        return StatMemory("decay", pad, half_life=scale, season=float(keep[0]), team=float(keep[1]))
    return StatMemory("kalman", pad, drift=scale, season=float(np.exp(z[2])), team=float(np.exp(z[3])))


def _starts(form: str, pad: float) -> list[np.ndarray]:
    if form == "decay":
        return [np.array([np.log(pad), np.log(h), 2.0, 2.0]) for h in STARTS_DAYS]
    return [np.array([np.log(pad), np.log(1.0 / (pad * h)), np.log(0.1 / pad), np.log(0.1 / pad)]) for h in STARTS_DAYS]


def fit_stat(games: pl.DataFrame, stat: str) -> dict:
    """Both forms and the window baseline for one stat."""
    pairs = Pairs(games, FIT)
    x, n = games[f"{stat}_x"].to_numpy(), games[f"{stat}_n"].to_numpy()
    fx, fn, wx, wn = pairs.target(x, n)
    ok = (fn > 0) & (wn > 0)
    y = np.divide(fx, fn, out=np.zeros_like(fx), where=fn > 0)

    def sse(pred: np.ndarray, seasons: range) -> float:
        k = ok & np.isin(pairs.season, list(seasons))
        return float((fn[k] * (y[k] - pred[k]) ** 2).sum())

    def pred(m: StatMemory) -> np.ndarray:
        return stat_rate(pairs.seq, stat_state(pairs.seq, x, n, m), pairs.rows, pairs.day, pairs.season, m)

    def window(log_pad: float) -> np.ndarray:
        return wx / (wn + np.exp(log_pad))

    def best(form: str, seasons: range, pad0: float) -> StatMemory:
        k = ok & np.isin(pairs.season, list(seasons))
        scale = float((fn[k] * y[k] ** 2).sum())
        runs = [
            minimize(lambda z: sse(pred(_memory(form, z)), seasons) / scale, z0, method="Nelder-Mead",
                     options={"maxfev": MAXFEV, "xatol": 0.01, "fatol": 1e-7,
                              "initial_simplex": np.vstack([z0, z0 + np.eye(4)])})
            for z0 in _starts(form, pad0)
        ]  # fmt: skip
        return _memory(form, min(runs, key=lambda r: r.fun).x)

    typical = float(np.median(n[n > 0]))
    grid = np.log(typical) + np.linspace(-3, 7, 41)
    pad_tune = float(min(grid, key=lambda p: sse(window(p), TUNE)))
    base = sse(window(pad_tune), CHECK)
    out: dict = {"window_pad": float(np.exp(pad_tune)), "check": {}, "memories": {}}
    for form in ("decay", "kalman"):
        m = best(form, TUNE, float(np.exp(pad_tune)))
        p = pred(m)
        out["check"][form] = {
            "memory": asdict(m),
            "cut_vs_window": 1.0 - sse(p, CHECK) / base,
            "seasons_better": sum(sse(p, range(s, s + 1)) < sse(window(pad_tune), range(s, s + 1)) for s in CHECK),
        }
        out["memories"][form] = asdict(best(form, FIT, float(np.exp(pad_tune))))
    out["form"] = max(("decay", "kalman"), key=lambda f: out["check"][f]["cut_vs_window"])
    return out


_GAMES: pl.DataFrame | None = None


def _one(args: tuple[str, str]) -> tuple[str, dict]:
    global _GAMES
    if _GAMES is None:
        _GAMES = pl.read_parquet(args[0])
    return args[1], fit_stat(_GAMES, args[1])


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="fit_stat_memory")
    ap.add_argument("out", type=Path)
    ap.add_argument("--league", choices=sorted(_d38.LEAGUES), default="nba")
    ap.add_argument("--poss-dir", default=None)
    ap.add_argument("--raw", default=None, help="a -raw store checkout or http(s) base; default the league's on GitHub")
    ap.add_argument("--workers", type=int, default=4)
    a = ap.parse_args(argv)
    setattr(_d38, "LG", _d38.LEAGUES[a.league])  # the input readers; the workers read only the cached games
    a.out.parent.mkdir(parents=True, exist_ok=True)
    cache = a.out.with_suffix(f".{a.league}_games.parquet")  # one league per file
    if not cache.exists():
        load_games(a.poss_dir, a.raw or _d38.LG.raw, range(WARMUP, FIT[-1] + 1)).write_parquet(cache)
    res: dict = {}
    import multiprocessing as mp  # polars deadlocks after a fork

    with ProcessPoolExecutor(a.workers, mp_context=mp.get_context("spawn")) as ex:
        for stat, r in ex.map(_one, [(str(cache), s) for s in STAT_EXPOSURE]):
            res[stat] = r
            c = {f: f"{100 * v['cut_vs_window']:.2f}% {v['seasons_better']}/3" for f, v in r["check"].items()}
            print(
                stat,
                r["form"],
                c,
                {k: round(v, 5) for k, v in r["memories"][r["form"]].items() if k != "form"},
                flush=True,
            )
    body = {
        "league": a.league,
        "fit_seasons": [FIT[0], FIT[-1]],
        "tune": [TUNE[0], TUNE[-1]],
        "check": [CHECK[0], CHECK[-1]],
        "stats": res,
    }
    a.out.write_text(json.dumps(body, indent=1) + "\n", encoding="utf-8", newline="\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())

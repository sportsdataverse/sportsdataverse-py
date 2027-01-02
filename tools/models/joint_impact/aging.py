"""Whether offense falls faster than defense past 30 in the newest joint impact rating.

Run it after ``margin_lineup.py``, on the same folders::

    python tools/models/joint_impact/aging.py --panel PANEL --data DATA --out OUT

The rating ages both sides of the ball alike: ``drift`` at every age, ``growth`` under 27 and ``decline`` over 29.
This stage fits one more setting, ``offense_decline``: what the offense alone loses for each year over 30, in points
per 100 possessions. It is fitted walk forward at the anchors of ``every_step.py``, with every other setting held at
what ``margin_lineup.py`` found at the same anchor and with that stage's loss, and scored on the seasons after each
anchor. The result goes to ``result_nba_offense_decline.json``.

The rule, set before the fit: the setting clears the bar if the error of next season's margins or of its lineups as
played is lower with its 99.5% interval below zero and in at least 13 of the 19 seasons, and the error of the other is
not clearly higher (its 95% interval is not above zero).

It clears that bar by a little and is not used. No published rating is fitted with it, and it was thought of after a
look at where the forecasts miss by age on these same seasons, so its interval says more than the seasons can. To use
it, fit every setting again with it and test it on seasons this stage has not seen.
"""

from __future__ import annotations

import argparse
import json
import multiprocessing as mp
import time
from pathlib import Path
from typing import Any

import every_step as es
import height
import margin_lineup as ml
import numpy as np
from fit import compare

SETTING = "offense_decline"
#: The prior: no extra loss, give or take this many points per 100 possessions a year.
WIDE = 0.1
#: Seasons of the 19 scored in which the error has to be lower.
SEASONS_BETTER = 13
KINDS = ("margin", "luck_free", "lineups", "lineups_undecided")


def base(out: Path, anchor: int) -> np.ndarray:
    """The settings ``margin_lineup.py`` found at an anchor, as they are used."""
    return ml.defense_only(es._load(out / f"margin_lineup_{anchor}.pkl")[0])


def _predict(job: tuple[np.ndarray, float, int, int]) -> ml.Forecasts:
    x, amount, first, last = job
    return ml.forecasts(x, first, last, **{SETTING: amount})


def loss(x: np.ndarray, amount: float, found: ml.Forecasts) -> float:
    """The loss of ``margin_lineup.py`` without the prior of its own settings, which stay where they are."""
    return float(ml.parts(x, found)[:2].sum()) + 0.5 * (amount / WIDE) ** 2


def fit(anchor: int, x: np.ndarray, pool: Any, steps: int = 3) -> tuple[float, list[float]]:
    """The amount that best predicts every season through ``anchor``, by Gauss-Newton, and the loss on the way there."""
    first, amount, by = es.FIRST_FROM[ml.LEAGUE], 0.0, 0.2 * WIDE
    here = pool.map(_predict, [(x, amount, first, anchor - 1)], chunksize=1)[0]
    losses = [loss(x, amount, here)]
    for _ in range(steps):
        moved = pool.map(_predict, [(x, amount + by, first, anchor - 1)], chunksize=1)[0]
        left, right = 1 / WIDE**2, amount / WIDE**2
        for s, (b, e) in here.items():
            gram, rhs, variance = ml.lineup_sums(s)
            forecasts, margins = (moved[s][0] - b) / by, (moved[s][1] - e) / by
            left += ml.WEIGHT * float(forecasts @ gram @ forecasts) / variance
            left += float(margins @ margins) / es.GAME_VARIANCE[ml.LEAGUE]
            right += ml.WEIGHT * float(forecasts @ (gram @ b - rhs)) / variance
            right += float(margins @ e) / es.GAME_VARIANCE[ml.LEAGUE]
        step = float(np.clip(-right / left, -1.5 * WIDE, 1.5 * WIDE))
        ahead = [amount + a * step for a in (1.0, 0.5, 0.2)]
        found = pool.map(_predict, [(x, t, first, anchor - 1) for t in ahead], chunksize=1)
        scored = [loss(x, t, f) for t, f in zip(ahead, found, strict=True)]
        best = int(np.argmin(scored))
        gain = losses[-1] - scored[best]
        if gain < 0.02:
            break
        amount, here = ahead[best], found[best]
        losses.append(scored[best])
        if gain < 0.1:
            break
    return amount, [round(v, 2) for v in losses]


def _score(job: tuple[str, np.ndarray, float, int]) -> tuple[str, dict[int, dict[str, np.ndarray]]]:
    name, x, amount, anchor = job
    return name, ml.scored(x, anchor, **{SETTING: amount})


def clears(scores: dict[str, dict[str, Any]]) -> bool:
    """The rule in the docstring above."""

    def better(kind: str) -> bool:
        return bool(scores[kind]["interval_99_5"][1] < 0 and scores[kind]["seasons_better"] >= SEASONS_BETTER)

    return any(
        better(one) and scores[other]["interval"][0] <= 0
        for one, other in (("margin", "lineups"), ("lineups", "margin"))
    )


def main(argv: list[str] | None = None) -> None:
    """Fit at every anchor, score walk forward and write the result file."""
    ap = argparse.ArgumentParser()
    for name in ("panel", "data", "out"):
        ap.add_argument(f"--{name}", type=Path, required=True)
    ap.add_argument("--raw", default="")
    ap.add_argument("--workers", type=int, default=3)
    args = ap.parse_args(argv)
    if es.HEIGHT_FREE:
        raise SystemExit(
            "this stage was fitted for the settings that read height only: it would write over their result"
        )
    at = (args.panel, args.data, args.out, args.raw or es.panel_tool.LEAGUES[ml.LEAGUE].raw, ml.LEAGUE)
    t0, solved = time.time(), {}
    height._open(at)
    with mp.get_context("spawn").Pool(args.workers, height._open, (at,)) as pool:
        for anchor in (*es.ANCHORS, es.SEASONS[-1]):
            solved[anchor] = fit(anchor, base(args.out, anchor), pool)
            print(anchor, round(time.time() - t0), solved[anchor], flush=True)
        jobs = [
            (name, base(args.out, a), amount, a)
            for a in es.ANCHORS
            for name, amount in (("new", solved[a][0]), ("old", 0.0))
        ]
        found: dict[str, dict[int, dict[str, np.ndarray]]] = {"new": {}, "old": {}}
        for name, part in pool.imap_unordered(_score, jobs, chunksize=1):
            found[name].update(part)
    seasons, scores = sorted(found["new"]), {}
    for kind in KINDS:
        new, old = ({s: found[name][s][kind] for s in seasons} for name in ("new", "old"))
        scores[kind] = compare(new, old) | {"interval_99_5": compare(new, old, level=99.5)["interval"]}
    written = {
        "setting": SETTING,
        "prior_sd": WIDE,
        "walk_forward": {str(a): round(solved[a][0], 4) for a in es.ANCHORS},
        "every_season": round(solved[es.SEASONS[-1]][0], 4),
        "loss": {str(a): losses for a, (_, losses) in solved.items()},
        "minus_margin_lineup": json.loads(json.dumps(scores), parse_float=lambda v: round(float(v), 4)),
        "used": False,
    }
    # From the scores as computed: rounding a bound to four places could move it across zero.
    written["clears_the_bar"] = clears(scores)
    path = es.HERE / f"result_{ml.LEAGUE}_{SETTING}.json"
    path.write_text(json.dumps(written, indent=2) + "\n", encoding="utf-8", newline="\n")
    print("done", round(time.time() - t0), json.dumps(written["minus_margin_lineup"]), flush=True)


if __name__ == "__main__":
    main()

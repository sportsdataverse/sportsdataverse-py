"""The NBA settings of the newest joint impact rating, fitted to next season's margins and next season's lineups together.

Run it after ``every_step.py more`` and ``height.py``, on the same folders::

    python tools/models/joint_impact/margin_lineup.py --panel PANEL --data DATA --out OUT

``every_step.py`` fits on the margin of every game of the next season. A margin adds ten players up, so it says little
about which of them, or which side of the ball, a point belongs to. The next season's possessions say more: points per
100 of each one, given the ten players on the floor. This stage adds them to the margins, at :data:`WEIGHT`::

    sum of e^2 / (2 * 180) over games  +  WEIGHT * sum of (points - forecast)^2 / (2 * variance) over possessions  +  prior

and refits the settings of the ``more`` stage walk forward at the same anchors. Two things differ from that stage. Every
step's prior is at zero, the step off, and the points per inch of height are fitted with the rest. Both sides' points per
inch are searched and only the defense's is used: the offense's comes out at nothing.

The rule, set before the fit was seen, compares it with the settings of ``every_step.py more``, with height in both, walk
forward over the next seasons 2008 to 2026. It is used if the error is no more than 0.05 higher on margins as played, on
margins without the shooters' luck and by side; and the lineups are predicted better, with the 95% interval below zero,
in at least 13 of the 19 seasons, and still while the game was undecided. The result is in
``result_nba_margin_lineup.json``, which ``every_step.py pack`` reads in place of the two files before it.

It is used, for the lineups alone: they are predicted better in all 19 seasons, and margins are level (numbers in
``every_step.py``). The rule's last point was measured apart: newcomers are still forecast too high, by 0.61 points per
100 possessions (0.14 to 1.09) where it was 0.68 (0.23 to 1.15). The seasons were read many times before, so this is
development, not a test.
"""

from __future__ import annotations

import argparse
import dataclasses
import json
import multiprocessing as mp
import time
from pathlib import Path
from typing import Any

import every_step as es
import height
import numpy as np
import polars as pl
from fit import compare

from sportsdataverse.nba._joint_impact_build import lean_by_height
from sportsdataverse.nba.nba_joint_impact import _RESPONSES, _WEIGHTS, JOINT_IMPACT_PARAMS, JointImpactParams
from sportsdataverse.nba.nba_joint_impact_extras import _preseason_gain

LEAGUE = "nba"
#: How much a possession of next season counts beside a margin. Chosen before the fit; no other weight was scored.
WEIGHT = 0.1
HEIGHTS = ("height_o", "height_d")
ALL = (*es.ALL, *HEIGHTS)
AT = {name: i for i, name in enumerate(ALL)}
HELD = (*es.LEFT_OUT, *es.NO_USE[LEAGUE], *((*es.HEIGHT_SETTINGS, *HEIGHTS) if es.HEIGHT_FREE else ()))
ON = np.array([i for i, name in enumerate(ALL) if name not in HELD])
CENTRE = np.array([*es.FROM[LEAGUE][: len(es.NAMES)], *np.zeros(len(ALL) - len(es.NAMES))])
WIDE = np.array([*es.WIDE, *(height.WIDE for _ in HEIGHTS)])
SHARES = [AT[name] for name in es.SHARES]
#: A season's sums as they were played: no luck taken out, no weights.
PLAYED = {name: 0.0 for name, _ in _RESPONSES + _WEIGHTS}
Forecasts = dict[int, tuple[np.ndarray, np.ndarray]]


def within(x: np.ndarray) -> np.ndarray:
    """Shares between 0 and 1, and no free-throw point taken out twice."""
    x = x.copy()
    x[SHARES] = x[SHARES].clip(0.0, 1.0)
    x[AT["trip_share"]] = min(x[AT["trip_share"]], 1.0 - x[AT["free_throw_share"]])
    return x


def start(anchor: int) -> np.ndarray:
    """Where the search starts: the settings ``every_step.py more`` and ``height.py`` found at the anchor."""
    p, amounts = height.settings(LEAGUE, anchor)
    first = [getattr(p, n) for n in es.NAMES]
    values = [*np.log(first[:6]), np.log(first[6] / (1.0 - first[6])), *first[7:], *(getattr(p, n) for n in es.STEPS)]
    if es.HEIGHT_FREE:
        return np.array([*values, *amounts[len(values) :], 0.0, 0.0])
    lean = json.loads((es.HERE / f"result_{LEAGUE}_height{es.RESULT}.json").read_text(encoding="utf-8"))["walk_forward"]
    return np.array([*values, *amounts[len(values) :], 0.0, lean[str(anchor)]["defense"]])


def side_forecasts(season: int, rated: dict[int, Any], box: pl.DataFrame, p: JointImpactParams) -> pl.DataFrame:
    """``height.side_forecasts`` with what the preseason adds on the side it was seen on, not half on each."""
    data = es._DATA
    assert data is not None
    both, before = height.side_forecasts(season, rated, box, p), data.preseason[season + 1]
    if before is None or not p.preseason_share:
        return both
    opening = data.forecast(season, rated, dataclasses.replace(p, preseason_share=0.0))
    state = rated[season][1]
    gain = _preseason_gain(opening, state, before, data.ages, p, data.players)
    half = ((pl.col("_o_gain") - pl.col("_d_gain")) / 2).fill_null(0.0)
    return (
        both.join(gain, on="player_id", how="left", maintain_order="left")
        .with_columns(o=pl.col("o") + half, d=pl.col("d") - half)
        .drop("_o_gain", "_d_gain")
    )


def lineup_sums(season: int, **shares: float) -> tuple[np.ndarray, np.ndarray, float]:
    """``X'X``, ``X'y`` and the variance of ``y`` over a season's possessions as played, or with the ``shares`` given."""
    assert es._DATA is not None
    p = dataclasses.replace(JOINT_IMPACT_PARAMS[es.LEAGUES[LEAGUE]], **(PLAYED | shares))
    found: tuple[np.ndarray, np.ndarray, float] = es._DATA.equations[season].system(p)
    return found


def forecasts(x: np.ndarray, first: int, last: int, **more: float) -> Forecasts:
    """By predicted season: everyone's forecast, offense then defense in the order of its equations, and the margins' misses.

    Args:
        x: The search vector.
        first: The first season to forecast from.
        last: The last one.
        **more: Settings of the filter that the search vector does not hold, as ``aging.py`` fits one.
    """
    data = es._DATA
    assert data is not None
    p = dataclasses.replace(es.to_params(x[: len(es.ALL)]), **more)
    own = {side: float(x[AT[f"height_{side}"]]) for side in "od"}
    box = lean_by_height(data.box(x[: len(es.ALL)]), data.players, own, es.LEAGUES[LEAGUE])
    rated, out = data.rate(x[: len(es.ALL)], last, box, p), {}
    for s in range(first, last + 1):
        f = side_forecasts(s, rated, box, p)
        ids = pl.DataFrame({"player_id": data.equations[s + 1].pids})
        j = ids.join(f, on="player_id", how="left", maintain_order="left")
        both = np.concatenate([j[side].fill_null(0.0).to_numpy() for side in "od"])
        out[s + 1] = both, data.misses(s, f)
    return out


def predict(job: tuple[np.ndarray, int, int]) -> Forecasts:
    """:func:`forecasts` for a pool: the job is the search vector and the first and last season to forecast from."""
    return forecasts(*job)


def parts(x: np.ndarray, found: Forecasts) -> np.ndarray:
    """The loss in its three parts, the lineups' already times :data:`WEIGHT`."""
    margins = sum(float(e @ e) for _, e in found.values()) / (2 * es.GAME_VARIANCE[LEAGUE])
    lineups = 0.0
    for s, (b, _) in found.items():
        gram, rhs, variance = lineup_sums(s)
        lineups += float(b @ gram @ b - 2 * b @ rhs) / (2 * variance)
    return np.array([margins, WEIGHT * lineups, 0.5 * float((((x - CENTRE) / WIDE)[ON] ** 2).sum())])


def moves(x: np.ndarray) -> list[np.ndarray]:
    """``x`` with one setting at a time a tenth of its prior's deviation away, back where there is no room ahead."""
    out = []
    for i in ON:
        step = np.zeros(len(x))
        step[i] = 0.1 * WIDE[i]
        ahead = within(x + step)
        out.append(ahead if ahead[i] > x[i] + 0.5 * step[i] else within(x - step))
    return out


def fit(anchor: int, x: np.ndarray, pool: Any, steps: int = 6) -> tuple[np.ndarray, list[list[float]]]:
    """The settings that best predict every season through ``anchor``, by Gauss-Newton, and the loss on the way there."""
    first, x = es.FIRST_FROM[LEAGUE], within(x)
    here = pool.map(predict, [(x, first, anchor - 1)], chunksize=1)[0]
    losses = [parts(x, here)]
    for _ in range(steps):
        tries = moves(x)
        moved = pool.map(predict, [(t, first, anchor - 1) for t in tries], chunksize=1)
        by = np.array([(t - x)[i] for i, t in zip(ON, tries, strict=True)])
        off = by == 0.0  # no room either way
        by[off] = 1.0
        left, right = np.diag(1 / WIDE[ON] ** 2), ((x - CENTRE) / WIDE**2)[ON]
        for s, (b, e) in here.items():
            gram, rhs, variance = lineup_sums(s)
            forecasts = np.column_stack([(m[s][0] - b) / a for m, a in zip(moved, by, strict=True)])
            margins = np.column_stack([(m[s][1] - e) / a for m, a in zip(moved, by, strict=True)])
            left += WEIGHT * forecasts.T @ gram @ forecasts / variance
            left += margins.T @ margins / es.GAME_VARIANCE[LEAGUE]
            right += WEIGHT * forecasts.T @ (gram @ b - rhs) / variance + margins.T @ e / es.GAME_VARIANCE[LEAGUE]
        step = np.zeros(len(x))
        step[ON] = -np.linalg.solve(left, right).clip(-1.5 * WIDE[ON], 1.5 * WIDE[ON])
        ahead = [within(x + a * step) for a in (1.0, 0.6, 0.3, 0.1)]
        found = pool.map(predict, [(t, first, anchor - 1) for t in ahead], chunksize=1)
        scored = [parts(t, f) for t, f in zip(ahead, found, strict=True)]
        best = int(np.argmin([v.sum() for v in scored]))
        gain = float(losses[-1].sum() - scored[best].sum())
        if gain < 0.02:
            break
        x, here = ahead[best], found[best]
        losses.append(scored[best])
        if gain < 0.1:
            break
    return x, [[round(float(v), 2) for v in part] for part in losses]


def scored(x: np.ndarray, anchor: int, **more: float) -> dict[int, dict[str, np.ndarray]]:
    """Squared misses of the seasons after an anchor, by kind."""
    last, out = min(anchor + 2, es.SEASONS[-2]), {}
    for s, (b, e) in forecasts(x, anchor, last, **more).items():
        assert es._DATA is not None
        out[s] = {"margin": e**2, "luck_free": (e - es._DATA.luck[s - 1]) ** 2}
        total = es._DATA.equations[s].every.total
        for kind, shares in (("lineups", {}), ("lineups_undecided", {"blowout_share": 1.0})):
            gram, rhs, _ = lineup_sums(s, **shares)
            out[s][kind] = np.array([float(b @ gram @ b - 2 * b @ rhs) / total])  # one number a season
    return out


def _score(job: tuple[str, np.ndarray, int]) -> tuple[str, dict[int, dict[str, np.ndarray]]]:
    name, x, anchor = job
    return name, scored(x, anchor)


def _side(job: tuple[str, np.ndarray, int]) -> tuple[str, dict[int, np.ndarray]]:
    """The same for each side by itself, with the scorer of ``height.py``."""
    name, x, anchor = job
    p, box = es.to_params(x[: len(es.ALL)]), x[: len(es.ALL)]
    lean, last = (0.0, float(x[AT["height_d"]])), min(anchor + 2, es.SEASONS[-2])
    return name, {s: v["side"] ** 2 for s, v in height.misses((anchor, lean, anchor, last), (p, box)).items()}


def defense_only(x: np.ndarray) -> np.ndarray:
    """The settings as they are used: without the offense's points per inch."""
    x = x.copy()
    x[AT["height_o"]] = 0.0
    return x


def used(scores: dict[str, dict[str, Any]]) -> bool:
    """The rule in the docstring above."""
    level = all(scores[kind]["delta_mse"] <= 0.05 for kind in ("margin", "luck_free", "side"))
    better = [scores[kind]["interval"][1] < 0 for kind in ("lineups", "lineups_undecided")]
    return level and all(better) and scores["lineups"]["seasons_better"] >= 13


def written(solved: dict[int, tuple[np.ndarray, list[list[float]]]], scores: dict[str, Any]) -> dict[str, Any]:
    """The result file: the settings of every finished season, those of each anchor and the scores."""
    data = es._DATA
    assert data is not None
    final = defense_only(solved[es.SEASONS[-1]][0])
    data.per_inch = {"o": 0.0, "d": float(final[AT["height_d"]])}
    x = final[: len(es.ALL)]
    factor = es._spread(x)
    settings = dataclasses.asdict(es.to_params(x))
    settings |= {n: settings[n] * factor for n in es.NAMES[:6]}
    settings |= es._spreads(x, JointImpactParams(**settings))

    def short(values: dict[str, float], digits: int = 6) -> dict[str, float]:
        return {n: float(f"{v:.{digits}g}") for n, v in values.items()}

    def amounts(at: np.ndarray) -> dict[str, float]:
        return {n: float(at[AT[n]]) for n in es.BOXES if n not in HELD}

    blend = json.loads((es.HERE / f"result_{LEAGUE}_more_steps{es.RESULT}.json").read_text(encoding="utf-8"))["blend"]
    return {
        "settings": short(settings),
        "box_amounts": short(amounts(x)),
        "blend": blend,
        "per_inch": {"o": 0.0, "d": round(data.per_inch["d"], 4)},
        "variance_factor": round(factor, 4),
        "lineup_weight": WEIGHT,
        "used": used(scores),
        "minus_every_step_with_height": json.loads(json.dumps(scores), parse_float=lambda v: round(float(v), 4)),
        "loss": {str(a): losses for a, (_, losses) in solved.items()},
        "walk_forward_settings": {
            str(a): short(dataclasses.asdict(es.to_params(at[: len(es.ALL)])) | amounts(at), 4)
            | {name: round(float(at[AT[name]]), 4) for name in HEIGHTS}
            for a, (at, _) in solved.items()
            if a in es.ANCHORS
        },
    }


def main(argv: list[str] | None = None) -> None:
    """Fit at every anchor, score walk forward and write the result file."""
    ap = argparse.ArgumentParser()
    for name in ("panel", "data", "out"):
        ap.add_argument(f"--{name}", type=Path, required=True)
    ap.add_argument("--raw", default="")
    ap.add_argument("--workers", type=int, default=4)
    args = ap.parse_args(argv)
    at = (args.panel, args.data, args.out, args.raw or es.panel_tool.LEAGUES[LEAGUE].raw, LEAGUE)
    t0, solved = time.time(), {}
    height._open(at)
    with mp.get_context("spawn").Pool(args.workers, height._open, (at,)) as pool:
        for anchor in (*es.ANCHORS, es.SEASONS[-1]):
            kept = args.out / f"margin_lineup_{anchor}.pkl"
            if not kept.exists():
                es._save(kept, fit(anchor, start(anchor), pool))
            solved[anchor] = es._load(kept)
            print(anchor, round(time.time() - t0), solved[anchor][1], flush=True)
        jobs = [(n, v, a) for a in es.ANCHORS for n, v in (("new", defense_only(solved[a][0])), ("old", start(a)))]
        found: dict[str, dict[int, dict[str, np.ndarray]]] = {"new": {}, "old": {}}
        for name, part in pool.imap_unordered(_score, jobs, chunksize=1):
            found[name].update(part)
        for name, sides in pool.imap_unordered(_side, jobs, chunksize=1):
            for s, values in sides.items():
                found[name][s]["side"] = values
    kinds = ("margin", "luck_free", "side", "lineups", "lineups_undecided")
    seasons = sorted(found["new"])
    scores = {k: compare(*({s: found[n][s][k] for s in seasons} for n in ("new", "old"))) for k in kinds}
    text = json.dumps(written(solved, scores), indent=2)
    (es.HERE / f"result_{LEAGUE}_margin_lineup{es.RESULT}.json").write_text(text + "\n", encoding="utf-8", newline="\n")
    print("done", round(time.time() - t0), json.dumps(scores), flush=True)


if __name__ == "__main__":
    main()

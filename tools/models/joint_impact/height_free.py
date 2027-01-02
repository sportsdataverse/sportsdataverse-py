"""What the newest NBA joint impact rating loses when it reads nobody's height or listed position.

Run every stage of ``every_step.py`` and ``margin_lineup.py`` twice, into a folder each: as they are, and with
``SDV_JOINT_IMPACT_HEIGHT_FREE=1`` (see ``every_step.py``). Then score each with the settings it is rated with, and
compare::

    python tools/models/joint_impact/height_free.py score --panel PANEL --data DATA --out OUT
    SDV_JOINT_IMPACT_HEIGHT_FREE=1 python tools/models/joint_impact/height_free.py score --panel PANEL --data DATA --out FREE
    python tools/models/joint_impact/height_free.py compare --out OUT --free FREE

``score`` predicts the seasons after each anchor of ``every_step.py`` with the settings fitted at that anchor: those of
``margin_lineup.py`` where its rule let them in, else those of the ``more`` stage. It keeps the squared misses by season
in the folder, and everyone's forecast with them. ``compare`` writes ``result_nba_height_free.json``: the height-free
error less the error with height, on next season's margins as played and without the shooters' luck, on each side's
points, and on the lineups as played and while the game was undecided.

Without height the rating is a little worse: 0.36 (0.05 to 0.66) on margins, better in 4 of the 19 seasons, and 0.15
(0.02 to 0.29) on lineups, in 5. Margins without the shooters' luck are level. None of it is clear at 99.5%. The loss is
on defense and goes with size; ``score`` keeps everyone's forecast so that it can be looked at by group. Which of the
two is published is the owner's choice: the package's default, and every published setting, is the one with height.
Development, not a test: the seasons were read many times before.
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

KINDS = ("margin", "luck_free", "side", "lineups", "lineups_undecided")
KEPT = "scores_as_rated.pkl"


def rated_with(out: Path, anchor: int, more: bool) -> np.ndarray:
    """The settings an anchor's seasons are rated with: the lineup stage's where it is used, else the ``more`` stage's."""
    saved = es.HERE / f"result_{ml.LEAGUE}_margin_lineup{es.RESULT}.json"
    if more or not json.loads(saved.read_text(encoding="utf-8"))["used"]:
        return ml.start(anchor)
    return ml.defense_only(es._load(out / f"margin_lineup_{anchor}.pkl")[0])


def _score(job: tuple[np.ndarray, int]) -> dict[int, dict[str, np.ndarray]]:
    """Squared misses of the seasons after an anchor by kind, with everyone's forecast (offense, then defense)."""
    x, anchor = job
    assert es._DATA is not None
    last, out = min(anchor + 2, es.SEASONS[-2]), ml.scored(x, anchor)
    for s, (b, _) in ml.forecasts(x, anchor, last).items():
        out[s] |= {"forecast": b, "player_id": np.asarray(es._DATA.equations[s].pids)}
    for s, sides in ml._side(("", x, anchor))[1].items():
        out[s]["side"] = sides
    return out


def score(args: argparse.Namespace) -> None:
    """Score one version walk forward and keep it in its folder."""
    at = (args.panel, args.data, args.out, args.raw or es.panel_tool.LEAGUES[ml.LEAGUE].raw, ml.LEAGUE)
    jobs = [(rated_with(args.out, anchor, args.more), anchor) for anchor in args.anchors or es.ANCHORS]
    t0, found = time.time(), {}
    with mp.get_context("spawn").Pool(args.workers, height._open, (at,)) as pool:
        for part in pool.imap_unordered(_score, jobs, chunksize=1):
            found.update(part)
            print(sorted(part), round(time.time() - t0), flush=True)
    es._save(args.saved or args.out / KEPT, {"height_free": es.HEIGHT_FREE, "more": args.more, "seasons": found})


def minus(new: dict[int, dict[str, np.ndarray]], old: dict[int, dict[str, np.ndarray]]) -> dict[str, Any]:
    """The error of one version less another's by kind, with a 95% and a 99.5% interval over seasons."""
    seasons = sorted(new)
    assert seasons == sorted(old)
    scores = {}
    for kind in KINDS:
        a, b = ({s: v[s][kind] for s in seasons} for v in (new, old))
        scores[kind] = compare(a, b) | {"interval_99_5": compare(a, b, level=99.5)["interval"]}
    rounded: dict[str, Any] = json.loads(json.dumps(scores), parse_float=lambda v: round(float(v), 4))
    return rounded


def main(argv: list[str] | None = None) -> None:
    """``score`` one version, or ``compare`` the two and write the result file."""
    ap = argparse.ArgumentParser()
    ap.add_argument("stage", choices=("score", "compare"))
    for name in ("panel", "data", "out", "free", "saved"):
        ap.add_argument(f"--{name}", type=Path)
    ap.add_argument("--raw", default="")
    ap.add_argument("--more", action="store_true", help="score the settings of the more stage")
    ap.add_argument("--anchors", type=int, nargs="*")
    ap.add_argument("--workers", type=int, default=3)
    args = ap.parse_args(argv)
    if args.stage == "score":
        return score(args)
    free, tall = (es._load(folder / KEPT) for folder in (args.free, args.out))
    assert free["height_free"] and not tall["height_free"] and not free["more"] and not tall["more"]
    scores = minus(free["seasons"], tall["seasons"])
    written = {"seasons": sorted(free["seasons"]), "height_free_minus_height": scores, "used": False}
    path = es.HERE / f"result_{ml.LEAGUE}_height_free.json"
    path.write_text(json.dumps(written, indent=2) + "\n", encoding="utf-8", newline="\n")
    print(json.dumps(scores), flush=True)


if __name__ == "__main__":
    main()

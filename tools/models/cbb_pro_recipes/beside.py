"""The fixed mix beside the remodeled blend (:mod:`tools.models.cbb_rating_remodel`), on the same files and player links.

``walk`` writes the blend's walk-forward ratings into the folder of runs that ``evaluate`` reads; ``score`` compares
the two. The blend's own scorer decides later in the season: it gives a version that models neutral courts no home
edge there. ``next_new`` decides the next season. Results of January 1, 2027: ``RESULT.md``.
"""

from __future__ import annotations

import argparse
import csv
import pickle
from pathlib import Path

import numpy as np
import polars as pl

from tools.models.cbb_pro_recipes.evaluate import Scores, scored
from tools.models.cbb_rating_remodel import run, score
from tools.models.cbb_rating_remodel.inputs import Stints
from tools.models.cbb_rating_remodel.model import Fit, Team
from tools.models.cbb_rating_remodel.walk import walk

YEARS = list(range(2011, 2023))
BOTH = (2016, 2017, 2018, 2019, 2020, 2022)  #: seasons both ratings are scored on
#: the two mixes with the blend as a fifth member
FIVE = {
    "STACK with remodel": ["ROLE + minutes", "SKILL + minutes", "onoff", "CHAIN", "remodel"],
    "STACK with memory and remodel": ["ROLE + minutes", "MEMORY + minutes", "onoff", "CHAIN", "remodel"],
}


def export(root: Path, runs: Path, league: str, settings: Path) -> None:
    """Walk the blend forward over ``root`` (release files, and the same ``careers.parquet`` the recipes used)."""
    data = run.load(root, league, YEARS)
    walked, _ = walk(data.arrays, run.read_settings(settings, league)["versions"]["blend"])
    for y, w in walked.items():
        for when, f in (("feb", w.feb), ("end", w.end)):
            if y >= 2013 and f is not None:
                pl.DataFrame({"person_id": f.stints.people, "orapm": f.o, "drapm": f.d}).with_columns(
                    pl.lit(f.level).alias("mu"), pl.lit(f.home).alias("hca")
                ).write_parquet(runs / f"remodel_{y}_{when}.parquet")
    with (root / "walked.pkl").open("wb") as out:
        pickle.dump((data.arrays, walked), out)


def as_fit(sc: Scores, name: str, season: int, when: str, s: Stints) -> Fit:
    """A recipe in the blend's shape, so that its scorer serves both. A team is its players, weighted by possessions."""
    beta, people = sc.beta[name, season, when], sc.lg.people
    at = np.array([sc.index.get(p, -1) for p in s.people])
    o, d = (np.where(at >= 0, beta[at + shift], 0.0) for shift in (0, people))
    level, home = beta[2 * people + 2 * list(sc.lg.seasons).index(season) :][:2]
    size, nothing = len(s.teams), np.zeros(len(o))
    team = [
        np.bincount(t, s.n * v[ids].sum(1), size) / np.maximum(np.bincount(t, s.n, size), 1)
        for ids, t, v in ((s.off, s.off_team, o), (s.dfn, s.def_team, d))
    ]
    known = Team(team[0], team[1], float(level), float(home))
    return Fit(o, d, nothing, nothing, float(level), float(home), known, s, nothing, home_everywhere=True)


def compare(root: Path, runs: Path, inputs: Path) -> list[dict[str, object]]:
    """The blend against the mix, with and without remembered stats, and each with the blend as a fifth member against it."""
    arrays, walked = pickle.loads((root / "walked.pkl").read_bytes())
    sc, _ = scored(inputs, runs)
    for name, members in FIVE.items():
        sc.stack(name, members)
    fits = {("remodel", y, when): getattr(w, when) for y, w in walked.items() for when in ("feb", "end")}
    for v in ("STACK", "STACK with memory", *FIVE):
        for y in (2015, *BOTH, 2021):
            fits |= {(v, y, w): as_fit(sc, v, y, w, arrays[y]) for w in ("feb", "end") if (v, y, w) in sc.beta}
    rows = []
    for a, b in (("remodel", "STACK"), ("remodel", "STACK with memory"), *((five, "remodel") for five in FIVE)):
        row = sc.compare(a, b, BOTH)
        later = [{y: score.later_games(arrays[y], fits[v, y, "feb"]) for y in BOTH} for v in (a, b)]
        following = [{y: score.next_season(arrays[y], fits[v, y - 1, "end"]) for y in BOTH} for v in (a, b)]
        for name, (x, z) in (("blend_later", later), ("blend_next", following)):
            c = score.compare(x, z)
            row |= {name: c["difference"], f"{name}_lo": c["low"], f"{name}_hi": c["high"]}
            row |= {f"{name}_won": f"{c['seasons_better']}/{len(BOTH)}"}
        rows.append(row)
    return rows


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("step", choices=("walk", "score"))
    ap.add_argument("--league", choices=("mens", "womens"), required=True)
    ap.add_argument("--root", type=Path, required=True, help="release files, careers.parquet and walked.pkl")
    ap.add_argument("--runs", type=Path, required=True, help="the recipes' runs")
    ap.add_argument("--settings", type=Path, help="walk only: the blend's settings")
    ap.add_argument("--inputs", type=Path, help="score only: the folder prep wrote")
    ap.add_argument("--out", type=Path, help="score only: a csv")
    a = ap.parse_args(argv)
    needed = ("settings",) if a.step == "walk" else ("inputs", "out")
    if missing := [f"--{n}" for n in needed if getattr(a, n) is None]:
        ap.error(f"{a.step} needs {' and '.join(missing)}")
    if a.step == "walk":
        export(a.root, a.runs, a.league, a.settings)
        return
    rows = compare(a.root, a.runs, a.inputs)
    with a.out.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, list(rows[0]))
        w.writeheader()
        w.writerows(rows)


if __name__ == "__main__":
    main()

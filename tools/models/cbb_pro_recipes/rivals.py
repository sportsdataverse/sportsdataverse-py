"""The blended college rating on the same people and games: with its frozen constants, or refitted walk-forward.

The frozen constants were fitted on 2013 to 2022, the very seasons scored here, so that version has an edge. The
refit uses only seasons before the one it rates (penalties and shrinkage stay at the frozen values).
"""

from __future__ import annotations

import json
import sys
from dataclasses import fields
from pathlib import Path

import polars as pl

from tools.models.cbb_blended_rating.data import Season
from tools.models.cbb_blended_rating.fit import FIT_TARGETS, fit_coefficients, walk
from tools.models.cbb_blended_rating.model import Constants, Rating, blend, prior_only

HERE = Path(__file__).resolve().parents[1] / "cbb_blended_rating"


def frozen(league: str) -> Constants:
    raw = json.loads((HERE / f"constants_{league}.json").read_text())["constants"]
    known = {f.name for f in fields(Constants)}
    raw["moments"] = {k: tuple(v) for k, v in raw["moments"].items()}
    return Constants(**{k: v for k, v in raw.items() if k in known})


def seasons(root: Path, years: list[int]) -> dict[int, Season]:
    out = {}
    for y in years:
        people = pl.read_parquet(root / f"people_{y}.parquet").select("person_id", "team", "freshman")
        out[y] = Season(
            y, pl.read_parquet(root / f"stints_{y}.parquet"), pl.read_parquet(root / f"box_{y}.parquet"), people, {}
        )
    return out


def main(argv: list[str]) -> None:
    """``INPUTS OUT LEAGUE frozen|refit SEASON...``"""
    root, out, league, how = Path(argv[0]), Path(argv[1]), argv[2], argv[3]
    targets = [int(v) for v in argv[4:]]
    if how == "refit" and min(targets) <= min(FIT_TARGETS):
        raise SystemExit(f"refit needs a season to fit on before the first target: {min(FIT_TARGETS) + 1} or later")
    out.mkdir(parents=True, exist_ok=True)
    data = seasons(root, list(range(2012, max(targets) + 1)))
    for group in [targets] if how == "frozen" else [[t] for t in targets]:
        k = frozen(league)
        if how == "refit":
            past = [y for y in FIT_TARGETS if y < group[0]]
            k = fit_coefficients({y: s for y, s in data.items() if y < group[0]}, k, past)
        looks, finals = walk({y: s for y, s in data.items() if y <= max(group)}, k, k.starting, group)
        for t in group:
            v = looks[t]
            rated: dict[str, Rating] = {
                "feb": blend(v.seen, v.features, v.team, k.starting, k),
                "end": finals[t],
            }
            box = {"feb": prior_only(v.features, "box", k, v.intercept, v.hca)}
            for when, r in rated.items():
                save(out, f"blended_{how}", t, when, r)
            save(out, f"blended_box_{how}", t, "feb", box["feb"])
            print(how, t, flush=True)


def save(out: Path, name: str, t: int, when: str, r: Rating) -> None:
    r.players.select(
        "person_id", "orapm", "drapm", pl.lit(r.intercept).alias("mu"), pl.lit(r.hca).alias("hca")
    ).write_parquet(out / f"{name}_{t}_{when}.parquet")


if __name__ == "__main__":
    main(sys.argv[1:])

"""Write every recipe's whole-season ratings, one row per player and season: ``INPUTS RUNS OUT.parquet``.

Ratings are points per 100 possessions. Higher is better on defense too.
"""

from __future__ import annotations

import sys
from pathlib import Path

import numpy as np
import polars as pl

from tools.models.cbb_pro_recipes.evaluate import Scores, scored

COLUMNS = {
    "STACK": "mix",
    "STACK with memory": "mix_memory",
    "ROLE": "role",
    "ROLE + minutes": "role_minutes",
    "SKILL": "skill",
    "SKILL + minutes": "skill_minutes",
    "MEMORY + minutes": "memory_minutes",
    "floor": "on_floor",
    "onoff": "on_off",
    "CHAIN": "chain",
    "FACTOR": "factor",
    "PLAIN luck": "luck_adjusted",
    "plain/1000/0.5": "plain",
    "blended_refit": "blended_refit",
}


def table(sc: Scores) -> pl.DataFrame:
    """One row per player who was on the floor in a season, offense, defense and total for each recipe."""
    people, rows = sc.lg.people, []
    ids = np.array(sc.lg.ids)
    for t in sc.years:
        a = sc.lg.seasons[t]
        on = np.zeros((2, people))
        for side, who in enumerate((a.off, a.dfn)):
            on[side] = np.bincount(who.ravel(), np.repeat(a.n, 5), people + 1)[:people]
        cols: dict[str, object] = {
            "season": np.full(len(a.who), t),
            "person_id": ids[a.who],
            "off_poss": on[0][a.who],
            "def_poss": on[1][a.who],
        }
        for version, name in COLUMNS.items():
            beta = sc.beta.get((version, t, "end"))
            if beta is None:
                continue
            cols |= {
                f"{name}_off": beta[a.who],
                f"{name}_def": beta[a.who + people],
                name: beta[a.who] + beta[a.who + people],
            }
        rows.append(pl.DataFrame(cols))
    return pl.concat(rows, how="diagonal").filter(pl.col("off_poss") + pl.col("def_poss") > 0)


if __name__ == "__main__":
    table(scored(Path(sys.argv[1]), Path(sys.argv[2]))[0]).write_parquet(sys.argv[3])

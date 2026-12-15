"""Fit the shrinkage constants of ``nfl_special_teams_phase`` and score its pre-registered gate.

``tools/fit_cfb_special_teams_phase.py``'s rules, imported and applied unchanged (split-half by the phase team's
game parity, ``k`` per phase as a train ratio of sums, the shrunk-vs-raw gate, the FG beta-binomial moments and the
kicker year-over-year check; 2014-2023 train, 2024-2025 holdout), on NFL regular seasons of ``nfl_model_pbp``
through the function's own mapping and row selection::

    uv run python tools/fit_nfl_special_teams_phase.py --pbp-dir ../nflverse-dev/nfl-data/out/reprocess_model_pbp \\
        --out build/nfl_st

Writes ``halves.csv``, ``fg_kickers.csv``, ``split_half_by_season.csv``, ``summary.csv``, ``fg_yoy.csv`` and
``meta.json`` and prints the constants.
"""

from __future__ import annotations

import argparse
import importlib.util
import json
from pathlib import Path

import polars as pl

from sportsdataverse.nfl.nfl_special_teams_phase import _st_plays


def _load(name: str):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).with_name(f"{name}.py"))
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


cfb_fit = _load("fit_cfb_special_teams_phase")
bd_fit = _load("fit_nfl_adjusted_breakdowns")
TRAIN, HOLDOUT = cfb_fit.TRAIN, cfb_fit.HOLDOUT
PHASES = cfb_fit.PHASES


def season_halves(pbp: pl.DataFrame, season: int) -> tuple[pl.DataFrame, pl.DataFrame]:
    """The college fitter's halves on one NFL regular season (games ordered by week, then game id)."""
    mapped = _st_plays(pbp)
    # ponytail: week rejoins by row position, so a row-dropping mapping must fail here, not shift every week
    assert mapped.height == pbp.height, (mapped.height, pbp.height)
    mapped = mapped.with_columns(seasonType=pl.lit(2), week=pbp["week"])
    return cfb_fit.season_halves(mapped, season)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--pbp-dir", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    a = ap.parse_args()
    a.out.mkdir(parents=True, exist_ok=True)
    seasons = [*TRAIN, *HOLDOUT]
    meta = {
        "sdv_py": cfb_fit._head(Path(__file__).parent.parent),
        "inputs": {s: bd_fit.season_path(a.pbp_dir, s).stat().st_size for s in seasons},
    }
    (a.out / "meta.json").write_text(json.dumps(meta, indent=1))
    hs, fs = [], []
    for season in seasons:
        h, f = season_halves(bd_fit.load_season(a.pbp_dir, season), season)
        hs.append(h)
        fs.append(f)
        print(season, "done", flush=True)
    halves, fg = pl.concat(hs), pl.concat(fs)
    halves.write_csv(a.out / "halves.csv")
    fg.write_csv(a.out / "fg_kickers.csv")
    k = cfb_fit.fit_k(cfb_fit.split_half(halves, None))
    sh = cfb_fit.split_half(halves, k)
    sh.write_csv(a.out / "split_half_by_season.csv")
    g = cfb_fit.gate(sh)
    g.write_csv(a.out / "summary.csv")
    kappa = cfb_fit.fit_kappa(fg)
    yoy = cfb_fit.fg_yoy(fg, kappa)
    yoy.write_csv(a.out / "fg_yoy.csv")
    with pl.Config(tbl_rows=50, tbl_cols=20, tbl_width_chars=250, float_precision=4):
        print(g)
        print(yoy)
    print("_K_PHASE = {")
    for phase in PHASES:
        print(f'    "{phase}": {k[phase]:.1f},')
    print("}")
    print(f"_FG_KAPPA = {kappa:.1f}")


if __name__ == "__main__":
    main()

"""Fit the publication tiers and shrinkage constants of ``nfl_adjusted_breakdowns``.

``tools/fit_cfb_adjusted_breakdowns.py``'s pre-registered rule, imported and applied unchanged (split-half by game
parity, ``k`` as a train ratio of sums, the tier A / B thresholds, 2014-2023 train and 2024-2025 holdout), on NFL
regular seasons: each season's ``nfl_model_pbp`` (``season_type == "REG"``) through the function's own column
mapping and play selection::

    uv run python tools/fit_nfl_adjusted_breakdowns.py --pbp-dir ../nflverse-dev/nfl-data/out/reprocess_model_pbp \\
        --out build/nfl_bd

``--pbp-dir`` holds ``model_pbp_{season}.parquet`` directly or as ``{season}/model_pbp/model_pbp_{season}.parquet``
(nfl-data's reprocess layout). Writes ``split_half_by_season.csv``, ``tiers.csv`` and ``meta.json`` (the sdv-py
commit and every input file's size) and prints the ``_PUBLISHED`` literal.
"""

from __future__ import annotations

import argparse
import importlib.util
import json
from pathlib import Path

import polars as pl

from sportsdataverse.cfb.cfb_adjusted_breakdowns import _kept_plays
from sportsdataverse.nfl.nfl_adjusted_breakdowns import _breakdown_plays

_spec = importlib.util.spec_from_file_location("fit_cfb_bd", Path(__file__).with_name("fit_cfb_adjusted_breakdowns.py"))
assert _spec is not None and _spec.loader is not None
cfb_fit = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(cfb_fit)

TRAIN, HOLDOUT = cfb_fit.TRAIN, cfb_fit.HOLDOUT
season_rows, tiers = cfb_fit.season_rows, cfb_fit.tiers


def season_path(pbp_dir: Path, season: int) -> Path:
    """``model_pbp_{season}.parquet`` in ``pbp_dir``, flat or in nfl-data's reprocess layout."""
    flat = pbp_dir / f"model_pbp_{season}.parquet"
    return flat if flat.exists() else pbp_dir / str(season) / "model_pbp" / f"model_pbp_{season}.parquet"


def load_season(pbp_dir: Path, season: int) -> pl.DataFrame:
    """One regular season of ``nfl_model_pbp``."""
    return pl.scan_parquet(season_path(pbp_dir, season)).filter(pl.col("season_type") == "REG").collect()


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--pbp-dir", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    a = ap.parse_args()
    a.out.mkdir(parents=True, exist_ok=True)
    seasons = [*TRAIN, *HOLDOUT]
    meta = {
        "sdv_py": cfb_fit._head(Path(__file__).parent.parent),
        "inputs": {s: season_path(a.pbp_dir, s).stat().st_size for s in seasons},
    }
    (a.out / "meta.json").write_text(json.dumps(meta, indent=1))
    rows = []
    for season in seasons:
        rows += season_rows(_kept_plays(_breakdown_plays(load_season(a.pbp_dir, season))), season)
        print(season, "done", flush=True)
    done = pl.DataFrame(rows)
    done.write_csv(a.out / "split_half_by_season.csv")
    t = tiers(done)
    t.write_csv(a.out / "tiers.csv")
    with pl.Config(tbl_rows=100, tbl_cols=20, tbl_width_chars=250, float_precision=3):
        print(t.select("metric", "side", "tier", "k", "sb_mean_raw", "sb_mean_adj", "sb_min_adj", "sb_holdout_raw"))
    print("_PUBLISHED = {")
    for r in t.filter(pl.col("tier") != "none").iter_rows(named=True):
        raw, adj = r["sb_mean_raw"], r["sb_mean_adj"]
        hraw, hadj = r["sb_holdout_raw"], r["sb_holdout_adj"]
        note = f"{raw:.3f} -> {adj:.3f}; holdout {hraw:.3f} -> {hadj:.3f}"
        print(f'    ("{r["metric"]}", "{r["side"]}"): ("{r["tier"]}", {r["k"]:.1f}),  # {note}')
    print("}")


if __name__ == "__main__":
    main()

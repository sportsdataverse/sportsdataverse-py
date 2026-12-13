"""Compare nfl_player_war on SDV play-by-play with nflWAR's published 2009-2017 estimates.

nflWAR's published numbers (``tools/extract_nflwar_published.R`` writes them to a CSV) were fit on
nflscrapR play-by-play, whose win probability model, play coding and roster positions differ from SDV's.
So this is a comparison, not a parity gate: the parity gate is ``tests/nfl/test_nfl_player_war.py``,
which runs nflWAR itself on SDV's plays. The question here is how far the change of play-by-play moves
the ratings.

Reports, per position group and pooled over the seasons, the Spearman and Pearson correlation of total
WAR (and per component) over player-seasons rated by both, with 95% intervals from a player-cluster
bootstrap (a player's seasons are resampled together), plus the match rates.

Usage::

    Rscript tools/extract_nflwar_published.R <dir>
    uv run python tools/validate_nfl_player_war.py <dir>/nflwar_published_wpa_perc_2009_2017.csv \
        [--pbp-dir <dir of model_pbp_YYYY.parquet>] [--out <report.md>]
"""

from __future__ import annotations

import argparse
import hashlib
import os
import tempfile
import sys
import time
from pathlib import Path

import numpy as np
import polars as pl
from scipy.stats import rankdata

from sportsdataverse.nfl.config import update_config
from sportsdataverse.nfl import load_nfl_model_pbp, load_nfl_rosters
from sportsdataverse.nfl.nfl_player_war import nfl_player_war

SEASONS = list(range(2009, 2018))
N_BOOT = 1000
COMPONENTS = [("total_WAR", "war"), ("air_WAR", "air_war"), ("yac_WAR", "yac_war"), ("rush_WAR", "rush_war")]


def published(path: str) -> pl.DataFrame:
    """nflWAR's tables with the GSIS id split off ``Player_ID_Name`` (``Name-00-00xxxxx``)."""
    return pl.read_csv(path, null_values="NA").with_columns(
        pl.col("Player_ID_Name").str.extract(r"(\d{2}-\d{7})$").alias("player_id"),
        pl.col("season").cast(pl.Int64),
    )


def _code_hash() -> str:
    """The port's source: a cache directory per version of the code."""
    import sportsdataverse.football.player_war as core
    import sportsdataverse.football.varying_intercepts as fitter

    mod = sys.modules["sportsdataverse.nfl.nfl_player_war"]
    text = b"".join(Path(m.__file__).read_bytes() for m in (mod, core, fitter) if m.__file__)
    return hashlib.sha256(text).hexdigest()[:12]


def port(pbp_dir: str | None, cache: Path) -> pl.DataFrame:
    cache = cache / _code_hash()
    cache.mkdir(parents=True, exist_ok=True)
    frames = []
    for season in SEASONS:
        pbp = (
            pl.read_parquet(Path(pbp_dir) / f"model_pbp_{season}.parquet") if pbp_dir else load_nfl_model_pbp([season])
        )
        rosters = load_nfl_rosters([season])
        # keyed on the inputs' content, so a republished release or roster refits; the fit is the slow part
        digest = hashlib.sha256(f"{pbp.hash_rows().sum()}:{rosters.hash_rows().sum()}".encode()).hexdigest()[:12]
        path = cache / f"nfl_player_war_{season}_{digest}.parquet"
        if not path.exists():
            t = time.time()
            tmp = path.with_suffix(f".{os.getpid()}.tmp")
            nfl_player_war(pbp, rosters).write_parquet(tmp)
            os.replace(tmp, path)  # a killed or concurrent run never leaves a partial cache file
            print(f"{season}: {time.time() - t:.1f}s")
        frames.append(pl.read_parquet(path))
    return pl.concat(frames)


def _corr(a: np.ndarray, b: np.ndarray) -> tuple[float, float]:
    return float(np.corrcoef(rankdata(a), rankdata(b))[0, 1]), float(np.corrcoef(a, b)[0, 1])


def cluster_ci(df: pl.DataFrame, x: str, y: str, rng: np.random.Generator) -> dict[str, float]:
    """Point Spearman / Pearson and 95% player-cluster bootstrap intervals."""
    a, b = df[x].to_numpy(), df[y].to_numpy()
    rows = df.with_row_index("i").group_by("player_id", maintain_order=True).agg("i")["i"].to_list()
    rows = [np.asarray(r) for r in rows]
    draws = []
    for _ in range(N_BOOT):
        pick = np.concatenate([rows[k] for k in rng.integers(0, len(rows), len(rows))])
        draws.append(_corr(a[pick], b[pick]))
    lo, hi = np.quantile(np.asarray(draws), [0.025, 0.975], axis=0)
    rho, r = _corr(a, b)
    return {"n": df.height, "players": len(rows), "spearman": rho, "sp_lo": lo[0], "sp_hi": hi[0],
            "pearson": r, "pe_lo": lo[1], "pe_hi": hi[1]}  # fmt: skip


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("published_csv")
    ap.add_argument("--pbp-dir")
    ap.add_argument("--cache", default=str(Path(tempfile.gettempdir()) / "validate_nfl_player_war"))
    ap.add_argument("--out")
    args = ap.parse_args()
    # the fit cache hashes the loaded inputs, so the loaders must not serve a frame cached before a republish
    update_config(cache_mode="off")
    pub = published(args.published_csv)
    ours = port(args.pbp_dir, Path(args.cache))
    assert pub["player_id"].dtype == ours["player_id"].dtype == pl.String
    assert pub["player_id"].null_count() == 0, "an nflWAR id did not parse"
    assert ours.select(["season", "player_id"]).is_unique().all()
    # nflWAR keyed players by "Name-ID", so one id under two name spellings (C.Benson- / L.Coles-00-0018958)
    # is two rows splitting his plays: sum them back into one player-season
    dupes = pub.height - pub.unique(["season", "player_id"]).height
    sums = ["Pass_Attempts", "Rush_Attempts", "Sacks", "Targets", "air_WAR", "yac_WAR", "rush_WAR", "total_WAR"]
    pub = pub.group_by(["season", "player_id"], maintain_order=True).agg(
        pl.col("Player_ID_Name").first(), pl.col("position").first(), pl.col(sums).sum()
    )
    both = pub.join(ours, on=["season", "player_id"], how="inner", suffix="_sdv", validate="1:1")
    lines = [
        "| group | metric | player-seasons | players | Spearman [95% CI] | Pearson [95% CI] |",
        "|---|---|---|---|---|---|",
    ]
    rng = np.random.default_rng(2018)
    for pos in ["QB", "RB", "WR", "TE", "all"]:
        sub = both if pos == "all" else both.filter(pl.col("position") == pos)
        for r_col, py_col in COMPONENTS if pos == "all" else COMPONENTS[:1]:
            s = cluster_ci(sub.drop_nulls([r_col, py_col]), r_col, py_col, rng)
            lines.append(
                f"| {pos} | {r_col} | {s['n']} | {s['players']} | {s['spearman']:.3f} [{s['sp_lo']:.3f}, "
                f"{s['sp_hi']:.3f}] | {s['pearson']:.3f} [{s['pe_lo']:.3f}, {s['pe_hi']:.3f}] |"
            )
    lines += ["", "| group | nflWAR mean WAR | SDV mean WAR | nflWAR total | SDV total | slope SDV on nflWAR |"]
    lines.append("|---|---|---|---|---|---|")
    for pos in ["QB", "RB", "WR", "TE"]:
        sub = both.filter(pl.col("position") == pos).drop_nulls(["total_WAR", "war"])
        x, y = sub["total_WAR"].to_numpy(), sub["war"].to_numpy()
        slope = float(np.polyfit(x, y, 1)[0])
        lines.append(f"| {pos} | {x.mean():.3f} | {y.mean():.3f} | {x.sum():.1f} | {y.sum():.1f} | {slope:.3f} |")
    matched = both.height
    unmatched = pub.join(ours, on=["season", "player_id"], how="anti")
    lines += [
        "",
        f"Matched {matched} of {pub.height} nflWAR player-seasons ({matched / pub.height:.1%}; {dupes} "
        f"duplicate-id rows summed first); the port rates {ours.height} ({matched / ours.height:.1%} of them "
        "matched).",
        f"Position agreement on matched rows: {both.filter(pl.col('position') == pl.col('position_sdv')).height / matched:.1%}.",
        "Unmatched nflWAR player-seasons: "
        + (
            ", ".join(
                f"{r[0]} {r[1]} {r[2]}" for r in unmatched.select(["season", "position", "Player_ID_Name"]).rows()
            )
            or "none"
        )
        + ".",
        "",
        "| season | matched | Spearman total WAR |",
        "|---|---|---|",
    ]
    for season in SEASONS:
        sub = both.filter(pl.col("season") == season)
        lines.append(
            f"| {season} | {sub.height} | {_corr(sub['total_WAR'].to_numpy(), sub['war'].to_numpy())[0]:.3f} |"
        )
    report = "\n".join(lines)
    print(report)
    if args.out:
        Path(args.out).write_text(report + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()

"""Build ``tests/fixtures/mlb_game_state/wpa_savant_games.parquet`` from released files.

One row per plate appearance of 60 regular-season games of 2024 and 2026, with Baseball Savant's own win
expectancy beside it: the oracle for ``mlb_win_expectancy`` and ``mlb_win_probability_added``. Per season:

* the 15 games holding the largest ``wpa`` values of the release that keyed each value to the next plate
  appearance and read them off a one-season table (the assets of 2026-12-21 and before), and
* the 15 games holding Savant's own largest swings (walk-offs, late go-ahead home runs) not already in.

Savant's value of a plate appearance is the sum of ``delta_home_win_exp`` over its pitches, and its win
expectancy before it is ``home_win_exp`` on the first of them.

Usage::

    uv run python tools/models/mlb_game_state/build_wpa_fixture.py --data-dir DIR

``DIR`` holds the ``mlb_pbp``, ``mlb_runners``, ``mlb_statcast`` and ``mlb_wpa`` release assets
(``mlb_pbp_2024.parquet`` and so on). The old ``mlb_wpa`` files are needed to pick the same games.
"""

from __future__ import annotations

import argparse
import importlib.util
from pathlib import Path

import polars as pl

_ROOT = Path(__file__).resolve().parents[3]
_prior_path = _ROOT / "tools" / "fit_mlb_run_distribution_prior.py"
_spec = importlib.util.spec_from_file_location("fit_prior", _prior_path)
if _spec is None or _spec.loader is None:
    raise ImportError(f"Cannot load the MLB run distribution prior from {_prior_path}")
fit_prior = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(fit_prior)

OUT = _ROOT / "tests" / "fixtures" / "mlb_game_state" / "wpa_savant_games.parquet"
SEASONS = (2024, 2026)
PER_KIND = 15


def savant_by_pa(path: Path) -> pl.DataFrame:
    keys = ["game_pk", "at_bat_number"]
    return (
        pl.read_parquet(path, columns=[*keys, "pitch_number", "home_win_exp", "delta_home_win_exp"])
        .sort(*keys, "pitch_number")
        .group_by(keys, maintain_order=True)
        .agg(
            pl.col("home_win_exp").first().alias("savant_home_win_exp"),
            pl.col("delta_home_win_exp").sum().alias("savant_wpa"),
            pl.col("delta_home_win_exp").is_null().any().alias("_gap"),
        )
        .filter(pl.col("_gap") == False)
        .select(
            pl.col("game_pk").cast(pl.Int64).cast(pl.Utf8).alias("game_id"),
            (pl.col("at_bat_number").cast(pl.Int64) - 1).alias("at_bat_index"),
            "savant_home_win_exp",
            "savant_wpa",
        )
    )


def largest(frame: pl.DataFrame, column: str, skip: list[str]) -> list[str]:
    missing = {"game_id", column}.difference(frame.columns)
    if missing:
        raise ValueError(f"missing WPA ranking fields: {sorted(missing)}")
    ids = frame["game_id"]
    if ids.dtype != pl.String or ids.null_count() or not ids.str.contains(r"^[1-9][0-9]*$").all():
        raise ValueError("WPA ranking requires nonmissing MLB game IDs as positive decimal strings")
    ranked = frame.filter(pl.col("game_id").is_in(skip) == False).sort(
        pl.col(column).abs(), "game_id", descending=[True, False], nulls_last=True
    )
    return list(ranked["game_id"].unique(maintain_order=True).head(PER_KIND))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--data-dir", type=Path, required=True)
    data_dir = parser.parse_args().data_dir
    out = []
    for season in SEASONS:
        savant = savant_by_pa(data_dir / f"mlb_statcast_{season}.parquet")
        old = pl.read_parquet(data_dir / f"mlb_wpa_{season}.parquet").select(
            pl.col("game_id").cast(pl.Int64).cast(pl.Utf8), pl.col("at_bat_index").cast(pl.Int64), "wpa"
        )
        both = old["game_id"].unique().to_list()
        games = largest(old, "wpa", [])
        games += largest(savant.filter(pl.col("game_id").is_in(both)), "savant_wpa", games)
        released = pl.read_parquet(data_dir / f"mlb_pbp_{season}.parquet").filter(
            pl.col("game_pk").cast(pl.Utf8).is_in(games)
        )
        text = released.select(
            pl.col("game_pk").cast(pl.Utf8).alias("game_id"),
            pl.col("at_bat_index").cast(pl.Int64).alias("about_at_bat_index"),
            "event",
        )
        pbp = fit_prior.release_pbp(released, pl.read_parquet(data_dir / f"mlb_runners_{season}.parquet"))
        keys = {"left_on": ["game_id", "about_at_bat_index"], "right_on": ["game_id", "at_bat_index"], "how": "left"}
        out.append(
            pbp.join(text, on=["game_id", "about_at_bat_index"], how="left")
            .join(savant, **keys)
            .with_columns(pl.lit(season, dtype=pl.Int64).alias("season"))
        )
    frame = pl.concat(out).sort("season", "game_id", "about_at_bat_index")
    frame.write_parquet(OUT, compression="zstd")
    print(frame.shape, frame["game_id"].n_unique(), "games", frame["savant_wpa"].null_count(), "PAs without Savant")


if __name__ == "__main__":
    main()

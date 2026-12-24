"""Check the espn_cfb_betting release before rollout. No odds are recomputed.

Run python -m tools.validation.cfb_betting_release 2024 2025 2026
or add --directory DIR for staged betting_{season}.parquet files.
"""

from __future__ import annotations

import argparse
from pathlib import Path

import polars as pl

from sportsdataverse.cfb import load_cfb_betting
from sportsdataverse.cfb.cfb_pbp import _PREGAME_BOOKS


def verify(frame: pl.DataFrame, season: int) -> int:
    """Require a named pregame quote for each core line and no invented labels elsewhere."""
    if frame.is_empty() or frame["season"].unique().to_list() != [season]:
        raise ValueError(f"Missing or mixed betting release for {season}")
    if frame["game_id"].null_count() or frame["game_id"].n_unique() != frame.height:
        raise ValueError("Missing or duplicate game ID")
    for name in ("odds_source", "odds_provider", "odds_line_type"):
        if frame.schema.get(name) != pl.String:
            raise ValueError(f"Missing or mistyped {name}")
    core = pl.col("odds_source") == "core_odds_api"
    provider = pl.col("odds_provider")
    period = pl.col("odds_line_type")
    valid = (
        pl.col("game_spread_available")
        & pl.col("game_spread").is_finite()
        & provider.str.to_lowercase().is_in(_PREGAME_BOOKS)
        & period.is_in(["close", "current", "open"])
    )
    ok = pl.when(core).then(valid).otherwise(provider.is_null() & period.is_null())
    invalid = frame.filter(pl.col("odds_source").is_null() | ~ok.fill_null(False))
    if invalid.height:
        raise ValueError(
            f"Invalid quote provenance in {invalid.height} games, including {invalid['game_id'].head(5).to_list()}"
        )
    return frame.filter(core).height


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("seasons", nargs="+", type=int)
    parser.add_argument("--directory", type=Path)
    args = parser.parse_args()
    failed = False
    for season in args.seasons:
        name = f"betting_{season}.parquet"
        try:
            frame = pl.read_parquet(args.directory / name) if args.directory else load_cfb_betting([season])
            quotes = verify(frame, season)
            print(name, quotes, "core quotes in", frame.height, "games")
        except (ValueError, OSError, pl.exceptions.PolarsError) as exc:
            print(name, "FAILED", exc)
            failed = True
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())

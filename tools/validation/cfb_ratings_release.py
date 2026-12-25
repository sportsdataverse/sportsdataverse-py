"""Check both CFB ratings releases before rollout, without changing predictions or filling missing labels.

Run python -m tools.validation.cfb_ratings_release 2024 2025 2026
or add --directory DIR for staged cfb_ratings[_weekly]_{season}.parquet files.
"""

from __future__ import annotations

import argparse
import warnings
from pathlib import Path

import polars as pl

from sportsdataverse.cfb import load_cfb_ratings, load_cfb_ratings_weekly
from sportsdataverse.cfb.cfb_game_predict import assert_rating_scale


def verify(frame: pl.DataFrame, season: int, *, weekly: bool) -> str:
    """Require identified ratings for every team, including every weekly snapshot."""
    if frame.is_empty() or frame["season"].unique().to_list() != [season]:
        raise ValueError(f"Missing or mixed ratings for {season}")
    keys = ["team_id", "season"]
    if weekly:
        keys.append("through_week")
    if frame.select(keys).is_duplicated().any() or frame.drop_nulls([*keys, "adj_net"]).height != frame.height:
        raise ValueError("Missing rating, missing key or duplicate team snapshot")
    if not frame["adj_net"].is_finite().all():
        raise ValueError("Ratings must be finite")
    # The prediction API intentionally warns on legacy frames even with strict=True.
    # The publication gate must also refuse those, without changing the public API.
    with warnings.catch_warnings():
        warnings.filterwarnings("error", message="cfb_game_predict:.*", category=UserWarning)
        assert_rating_scale(frame, strict=True)
    return str(frame["ratings_engine"][0])


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("seasons", nargs="+", type=int)
    parser.add_argument("--directory", type=Path)
    args = parser.parse_args()
    failed = False
    engines: dict[str, str] = {}
    for season in args.seasons:
        for weekly, loader in ((False, load_cfb_ratings), (True, load_cfb_ratings_weekly)):
            name = f"cfb_ratings{'_weekly' if weekly else ''}_{season}.parquet"
            try:
                frame = pl.read_parquet(args.directory / name) if args.directory else loader([season])
                engine = verify(frame, season, weekly=weekly)
                engines[name] = engine
                print(name, frame.height, engine)
            except (ValueError, UserWarning, OSError, pl.exceptions.PolarsError) as exc:
                print(name, "FAILED", exc)
                failed = True
    if len(set(engines.values())) > 1:
        print("FAILED mixed rating engines across requested assets", engines)
        failed = True
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())

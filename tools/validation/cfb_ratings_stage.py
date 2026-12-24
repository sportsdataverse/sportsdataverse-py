"""Audit a coordinated 2024–26 CFB ratings build against released keys and the frozen fit.

Run python -m tools.validation.cfb_ratings_stage STAGED PUBLIC. The two directories
contain cfb_ratings[_weekly]_YEAR.parquet files. A successful audit never publishes.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

import polars as pl

from tools.validation.cfb_ratings_release import verify
from tools.validation.cfb_ratings_review import review

_FROZEN = Path(__file__).resolve().parents[2] / "tests/fixtures/cfb_ratings_review"


def check_asset(staged: pl.DataFrame, public: pl.DataFrame, season: int, *, weekly: bool) -> str:
    """Check provenance and scale on staged values, then compare every release key."""
    engine = verify(staged, season, weekly=weekly)
    keys = ["season", "team_id"]
    if weekly:
        keys.append("through_week")
    # Consumer reads may represent IDs as strings while the producer writes integers.
    staged_keys, public_keys = [
        f.select(keys).with_columns(pl.col("team_id").cast(pl.String)).sort(keys) for f in (staged, public)
    ]
    if not staged_keys.equals(public_keys):
        raise ValueError(f"Staged {season} ratings do not cover the published keys")
    return engine


def _holdout_deltas(games: pl.DataFrame, weekly: pl.DataFrame) -> dict:
    """Compare both sides with the frozen candidate's actual pregame inputs."""
    lookup = weekly.select(
        "season",
        (pl.col("through_week").cast(pl.Int64) + 1).alias("week"),
        pl.col("team_id").cast(pl.Int64),
        "adj_net",
    )
    held = games.filter(pl.col("season") == 2025)
    sides = []
    for side in ("home", "away"):
        inputs = held.select(
            "game_id",
            "season",
            "week",
            team_id=f"{side}_id",
            frozen=f"rt_adj_net_{side}",
        )
        sides.append(inputs.join(lookup, on=["season", "week", "team_id"], how="left", validate="m:1"))
    both = pl.concat(sides)
    if both["adj_net"].null_count():
        raise ValueError("Missing preceding-week rating for the 2025 holdout")
    delta = (both["adj_net"] - both["frozen"]).abs()
    return {
        "games": held.height,
        "changed_games": both.filter(delta != 0)["game_id"].n_unique(),
        "max_abs_change": delta.max(),
    }


def audit(staged: Path, public: Path) -> dict:
    """Require all six products, the intended engine and both original holdouts."""
    games = pl.read_parquet(_FROZEN / "identified.parquet")
    fit = review(
        json.loads((_FROZEN / "pregame_fit.json").read_bytes()),
        games,
        pl.read_parquet(_FROZEN / "ratings.parquet"),
        json.loads((_FROZEN / "gop_pregame_fit.json").read_bytes()),
        pl.read_parquet(_FROZEN / "gop.parquet"),
    )
    records = {}
    checks = {}
    for season in (2024, 2025, 2026):
        for weekly in (False, True):
            name = f"cfb_ratings{'_weekly' if weekly else ''}_{season}.parquet"
            path = staged / name
            frame = pl.read_parquet(path)
            engine = check_asset(frame, pl.read_parquet(public / name), season, weekly=weekly)
            if engine != fit["engine"]:
                raise ValueError(f"{name} differs from the frozen fit engine")
            if season == 2025 and weekly:
                checks = _holdout_deltas(games, frame)
            records[name] = {"rows": frame.height, "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}
    return {"assets": records, "staged_holdout": checks, "frozen_review": fit}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("staged", type=Path)
    parser.add_argument("public", type=Path)
    args = parser.parse_args()
    report = audit(args.staged, args.public)
    print(json.dumps(report, allow_nan=False, indent=2))
    return int(bool(report["staged_holdout"]["changed_games"]))


if __name__ == "__main__":
    raise SystemExit(main())

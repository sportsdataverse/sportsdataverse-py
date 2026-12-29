"""Audit a coordinated 2024–26 CFB ratings build against released keys and the frozen fit.

Run python -m tools.validation.cfb_ratings_stage STAGED PUBLIC. The two directories
contain cfb_ratings[_weekly]_YEAR.parquet files. Omit STAGED to check the
published files independently. A successful audit never publishes.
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


def _input_deltas(games: pl.DataFrame, weekly: pl.DataFrame, season: int) -> dict:
    """Compare both sides with the frozen candidate's actual pregame inputs."""
    lookup = weekly.select(
        "season",
        (pl.col("through_week").cast(pl.Int64) + 1).alias("week"),
        pl.col("team_id").cast(pl.Int64),
        "adj_net",
    )
    held = games.filter(pl.col("season") == season)
    if held.is_empty():
        raise ValueError(f"Missing frozen {season} inputs")
    sides = []
    for side in ("home", "away"):
        inputs = held.select(
            "game_id",
            "season",
            "week",
            side=pl.lit(side),
            team_id=f"{side}_id",
            frozen=f"rt_adj_net_{side}",
        )
        sides.append(inputs.join(lookup, on=["season", "week", "team_id"], how="left", validate="m:1"))
    both = pl.concat(sides)
    if both["adj_net"].null_count():
        raise ValueError(f"Missing preceding-week rating for {season}")
    delta = (both["adj_net"] - both["frozen"]).abs()
    changed = both.filter(delta != 0)
    report: dict = {
        "games": held.height,
        "changed_games": changed["game_id"].n_unique(),
        "max_abs_change": delta.max(),
    }
    if not changed.is_empty():
        report["first_changed_through_week"] = int(changed["week"].min()) - 1
        # Retain the exact input values, including drift below display precision.
        report["changed_inputs"] = (
            changed.sort("game_id", "side")
            .select("season", "game_id", "side", "team_id", "frozen", "adj_net", through_week=pl.col("week") - 1)
            .to_dicts()
        )
    return report


def audit(staged: Path | None, public: Path) -> dict:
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
    training = {}
    for season in (2024, 2025, 2026):
        for weekly in (False, True):
            name = f"cfb_ratings{'_weekly' if weekly else ''}_{season}.parquet"
            try:
                raw = ((public if staged is None else staged) / name).read_bytes()
                frame = pl.read_parquet(raw)
            except (OSError, pl.exceptions.PolarsError) as exc:
                if staged is not None:
                    raise
                records[name] = {"error": str(exc)}
                continue
            record = {"rows": frame.height, "sha256": hashlib.sha256(raw).hexdigest()}
            records[name] = record
            try:
                if staged is None:
                    engine = verify(frame, season, weekly=weekly)
                else:
                    engine = check_asset(frame, pl.read_parquet(public / name), season, weekly=weekly)
                if engine != fit["engine"]:
                    raise ValueError(f"{name} differs from the frozen fit engine")
                record["engine"] = engine
            except (ValueError, UserWarning, pl.exceptions.PolarsError) as exc:
                if staged is not None:
                    raise
                # Unknown provenance blocks release. Still quantify any input
                # drift against the exact same frozen games for diagnosis.
                record["error"] = str(exc)
                if not isinstance(exc, UserWarning):
                    continue
            if weekly and season in (2024, 2025):
                try:
                    result = _input_deltas(games, frame, season)
                except (ValueError, pl.exceptions.PolarsError) as exc:
                    if staged is not None:
                        raise
                    result = {"error": str(exc)}
                if season == 2024:
                    training = result
                else:
                    checks = result
    key = "published_holdout" if staged is None else "staged_holdout"
    return {"assets": records, key: checks, "training_2024": training, "frozen_review": fit}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("staged", type=Path, nargs="?")
    parser.add_argument("public", type=Path)
    args = parser.parse_args()
    report = audit(args.staged, args.public)
    print(json.dumps(report, allow_nan=False, indent=2))
    key = "published_holdout" if args.staged is None else "staged_holdout"
    failed = any("error" in record for record in report["assets"].values())
    return int(failed or any("error" in r or r["changed_games"] for r in (report[key], report["training_2024"])))


if __name__ == "__main__":
    raise SystemExit(main())

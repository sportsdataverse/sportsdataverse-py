"""Compare the #633 overtime samples without fitting or publishing anything.

Run python -m tools.validation.cfb_overtime_cohorts from the repository root.
Pass --release-root ROOT for an independent 2026 PBP and schedule replay.
Drive-formula predictions include shootout-period rows only to reproduce the
existing holdout metric. They do not measure the separate shootout API.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import numpy as np
import polars as pl

from sportsdataverse.cfb.cfb_wp_overtime import ot_live_wp
from tools.fit_cfb_wp_overtime import load_states, ot_inputs

_KEYS = ["season", "game_id", "period"]
_SNAP = [*_KEYS, "game_play_number"]


def _starts(frame: pl.DataFrame, key: str) -> pl.DataFrame:
    # Apply the margin filter *after* selecting the first eligible snap.
    return frame.unique([*_KEYS, key], keep="first", maintain_order=True).filter(
        pl.col("ot_second"), pl.col("pos_score_diff_start") == 0
    )


def opening_snaps(frame: pl.DataFrame) -> pl.DataFrame:
    """Select tied second-possession starts and independently check the grouping."""
    if (
        frame.select(_SNAP).is_duplicated().any()
        or frame.select(*_SNAP, "won", "ot_second").drop_nulls().height != frame.height
    ):
        raise ValueError("Missing or duplicate snap key or missing outcome")
    ordered = frame.sort(_SNAP)
    starts = _starts(ordered, "ot_second")
    # For two teams in a decided game the winner flag identifies the side
    # within the game. It never enters a prediction or defines eligibility.
    for key in ("won", "start.pos_team.id"):
        if key in ordered.columns and not _starts(ordered, key).equals(starts):
            raise ValueError(f"Possession order disagrees with {key}")
    p = ot_live_wp(*ot_inputs(starts))
    if not np.isfinite(p).all() or np.any((p < 0) | (p > 1)):
        raise ValueError("Invalid opening probability")
    return starts.with_columns(predicted=pl.Series(p))


def summarize(starts: pl.DataFrame) -> dict:
    """Estimate predicted minus observed, resampling whole games, including repeat OTs."""
    if starts.is_empty():
        return {"starts": 0, "games": 0}
    p = starts["predicted"].to_numpy()
    y = starts["won"].to_numpy().astype(float)
    _, groups = np.unique(starts["game_id"].to_numpy(), return_inverse=True)
    counts = np.bincount(groups)
    gaps = np.bincount(groups, weights=p - y)
    interval = None
    if len(counts) > 1:
        draw = np.random.default_rng(633).integers(len(counts), size=(10000, len(counts)))
        boot = gaps[draw].sum(axis=1) / counts[draw].sum(axis=1)
        interval = np.quantile(boot, [0.025, 0.975]).tolist()
    return {
        "starts": starts.height,
        "games": len(counts),
        "predicted": float(p.mean()),
        "wins": int(y.sum()),
        "observed": float(y.mean()),
        "gap": float((p - y).mean()),
        "gap_ci95": interval,
    }


def _reliability(frame: pl.DataFrame) -> dict:
    """Report occupied prediction deciles, bootstrapping complete games within each bin."""
    # Include p=1 with the last decile. Never collapse sparse strata into another rule era.
    bins = (pl.col("predicted") * 10).floor().clip(0, 9).cast(pl.Int8)
    groups = frame.with_columns(decile=bins).sort("decile").partition_by("decile", maintain_order=True)
    return {str(group["decile"][0]): summarize(group) for group in groups}


def _strata(frame: pl.DataFrame) -> dict:
    # All supplied seasons are post-2021. From the third overtime onward
    # these rows are not normal drives, even when filed as scrimmage plays.
    period = pl.col("period")
    yard = pl.col("start.yardsToEndzone")
    strata = {
        "all": pl.lit(True),
        "first_team_empty": ~pl.col("first_scored"),
        "first_team_scored_but_tied": pl.col("first_scored"),
        "ordinary": period == 5,
        "forced_try": period == 6,
        "shootout_period": period >= 7,
        "inside_25": yard < 25,
        "at_25": yard == 25,
        "beyond_25": yard > 25,
    }
    report = {name: summarize(frame.filter(mask)) for name, mask in strata.items()}
    report["reliability_by_decile"] = {
        name: _reliability(frame.filter(strata[name])) for name in ("ordinary", "forced_try", "shootout_period")
    }
    return report


def _check_independence(holdout: pl.DataFrame, *calibration: pl.DataFrame) -> None:
    """Use game IDs alone so a changed year cannot hide a reused game."""

    def ids(frame: pl.DataFrame) -> set[int]:
        values = frame["game_id"]
        if values.null_count() or not (values.dtype.is_integer() or values.dtype == pl.String):
            raise ValueError("Missing or malformed game ID")
        return set(values.cast(pl.Int64))

    seen = ids(holdout)
    for earlier in calibration:
        overlap = seen.intersection(ids(earlier))
        if overlap:
            raise ValueError(f"Holdout overlaps calibration games: {sorted(overlap)}")


def compare(folder: Path) -> dict:
    """Reconcile identical game, period and possession-order keys across vintages."""
    old = pl.read_csv(folder / "opening_626.csv")
    plays = pl.read_parquet(folder / "overtime_2022_2025.parquet")
    new = opening_snaps(plays)
    holdout = pl.read_parquet(folder / "overtime_2026.parquet")
    _check_independence(holdout, plays, old)
    later = opening_snaps(holdout)
    missing = old.join(new, on=_KEYS, how="anti").select(_SNAP)
    second = (
        plays.filter(pl.col("ot_second"))
        .sort(_SNAP)
        .unique(_KEYS, keep="first")
        .select(
            *_KEYS,
            pl.col("game_play_number").alias("first_second_snap"),
            pl.col("pos_score_diff_start").alias("opening_margin"),
        )
    )
    # A historical play number can refer to another snap after a feed correction.
    # Keep both the current opening state and the old number's current state.
    discrepancies = (
        missing.join(second, on=_KEYS, how="left", validate="1:1")
        .join(
            plays.select(*_SNAP, pl.col("pos_score_diff_start").alias("margin_at_old_number")),
            on=_SNAP,
            how="left",
            validate="1:1",
        )
        .sort(_KEYS)
    )
    shared = old.join(new, on=_KEYS, validate="1:1")
    if shared.filter(pl.col("won") != pl.col("won_right")).height:
        raise ValueError("The winner changed on a shared possession")
    return {
        "original": summarize(old),
        "current": _strata(new),
        "season_holdout_2026": _strata(later),
        "shared_starts": shared.height,
        "renumbered_or_changed": shared.filter(pl.col("game_play_number") != pl.col("game_play_number_right"))
        .select(*_SNAP, "game_play_number_right")
        .sort(_KEYS)
        .to_dicts(),
        "original_only": missing.to_dicts(),
        "original_only_review": discrepancies.to_dicts(),
        "current_only": new.join(old, on=_KEYS, how="anti").select(_SNAP).to_dicts(),
    }


def release_delta(frozen: pl.DataFrame, current: pl.DataFrame) -> dict:
    """Isolate independent games. A correction to a known game needs review first."""
    for frame in (frozen, current):
        if frame["season"].unique().to_list() != [2026] or frame["start.pos_team.id"].null_count():
            raise ValueError("Expected 2026 overtime states with possession teams")
    previous = frozen["game_id"].unique()
    known = pl.col("game_id").is_in(previous.implode())
    if not current.filter(known).sort(_SNAP).equals(frozen.sort(_SNAP)):
        raise ValueError("Reconcile missing or revised frozen games before extending the holdout")
    # Check team and outcome identity even when no games were added.
    all_starts = opening_snaps(current)
    games = current.filter(~known)
    additions = all_starts.filter(~known)
    return {
        "eligible_snaps": current.height,
        "games": current["game_id"].n_unique(),
        "new_games": sorted(games["game_id"].unique()),
        "new_games_without_tied_starts": sorted(set(games["game_id"]).difference(additions["game_id"])),
        "new_starts": additions.select(
            *_SNAP,
            "start.pos_team.id",
            "ot_second",
            "first_scored",
            "pos_score_diff_start",
            "start.yardsToEndzone",
            "start.down",
            "start.distance",
            "won",
            "predicted",
        ).to_dicts(),
        "new_calibration": _strata(additions),
        "complete_calibration": _strata(all_starts),
    }


def check_release(folder: Path, root: Path) -> dict:
    """Replay post-regulation scrimmage states with the original eligibility filters."""
    frozen = pl.read_parquet(folder / "overtime_2026.parquet")
    states = load_states(root, range(2026, 2027))
    current = states.filter(
        pl.col("period") >= 5,
        pl.col("start.yardsToEndzone").is_between(1, 99),
        pl.col("start.distance").is_between(1, 99),
    ).select(frozen.columns)
    _check_independence(
        current,
        pl.read_parquet(folder / "overtime_2022_2025.parquet", columns=["game_id"]),
        pl.read_csv(folder / "opening_626.csv", columns=["game_id"]),
    )
    return release_delta(frozen, current)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--release-root", type=Path)
    args = parser.parse_args()
    folder = Path("tests/cfb/fixtures/wp_overtime")
    result = compare(folder)
    if args.release_root:
        result["release_2026"] = check_release(folder, args.release_root)
    print(json.dumps(result, indent=2, allow_nan=False))

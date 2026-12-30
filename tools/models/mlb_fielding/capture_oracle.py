"""Capture the real-capture 2024 Savant oracle corpus for the T6.3
fielding/catching/baserunning model spine.

Scratch / provenance script (dev/ is gitignored) -- run once to (re)produce
the 12 committed parquet fixtures under tests/fixtures/mlb_fielding/. See
that directory's README.md for the full provenance narrative (this script's
inline comments document the *why*; the README is the durable record).

Run::

    SDV_PY_LIVE_TESTS=1 uv run python tools/models/mlb_fielding/capture_oracle.py

Deviations from a literal read of the plan (recorded here + README):
- The plan's Task 0.1 names a single day (``pitches_2024-06-15.parquet``)
  then flags that a day is likely too sparse for the Phase 1.3 catcher
  gate (min 500 takes/catcher). We capture the whole month directly
  (``pitches_2024-06.parquet``) to avoid a second live round-trip.
- ``bip_2024.parquet`` is derived from the SAME month capture (filter
  ``type == "X"``) rather than a separate live pull -- one fewer network
  round-trip, same real-capture guarantee (no synthetic rows).
"""

from __future__ import annotations

from pathlib import Path

import polars as pl

from sportsdataverse.mlb.mlb_statcast import (
    mlb_statcast_leaderboard_arm_strength,
    mlb_statcast_leaderboard_baserunning_run_value,
    mlb_statcast_leaderboard_basestealing_run_value,
    mlb_statcast_leaderboard_catch_probability,
    mlb_statcast_leaderboard_catcher_blocking,
    mlb_statcast_leaderboard_catcher_framing,
    mlb_statcast_leaderboard_catcher_throwing,
    mlb_statcast_leaderboard_outs_above_average,
    mlb_statcast_leaderboard_poptime,
    mlb_statcast_leaderboard_sprint_speed,
)
from sportsdataverse.mlb.mlb_loaders_extra import load_mlb_savant_leaderboard
from sportsdataverse.mlb.mlb_statcast_extra import mlb_statcast_search

FIXTURE_DIR = Path(__file__).resolve().parents[3] / "tests" / "fixtures" / "mlb_fielding"

REQUIRED_PITCH_COLS = [
    "plate_x",
    "plate_z",
    "sz_top",
    "sz_bot",
    "description",
    "balls",
    "strikes",
    "stand",
    "p_throws",
    "fielder_2",
    "batter",
    "pitcher",
    "delta_run_exp",
]
REQUIRED_BIP_COLS = [
    "hc_x",
    "hc_y",
    "hit_distance_sc",
    "launch_angle",
    "launch_speed",
    "hit_location",
    "events",
]

SEASON = 2024

#: Fixture -> (wrapper, archived board, its id column). The ``mlb_savant_<board>`` releases hold every
#: season of every board, which is how a board that states no season is dated.
LEADERBOARDS = {
    "lb_catcher_framing_2024": (mlb_statcast_leaderboard_catcher_framing, "catcher_framing", "id"),
    "lb_catcher_blocking_2024": (mlb_statcast_leaderboard_catcher_blocking, "catcher_blocking", "player_id"),
    "lb_catcher_throwing_2024": (mlb_statcast_leaderboard_catcher_throwing, "catcher_throwing", "player_id"),
    "lb_poptime_2024": (mlb_statcast_leaderboard_poptime, "poptime", "entity_id"),
    "lb_arm_strength_2024": (mlb_statcast_leaderboard_arm_strength, "arm_strength", "player_id"),
    "lb_oaa_2024": (mlb_statcast_leaderboard_outs_above_average, "outs_above_average", "player_id"),
    "lb_catch_probability_2024": (mlb_statcast_leaderboard_catch_probability, "catch_probability", "player_id"),
    "lb_sprint_speed_2024": (mlb_statcast_leaderboard_sprint_speed, "sprint_speed", "player_id"),
    "lb_baserunning_rv_2024": (mlb_statcast_leaderboard_baserunning_run_value, "baserunning_run_value", "player_id"),
    "lb_basestealing_rv_2024": (
        mlb_statcast_leaderboard_basestealing_run_value,
        "basestealing_run_value",
        "player_id",
    ),
}
_VARIANTS = {"catcher_framing": "catcher", "arm_strength": "player"}


def stated_seasons(df: pl.DataFrame) -> set[int]:
    """The seasons a board's own columns name; empty when it has no such column."""
    return {int(y) for c in ("year", "start_year", "end_year") if c in df.columns for y in df[c].drop_nulls()}


def archived_share(df: pl.DataFrame, board: str, key: str, season: int) -> float:
    """Share of a board's numbers equal to the archived board of ``season``; a player it lacks counts as unequal."""
    old = (
        load_mlb_savant_leaderboard(board, [season])
        .filter(pl.col("variant") == _VARIANTS.get(board, "all"))
        .with_columns(pl.col(key).cast(pl.Int64))
        .unique(key, keep="first")
    )
    numbers = [c for c in df.columns if c != key and c in old.columns and df[c].dtype.is_numeric()]
    numbers = [c for c in numbers if old[c].dtype.is_numeric()]
    both = df.with_columns(pl.col(key).cast(pl.Int64)).join(old, on=key, how="inner", suffix="_old")
    if not numbers:
        raise ValueError(f"{board}: no numeric column in common with the archived board")
    equal = both.select(
        (pl.col(c).cast(pl.Float64) - pl.col(f"{c}_old").cast(pl.Float64)).abs().lt(1e-6).fill_null(False)
        | (pl.col(c).is_null() & pl.col(f"{c}_old").is_null())
        for c in numbers
    )
    if not df.height:
        raise ValueError(f"{board}: no players to compare with the archive")
    matches = sum(int(equal[c].sum()) for c in numbers)
    return matches / (len(numbers) * len(df))


def check_season(name: str, df: pl.DataFrame, season: int = SEASON) -> None:
    """Refuse a board that is not ``season``'s: Savant answers the current season to a parameter it does not know.

    A board that names its seasons must name this one and no other. One that names none (framing, pop
    time, arm strength, catch probability, sprint speed) proves nothing by itself, so its numbers must
    be the archived ones of ``season``. In the five committed files that name none, 99.47% to 100% of the
    numbers are 2024's, against 6% to 14% for 2023 or 2025 (45% to 46% for arm strength, mostly nulls).
    """
    _, board, key = LEADERBOARDS[name]
    stated = stated_seasons(df)
    if stated:
        if stated != {season}:
            raise ValueError(f"{name} holds {sorted(stated)}: Savant ignored the season")
        return
    share = archived_share(df, board, key, season)
    print(f"  names no season; {share:.1%} of its numbers are the archived {season} ones")
    if share < 0.95:
        raise ValueError(f"{name} names no season, and only {share:.1%} of it matches the archived {season} board")


def _cast_id_cols(df: pl.DataFrame) -> pl.DataFrame:
    """Cast every column literally named / ending ``player_id`` to Utf8 via Int64 (never float->str)."""
    casts = []
    for col in df.columns:
        if col == "player_id" or col.endswith("_id"):
            casts.append(pl.col(col).cast(pl.Int64, strict=False).cast(pl.Utf8).alias(col))
    return df.with_columns(casts) if casts else df


#: Columns actually consumed across all six models (run_values, framing,
#: catcher_defense, fielding_oaa, baserunning, stolen_base). The raw Savant
#: search payload ships 119 columns; a full-width month capture blew past
#: the repo's 10 MB large-file pre-commit limit (18.9 MB). Selecting this
#: subset before writing shrinks the fixture to ~5 MB with no loss of
#: information any model reads.
_PITCH_FIXTURE_COLS = [
    "plate_x",
    "plate_z",
    "sz_top",
    "sz_bot",
    "stand",
    "p_throws",
    "description",
    "balls",
    "strikes",
    "delta_run_exp",
    "events",
    "des",
    "type",
    "game_pk",
    "at_bat_number",
    "game_date",
    "batter",
    "pitcher",
    "on_1b",
    "on_2b",
    "on_3b",
    "hc_x",
    "hc_y",
    "hit_distance_sc",
    "launch_angle",
    "launch_speed",
    "hit_location",
] + [f"fielder_{i}" for i in range(1, 10)]


def main() -> None:
    FIXTURE_DIR.mkdir(parents=True, exist_ok=True)

    print("Capturing pitch-level month 2024-06 (mlb_statcast_search)...")
    pitches = mlb_statcast_search("2024-06-01", "2024-06-30", season=2024)
    print(f"  -> {pitches.height} pitches, {len(pitches.columns)} columns")
    missing = [c for c in REQUIRED_PITCH_COLS if c not in pitches.columns]
    assert not missing, f"pitches fixture missing required columns: {missing}"

    dre_coverage = 0.0
    if "delta_run_exp" in pitches.columns and pitches.height:
        dre_coverage = float(pitches["delta_run_exp"].is_not_null().mean() or 0.0)
    print(f"  delta_run_exp non-null coverage: {dre_coverage:.3f}")

    pitches = pitches.select([c for c in _PITCH_FIXTURE_COLS if c in pitches.columns])
    pitches.write_parquet(FIXTURE_DIR / "pitches_2024-06.parquet", compression="zstd", compression_level=15)

    print("Deriving BIP subset (type == 'X')...")
    type_col = "type" if "type" in pitches.columns else None
    if type_col is not None:
        bip = pitches.filter(pl.col(type_col) == "X")
    else:
        # Fallback: description-based in-play detection if 'type' is absent.
        bip = pitches.filter(pl.col("description").str.contains("(?i)hit_into_play"))
    print(f"  -> {bip.height} balls in play")
    missing_bip = [c for c in REQUIRED_BIP_COLS if c not in bip.columns]
    assert not missing_bip, f"bip fixture missing required columns: {missing_bip}"
    bip.write_parquet(FIXTURE_DIR / "bip_2024.parquet")

    for name, (fn, _, _) in LEADERBOARDS.items():
        print(f"Capturing {name}...")
        df = fn(type="catcher", year=SEASON) if name == "lb_catcher_framing_2024" else fn(year=SEASON)
        check_season(name, df)
        df = _cast_id_cols(df)
        print(f"  -> {df.height} rows; columns: {list(df.columns)}")
        df.write_parquet(FIXTURE_DIR / f"{name}.parquet")

    print("Done. Fixtures written to", FIXTURE_DIR)


if __name__ == "__main__":
    main()

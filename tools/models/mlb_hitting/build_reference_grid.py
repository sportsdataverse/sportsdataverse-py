"""Build the full-season 2024 reference EV x LA grid (T6.2).

Run from the repo root. It reads the published ``mlb_statcast`` release, so it needs no Savant pull:

    uv run python tools/models/mlb_hitting/build_reference_grid.py

Produces ``tests/fixtures/mlb_hitting/reference_grid_2024.parquet``: the grid of the 2024 regular season,
which ``tests/mlb/test_mlb_hitting_oracle.py`` scores the committed three weeks of batted balls with.
"""

from __future__ import annotations

import sys
from pathlib import Path

from sportsdataverse.mlb import load_mlb_statcast
from sportsdataverse.mlb.mlb_expected_stats import _add_value_columns, build_outcome_grid
from sportsdataverse.mlb.mlb_hitting_constants import filter_season_type

FIXTURES = Path(__file__).resolve().parents[3] / "tests" / "fixtures" / "mlb_hitting"


def main() -> None:
    # The published file holds the whole year; the grid is fit on the regular season only (game_type R).
    season = filter_season_type(load_mlb_statcast([2024]))
    print("regular-season pitches:", season.height)
    assert season.height > 500_000, f"expected a full season > 500k pitches, got {season.height}"

    grid = build_outcome_grid(_add_value_columns(season))
    print("reference_grid_2024 shape =", grid.shape, "batted balls =", grid["n"].sum())
    grid.write_parquet(FIXTURES / "reference_grid_2024.parquet")
    print("Wrote reference_grid_2024.parquet")


if __name__ == "__main__":
    sys.exit(main())

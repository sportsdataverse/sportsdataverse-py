"""nfl_adjusted_breakdowns._PUBLISHED is the college fitter's rule applied to the committed NFL split-half table.

``tests/fixtures/nfl_adjusted_breakdowns/split_half_by_season.csv`` is ``tools/fit_nfl_adjusted_breakdowns.py``'s
per-season split-half table, NFL regular seasons 2014-2025 (provenance in that folder's README). These tests
re-derive the tiers and the shrinkage constants from it, so a hand edit of a tier or a ``k`` fails here.
"""

from __future__ import annotations

import importlib.util
from pathlib import Path

import polars as pl
from polars.testing import assert_frame_equal

from sportsdataverse.cfb.cfb_adjusted_breakdowns import _kept_plays
from sportsdataverse.nfl.nfl_adjusted_breakdowns import _PUBLISHED, _breakdown_plays

_ROOT = Path(__file__).resolve().parents[2]
_spec = importlib.util.spec_from_file_location(
    "fit_nfl_adjusted_breakdowns", _ROOT / "tools" / "fit_nfl_adjusted_breakdowns.py"
)
assert _spec is not None and _spec.loader is not None
fit = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(fit)

TABLE = _ROOT / "tests" / "fixtures" / "nfl_adjusted_breakdowns" / "split_half_by_season.csv"
PLAYS = _ROOT / "tests" / "fixtures" / "nfl_producer_twins" / "nfl_model_pbp_2024.parquet"


def _published(tiers: pl.DataFrame) -> dict[tuple[str, str], tuple[str, float]]:
    rows = tiers.filter(pl.col("tier") != "none").iter_rows(named=True)
    return {(r["metric"], r["side"]): (r["tier"], round(r["k"], 1)) for r in rows}


def test_published_constants_are_the_fitters_output() -> None:
    assert _published(fit.cfb_fit.tiers(pl.read_csv(TABLE))) == _PUBLISHED


def test_holdout_seasons_do_not_move_any_tier_or_k() -> None:
    table = pl.read_csv(TABLE)
    assert set(table["season"].unique().to_list()) == set(fit.TRAIN) | set(fit.HOLDOUT)
    full = fit.cfb_fit.tiers(table).select("metric", "side", "tier", "k")
    train_only = fit.cfb_fit.tiers(table.filter(pl.col("season").is_in(fit.TRAIN))).select(
        "metric", "side", "tier", "k"
    )
    assert full.equals(train_only)


def test_rule_is_the_college_one_unchanged() -> None:
    assert (fit.cfb_fit.SB_ADJ_MIN, fit.cfb_fit.SB_GAIN_MIN, fit.cfb_fit.SB_RAW_MIN) == (0.50, 0.03, 0.40)
    assert fit.TRAIN == tuple(range(2014, 2024))
    assert fit.HOLDOUT == (2024, 2025)


def test_no_breakdown_reaches_the_adjusted_tier() -> None:
    assert {tier for tier, _ in _PUBLISHED.values()} == {"raw"}


def test_committed_table_is_the_current_mapping_on_2024() -> None:
    """2024's rows rebuilt from the play-by-play fixture: a slice-flag edit that leaves the table stale fails here."""
    plays = pl.read_parquet(PLAYS).filter(pl.col("season_type") == "REG")
    got = pl.DataFrame(fit.season_rows(_kept_plays(_breakdown_plays(plays)), 2024))
    exp = pl.read_csv(TABLE).filter(pl.col("season") == 2024)
    assert got.height == exp.height == 80
    key = ["metric", "side", "value"]
    assert_frame_equal(got.select(exp.columns).sort(key), exp.sort(key), check_dtypes=False, abs_tol=1e-9)

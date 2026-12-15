"""nfl_special_teams_phase's constants are the fitter's output on its committed per-season tables.

``tests/fixtures/nfl_special_teams_phase/halves.parquet`` and ``fg_kickers.parquet`` are
``tools/fit_nfl_special_teams_phase.py``'s per-season split-half and kicker tables, NFL regular seasons 2014-2025
(provenance in that folder's README). These tests re-derive ``k`` per phase, the FG prior strength and the gate
verdicts from them, so a hand edit of a constant fails here.
"""

from __future__ import annotations

import importlib.util
from pathlib import Path

import polars as pl
from polars.testing import assert_frame_equal

from sportsdataverse.nfl.nfl_special_teams_phase import _FG_KAPPA, _K_PHASE

_ROOT = Path(__file__).resolve().parents[2]
_spec = importlib.util.spec_from_file_location(
    "fit_nfl_special_teams_phase", _ROOT / "tools" / "fit_nfl_special_teams_phase.py"
)
assert _spec is not None and _spec.loader is not None
fit = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(fit)
cfb = fit.cfb_fit

FIXTURES = _ROOT / "tests" / "fixtures" / "nfl_special_teams_phase"
HALVES = pl.read_parquet(FIXTURES / "halves.parquet")
FG = pl.read_parquet(FIXTURES / "fg_kickers.parquet")
PLAYS = _ROOT / "tests" / "fixtures" / "nfl_producer_twins" / "nfl_model_pbp_2024.parquet"


def test_k_per_phase_is_the_fitters_output() -> None:
    k = cfb.fit_k(cfb.split_half(HALVES, None))
    assert {p: round(k[p], 1) for p in fit.PHASES} == _K_PHASE


def test_fg_prior_strength_is_the_fitters_output() -> None:
    assert round(cfb.fit_kappa(FG), 1) == _FG_KAPPA


def test_holdout_seasons_move_no_constant() -> None:
    train_h = HALVES.filter(pl.col("season").is_in(fit.TRAIN))
    assert cfb.fit_k(cfb.split_half(train_h, None)) == cfb.fit_k(cfb.split_half(HALVES, None))
    assert cfb.fit_kappa(FG.filter(pl.col("season").is_in(fit.TRAIN))) == cfb.fit_kappa(FG)


def test_gate_verdicts_as_scored() -> None:
    """The pre-registered gate, scored once: kickoffs (.232 < .239) and kick returns (.010 < .019) fail."""
    g = cfb.gate(cfb.split_half(HALVES, _K_PHASE))
    assert dict(g.select("phase", "passed").iter_rows()) == {
        "punt": True,
        "kickoff": False,
        "punt_return": True,
        "kick_return": False,
    }


def test_seasons_are_the_college_ones_and_every_team_is_in_both_halves() -> None:
    assert fit.TRAIN == tuple(range(2014, 2024))
    assert fit.HOLDOUT == (2024, 2025)
    assert set(HALVES["season"].unique().to_list()) == set(fit.TRAIN) | set(fit.HOLDOUT)
    per = HALVES.group_by("season", "phase", "odd").agg(teams=pl.col("team_id").n_unique())
    assert per["teams"].unique().to_list() == [32]


def test_committed_tables_are_the_current_mapping_on_2024() -> None:
    """2024's halves and kickers rebuilt from the play-by-play fixture: a mapping edit that leaves them stale fails."""
    halves, fg = fit.season_halves(pl.read_parquet(PLAYS).filter(pl.col("season_type") == "REG"), 2024)
    for got, committed in ((halves, HALVES), (fg, FG)):
        exp = committed.filter(pl.col("season") == 2024)
        assert got.height == exp.height > 0
        key = [c for c in exp.columns if exp.schema[c] in (pl.String, pl.Boolean) or c == "team_id"]
        assert_frame_equal(got.select(exp.columns).sort(key), exp.sort(key), check_dtypes=False, abs_tol=1e-9)

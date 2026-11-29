"""cfb_special_teams_phase's constants are the fitter's output on its committed per-season tables.

``tests/fixtures/cfb_special_teams_phase/halves.parquet`` and ``fg_kickers.parquet`` are
``tools/fit_cfb_special_teams_phase.py``'s per-season split-half and kicker tables, 2014-2025 (provenance in that
folder's README). These tests re-derive ``k`` per phase, the FG prior strength and the gate verdicts from them, so a
hand edit of a constant fails here.
"""

from __future__ import annotations

import importlib.util
from pathlib import Path

import polars as pl

from sportsdataverse.cfb.cfb_special_teams_phase import _FG_KAPPA, _K_PHASE, PHASES

_ROOT = Path(__file__).resolve().parents[2]
_spec = importlib.util.spec_from_file_location(
    "fit_cfb_special_teams_phase", _ROOT / "tools" / "fit_cfb_special_teams_phase.py"
)
assert _spec is not None and _spec.loader is not None
fit = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(fit)

FIXTURES = _ROOT / "tests" / "fixtures" / "cfb_special_teams_phase"
HALVES = pl.read_parquet(FIXTURES / "halves.parquet")
FG = pl.read_parquet(FIXTURES / "fg_kickers.parquet")


def test_k_per_phase_is_the_fitters_output() -> None:
    k = fit.fit_k(fit.split_half(HALVES, None))
    assert {p: round(k[p], 1) for p in PHASES} == _K_PHASE


def test_fg_prior_strength_is_the_fitters_output() -> None:
    assert round(fit.fit_kappa(FG), 1) == _FG_KAPPA


def test_holdout_seasons_move_no_constant() -> None:
    train_h = HALVES.filter(pl.col("season").is_in(fit.TRAIN))
    assert fit.fit_k(fit.split_half(train_h, None)) == fit.fit_k(fit.split_half(HALVES, None))
    assert fit.fit_kappa(FG.filter(pl.col("season").is_in(fit.TRAIN))) == fit.fit_kappa(FG)


def test_gate_verdicts_as_scored() -> None:
    """The pre-registered gate, scored once: kick returns fail (shrunk .259 < raw .267 on 2014-2023)."""
    g = fit.gate(fit.split_half(HALVES, _K_PHASE))
    assert dict(g.select("phase", "passed").iter_rows()) == {
        "punt": True,
        "kickoff": True,
        "punt_return": True,
        "kick_return": False,
    }


def test_seasons_are_the_preregistered_ones() -> None:
    assert fit.TRAIN == tuple(range(2014, 2024))
    assert fit.HOLDOUT == (2024, 2025)
    assert set(HALVES["season"].unique().to_list()) == set(fit.TRAIN) | set(fit.HOLDOUT)

"""ACC-2026-0201 T1.1: the football and NHL stabilization points re-fit offline from their committed curves.

``tests/fixtures/stabilization/football_hockey_fits.csv`` is what ``tools/fit_football_hockey_stabilization.py --write``
saved from the published game-level releases (README there). Every ``M`` is re-fitted here from its own curve and the
pre-registered verdict is re-derived from it. The verdicts are pinned as observed on 2026-12-22: a refit that moves one
changes the report (``tools/validation/reports/2026-12-22-football-hockey-stabilization.md``) too.
"""

from __future__ import annotations

import math

import polars as pl
import pytest

from tools import fit_football_hockey_stabilization as study
from tools.fit_rate_gates import fit_m, gate, parse_curve

FITS = pl.read_csv(study.FIXTURE)
#: league -> word -> rates, 2026-12-22 (observed; the study's own result, not a target).
VERDICTS = {
    "nfl": {"holds": 13, "fails": 2, "never settles": 12},
    "cfb": {"holds": 21, "fails": 3, "never settles": 3},
    "nhl": {"holds": 13, "fails": 1, "never settles": 4},
}


def _verdicts() -> pl.DataFrame:
    key = ["league", "table", "rate"]
    both = FITS.filter(span="train").join(FITS.filter(span="holdout"), on=key, suffix="_h", validate="1:1")
    words = [study.verdict(r["m"], r["m_h"])[1] for r in both.iter_rows(named=True)]
    return both.select(*key).with_columns(word=pl.Series(words))


def test_every_registered_rate_has_a_train_and_a_holdout_curve() -> None:
    want = {
        (lg, t, rate, span) for lg, t in study.CONTEXTS for rate in study.rates_of(t) for span in ("train", "holdout")
    }
    assert set(FITS.select("league", "table", "rate", "span").iter_rows()) == want


def test_m_refits_from_the_committed_curves() -> None:
    for r in FITS.iter_rows(named=True):
        pts = parse_curve(r["curve"])
        assert fit_m(pts) == pytest.approx(r["m"], rel=1e-3), r["rate"]
        assert fit_m(pts, math.inf) == pytest.approx(r["m_unclipped"], rel=1e-3), r["rate"]
        # a clipped M is the unclipped one past twice the largest sample, never a different fit
        assert (r["m"] == r["m_unclipped"]) == (r["m_unclipped"] <= 2 * max(p[0] for p in pts))


def test_the_verdicts_are_the_reported_ones() -> None:
    got = _verdicts()
    for league, want in VERDICTS.items():
        assert dict(got.filter(league=league)["word"].value_counts().iter_rows()) == want, league


def test_the_verdict_lines_are_the_registered_ones() -> None:
    g = gate(100.0)
    assert study.verdict(100.0, g * 1.5) == (pytest.approx(0.40), "holds")
    assert study.verdict(100.0, g * 1.9)[1] == "weak"
    assert study.verdict(100.0, g * 2.1)[1] == "fails"
    assert study.verdict(100.0, math.inf) == (0.0, "fails")
    assert study.verdict(math.inf, 100.0)[1] == "never settles"

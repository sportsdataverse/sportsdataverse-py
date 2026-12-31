"""Independent player-impact evaluation on captured NBA and WNBA refits."""

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from sportsdataverse._common.rate_gates import IMPACT_MIN_N, ON_OFF_MIN_N
from tools.evaluate_impact_gates import evaluate, refit


def test_independent_decisions():
    curves = pl.read_csv(refit.RESULTS / "impact_refits.csv")
    report = evaluate(curves)
    assert_frame_equal(report, pl.read_csv(refit.RESULTS / "impact_gate_review.csv"))
    assert report.height == 24
    failed = report.filter(pl.col("decision") == "below half signal")
    assert failed["league"].unique().to_list() == ["wnba"]
    assert set(failed["metric"]) == {"obpm", "o_adj_rapm", "adj_rapm"}
    assert report.filter(pl.col("decision") == "review").height == 13
    assert report.filter(pl.col("decision") == "unsupported").height == 8
    assert not report.filter(pl.col("metric").is_in(["rapm", "o_rapm", "d_rapm", "d_adj_rapm"]))["candidate"].count()


def test_repeated_evidence_is_rejected():
    curves = pl.read_csv(refit.RESULTS / "impact_refits.csv")
    with pytest.raises(ValueError, match="duplicate"):
        evaluate(pl.concat([curves, curves.head(1)]))


def test_holdout_cannot_change_proposals():
    curves = pl.read_csv(refit.RESULTS / "impact_refits.csv")
    original = evaluate(curves)
    # Remove the observed holdout bins without changing any training evidence.
    stripped = curves.with_columns(curve=pl.when(pl.col("span") == "test").then(pl.lit("")).otherwise(pl.col("curve")))
    result = evaluate(stripped)
    assert result["candidate"].equals(original["candidate"])
    assert result["decision"].unique().to_list() == ["unsupported"]


def test_the_shipped_gates_are_the_pairs_that_pass():
    """IMPACT_MIN_N is the evaluation's proposal wherever the held-out r is at least 0.5, and nothing else."""
    report = evaluate(pl.read_csv(refit.RESULTS / "impact_refits.csv"))
    passed = report.filter(pl.col("holdout_r") >= 0.5)
    shipped = {(lg, m): n for lg, gates in IMPACT_MIN_N.items() for m, n in gates.items()}
    assert shipped == {(r["league"], r["metric"]): r["candidate"] for r in passed.iter_rows(named=True)}
    assert len(shipped) == 13


def test_the_report_compares_with_the_on_court_gates():
    """The ``published`` column stays the on-court gate of the rating's side whatever gates the ranks use."""
    report = evaluate(pl.read_csv(refit.RESULTS / "impact_refits.csv"))
    side = {"o_rapm": "off_rtg_on", "dspm": "def_rtg_on", "bpm": "net_rtg_on"}
    for row in report.filter(pl.col("metric").is_in(list(side))).iter_rows(named=True):
        assert row["published"] == ON_OFF_MIN_N[row["league"]][side[row["metric"]]]

"""``tools/fit_mlb_run_distribution_prior.py`` reruns to the frozen constants on the committed counts."""

from __future__ import annotations

import importlib.util
from pathlib import Path

import numpy as np
import polars as pl

from sportsdataverse.mlb._win_expectancy_model import _MLB_RUN_COUNTS, MLB_PRIOR_WEIGHT

_ROOT = Path(__file__).resolve().parents[2]
_spec = importlib.util.spec_from_file_location("fit_prior", _ROOT / "tools" / "fit_mlb_run_distribution_prior.py")
fit_prior = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(fit_prior)


def test_the_prior_and_its_weight_are_the_committed_fit():
    counts = pl.read_parquet(fit_prior.COUNTS)
    assert counts["season"].unique().sort().to_list() == list(fit_prior.SEASONS)
    pooled, loss = fit_prior.fit(counts)
    assert np.array_equal(pooled, np.array(_MLB_RUN_COUNTS))
    assert min(loss, key=lambda w: loss[w]) == MLB_PRIOR_WEIGHT
    # the pick is inside the grid, and one half-season alone predicts worse than the other seasons do
    assert min(fit_prior.WEIGHTS) < MLB_PRIOR_WEIGHT < max(fit_prior.WEIGHTS)
    assert loss[1] - loss[MLB_PRIOR_WEIGHT] > 0.002  # observed 0.0029

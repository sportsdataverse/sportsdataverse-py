from __future__ import annotations

import glob
import os

import pytest

_NFL_ROOT = os.environ.get("SDV_VALIDATION_NFL_DATA_ROOT")
_has_nfl = bool(_NFL_ROOT and glob.glob(os.path.join(_NFL_ROOT, "out", "model_pbp_*.parquet")))
skip_if_no_nfl_data = pytest.mark.skipif(
    not _has_nfl, reason="set SDV_VALIDATION_NFL_DATA_ROOT to the nfl-data repo root to run NFL parity"
)


@skip_if_no_nfl_data
def test_nfl_model_pbp_numeric_parity_live():
    from tools.validation import cli

    out = cli.run_dataset("nfl_model_pbp")
    # parity WARNs (corr < floor) are allowed (needs_judgment); hard ERRORs are not
    # known producer drift (#415): model_pbp_2026 writes series/series_success Int64, the contract is Int32
    known = {"dtype mismatch for 'series'", "dtype mismatch for 'series_success'"}

    def is_known(d):
        return d["message"] in known and (d.get("actual"), d.get("expected")) == ("Int64", "Int32")

    errors = [d for d in out if d["severity"] == "error" and not is_known(d)]
    assert not errors, f"unexpected ERROR findings: {errors}"

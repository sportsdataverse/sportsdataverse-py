"""Complete ESPN game and core archive from cfbfastR-cfb-raw, 400869222."""

from __future__ import annotations

import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.errors import DefaultOddsWarning
from tools.compare_cfb_lines import _paired_plays, compare, report

CAPTURE = Path(__file__).parent / "fixtures" / "core_odds"


def test_changed_quote_pairs_every_play_and_marks_default(tmp_path):
    raw = json.loads((CAPTURE / "betting/400869222.json").read_bytes())
    with pytest.warns(DefaultOddsWarning):
        row = compare(raw, CAPTURE / "raw", details=True)
    assert row["cohort"] == "no eligible book"
    assert row["default_spread"] and row["default_total"]
    assert row["max_abs_EPA"] == 0
    assert row["max_abs_wp_before"] == pytest.approx(0.23489, abs=1e-4)
    assert len(row["paired"]) == 189
    assert row["paired"][0]["id"] == 400869222101849902
    aggregate = report([row])
    observed = aggregate["season_cohorts"]["2016 / no eligible book"]
    assert observed["prior"]["calibration_bias"] == pytest.approx(0.74259, abs=1e-4)
    assert observed["selected"]["brier"] == pytest.approx(0.560357**2, abs=1e-4)
    assert report([compare(raw, tmp_path)])["skipped"] == {"missing summary": 1}
    with pytest.raises(ValueError, match="Duplicate game"):
        report([row, row])
    with pytest.raises(ValueError, match="Incomplete replay"):
        report([{**row, "paired": row["paired"][:-1]}])
    before = pl.DataFrame(row["paired"]).select("id", "wp_before", "home_wp_before", "EPA")
    with pytest.raises(ValueError, match="Play identity"):
        _paired_plays(before, before.reverse(), row["game"])
    with pytest.raises(ValueError, match="availability"):
        _paired_plays(before, before.with_columns(pl.lit(None).alias("EPA")), row["game"])

"""Validate per-side identities against captured NBA game boxes."""

from pathlib import Path

import polars as pl
import pytest

from tools.validation.situational_readback import _shooting


@pytest.mark.parametrize("prefix", ["", "opp_"])
def test_box_shooting_before_aggregation(prefix):
    data = pl.read_parquet(Path(__file__).parent / "fixtures/bball_box_parity/nba_team_box.parquet").select(
        pl.col(stat + "_" + form).cast(pl.Int64).alias(prefix + short + suffix)
        for stat, short in [("field_goals", "fg"), ("three_point_field_goals", "fg3"), ("free_throws", "ft")]
        for form, suffix in [("made", "m"), ("attempted", "a")]
    )
    _shooting(data, prefix)
    fga, fg3a, fta = (pl.col(prefix + c) for c in ("fga", "fg3a", "fta"))
    for name, value, reason in [
        ("fgm", fga + 1, "field goal makes"),
        ("ftm", fta + 1, "free throw"),
        ("fg3m", fg3a + 1, "three point"),
        ("fg3a", fga + 1, "threes exceed"),
        ("fg3a", fga, "two point"),
    ]:
        with pytest.raises(ValueError, match=reason):
            _shooting(data.with_columns(value.alias(prefix + name)), prefix)

"""Exercise both loader paths on the frozen 2024 panel and the pre-stamp weekly release."""

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb import cfb_loaders
from tools.validation.cfb_ratings_release import verify

FIX = Path(__file__).parents[1] / "fixtures"


@pytest.mark.parametrize("weekly", [True, False])
def test_ratings_provenance_survives_loader(monkeypatch, weekly):
    panel = pl.read_parquet(FIX / "cfb_ratings_review" / "ratings.parquet").filter(pl.col("season") == 2024)
    if not weekly:
        panel = panel.filter(pl.col("through_week") == panel["through_week"].max()).drop("through_week")
    monkeypatch.setattr(cfb_loaders, "_read_release_parquet", lambda _: panel)
    load = cfb_loaders.load_cfb_ratings_weekly if weekly else cfb_loaders.load_cfb_ratings
    for out in (load([2024]), pl.from_pandas(load([2024], return_as_pandas=True))):
        assert out["ratings_engine"].equals(panel["ratings_engine"])
        assert verify(out, 2024, weekly=weekly) == "adj-epa-margin-2026-11-25"


def test_legacy_weekly_release_is_not_ready():
    legacy = pl.read_parquet(FIX / "cfb_prediction" / "ratings_weekly_2024.parquet")
    with pytest.raises(UserWarning, match="missing ratings_engine"):
        verify(legacy, 2024, weekly=True)


def test_release_command_checks_both_assets_for_each_season(tmp_path, monkeypatch, capsys):
    import sys
    from tools.validation.cfb_ratings_release import main

    panel = pl.read_parquet(FIX / "cfb_ratings_review" / "ratings.parquet").filter(pl.col("season") == 2024)
    final = panel.filter(pl.col("through_week") == panel["through_week"].max()).drop("through_week")
    final.write_parquet(tmp_path / "cfb_ratings_2024.parquet")
    weekly = tmp_path / "cfb_ratings_weekly_2024.parquet"
    panel.write_parquet(weekly)
    monkeypatch.setattr(sys, "argv", ["ratings", "2024", "--directory", str(tmp_path)])
    assert main() == 0
    assert capsys.readouterr().out.count("adj-epa-margin-2026-11-25") == 2
    weekly.write_bytes((FIX / "cfb_prediction" / "ratings_weekly_2024.parquet").read_bytes())
    assert main() == 1
    assert "FAILED" in capsys.readouterr().out

"""``load_nfl_percentiles``: the nfl-data stage-06 team-game percentile ladder (``nfl_percentiles``)."""

from __future__ import annotations

import polars as pl
import pytest

from sportsdataverse.nfl import get_config, load_nfl_percentiles, update_config
from sportsdataverse.nfl import nfl_loaders as _mod
from tests.conftest import skip_if_no_live

SDV = "https://github.com/sportsdataverse/sportsdataverse-data/releases/download/"


@pytest.fixture(autouse=True)
def _no_cache():
    before = get_config().cache_mode  # restore the session's mode, not a hard-coded one
    update_config(cache_mode="off")
    yield
    update_config(cache_mode=before)


def test_one_asset_per_season_concatenated(monkeypatch):
    seen: list[str] = []

    def fake_fetch(url: str) -> pl.DataFrame:
        seen.append(url)
        season = int(url.rsplit("_", 1)[1].split(".")[0])
        return pl.DataFrame({"pctile": [0.01, 0.99], "run_stopped": [0.2, 0.6], "season": [season, season]})

    monkeypatch.setattr(_mod, "_fetch_release_parquet", fake_fetch)
    df = load_nfl_percentiles(seasons=[1999, 2025])
    assert seen == [SDV + "nfl_percentiles/percentiles_1999.parquet", SDV + "nfl_percentiles/percentiles_2025.parquet"]
    assert df.height == 4 and sorted(df["season"].unique().to_list()) == [1999, 2025]


def test_empty_seasons_reads_nothing(monkeypatch):
    monkeypatch.setattr(_mod, "_fetch_release_parquet", lambda url: pytest.fail(f"fetched {url}"))
    assert load_nfl_percentiles([]).height == 0


@skip_if_no_live
def test_live_ladder_carries_the_run_rows():
    df = load_nfl_percentiles(seasons=[2025])
    assert df.height == 99
    assert {"run_stopped", "power_success", "play_stuffed", "season"} <= set(df.columns)
    assert df.schema["run_stopped"] == pl.Float64

"""The shared season pull (``tests/mlb/conftest.py``) hands each live gate what its own pull would have."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from sportsdataverse.errors import AssetFetchError
from tests.mlb.conftest import SeasonPull

SAMPLE = Path(__file__).parent.parent / "fixtures" / "mlb_hitting" / "statcast_sample_2024.parquet"  # 2024-06-01..21


class _Savant:
    """Answers a date window from the committed Savant capture, as the search does, and logs each request."""

    def __init__(self, failures: int = 0) -> None:
        self.calls: list[tuple[str, str]] = []
        self._failures = failures

    def __call__(self, start_dt: str, end_dt: str, *, player_type: str) -> pl.DataFrame:
        self.calls.append((start_dt, end_dt))
        if len(self.calls) <= self._failures:
            raise AssetFetchError("Savant answered HTTP 503")
        return pl.read_parquet(SAMPLE).filter(pl.col("game_date").is_between(pl.lit(start_dt), pl.lit(end_dt)))


def test_one_pull_serves_every_window(tmp_path: Path) -> None:
    savant = _Savant()
    pull = SeasonPull(tmp_path / "p.parquet", "2024-06-01", "2024-06-21", savant)
    whole = pull("2024-06-01", "2024-06-21", player_type="batter")
    part = pull("2024-06-05", "2024-06-11")
    assert savant.calls == [("2024-06-01", "2024-06-21")]
    direct = _Savant()
    assert_frame_equal(whole, direct("2024-06-01", "2024-06-21", player_type="batter"))
    assert_frame_equal(part, direct("2024-06-05", "2024-06-11", player_type="batter"))
    assert 0 < part.height < whole.height
    assert (part["game_date"].min(), part["game_date"].max()) == ("2024-06-05", "2024-06-11")


def test_a_failed_pull_is_not_kept(tmp_path: Path) -> None:
    savant = _Savant(failures=1)
    pull = SeasonPull(tmp_path / "p.parquet", "2024-06-01", "2024-06-21", savant)
    with pytest.raises(AssetFetchError, match="503"):
        pull("2024-06-01", "2024-06-21")
    assert pull("2024-06-01", "2024-06-21").height == pl.read_parquet(SAMPLE).height
    assert len(savant.calls) == 2


@pytest.mark.parametrize(
    ("start_dt", "end_dt", "player_type"),
    [
        ("2024-05-31", "2024-06-21", "batter"),
        ("2024-06-01", "2024-06-22", "batter"),
        ("2024-06-01", "2024-06-21", "pitcher"),
    ],
)
def test_a_request_the_pull_does_not_cover_raises(tmp_path: Path, start_dt: str, end_dt: str, player_type: str) -> None:
    pull = SeasonPull(tmp_path / "p.parquet", "2024-06-01", "2024-06-21", _Savant())
    with pytest.raises(ValueError, match="not part of the shared pull"):
        pull(start_dt, end_dt, player_type=player_type)

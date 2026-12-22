"""Shared fixtures for the MLB suite."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.mlb.mlb_statcast_extra import mlb_statcast_search


class SeasonPull:
    """One Savant season pull, shared by every live gate that scores that season.

    A full season takes Savant 20 to 60 minutes to serve. The three 2024 gates each pulled it for
    themselves, which was about 2 of the 4 hours the nightly live job may run. The first call pulls
    the whole window and keeps it on disk (not in memory: about 800,000 rows by 119 columns); later
    calls read it back, narrowed to the dates they ask for.

    An instance is a drop-in ``puller`` for the MLB models. It pulls inside the calling test, not in
    fixture setup, so the live suite's transient-failure skip still applies, and a failed pull is not
    kept: the next test tries again.
    """

    def __init__(self, path: Path, start_dt: str, end_dt: str, search: Callable[..., pl.DataFrame]) -> None:
        self._path = path
        self._window = (start_dt, end_dt)
        self._search = search

    def __call__(self, start_dt: str, end_dt: str, *, player_type: str = "batter") -> pl.DataFrame:
        first, last = self._window
        if player_type != "batter" or not first <= start_dt <= end_dt <= last:
            raise ValueError(f"{start_dt}..{end_dt} ({player_type}) is not part of the shared pull {first}..{last}")
        if not self._path.exists():
            pulled = self._search(first, last, player_type=player_type)
            partial = self._path.with_suffix(".partial")
            pulled.write_parquet(partial)
            partial.rename(self._path)
        pitches = pl.read_parquet(self._path)
        if (start_dt, end_dt) == self._window:
            return pitches
        return pitches.filter(pl.col("game_date").is_between(pl.lit(start_dt), pl.lit(end_dt)))


@pytest.fixture(scope="session")
def statcast_2024(tmp_path_factory: pytest.TempPathFactory) -> SeasonPull:
    """Every 2024 Statcast pitch, spring training to the World Series, pulled from Savant once per session."""
    path = tmp_path_factory.mktemp("statcast") / "pitches_2024.parquet"
    return SeasonPull(path, "2024-01-01", "2024-12-01", mlb_statcast_search)

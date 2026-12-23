"""``load_mlb_pbp`` takes ``game_type`` from the schedule release (real 2025 rows, offline)."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.mlb import mlb_loaders

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "mlb_release"
PLAYS = pl.read_parquet(FIXTURES / "mlb_pbp_2025_three_games.parquet")
GAMES = pl.read_parquet(FIXTURES / "mlb_schedule_2025_two_games.parquet")  # the World Series game is left out


def _serve(monkeypatch: pytest.MonkeyPatch, plays: pl.DataFrame | None, games: pl.DataFrame | None) -> list[str]:
    urls: list[str] = []

    def read(url: str) -> pl.DataFrame | None:
        urls.append(url.split("/download/")[1])
        return plays if "/mlb_pbp/" in url else games

    monkeypatch.setattr(mlb_loaders, "_read_release_parquet", read)
    return urls


def test_game_type_joins_from_the_schedule(monkeypatch: pytest.MonkeyPatch) -> None:
    urls = _serve(monkeypatch, PLAYS, pl.concat([GAMES, GAMES]))  # a repeated schedule row must not repeat plays
    out = mlb_loaders.load_mlb_pbp(2025)
    assert urls == ["mlb_pbp/mlb_pbp_2025.parquet", "mlb_schedules/mlb_schedule_2025.parquet"]
    assert out.drop("game_type").equals(PLAYS)
    assert out.columns[-1] == "game_type"
    got = dict(out.select("game_pk", "game_type").unique().iter_rows())
    assert sorted(got.values(), key=str) == ["D", None, "R"]
    assert {k: v for k, v in got.items() if v} == dict(GAMES.select("game_pk", "game_type").iter_rows())


def test_a_missing_schedule_leaves_game_type_null_and_warns(monkeypatch: pytest.MonkeyPatch) -> None:
    _serve(monkeypatch, PLAYS, None)
    with pytest.warns(UserWarning, match="load_mlb_schedule: no data for season"):
        out = mlb_loaders.load_mlb_pbp(2025)
    assert out.schema["game_type"] == pl.String
    assert out["game_type"].null_count() == out.height == PLAYS.height


def test_a_release_that_carries_game_type_is_left_alone(monkeypatch: pytest.MonkeyPatch) -> None:
    urls = _serve(monkeypatch, PLAYS.with_columns(pl.lit("S").alias("game_type")), GAMES)
    assert mlb_loaders.load_mlb_pbp(2025)["game_type"].unique().to_list() == ["S"]
    assert len(urls) == 1


def test_no_season_returns_the_documented_columns(monkeypatch: pytest.MonkeyPatch) -> None:
    _serve(monkeypatch, None, None)
    with pytest.warns(UserWarning):
        assert mlb_loaders.load_mlb_pbp(2025).columns == [*PLAYS.columns, "game_type"]


def test_plays_keep_their_order(monkeypatch: pytest.MonkeyPatch) -> None:
    plays = pl.concat([PLAYS] * 400).sample(fraction=1.0, shuffle=True, seed=1)
    _serve(monkeypatch, plays, GAMES)
    assert mlb_loaders.load_mlb_pbp(2025).drop("game_type").equals(plays)

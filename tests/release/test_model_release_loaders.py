"""Contract tests for the model-output and injury release loaders.

Covers ``load_cfb_injuries``, the NBA/WNBA current-impact loaders, and the NBA/WNBA shot-value,
tracking-value, playtype and play-context loaders. Each reads a published sportsdataverse-data tag.

Offline: ``tests/fixtures/model_release_loaders`` holds the first three rows of each tag's real
2026 parquet, so the declared returns-schema is checked against what the producer publishes without
the network, and the loader is driven end to end with the release read stubbed. The live tests
(``SDV_PY_LIVE_TESTS=1``) read the real asset and fail on any column or dtype drift.
"""

from __future__ import annotations

import importlib
from pathlib import Path

import polars as pl
import pytest
import yaml

from sportsdataverse.errors import SeasonNotFoundError
from tests.conftest import skip_if_no_live

_ROOT = Path(__file__).resolve().parents[2]
_CODEGEN = _ROOT / "tools" / "codegen"
_FIXTURES = _ROOT / "tests" / "fixtures" / "model_release_loaders"
_BASE = "https://github.com/sportsdataverse/sportsdataverse-data/releases/download/"

# fn -> (league package, fixture file stem). Every fixture is the first 3 rows of the published
# 2026 asset. The first published season is releases.yaml's min_season; the live test reads it.
_LOADERS = {
    "load_cfb_injuries": ("cfb", "injuries_2026"),
    "load_nba_current_impact": ("nba", "nba_current_impact_2026"),
    "load_nba_shot_value": ("nba", "nba_shot_value_2026"),
    "load_nba_shot_xfg": ("nba", "nba_shot_xfg_2026"),
    "load_nba_tracking_value": ("nba", "nba_tracking_value_2026"),
    "load_nba_playtype": ("nba", "nba_playtype_2026"),
    "load_nba_play_context_team": ("nba", "nba_play_context_team_2026"),
    "load_nba_play_context_lineup": ("nba", "nba_play_context_lineup_2026"),
    "load_nba_play_context_player": ("nba", "nba_play_context_player_2026"),
    "load_nba_play_context_shots": ("nba", "nba_play_context_shots_2026"),
    "load_wnba_current_impact": ("wnba", "wnba_current_impact_2026"),
    "load_wnba_shot_value_players": ("wnba", "wnba_shot_value_players_2026"),
    "load_wnba_shot_value_teams": ("wnba", "wnba_shot_value_teams_2026"),
    "load_wnba_playtype_impact": ("wnba", "wnba_playtype_impact_matchup_drapm_2026"),
}
_LIVE_SEASON = 2026
# The NBA tags also publish the in-progress 2026-27 season (2027); the live check reads it too.
_LIVE_SEASONS = {"cfb": (2026,), "nba": (2026, 2027), "wnba": (2026,)}


def _entry(fn: str) -> dict:
    loaders = yaml.safe_load((_CODEGEN / "endpoints" / "releases.yaml").read_text(encoding="utf-8"))["loaders"]
    return next(e for e in loaders if e["fn"] == fn)


def _declared(fn: str) -> dict[str, pl.DataType]:
    cols = yaml.safe_load((_CODEGEN / "schemas" / "loader_schemas.yaml").read_text(encoding="utf-8"))[fn]
    return {c["name"]: getattr(pl, c["type"]) for c in cols}


def _fixture(fn: str) -> pl.DataFrame:
    return pl.read_parquet(_FIXTURES / f"{_LOADERS[fn][1]}.parquet")


def _module(fn: str):
    league = _LOADERS[fn][0]
    return importlib.import_module(f"sportsdataverse.{league}.{league}_loaders")


@pytest.mark.parametrize("fn", sorted(_LOADERS))
def test_loader_is_wired_to_its_release(fn: str) -> None:
    entry = _entry(fn)

    assert entry["league"] == _LOADERS[fn][0]
    assert entry["base"] == "sdv_releases"
    assert entry["url"].startswith(entry["tag"] + "/")
    assert entry["url"].endswith("_{season}.parquet")
    # the fixture is a slice of this very asset
    assert entry["url"].format(season=2026).split("/")[1] == f"{_LOADERS[fn][1]}.parquet"


@pytest.mark.parametrize("fn", sorted(_LOADERS))
def test_declared_schema_matches_the_published_columns(fn: str) -> None:
    """Order and dtype: the declared returns-schema is the published parquet's schema."""
    assert dict(_fixture(fn).schema) == _declared(fn)
    assert list(_fixture(fn).columns) == list(_declared(fn))


@pytest.mark.parametrize("fn", sorted(_LOADERS))
def test_every_column_has_a_description(fn: str) -> None:
    described = yaml.safe_load((_CODEGEN / "manual_column_descriptions.yaml").read_text(encoding="utf-8"))

    assert set(described[fn]) == set(_declared(fn))


@pytest.mark.parametrize("fn", sorted(_LOADERS))
def test_loader_reads_each_season_asset(fn: str, monkeypatch: pytest.MonkeyPatch) -> None:
    mod = _module(fn)
    entry = _entry(fn)
    seasons = [entry["min_season"], _LIVE_SEASON]
    urls: list[str] = []

    def fake(url: str) -> pl.DataFrame:
        urls.append(url)
        return _fixture(fn)

    monkeypatch.setattr(mod, "_read_release_parquet", fake)
    out = getattr(mod, fn)(seasons)

    assert urls == [_BASE + entry["url"].format(season=s) for s in seasons]
    assert dict(out.schema) == _declared(fn)
    assert out.height == 3 * len(urls)


@pytest.mark.parametrize("fn", sorted(_LOADERS))
def test_missing_season_returns_the_declared_empty_frame(fn: str, monkeypatch: pytest.MonkeyPatch) -> None:
    mod = _module(fn)
    monkeypatch.setattr(mod, "_read_release_parquet", lambda url: None)

    with pytest.warns(UserWarning, match="no data for season"):
        out = getattr(mod, fn)(_LIVE_SEASON)

    assert out.height == 0
    assert dict(out.schema) == _declared(fn)


@pytest.mark.parametrize("fn", sorted(_LOADERS))
def test_seasons_below_the_floor_raise(fn: str) -> None:
    with pytest.raises(SeasonNotFoundError):
        getattr(_module(fn), fn)(_entry(fn)["min_season"] - 1)


def test_cfb_injuries_casts_string_ids_to_int64(monkeypatch: pytest.MonkeyPatch) -> None:
    fn = "load_cfb_injuries"
    mod = _module(fn)
    as_str = _fixture(fn).with_columns(pl.col("team_id", "athlete_id").cast(pl.String))
    monkeypatch.setattr(mod, "_read_release_parquet", lambda url: as_str)

    out = getattr(mod, fn)(_LIVE_SEASON)

    assert out.schema["team_id"] == pl.Int64
    assert out.schema["athlete_id"] == pl.Int64


@pytest.mark.parametrize("fn", sorted(_LOADERS))
def test_return_as_pandas(fn: str, monkeypatch: pytest.MonkeyPatch) -> None:
    mod = _module(fn)
    monkeypatch.setattr(mod, "_read_release_parquet", lambda url: _fixture(fn))

    out = getattr(mod, fn)(_LIVE_SEASON, return_as_pandas=True)

    assert list(out.columns) == list(_declared(fn))
    assert len(out) == 3


@pytest.mark.parametrize("fn", sorted(_LOADERS))
def test_loader_is_exported(fn: str) -> None:
    league = importlib.import_module(f"sportsdataverse.{_LOADERS[fn][0]}")

    assert callable(getattr(league, fn))


@skip_if_no_live
@pytest.mark.parametrize(
    "fn,season",
    [(fn, s) for fn in sorted(_LOADERS) for s in sorted({_entry(fn)["min_season"], *_LIVE_SEASONS[_LOADERS[fn][0]]})],
)
def test_published_parquet_matches_the_declared_schema(fn: str, season: int) -> None:
    """The first published season and the live seasons load non-empty with the declared columns, in order."""
    import sportsdataverse

    league = getattr(sportsdataverse, _LOADERS[fn][0])
    df = getattr(league, fn)(season)

    assert df.height > 0, f"{fn}({season}) is empty: check the url, tag or stem"
    assert dict(df.schema) == _declared(fn)
    assert list(df.columns) == list(_declared(fn))

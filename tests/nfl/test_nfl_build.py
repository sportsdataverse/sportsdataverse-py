"""Offline tests for sportsdataverse.nfl.nfl_build.

All tests are network-free: they monkeypatch ``nfl_build._build_game_espn``
so no ESPN requests are made.
"""

from __future__ import annotations

import gzip
import tempfile
from pathlib import Path
from typing import Generator

import polars as pl
import pytest

import sportsdataverse.nfl.nfl_build as nfl_build_mod
from sportsdataverse.nfl import clear_cache, reset_config, update_config
from sportsdataverse.nfl.nfl_build import PIPELINE_VERSION, build_nfl_season


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

# Finished games (status_type_completed): only those are cached.
_FRAME_A = pl.DataFrame({"game_id": [1, 1], "play_id": [101, 102], "yards": [5, 10], "status_type_completed": True})
_FRAME_B = pl.DataFrame({"game_id": [2, 2], "play_id": [201, 202], "epa": [0.1, -0.2], "status_type_completed": True})


@pytest.fixture(autouse=True)
def _reset_cache() -> Generator[None, None, None]:
    """Reset config + clear cache before and after each test."""
    reset_config()
    clear_cache()
    yield
    reset_config()
    clear_cache()


# ---------------------------------------------------------------------------
# Test 1: compile + concat with diagonal_relaxed (schema union)
# ---------------------------------------------------------------------------


def test_compile_concat_diagonal_relaxed(monkeypatch: pytest.MonkeyPatch) -> None:
    """build_nfl_season merges games with different column sets via schema union."""
    call_map = {1: _FRAME_A, 2: _FRAME_B}

    def fake_build(game_id: int) -> pl.DataFrame:
        return call_map[game_id]

    monkeypatch.setattr(nfl_build_mod, "_build_game_espn", fake_build)
    update_config(cache_mode="off")

    result = build_nfl_season([1, 2])

    assert isinstance(result, pl.DataFrame)
    assert result.shape[0] == _FRAME_A.shape[0] + _FRAME_B.shape[0]
    # Columns must be the union of both frames
    assert "yards" in result.columns
    assert "epa" in result.columns
    assert "game_id" in result.columns
    # Missing cells are null, not erroring
    assert result.filter(pl.col("game_id") == 1)["epa"].is_null().all()
    assert result.filter(pl.col("game_id") == 2)["yards"].is_null().all()


# ---------------------------------------------------------------------------
# Test 2: cache hit skips builder (memory mode)
# ---------------------------------------------------------------------------


def test_cache_hit_memory_skips_builder(monkeypatch: pytest.MonkeyPatch) -> None:
    """Second call with cache_mode='memory' does not invoke _build_game_espn again."""
    call_count = {"n": 0}

    def counting_build(game_id: int) -> pl.DataFrame:
        call_count["n"] += 1
        return _FRAME_A

    monkeypatch.setattr(nfl_build_mod, "_build_game_espn", counting_build)
    update_config(cache_mode="memory", cache_duration=3600)

    build_nfl_season([1])
    assert call_count["n"] == 1, "builder should run once on first call"

    build_nfl_season([1])
    assert call_count["n"] == 1, "builder should NOT run on cache hit"


# ---------------------------------------------------------------------------
# Test 3: cache hit skips builder (filesystem mode)
# ---------------------------------------------------------------------------


def test_cache_hit_filesystem_skips_builder(monkeypatch: pytest.MonkeyPatch) -> None:
    """Second call with cache_mode='filesystem' does not invoke _build_game_espn again."""
    call_count = {"n": 0}

    def counting_build(game_id: int) -> pl.DataFrame:
        call_count["n"] += 1
        return _FRAME_A

    monkeypatch.setattr(nfl_build_mod, "_build_game_espn", counting_build)

    with tempfile.TemporaryDirectory() as tmp:
        update_config(cache_mode="filesystem", cache_dir=Path(tmp), cache_duration=3600)

        build_nfl_season([1])
        assert call_count["n"] == 1

        build_nfl_season([1])
        assert call_count["n"] == 1, "builder should NOT run on filesystem cache hit"


# ---------------------------------------------------------------------------
# Test 4: PIPELINE_VERSION bump forces recompute
# ---------------------------------------------------------------------------


def test_pipeline_version_bump_invalidates_cache(monkeypatch: pytest.MonkeyPatch) -> None:
    """Changing PIPELINE_VERSION causes a cache miss, forcing the builder to run again."""
    call_count = {"n": 0}

    def counting_build(game_id: int) -> pl.DataFrame:
        call_count["n"] += 1
        return _FRAME_A

    monkeypatch.setattr(nfl_build_mod, "_build_game_espn", counting_build)
    update_config(cache_mode="memory", cache_duration=3600)

    # Prime the cache with the current version
    build_nfl_season([1])
    assert call_count["n"] == 1

    # Simulate a pipeline bump by patching PIPELINE_VERSION
    old_version = nfl_build_mod.PIPELINE_VERSION
    monkeypatch.setattr(nfl_build_mod, "PIPELINE_VERSION", old_version + 1)

    build_nfl_season([1])
    assert call_count["n"] == 2, "bumped PIPELINE_VERSION must invalidate cache"


# ---------------------------------------------------------------------------
# Test 5: source="shield" builds from a per-game Shield JSON library
# ---------------------------------------------------------------------------

_SHIELD_FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "nfl_shield" / "2024_01_BAL_KC.json.gz"


def _shield_raw_dir(tmp_path: Path) -> Path:
    """Lay the bundled 2024_01_BAL_KC Shield game out as ``{raw_dir}/2024/{game_id}.json``."""
    season_dir = tmp_path / "2024"
    season_dir.mkdir()
    with gzip.open(_SHIELD_FIXTURE, "rb") as fh:
        (season_dir / "2024_01_BAL_KC.json").write_bytes(fh.read())
    return tmp_path


def test_shield_source_builds_season_from_raw_dir(tmp_path: Path) -> None:
    df = build_nfl_season(seasons=[2024], source="shield", raw_dir=_shield_raw_dir(tmp_path), schedule_lookup={})
    assert isinstance(df, pl.DataFrame)
    assert df["game_id"].unique().to_list() == ["2024_01_BAL_KC"]
    assert df.height > 100
    assert df["home_score"].unique().to_list() == [27]  # KC 27, BAL 20
    # schedule_lookup={} skips the lookup: the three schedule-only columns stay null
    assert df["spread_line"].null_count() == df.height
    assert df["roof"].null_count() == df.height


def test_shield_source_default_lookup_fills_schedule_columns(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(
        nfl_build_mod,
        "_shield_schedule_lookup",
        lambda season: {"2024_01_BAL_KC": {"roof": "outdoors", "spread_line": -3.0, "total_line": 44.5}},
    )
    df = build_nfl_season(seasons=[2024], source="shield", raw_dir=_shield_raw_dir(tmp_path))
    assert df["roof"].unique().to_list() == ["outdoors"]
    assert df["spread_line"].unique().to_list() == [-3.0]
    assert df["total_line"].unique().to_list() == [44.5]


def test_shield_source_pandas_and_empty_season(tmp_path: Path) -> None:
    raw_dir = _shield_raw_dir(tmp_path)
    (raw_dir / "1999").mkdir()
    df_pd = build_nfl_season(
        seasons=[1999, 2024], source="shield", raw_dir=raw_dir, schedule_lookup={}, return_as_pandas=True
    )
    assert df_pd.shape[0] > 100 and set(df_pd["game_id"]) == {"2024_01_BAL_KC"}


def test_shield_source_argument_validation(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="takes seasons, not game_ids"):
        build_nfl_season([1], source="shield", raw_dir=tmp_path)
    with pytest.raises(ValueError, match="requires seasons"):
        build_nfl_season(seasons=[], source="shield", raw_dir=tmp_path)
    with pytest.raises(ValueError, match="requires raw_dir"):
        build_nfl_season(seasons=[2024], source="shield")
    with pytest.raises(ValueError, match="source='shield' only"):
        build_nfl_season([1], raw_dir=tmp_path)


# ---------------------------------------------------------------------------
# Test 6: invalid source raises ValueError
# ---------------------------------------------------------------------------


def test_invalid_source_raises_value_error() -> None:
    with pytest.raises(ValueError, match="Unknown source"):
        build_nfl_season([1], source="invalid_source")


# ---------------------------------------------------------------------------
# Test 7: failed game is skipped, result is partial
# ---------------------------------------------------------------------------


def test_failed_game_skipped(monkeypatch: pytest.MonkeyPatch) -> None:
    """A game that raises an exception is skipped; the rest still compile."""

    def flaky_build(game_id: int) -> pl.DataFrame:
        if game_id == 999:
            raise RuntimeError("ESPN 500")
        return _FRAME_A

    monkeypatch.setattr(nfl_build_mod, "_build_game_espn", flaky_build)
    update_config(cache_mode="off")

    with pytest.warns(UserWarning, match="skipping game_id=999"):
        result = build_nfl_season([1, 999])

    assert result.shape[0] == _FRAME_A.shape[0]


# ---------------------------------------------------------------------------
# Test 8: return_as_pandas=True returns a pandas DataFrame
# ---------------------------------------------------------------------------


def test_return_as_pandas(monkeypatch: pytest.MonkeyPatch) -> None:
    import pandas as pd

    monkeypatch.setattr(nfl_build_mod, "_build_game_espn", lambda gid: _FRAME_A)
    update_config(cache_mode="off")

    result = build_nfl_season([1], return_as_pandas=True)
    assert isinstance(result, pd.DataFrame)


# ---------------------------------------------------------------------------
# Test 9: empty game_ids raises ValueError for espn source
# ---------------------------------------------------------------------------


def test_empty_game_ids_raises_value_error(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(nfl_build_mod, "_build_game_espn", lambda gid: _FRAME_A)
    update_config(cache_mode="off")

    with pytest.raises(ValueError, match="non-empty list of ESPN event IDs"):
        build_nfl_season([])


# ---------------------------------------------------------------------------
# Test 10: PIPELINE_VERSION is a positive integer constant
# ---------------------------------------------------------------------------


def test_pipeline_version_is_positive_int() -> None:
    assert isinstance(PIPELINE_VERSION, int)
    assert PIPELINE_VERSION >= 1


# ---------------------------------------------------------------------------
# Test 11: source="nflverse" passes frame through (no warning)
# ---------------------------------------------------------------------------


def test_nflverse_source_passes_frame_through(monkeypatch: pytest.MonkeyPatch) -> None:
    """source='nflverse' delegates to load_nfl_pbp and returns the frame without warning."""
    fake_frame = pl.DataFrame({"season": [2024, 2024], "play_id": [1, 2]})
    received_seasons: list[list[int]] = []

    def fake_load_nfl_pbp(seasons: list[int], return_as_pandas: bool = False) -> pl.DataFrame:
        received_seasons.append(seasons)
        return fake_frame

    import sportsdataverse.nfl.nfl_loaders as nfl_loaders_mod

    monkeypatch.setattr(nfl_loaders_mod, "load_nfl_pbp", fake_load_nfl_pbp)

    update_config(cache_mode="off")

    # No warning should be emitted — the API is explicit now
    result = build_nfl_season(seasons=[2024], source="nflverse")

    assert isinstance(result, pl.DataFrame)
    assert result.shape == fake_frame.shape
    assert received_seasons == [[2024]], "load_nfl_pbp must be called with the provided seasons"


# ---------------------------------------------------------------------------
# Test 12: source="espn" with seasons= raises ValueError
# ---------------------------------------------------------------------------


def test_espn_source_rejects_seasons() -> None:
    """source='espn' must reject seasons= kwarg with a clear ValueError."""
    with pytest.raises(ValueError, match="source='espn' takes game_ids, not seasons"):
        build_nfl_season(seasons=[2023], source="espn")


# ---------------------------------------------------------------------------
# Test 13: source="nflverse" with game_ids= raises ValueError
# ---------------------------------------------------------------------------


def test_nflverse_source_rejects_game_ids() -> None:
    """source='nflverse' must reject game_ids= with a clear ValueError."""
    with pytest.raises(ValueError, match="source='nflverse' takes seasons, not game_ids"):
        build_nfl_season(game_ids=[401671801], source="nflverse")


# ---------------------------------------------------------------------------
# Test 14: source="nflverse" with neither raises ValueError
# ---------------------------------------------------------------------------


def test_nflverse_source_requires_seasons() -> None:
    """source='nflverse' with neither game_ids nor seasons raises ValueError."""
    with pytest.raises(ValueError, match="requires seasons"):
        build_nfl_season(source="nflverse")


def test_a_pipeline_v1_cache_entry_is_not_served(monkeypatch: pytest.MonkeyPatch) -> None:
    """Task 5.2 made the NFL ids Int64, so PIPELINE_VERSION is 2: a frame cached by a v1 build (String
    ``*_player_id``) must be rebuilt, not mixed into a v2 season, whose concat would re-String the ids."""
    assert PIPELINE_VERSION >= 2
    built = pl.DataFrame({"game_id": [1], "play_id": [101], "passer_player_id": [4241479]})
    monkeypatch.setattr(nfl_build_mod, "_build_game_espn", lambda game_id: built)
    update_config(cache_mode="memory", cache_duration=3600)
    stale = pl.DataFrame({"game_id": [1], "play_id": [101], "passer_player_id": ["4241479"]})
    nfl_build_mod._game_cache_write(nfl_build_mod._game_cache_key(1, 1), stale)

    out = build_nfl_season([1])
    assert out.schema["passer_player_id"] == pl.Int64


@pytest.mark.whole_game
@pytest.mark.xdist_group("nfl_whole_game")
def test_espn_game_keeps_the_processor_dtypes(monkeypatch: pytest.MonkeyPatch) -> None:
    """A real game through ``_build_game_espn``: every ``*_player_id`` is Int64, the all-null ones too.

    The frame used to be rebuilt from ``run_processing_pipeline()``'s list of dicts, so an id column
    that was all null in the game (no interception, no blocked punt) came back ``pl.Null`` and every
    Int32 column came back Int64; the build now keeps ``plays_frame`` and its documented dtypes.
    """
    import re

    import sportsdataverse.nfl.nfl_fourth_down as nfl_fourth_down
    from sportsdataverse.nfl import NFLPlayProcess
    from tests.nfl._whole_game import load_summary

    summary = load_summary(401872922)
    espn_nfl_pbp = NFLPlayProcess.espn_nfl_pbp
    monkeypatch.setattr(NFLPlayProcess, "espn_nfl_pbp", lambda self: espn_nfl_pbp(self, summary=summary))
    monkeypatch.setattr(nfl_fourth_down, "_try_load", lambda name: None)  # hermetic: no booster download

    frame = nfl_build_mod._build_game_espn(401872922)
    ids = [c for c in frame.columns if re.search(r"_player_id\d*$", c)]
    all_null = [c for c in ids if frame[c].null_count() == frame.height]
    assert all_null, "the capture must hold an all-null player id for this test to bite"
    assert {c: frame.schema[c] for c in ids} == dict.fromkeys(ids, pl.Int64)


@pytest.mark.parametrize(
    "frame",
    [
        pl.DataFrame({"game_id": [3], "play_id": [301], "status_type_completed": [False]}),
        pl.DataFrame({"game_id": [3], "play_id": [301]}),
        pl.DataFrame(),
    ],
    ids=["in_progress", "no_status_column", "empty"],
)
def test_an_unfinished_game_is_not_cached(monkeypatch: pytest.MonkeyPatch, frame: pl.DataFrame) -> None:
    """A halftime, status-less or empty game is rebuilt on the next call, not served from the cache for the TTL."""
    calls = {"n": 0}

    def counting_build(game_id: int) -> pl.DataFrame:
        calls["n"] += 1
        return frame

    monkeypatch.setattr(nfl_build_mod, "_build_game_espn", counting_build)
    update_config(cache_mode="memory", cache_duration=3600)
    build_nfl_season([3])
    build_nfl_season([3])
    assert calls["n"] == 2

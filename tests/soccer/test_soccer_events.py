"""``sportsdataverse.soccer.soccer_events`` -- kloppy behind the optional ``soccer`` extra.

Offline tests load the trimmed real StatsBomb match under ``tests/fixtures/kloppy/`` through
kloppy itself; the one live test reads StatsBomb open data over the network.
"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path
from typing import Any

import pandas as pd
import polars as pl
import pytest

statsbomb = pytest.importorskip("kloppy.statsbomb")

import sportsdataverse
from sportsdataverse import soccer
from sportsdataverse.dl_utils import underscore
from sportsdataverse.errors import AssetFetchError
from sportsdataverse.soccer import soccer_events_to_frame, soccer_open_dataset, soccer_open_events
from tests.conftest import skip_if_no_live

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "kloppy"
EVENTS = FIXTURES / "statsbomb_8658_events.json"
LINEUPS = FIXTURES / "statsbomb_8658_lineups.json"
RAW_EVENT_COUNT = 57  # trim_statsbomb_8658.py: 50 head + 4 half boundaries + the first shot (2 overlap)
CORE_COLUMNS = {
    "event_id",
    "event_type",
    "period_id",
    "timestamp",
    "team_id",
    "player_id",
    "coordinates_x",
    "coordinates_y",
}


@pytest.fixture
def offline_github_resolver(monkeypatch: pytest.MonkeyPatch) -> None:
    """kloppy's ``github_resolve_raw_data_url`` makes a live HEAD request; give it GitHub's real redirect
    form (statsbomb/open-data lands on hudl/open-data) so the eviction tests are offline and deterministic."""
    import kloppy.utils

    def resolve(repository: str, branch: str, file: str) -> str:
        return f"https://raw.githubusercontent.com/hudl/open-data/refs/heads/{branch}/{file}"

    monkeypatch.setattr(kloppy.utils, "github_resolve_raw_data_url", resolve)


def _dataset(**kwargs: Any) -> Any:
    return statsbomb.load(event_data=str(EVENTS), lineup_data=str(LINEUPS), **kwargs)


@pytest.fixture(scope="module")
def raw_events() -> list:
    return json.loads(EVENTS.read_text(encoding="utf-8"))


def test_exported_from_soccer_and_the_top_level_package() -> None:
    assert soccer.soccer_open_events is soccer_open_events
    assert soccer.soccer_events_to_frame is soccer_events_to_frame
    assert soccer.soccer_open_dataset is soccer_open_dataset
    assert sportsdataverse.soccer_open_dataset is soccer_open_dataset
    assert sportsdataverse.soccer_open_events is soccer_open_events
    assert sportsdataverse.soccer_events_to_frame is soccer_events_to_frame


def test_missing_kloppy_is_a_clear_import_error(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "kloppy", None)
    with pytest.raises(ImportError, match=r"sportsdataverse\[soccer\]"):
        soccer_open_events("statsbomb", 8658)


def test_incompatible_reader_fails_before_loading(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(statsbomb, "load_open_data", None)
    with pytest.raises(ImportError, match=r"kloppy.statsbomb.load_open_data.*sportsdataverse\[soccer\]"):
        soccer_open_events("statsbomb", 8658)


def test_dataset_must_support_frame_conversion(raw_events: list) -> None:
    with pytest.raises(TypeError, match="to_df"):
        soccer_events_to_frame(raw_events)


def test_unknown_provider_lists_the_supported_keys() -> None:
    with pytest.raises(ValueError, match=r"'opta'.*statsbomb"):
        soccer_open_events("opta", 1)


def test_frame_is_polars_snake_case_one_row_per_event(raw_events: list) -> None:
    assert len(raw_events) == RAW_EVENT_COUNT
    ds = _dataset()
    df = soccer_events_to_frame(ds)
    assert isinstance(df, pl.DataFrame)
    assert df.height == len(ds.events) >= RAW_EVENT_COUNT
    assert {e["id"] for e in raw_events} <= set(df["event_id"].to_list())
    assert CORE_COLUMNS <= set(df.columns)
    assert all(c == underscore(c) for c in df.columns), df.columns
    assert df.schema["coordinates_x"] == pl.Float64
    assert df.schema["period_id"] == pl.Int64
    assert df.schema["player_id"] == pl.String


def test_first_shot_coordinates_match_the_raw_json(raw_events: list) -> None:
    shot = next(e for e in raw_events if e["type"]["name"] == "Shot")
    raw_x, raw_y = shot["location"]
    # Provider units: kloppy centers StatsBomb's 1-yard cells, so raw [112, 49] reads (111.5, 48.5).
    row = (
        soccer_events_to_frame(_dataset(coordinates="statsbomb"))
        .filter(pl.col("event_id") == shot["id"])
        .row(0, named=True)
    )
    assert row["event_type"] == "SHOT"
    assert (row["coordinates_x"], row["coordinates_y"]) == (raw_x - 0.5, raw_y - 0.5)
    assert row["player_id"] == str(shot["player"]["id"])
    assert row["team_id"] == str(shot["team"]["id"])
    # kloppy's default system is a 0-1 pitch, but its StatsBomb mapping is piecewise (penalty-area
    # anchored, not x/120), so only the provider-unit path above is checked against the raw JSON.
    default = soccer_events_to_frame(_dataset()).filter(pl.col("event_id") == shot["id"]).row(0, named=True)
    assert 0.0 <= default["coordinates_x"] <= 1.0 and 0.0 <= default["coordinates_y"] <= 1.0
    assert default["coordinates_x"] > 0.9  # still the attacking end


def test_return_as_pandas() -> None:
    ds = _dataset()
    pdf = soccer_events_to_frame(ds, return_as_pandas=True)
    assert isinstance(pdf, pd.DataFrame)
    assert len(pdf) == len(ds.events)
    assert list(pdf.columns) == soccer_events_to_frame(ds).columns


def test_non_snake_case_columns_are_renamed() -> None:
    class _Dataset:
        def to_df(self, engine: str) -> pl.DataFrame:
            assert engine == "polars"
            return pl.DataFrame({"eventId": ["a"], "coordinates_x": [1.0]})

    assert soccer_events_to_frame(_Dataset()).columns == ["event_id", "coordinates_x"]


def test_open_events_dispatches_to_kloppy_and_forwards_kwargs(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: dict = {}

    def fake_load_open_data(**kwargs: Any) -> Any:
        seen.update(kwargs)
        return _dataset(coordinates=kwargs["coordinates"])

    monkeypatch.setattr(statsbomb, "load_open_data", fake_load_open_data)
    df = soccer_open_events("StatsBomb", 8658)  # coordinates default to the provider's units
    assert seen == {"match_id": 8658, "coordinates": "statsbomb"}
    assert isinstance(df, pl.DataFrame)
    # kloppy synthesizes rows (a BALL_OUT after the pass that went out, ...); count what it loaded
    assert df.height == len(_dataset(coordinates="statsbomb").events)
    assert df["coordinates_x"].max() > 1.0  # provider units survived the kwarg


@pytest.mark.usefixtures("offline_github_resolver")
def test_truncated_body_is_retried_once_after_evicting_the_cached_copy(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    import fsspec
    from kloppy.config import config_context, get_config

    from sportsdataverse.soccer.soccer_events import _open_data_urls

    events_url = _open_data_urls("statsbomb", 8658)[0]
    cache = tmp_path / "kloppy_cache"
    seen: list = []

    def flaky_load_open_data(**kwargs: Any) -> Any:
        fs = fsspec.filesystem("simplecache", target_protocol="http", cache_storage=str(cache))
        seen.append((get_config("cache"), fs._check_file(fs._strip_protocol(events_url))))
        if len(seen) == 1:  # the first read is a cut-off body, as raw.githubusercontent.com served it
            raise json.JSONDecodeError("Unterminated string starting at", "{...", 1505556)
        return _dataset(coordinates=kwargs["coordinates"])

    monkeypatch.setattr(statsbomb, "load_open_data", flaky_load_open_data)
    with config_context("cache", str(cache)):
        fs = fsspec.filesystem("simplecache", target_protocol="http", cache_storage=str(cache))
        poisoned = Path(cache) / fs._mapper(fs._strip_protocol(events_url))
        poisoned.parent.mkdir(parents=True, exist_ok=True)
        poisoned.write_text('{"cut off', encoding="utf-8")  # the partial download kloppy kept
        df = soccer_open_events("statsbomb", 8658)
    assert df.height > 0
    assert len(seen) == 2
    assert seen[0][1] and not seen[1][1]  # the poisoned cache file was evicted before the retry
    assert seen[0][0] == seen[1][0] == str(cache)  # the process-wide cache setting was never touched


@pytest.mark.usefixtures("offline_github_resolver")
def test_the_retry_evicts_kloppys_fallback_url_form_too(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """kloppy cached the body under its fallback URL (its HEAD request failed) while our eviction resolves the
    redirect: the two forms differ, and evicting only the resolved one left the cut-off body for the retry."""
    import fsspec
    from kloppy.config import config_context

    fallback = "https://raw.githubusercontent.com/statsbomb/open-data/master/data/events/8658.json"
    cache = tmp_path / "kloppy_cache"
    fs = fsspec.filesystem("simplecache", target_protocol="http", cache_storage=str(cache))
    poisoned = Path(cache) / fs._mapper(fs._strip_protocol(fallback))
    calls: list = []

    def flaky_load_open_data(**kwargs: Any) -> Any:
        calls.append(poisoned.exists())
        if len(calls) == 1:
            raise json.JSONDecodeError("Unterminated string starting at", "{...", 1505556)
        return _dataset(coordinates=kwargs["coordinates"])

    monkeypatch.setattr(statsbomb, "load_open_data", flaky_load_open_data)
    with config_context("cache", str(cache)):
        poisoned.parent.mkdir(parents=True, exist_ok=True)
        poisoned.write_text('{"cut off', encoding="utf-8")
        assert soccer_open_events("statsbomb", 8658).height > 0
    assert calls == [True, False]  # present on the first read, evicted before the retry


@pytest.mark.usefixtures("offline_github_resolver")
def test_a_second_truncated_body_is_an_asset_fetch_error(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list = []

    def corrupt_load_open_data(**kwargs: Any) -> Any:
        calls.append(kwargs)
        raise json.JSONDecodeError("Invalid control character at", "{...", 353723)

    monkeypatch.setattr(statsbomb, "load_open_data", corrupt_load_open_data)
    with pytest.raises(
        AssetFetchError,
        match=r"match 8658 \(https://raw\.githubusercontent\.com/.+/data/events/8658\.json\)",
    ):
        soccer_open_dataset("statsbomb", 8658)
    assert len(calls) == 2  # one retry, no more


@skip_if_no_live
def test_live_statsbomb_open_data_match_8658() -> None:
    df = soccer_open_events("statsbomb", 8658)
    assert isinstance(df, pl.DataFrame)
    assert df.height > 1000
    assert CORE_COLUMNS <= set(df.columns)
    assert df.filter(pl.col("event_type") == "SHOT").height > 10


def test_open_dataset_resolves_the_provider_in_a_fresh_interpreter() -> None:
    # A bare ``import kloppy`` does not attach ``kloppy.statsbomb``; this suite's importorskip above
    # does, which is how a getattr-based call site passed here but failed for real users. The child
    # asserts the premise, stubs the provider module, and calls soccer_open_dataset ITSELF.
    code = "\n".join(
        [
            "import dataclasses, sys, types",
            "import kloppy",
            "assert not hasattr(kloppy, 'statsbomb'), 'premise gone: kloppy now attaches providers'",
            "@dataclasses.dataclass",
            "class Meta:",
            "    game_id: object = None",
            "class Dataset:",
            "    metadata = Meta()",
            "stub = types.ModuleType('kloppy.statsbomb')",
            "stub.load_open_data = lambda match_id, **kw: Dataset()",
            "sys.modules['kloppy.statsbomb'] = stub",
            "from sportsdataverse.soccer.soccer_events import soccer_open_dataset",
            "print(soccer_open_dataset('statsbomb', 8658).metadata.game_id)",
        ]
    )
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
    assert out.stdout.strip() == "8658"


def test_snake_case_collisions_preserve_all_event_columns(raw_events: list) -> None:
    events = pl.DataFrame(
        {
            "eventId": [e["id"] for e in raw_events],
            "event_id_2": [e["period"] for e in raw_events],
            "event_id": [e["index"] for e in raw_events],
        }
    )

    class Dataset:
        def to_df(self, *, engine: str) -> pl.DataFrame:
            assert engine == "polars"
            return events

    result = soccer_events_to_frame(Dataset())
    assert result.columns == ["event_id", "event_id_2", "event_id_3"]
    assert result.rows() == events.rows()


def test_event_clocks_restart_with_the_provider_period_in_both_backends(raw_events: list) -> None:
    dataset = _dataset()
    cols = ["event_id", "period_id", "timestamp", "team_id"]
    frame = soccer_events_to_frame(dataset).select(cols)
    pandas = soccer_events_to_frame(dataset, return_as_pandas=True)
    assert frame.equals(pl.from_pandas(pandas[cols]).cast(frame.schema))
    source = {e["id"]: (e["period"], e["timestamp"], str(e["team"]["id"])) for e in raw_events}
    seen = set()
    for eid, period, clock, team in frame.iter_rows():
        if eid in source:
            source_period, timestamp, source_team = source[eid]
            assert (period, team) == (source_period, source_team)
            hh, mm, ss = timestamp.split(":")
            assert clock.total_seconds() == pytest.approx(int(hh) * 3600 + int(mm) * 60 + float(ss), abs=1e-6)
            seen.add(eid)
    assert seen == set(source)

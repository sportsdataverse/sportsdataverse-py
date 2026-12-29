"""Offline tests for the read-through raw JSON store in nba_possessions.

The store is enabled solely by ``SDV_PY_NBA_RAW_JSON_DIR``; these tests
exercise the three behaviors that matter: disabled passthrough, miss ->
fetch + persist -> subsequent hit without network, and corrupt-file refetch.
"""

import gzip
import json
from pathlib import Path

import pytest

from sportsdataverse.errors import RawStoreMissError
from sportsdataverse.nba.nba_possessions import (
    _fetch_pbp,
    _raw_store_path,
    _through_raw_store,
)

PAYLOAD = {"meta": {"code": 200}, "game": {"gameId": "0022300001"}}


def _fetch_ok() -> dict:
    return dict(PAYLOAD)


def _fetch_boom() -> dict:
    raise AssertionError("network fetch should not have been called")


def test_empty_payload_not_persisted(monkeypatch, tmp_path):
    # A bare {} (transient failure / dataless endpoint) must NOT be cached —
    # caching it would poison the game with a permanent hit that never
    # refetches. It stays retryable: returned to the caller, absent on disk.
    monkeypatch.setenv("SDV_PY_NBA_RAW_JSON_DIR", str(tmp_path))
    calls = {"n": 0}

    def _fetch_empty() -> dict:
        calls["n"] += 1
        return {}

    assert _through_raw_store("gamerotation", "0029600001", _fetch_empty) == {}
    assert not (tmp_path / "gamerotation").exists()
    # Still a miss on the next call -> refetched, not served from a cached {}.
    assert _through_raw_store("gamerotation", "0029600001", _fetch_empty) == {}
    assert calls["n"] == 2


def test_disabled_is_passthrough(monkeypatch, tmp_path):
    monkeypatch.delenv("SDV_PY_NBA_RAW_JSON_DIR", raising=False)
    assert _raw_store_path("playbyplayv3", "0022300001") is None
    assert _through_raw_store("playbyplayv3", "0022300001", _fetch_ok) == PAYLOAD
    assert list(tmp_path.iterdir()) == []


def test_miss_persists_then_hits_without_network(monkeypatch, tmp_path):
    monkeypatch.setenv("SDV_PY_NBA_RAW_JSON_DIR", str(tmp_path))
    out = _through_raw_store("playbyplayv3", "0022300001", _fetch_ok)
    assert out == PAYLOAD
    stored = tmp_path / "playbyplayv3" / "2024" / "0022300001.json"
    assert stored.exists()
    assert json.loads(stored.read_text(encoding="utf-8")) == PAYLOAD
    # Hit path: a fetch that raises proves the network is not touched.
    assert _through_raw_store("playbyplayv3", "0022300001", _fetch_boom) == PAYLOAD


def test_explicit_store_dir_beats_env(monkeypatch, tmp_path):
    env_root = tmp_path / "env_root"
    arg_root = tmp_path / "arg_root"
    monkeypatch.setenv("SDV_PY_NBA_RAW_JSON_DIR", str(env_root))
    out = _through_raw_store("playbyplayv3", "0022300001", _fetch_ok, store_dir=arg_root)
    assert out == PAYLOAD
    assert (arg_root / "playbyplayv3" / "2024" / "0022300001.json").exists()
    assert not env_root.exists()


def test_explicit_empty_store_dir_disables(monkeypatch, tmp_path):
    monkeypatch.setenv("SDV_PY_NBA_RAW_JSON_DIR", str(tmp_path))
    assert _through_raw_store("playbyplayv3", "0022300001", _fetch_ok, store_dir="") == PAYLOAD
    assert not (tmp_path / "playbyplayv3").exists()


def test_mapping_routes_endpoints_independently(monkeypatch, tmp_path):
    monkeypatch.delenv("SDV_PY_NBA_RAW_JSON_DIR", raising=False)
    spec = {
        "playbyplayv3": tmp_path / "pbp_tree",
        "*": tmp_path / "default_tree",
    }
    _through_raw_store("playbyplayv3", "0022300001", _fetch_ok, store_dir=spec)
    _through_raw_store("gamerotation", "0022300001", _fetch_ok, store_dir=spec)
    assert (tmp_path / "pbp_tree" / "playbyplayv3" / "2024" / "0022300001.json").exists()
    assert (tmp_path / "default_tree" / "gamerotation" / "2024" / "0022300001.json").exists()
    # An empty-string mapping entry disables just that endpoint.
    spec_off = {"gamerotation": "", "*": tmp_path / "default_tree"}
    assert _raw_store_path("gamerotation", "0022300001", root=spec_off) is None


def test_per_endpoint_env_beats_generic_env(monkeypatch, tmp_path):
    monkeypatch.setenv("SDV_PY_NBA_RAW_JSON_DIR", str(tmp_path / "generic"))
    monkeypatch.setenv("SDV_PY_NBA_RAW_JSON_DIR_GAMEROTATION", str(tmp_path / "rot_tree"))
    _through_raw_store("gamerotation", "0022300001", _fetch_ok)
    _through_raw_store("playbyplayv3", "0022300001", _fetch_ok)
    assert (tmp_path / "rot_tree" / "gamerotation" / "2024" / "0022300001.json").exists()
    assert (tmp_path / "generic" / "playbyplayv3" / "2024" / "0022300001.json").exists()


def test_explicit_readonly_beats_env(monkeypatch, tmp_path):
    monkeypatch.setenv("SDV_PY_NBA_RAW_JSON_DIR", str(tmp_path))
    monkeypatch.delenv("SDV_PY_NBA_RAW_JSON_READONLY", raising=False)
    # readonly=True with the env var unset: offline, so a miss raises.
    with pytest.raises(RawStoreMissError):
        _through_raw_store("playbyplayv3", "0022300001", _fetch_boom, readonly=True)
    assert not (tmp_path / "playbyplayv3").exists()
    # readonly=False with the env var SET: fetches + writes anyway (arg wins).
    monkeypatch.setenv("SDV_PY_NBA_RAW_JSON_READONLY", "1")
    _through_raw_store("playbyplayv3", "0022300001", _fetch_ok, readonly=False)
    assert (tmp_path / "playbyplayv3" / "2024" / "0022300001.json").exists()


def test_readonly_miss_raises_instead_of_fetching(monkeypatch, tmp_path):
    # Read-only means OFFLINE. Before 0.0.76 it suppressed only the persist, so
    # a miss silently hit the live API and a "reproducible offline build" was
    # partly live. _fetch_boom asserts the network is never reached.
    monkeypatch.setenv("SDV_PY_NBA_RAW_JSON_DIR", str(tmp_path))
    monkeypatch.setenv("SDV_PY_NBA_RAW_JSON_READONLY", "1")
    with pytest.raises(RawStoreMissError) as exc:
        _through_raw_store("gamerotation", "0022300001", _fetch_boom)
    # The message names the endpoint and the key that was absent.
    assert "gamerotation" in str(exc.value)
    assert "0022300001" in str(exc.value)
    assert not (tmp_path / "gamerotation").exists()


def test_readonly_unreadable_file_raises_not_refetches(monkeypatch, tmp_path):
    # A torn file is a miss too — under read-only it must not fall back to the
    # network the way the writable path does.
    monkeypatch.setenv("SDV_PY_NBA_RAW_JSON_DIR", str(tmp_path))
    monkeypatch.setenv("SDV_PY_NBA_RAW_JSON_READONLY", "1")
    stored = tmp_path / "playbyplayv3" / "2024" / "0022300001.json"
    stored.parent.mkdir(parents=True)
    stored.write_text("{torn", encoding="utf-8")
    with pytest.raises(RawStoreMissError):
        _through_raw_store("playbyplayv3", "0022300001", _fetch_boom)
    assert stored.read_text(encoding="utf-8") == "{torn"  # not rewritten


def test_readonly_hit_serves_from_store_without_network(monkeypatch, tmp_path):
    monkeypatch.setenv("SDV_PY_NBA_RAW_JSON_DIR", str(tmp_path))
    monkeypatch.setenv("SDV_PY_NBA_RAW_JSON_READONLY", "1")
    stored = tmp_path / "playbyplayv3" / "2024" / "0022300001.json"
    stored.parent.mkdir(parents=True)
    stored.write_text(json.dumps(PAYLOAD), encoding="utf-8")
    assert _through_raw_store("playbyplayv3", "0022300001", _fetch_boom) == PAYLOAD


def test_writable_miss_still_fetches_and_persists(monkeypatch, tmp_path):
    # The non-read-only path is unchanged: miss -> fetch -> persist.
    monkeypatch.setenv("SDV_PY_NBA_RAW_JSON_DIR", str(tmp_path))
    monkeypatch.delenv("SDV_PY_NBA_RAW_JSON_READONLY", raising=False)
    assert _through_raw_store("playbyplayv3", "0022300001", _fetch_ok) == PAYLOAD
    stored = tmp_path / "playbyplayv3" / "2024" / "0022300001.json"
    assert json.loads(stored.read_text(encoding="utf-8")) == PAYLOAD


def test_corrupt_file_refetches_and_rewrites(monkeypatch, tmp_path):
    monkeypatch.setenv("SDV_PY_NBA_RAW_JSON_DIR", str(tmp_path))
    stored = tmp_path / "playbyplayv3" / "2024" / "0022300001.json"
    stored.parent.mkdir(parents=True)
    stored.write_text("{torn", encoding="utf-8")
    assert _through_raw_store("playbyplayv3", "0022300001", _fetch_ok) == PAYLOAD
    assert json.loads(stored.read_text(encoding="utf-8")) == PAYLOAD


@pytest.mark.parametrize(
    ("game_id", "season"),
    [
        ("0029600001", "1997"),  # NBA 1996-97 -> end year
        ("0022300001", "2024"),  # NBA 2023-24 -> end year
        ("0024600001", "1947"),  # NBA 1946-47 -> end year
        ("1022600071", "2026"),  # WNBA 2026 -> calendar year, no shift
        ("1042400413", "2024"),  # WNBA 2024 playoffs -> calendar year
    ],
)
def test_season_decoding(monkeypatch, tmp_path, game_id, season):
    monkeypatch.setenv("SDV_PY_NBA_RAW_JSON_DIR", str(tmp_path))
    path = _raw_store_path("gamerotation", game_id, "_p2")
    assert path == tmp_path / "gamerotation" / season / f"{game_id}_p2.json"


def test_fetch_pbp_routes_through_store(monkeypatch, tmp_path):
    monkeypatch.setenv("SDV_PY_NBA_RAW_JSON_DIR", str(tmp_path))
    import sportsdataverse.nba.nba_stats as nba_stats

    game_id = "0022500595"
    fixture = Path(__file__).parents[1] / "fixtures" / "nba_lineup_totals" / game_id / "playbyplayv3.json.gz"
    with gzip.open(fixture, "rt", encoding="utf-8") as f:
        payload = json.load(f)
    calls = []

    def replay(**kwargs):
        calls.append(kwargs["game_id"])
        return payload

    monkeypatch.setattr(nba_stats, "nba_stats_playbyplayv3", replay)
    with pytest.raises(RawStoreMissError):
        _fetch_pbp(game_id, raw_store_readonly=True)
    assert calls == []
    assert _fetch_pbp(game_id) == payload
    assert calls == [game_id]
    assert _fetch_pbp(game_id) == payload
    assert _fetch_pbp(game_id, raw_store_readonly=True) == payload
    assert calls == [game_id]


@pytest.mark.parametrize("value", ["0", "false", "FALSE", "no", ""])
def test_readonly_env_off_values_keep_the_store_writable(monkeypatch, tmp_path, value):
    # bool(os.environ.get(...)) read "0" / "false" as ON, so a producer that set
    # the flag off skipped every uncaptured game as a RawStoreMissError.
    monkeypatch.setenv("SDV_PY_NBA_RAW_JSON_DIR", str(tmp_path))
    monkeypatch.setenv("SDV_PY_NBA_RAW_JSON_READONLY", value)
    assert _through_raw_store("playbyplayv3", "0022300001", _fetch_ok) == PAYLOAD
    assert (tmp_path / "playbyplayv3" / "2024" / "0022300001.json").exists()


@pytest.mark.parametrize("value", ["1", "true", " Yes "])
def test_readonly_env_on_values(monkeypatch, tmp_path, value):
    monkeypatch.setenv("SDV_PY_NBA_RAW_JSON_DIR", str(tmp_path))
    monkeypatch.setenv("SDV_PY_NBA_RAW_JSON_READONLY", value)
    with pytest.raises(RawStoreMissError):
        _through_raw_store("playbyplayv3", "0022300001", _fetch_boom)


@pytest.mark.parametrize("store_dir", [None, ""])
def test_readonly_without_a_store_root_raises_instead_of_fetching(monkeypatch, store_dir):
    # Read-only means offline. With no store root there is nothing to read, and
    # falling through to fetch() made an "offline" build silently live.
    monkeypatch.delenv("SDV_PY_NBA_RAW_JSON_DIR", raising=False)
    monkeypatch.delenv("SDV_PY_NBA_RAW_JSON_DIR_PLAYBYPLAYV3", raising=False)
    with pytest.raises(RawStoreMissError) as exc:
        _through_raw_store("playbyplayv3", "0022300001", _fetch_boom, store_dir=store_dir, readonly=True)
    assert "playbyplayv3" in str(exc.value) and "0022300001" in str(exc.value)


def test_unpadded_game_id_lands_in_its_season_folder(monkeypatch, tmp_path):
    # "22300001" used to decode digits 4-5 as "00" and land under 2001/, so a
    # read-only run looking for 0022300001 under 2024/ missed it.
    monkeypatch.setenv("SDV_PY_NBA_RAW_JSON_DIR", str(tmp_path))
    monkeypatch.delenv("SDV_PY_NBA_RAW_JSON_READONLY", raising=False)
    _through_raw_store("playbyplayv3", "22300001", _fetch_ok)
    assert (tmp_path / "playbyplayv3" / "2024" / "0022300001.json").exists()
    assert _through_raw_store("playbyplayv3", "0022300001", _fetch_boom, readonly=True) == PAYLOAD


@pytest.mark.parametrize("empty_period", [None, 3])
def test_period_box_with_an_empty_period_is_not_persisted(monkeypatch, tmp_path, empty_period):
    # Every (or any) period throttled to {} used to build {"1": {}, ...}: truthy,
    # so it was written and every later run read it as a hit.
    import sportsdataverse.nba.nba_stats as ns
    from sportsdataverse.nba.nba_possessions import _fetch_box_periods

    monkeypatch.delenv("SDV_PY_NBA_RAW_JSON_READONLY", raising=False)
    calls = []

    def fake_box(**kwargs):
        calls.append(kwargs)
        n = len(calls)
        return {} if empty_period is None or n == empty_period else {"boxScoreTraditional": {"n": n}}

    monkeypatch.setattr(ns, "nba_stats_boxscoretraditionalv3", fake_box)
    assert _fetch_box_periods("0022300001", 4, raw_store_dir=str(tmp_path)) == {}
    assert not (tmp_path / "boxscoretraditionalv3_period").exists()
    assert len(calls) == (empty_period or 1)  # stops at the first empty period
    # still a miss next time: refetched, not served from a poisoned file
    n_first = len(calls)
    _fetch_box_periods("0022300001", 4, raw_store_dir=str(tmp_path))
    assert len(calls) > n_first

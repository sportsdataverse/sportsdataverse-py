"""``play_id`` on the ESPN play-by-play loaders: an Int64 copy of the play ``id``, right after it.

The published releases do not ship ``play_id``, so ``load_<lg>_pbp`` derives it per season. Each
"published season" here is built from a committed ESPN capture (``tests/fixtures/espn/basketball_pbp``,
``tests/cfb/fixtures``; provenance in their READMEs) run through the sdv-py builder, with ``play_id``
dropped, and served in place of the release download. Nothing touches the network.
"""

from __future__ import annotations

import copy
import gzip
import importlib
import json
import warnings
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse._codegen_runtime import _with_play_id
from sportsdataverse._returns_schemas import SCHEMAS

ROOT = Path(__file__).parent
BB = ROOT / "fixtures" / "espn" / "basketball_pbp"
GAMES = {"nba": 401766458, "wnba": 250603003, "mbb": 401830342, "wbb": 401364640}
LOADERS = ["load_nba_pbp", "load_wnba_pbp", "load_mbb_pbp", "load_wbb_pbp", "load_cfb_pbp", "load_cfb_model_pbp"]
#: columns the cfb loaders' season-type hook adds from load_cfb_schedule (tests/cfb/test_cfb_season_type.py)
_SEASON_TYPE = ("season_type", "season_type_id", "is_postseason")


class _Resp:
    def __init__(self, payload: dict) -> None:
        self._payload = payload

    def json(self) -> dict:
        return copy.deepcopy(self._payload)


def _basketball(monkeypatch: pytest.MonkeyPatch, lg: str) -> pl.DataFrame:
    with gzip.open(BB / f"{lg}_{GAMES[lg]}.json.gz", "rt", encoding="utf-8") as f:
        payload = json.load(f)
    mod = importlib.import_module(f"sportsdataverse.{lg}.{lg}_pbp")
    monkeypatch.setattr(mod, "download", lambda url, **kwargs: _Resp(payload))
    return getattr(mod, f"espn_{lg}_pbp")(game_id=GAMES[lg])


@pytest.fixture(scope="module")
def cfb_plays() -> pl.DataFrame:
    from sportsdataverse.cfb.cfb_pbp import CFBPlayProcess

    summary = json.loads((ROOT / "cfb" / "fixtures" / "summary_401628455.json").read_text(encoding="utf-8"))
    proc = CFBPlayProcess(gameId=401628455, join_participants=False)
    proc.espn_cfb_pbp(summary=summary)
    with warnings.catch_warnings():  # the capture's default odds (asserted in test_cfb_pbp_offline.py)
        warnings.simplefilter("ignore")
        proc.run_processing_pipeline(fourth_down_probs=False, two_pt_probs=False)
    return proc.plays_frame


def _published_season(fn: str, monkeypatch: pytest.MonkeyPatch, cfb_plays: pl.DataFrame) -> pl.DataFrame:
    """One season as the release ships it: the builder's frame without ``play_id``."""
    if fn == "load_cfb_pbp":  # the cfb releases ship game_id as Int64 (the builder emits Int32)
        frame = cfb_plays.with_columns(pl.col("game_id").cast(pl.Int64))
    elif fn == "load_cfb_model_pbp":  # the model release ships id as a String
        frame = cfb_plays.select(pl.col("game_id").cast(pl.Int64), "season", pl.col("id").cast(pl.String), "wp_before")
    else:
        frame = _basketball(monkeypatch, fn.split("_")[1])
    return frame.drop("play_id", strict=False)


def _load(fn: str, monkeypatch: pytest.MonkeyPatch, seasons: dict[int, pl.DataFrame]) -> pl.DataFrame:
    league = "cfb" if fn.startswith("load_cfb") else fn.split("_")[1]
    mod = importlib.import_module(f"sportsdataverse.{league}.{league}_loaders")
    monkeypatch.setattr(mod, "_read_release_parquet", lambda url: seasons[int(url.rsplit("_", 1)[1][:4])])
    if league == "cfb":  # the season-type hook's schedule read: none, so it falls back to what the frame carries
        import sportsdataverse.cfb._season_type as st

        empty = {"game_id": pl.Int64, "season_type": pl.String, "season_type_id": pl.Int64, "notes": pl.String}
        monkeypatch.setattr(st, "load_cfb_schedule", lambda s: pl.DataFrame(schema=empty))
    return getattr(mod, fn)(sorted(seasons))


@pytest.mark.parametrize("fn", LOADERS)
def test_loader_derives_play_id_from_id(fn: str, monkeypatch: pytest.MonkeyPatch, cfb_plays: pl.DataFrame) -> None:
    season = _published_season(fn, monkeypatch, cfb_plays)
    assert "play_id" not in season.columns and season.height > 0
    df = _load(fn, monkeypatch, {2025: season})
    assert df.schema["play_id"] == pl.Int64
    assert df.columns.index("play_id") == df.columns.index("id") + 1
    assert df["play_id"].to_list() == season["id"].cast(pl.Int64).to_list()
    added = [c for c in _SEASON_TYPE if c in df.columns and c not in season.columns]
    assert df.drop("play_id", *added).equals(season)  # nothing else changes, id keeps its dtype
    assert SCHEMAS[f"loader_schemas:{fn}"]["play_id"] == pl.Int64


@pytest.mark.parametrize("fn", ["load_nba_pbp", "load_cfb_pbp"])
def test_a_season_that_ships_play_id_keeps_it(fn: str, monkeypatch: pytest.MonkeyPatch, cfb_plays) -> None:
    old = _published_season(fn, monkeypatch, cfb_plays)
    # a later release that ships its own play_id (here deliberately not the id) is never redefined
    new = _with_play_id(old).with_columns(pl.col("game_play_number").cast(pl.Int64).alias("play_id"))
    df = _load(fn, monkeypatch, {2024: old, 2025: new})
    assert df.height == old.height + new.height
    assert df["play_id"].to_list() == old["id"].cast(pl.Int64).to_list() + new["play_id"].to_list()


@pytest.mark.parametrize("fn", LOADERS)
def test_no_published_season_is_the_documented_schema(fn: str, monkeypatch: pytest.MonkeyPatch) -> None:
    league = "cfb" if fn.startswith("load_cfb") else fn.split("_")[1]
    mod = importlib.import_module(f"sportsdataverse.{league}.{league}_loaders")
    monkeypatch.setattr(mod, "_read_release_parquet", lambda url: None)
    with pytest.warns(UserWarning, match="no data"):
        df = getattr(mod, fn)(2025)
    assert df.height == 0 and df.schema["play_id"] == pl.Int64
    assert df.columns.index("play_id") == df.columns.index("id") + 1


def test_with_play_id_leaves_an_existing_play_id_and_a_frame_without_id_alone() -> None:
    nflverse_like = pl.DataFrame({"id": ["00-0033873"], "play_id": [41.0]})
    assert _with_play_id(nflverse_like).equals(nflverse_like)
    no_id = pl.DataFrame({"event_id": [1]})
    assert _with_play_id(no_id).equals(no_id)
    with pytest.raises(pl.exceptions.InvalidOperationError):
        _with_play_id(pl.DataFrame({"id": ["not-a-number"]}))

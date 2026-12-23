"""The in-game WP fits read a season's plays in the corrected play order (``order_index``).

Real stored finals from ``tests/fixtures/espn/basketball_pbp/final/`` (provenance in that directory's README),
built the way the releases are (``order_repairs=True``). ESPN lists some baskets of these games late, so in its
array order (``game_play_number``) a team's score drops on the next row: 6 times in the NBA final, once in each
college one. In ``order_index`` order no score drops. ``_load_pbp`` of both fitting scripts used to sort by
``game_play_number``; the holdout metrics and the model cards read plays through it too. The WNBA fit is the
NBA script's.
"""

from __future__ import annotations

import gzip
import importlib
import json
from pathlib import Path
from typing import Any

import polars as pl
import pytest

pytest.importorskip("xgboost")
pytest.importorskip("scipy")

ROOT = Path(__file__).resolve().parents[2]
FINAL = ROOT / "tests" / "fixtures" / "espn" / "basketball_pbp" / "final"
SCORES = ("home_score", "away_score")
# (fixture, fitting script's package, its league argument, score drops in array order)
GAMES = [
    ("nba_final_400578477", "nba_prediction", "00", 6),
    ("mbb_final_401574445", "mbb_prediction", "mbb", 1),
    ("wbb_final_401582323", "mbb_prediction", "wbb", 1),
]


def _final(name: str) -> pl.DataFrame:
    lg = name.split("_")[0]
    with gzip.open(FINAL / f"{name}.json.gz", "rt", encoding="utf-8") as f:
        raw = json.load(f)
    module = importlib.import_module(f"sportsdataverse.{lg}.{lg}_play_by_play")
    return getattr(module, f"helper_{lg}_play_by_play")(raw, order_repairs=True)


def _load(monkeypatch: pytest.MonkeyPatch, name: str, package: str, league: str, pbp: pl.DataFrame) -> pl.DataFrame:
    """The fitting script's ``_load_pbp`` with the release loader returning ``pbp``."""
    lg = name.split("_")[0]
    fit: Any = importlib.import_module(f"tools.models.{package}.train_in_game_wp")
    loaders = importlib.import_module(f"sportsdataverse.{lg}.{lg}_loaders")
    monkeypatch.setattr(loaders, f"load_{lg}_pbp", lambda seasons: pbp)
    if package == "mbb_prediction":  # the schedule only supplies neutral_site
        schedule = pbp.select("game_id", pl.lit(False).alias("neutral_site")).unique()
        monkeypatch.setattr(fit, "_schedule", lambda lg, season: schedule)
    return fit._load_pbp(league, int(pbp["season"][0]))


def _drops(pbp: pl.DataFrame) -> int:
    return sum(int((pbp[c].forward_fill().diff() < 0).sum()) for c in SCORES)


@pytest.mark.parametrize(("name", "package", "league", "array_drops"), GAMES)
def test_plays_are_loaded_in_the_corrected_order(
    monkeypatch: pytest.MonkeyPatch, name: str, package: str, league: str, array_drops: int
) -> None:
    final = _final(name)
    assert _drops(final.sort("game_play_number")) == array_drops  # not vacuous: the array order is wrong here

    # rows arrive shuffled, so the order asserted below is the script's own
    got = _load(monkeypatch, name, package, league, final.sample(fraction=1.0, shuffle=True, seed=1))
    assert _drops(got) == 0
    assert got["order_index"].to_list() == final["order_index"].sort().to_list()


@pytest.mark.parametrize(("name", "package", "league", "array_drops"), GAMES)
def test_a_release_without_order_index_keeps_the_array_order(
    monkeypatch: pytest.MonkeyPatch, name: str, package: str, league: str, array_drops: int
) -> None:
    got = _load(monkeypatch, name, package, league, _final(name).drop("order_index"))
    assert got["game_play_number"].is_sorted()
    assert _drops(got) == array_drops

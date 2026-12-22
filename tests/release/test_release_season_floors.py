"""Every season loader's ``min_season`` is the first season its release publishes.

A generated loader raises ``SeasonNotFoundError`` below ``min_season``, so a floor that is too late hides published
seasons, and one that is too early documents seasons that do not exist. Offline, the floors are checked against the
real listing in ``tests/fixtures/release_season_floors/`` (its README has the provenance). The live twin
(``SDV_PY_LIVE_TESTS=1``) lists the releases again, which is what catches a producer backfill.
"""

from __future__ import annotations

import json
import os
import re
from pathlib import Path

import pytest
import requests
import yaml

from sportsdataverse.cfb import cfb_loaders
from sportsdataverse.errors import SeasonNotFoundError
from tests.conftest import skip_if_no_live

_ROOT = Path(__file__).resolve().parents[2]
_FIXTURE = _ROOT / "tests" / "fixtures" / "release_season_floors" / "release_assets.json"
_LOADERS = yaml.safe_load(
    (_ROOT / "tools" / "codegen" / "endpoints" / "releases.yaml").read_text(encoding="utf-8"),
)["loaders"]
_SEASON = re.compile(r"\{season(?:\s*\+\s*(\d+))?\}")

# One loader over 12 datasets whose floors differ (2009-2016): min_season is the earliest dataset's, and the
# per-dataset floors live in nfl_loaders._NFL_NGS_DATASETS.
_PER_DATASET = {"load_nfl_ngs"}
# Hand-written loaders that share one code floor (nfl_loaders._NFL_ESPN_FOOTBALL_FLOOR) and raise NoDataError for a
# season these datasets lack; tests/nfl/test_nfl_usage_tendencies_loaders.py pins their min_season to that floor.
_SHARED_FLOOR = {
    "load_nfl_usage_position_groups",
    "load_nfl_usage_tackles",
    "load_nfl_usage_position_group_tackles",
    "load_nfl_usage_st_blocks",
}


def _first_seasons(assets: dict[str, list[str]]) -> dict[str, int]:
    """First published season (as the loader's argument) of every season loader whose tag is listed."""
    first: dict[str, int] = {}
    for loader in _LOADERS:
        tag, _, name = loader["url"].partition("/")
        token = _SEASON.search(name)
        if loader.get("base", "sdv_releases") != "sdv_releases" or token is None or tag not in assets:
            continue
        # {season} becomes the captured year; any other token (a dataset, a season type) matches anything
        parts = (re.sub(r"\\\{[^}]*\\\}", "[^/]+", re.escape(p)) for p in _SEASON.split(name)[::2])
        pattern = re.compile(r"(\d{4})".join(parts))
        years = [int(m[1]) for asset in assets[tag] if (m := pattern.fullmatch(asset))]
        if years:
            first[loader["fn"]] = min(years) - int(token[1] or 0)
    return first


def _wrong_floors(assets: dict[str, list[str]]) -> dict[str, tuple[int | None, int]]:
    """``{loader: (min_season, first published season)}`` where the two differ."""
    floors = {loader["fn"]: loader.get("min_season") for loader in _LOADERS}
    return {
        fn: (floors[fn], first)
        for fn, first in _first_seasons(assets).items()
        if floors[fn] != first and fn not in _PER_DATASET | _SHARED_FLOOR
    }


def test_floors_match_the_published_seasons() -> None:
    assets = json.loads(_FIXTURE.read_text(encoding="utf-8"))
    assert len(_first_seasons(assets)) >= 379  # observed 2026-12-22: a parse that matches nothing must not pass
    assert _wrong_floors(assets) == {}


def test_a_wrong_floor_is_reported() -> None:
    # 2004 is the first published team-talent season; 1994 files are the 1993 START season of the nba.com box
    assets = {
        "cfb_team_talent": ["cfb_team_talent_2003.parquet"],
        "nba_stats_team_boxscores": ["team_boxscores_1995.parquet"],
    }
    assert _wrong_floors(assets) == {
        "load_cfb_team_talent": (2004, 2003),
        "load_nba_stats_team_boxscores": (1993, 1994),
    }


def test_generated_loader_enforces_the_floor() -> None:
    with pytest.raises(SeasonNotFoundError):
        cfb_loaders.load_cfb_team_talent(2003)


@skip_if_no_live
def test_floors_match_the_live_releases() -> None:
    token = os.environ.get("GH_TOKEN") or os.environ.get("GITHUB_TOKEN")
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    url = "https://api.github.com/repos/sportsdataverse/sportsdataverse-data/releases"
    assets: dict[str, list[str]] = {}
    for page in range(1, 21):
        response = requests.get(url, params={"per_page": 100, "page": page}, headers=headers, timeout=60)
        response.raise_for_status()
        releases = response.json()
        for release in releases:
            assets[release["tag_name"]] = [asset["name"] for asset in release["assets"]]
        if len(releases) < 100:
            break
    assert len(_first_seasons(assets)) >= 379
    assert _wrong_floors(assets) == {}

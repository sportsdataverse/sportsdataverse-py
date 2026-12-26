"""Check all finished seasons cheaply in the nightly live suite, before any expensive refit."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
from pathlib import Path

import pytest
import requests

from tests.conftest import skip_if_no_live
from tools.verified_nba_release import alignment

_API = "https://api.github.com/repos/sportsdataverse/sportsdataverse-data/releases"
_CARD = "nba_player_impact_card.json"
_TAGS = {
    "possessions": "nba_stats_possessions",
    "schedule": "nba_stats_schedules",
    "player_impact": "nba_player_impact",
}
# These two exact inputs failed the producer's coverage gate, so the prior impact is still
# published WITHOUT a stamp. Never treat it as aligned. Recheck on any change to the three
# files or the card entry. See hoopR-nba-stats-data@64b0af55 nba_stats/player_impact/blocked_seasons.json.
# The impact hashes are the 2026-12-26 republish of every season (hoopR-nba-stats-data#106: war counted each possession
# twice). Against the files pinned before it, war is half and the other 81 columns are identical, so the fit is the same.
_REFUSED = {
    1997: {
        "possessions": "66e7fd4c4b31ba39eed69e0615352976ffb3906ae3a0e1db6571e39baf12c03e",
        "schedule": "35bf861191e926a158357088f75972148b1ba2af9aa1aa04b4464bf9082ed6e9",
        "player_impact": "2a6c56ebe4e63b0ee32f23d66579a39d85299dd1815473bce788cb35c8c7263d",
    },
    2004: {
        "possessions": "594f1feb7d0f32458086c34e87dfa20bf8e6af9600f515670349a12bf52af0e0",
        "schedule": "ec53b3996075f12d69c3b34cc80af027b6fdb6fe8ddc74ddf993c8b92cf567bf",
        "player_impact": "32d4fbaf569cad76e1621b4d4a2a9d460d8f1fd71282cb5b75e8d644a839c534",
    },
}


def _check(card: dict, year: int, digests: dict[str, str]) -> str:
    assert card["dataset"] == "nba_player_impact" and not card.get("local_rehearsal")
    (entry,) = [s for s in card["seasons"] if s["season"] == year]
    if year in _REFUSED and "alignment" not in entry:
        assert digests == _REFUSED[year], f"{year}: refused release changed without a verified refit"
        return "refused"
    stamp = alignment(card, year)
    assert stamp["fit_source"] == "release"
    assert stamp["parity"]["differing_counts"] == 0
    for key in ("missing_games", "incomplete_games", "unscheduled_games", "later_games"):
        assert stamp[key] == []
    for name in _TAGS:
        asset = f"nba_{name}_{year}.parquet"
        assert len(digests[name]) == 64 and digests[name] == stamp["sha256"][asset], asset
    return "aligned"


def test_historical_hash_check_detects_a_changed_release() -> None:
    capture = Path(__file__).parents[1] / "fixtures" / "nba_stamp"
    card = json.loads((capture / _CARD).read_bytes())
    digests = {k: hashlib.sha256((capture / f"nba_{k}_2027.parquet").read_bytes()).hexdigest() for k in _TAGS}
    assert _check(card, 2027, digests) == "aligned"
    with pytest.raises(AssertionError, match="nba_possessions_2027.parquet"):
        _check(card, 2027, {**digests, "possessions": _REFUSED[2004]["possessions"]})


@skip_if_no_live
def test_finished_season_release_alignment() -> None:
    assets = {}
    for name, tag in _TAGS.items():
        response = requests.get(f"{_API}/tags/{tag}", timeout=30)
        response.raise_for_status()
        assets[name] = {a["name"]: a for a in response.json()["assets"]}
    meta = assets["player_impact"][_CARD]
    response = requests.get(f"{_API}/assets/{meta['id']}", headers={"Accept": "application/octet-stream"}, timeout=60)
    response.raise_for_status()
    assert meta["digest"] == "sha256:" + hashlib.sha256(response.content).hexdigest()
    card = response.json()
    # Same end-year convention and July 12 nightly cutoff as the producer's refit_check.
    today = dt.datetime.now(dt.timezone.utc).date()
    last = today.year if (today.month, today.day) > (7, 12) else today.year - 1
    failures = {}
    for year in range(1997, last + 1):
        try:
            digests = {k: assets[k][f"nba_{k}_{year}.parquet"]["digest"].removeprefix("sha256:") for k in _TAGS}
            print(year, _check(card, year, digests))
        except (AssertionError, KeyError, ValueError) as exc:
            failures[year] = str(exc)
    assert not failures, failures

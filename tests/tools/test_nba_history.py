"""Check all finished seasons cheaply in the nightly live suite, before any expensive refit."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
from pathlib import Path

import polars as pl
import pytest
import requests

from tests.conftest import skip_if_no_live
from tools.verified_nba_release import alignment

_API = "https://api.github.com/repos/sportsdataverse/sportsdataverse-data/releases"
_CARD = "nba_player_impact_card.json"
_CAPTURE = Path(__file__).parents[1] / "fixtures" / "nba_stamp"
_TAGS = {
    "possessions": "nba_stats_possessions",
    "schedule": "nba_stats_schedules",
    "player_impact": "nba_player_impact",
}
# These two exact inputs failed the producer's coverage gate, so the prior impact is still
# published WITHOUT a stamp. The WAR correction (hoopR-nba-stats-data#106)
# changed the impact bytes but did not refit either season. See the replay below. The possessions are
# the 2026-12-27 rebuild; the refit after it refused both again, for the same incomplete games.
_REFUSED = {
    1997: {
        "possessions": "e60de5f01de65d96cd2895182d659d673f872a1a178e0c9a03957f5f253cc1d2",
        "schedule": "35bf861191e926a158357088f75972148b1ba2af9aa1aa04b4464bf9082ed6e9",
        "player_impact": "2a6c56ebe4e63b0ee32f23d66579a39d85299dd1815473bce788cb35c8c7263d",
    },
    2004: {
        "possessions": "9b5e9931f50077a06e3213a1ed6d95aefa2bb9ac72f36e07ee26b1bd2402772a",
        "schedule": "ec53b3996075f12d69c3b34cc80af027b6fdb6fe8ddc74ddf993c8b92cf567bf",
        "player_impact": "32d4fbaf569cad76e1621b4d4a2a9d460d8f1fd71282cb5b75e8d644a839c534",
    },
}


def _check(card: dict, year: int, digests: dict[str, str]) -> str:
    assert card["dataset"] == "nba_player_impact" and not card.get("local_rehearsal")
    (entry,) = [s for s in card["seasons"] if s["season"] == year]
    if year in _REFUSED and "alignment" not in entry:
        assert digests == _REFUSED[year], f"{year}: refused release changed without a verified refit"
        captured = json.loads((_CAPTURE / _CARD).read_bytes())
        (prior,) = [s for s in captured["seasons"] if s["season"] == year]
        assert entry == prior, f"{year}: refused card entry changed without a verified refit"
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


@pytest.mark.parametrize(
    "year,previous_digest",
    [
        (1997, "725e7d38bbc7b5b65fc8b51bb13df4cc2ef0bcf77d12303bdffca618651a3fc1"),
        (2004, "f9e6958ebc0a2047ec4c3986325f7a686c203f80f1e6c3b5abf5c143998061b8"),
    ],
)
def test_war_correction_preserves_every_other_value_and_the_refusal(year: int, previous_digest: str) -> None:
    name = f"nba_player_impact_{year}.parquet"
    before, after = [(_CAPTURE / "war_repair" / stage / name).read_bytes() for stage in ("before", "after")]
    assert hashlib.sha256(before).hexdigest() == previous_digest
    digest = hashlib.sha256(after).hexdigest()
    keys = ["season", "season_type", "player_id"]
    original, corrected = [pl.read_parquet(data).sort(keys) for data in (before, after)]
    assert original.schema == corrected.schema
    assert original.height == original.select(keys).drop_nulls().n_unique() == 630
    assert original["season"].unique().to_list() == [year]
    assert original.drop("war").equals(corrected.drop("war"))
    assert original["war"].null_count() == 0
    assert (original["war"] / 2).equals(corrected["war"])

    card = json.loads((_CAPTURE / _CARD).read_bytes())
    digests = {**_REFUSED[year], "player_impact": digest}
    assert _check(card, year, digests) == "refused"
    with pytest.raises(ValueError, match="No verified regular-season fit"):
        alignment(card, year)
    for source in _TAGS:
        with pytest.raises(AssertionError, match="refused release changed"):
            _check(card, year, {**digests, source: previous_digest})
    entry = next(s for s in card["seasons"] if s["season"] == year)
    entry.pop("generated_at")
    with pytest.raises(AssertionError, match="refused card entry changed"):
        _check(card, year, digests)


def test_historical_hash_check_detects_a_changed_release() -> None:
    card = json.loads((_CAPTURE / _CARD).read_bytes())
    digests = {k: hashlib.sha256((_CAPTURE / f"nba_{k}_2027.parquet").read_bytes()).hexdigest() for k in _TAGS}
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

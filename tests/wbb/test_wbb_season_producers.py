"""First test reaching `sportsdataverse.wbb.wbb_season_producers` (supp-013).

`helper_wbb_standings` on the raw 2026 standings payload (trimmed to two conferences) must reproduce the
R producer's released `espn_womens_college_basketball_standings` 2026 rows for those conferences.
Fixtures and provenance: `tests/fixtures/season_producers/README.md`. Offline.

Values match row for row; the dtypes do not: the release carries `group_id` as Int32 (the module
docstring promises "Int32 ids" mirroring the R parquets) and the port emits String (EX-1.5-c -> task 5.1).
"""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.wbb.wbb_season_producers import helper_wbb_standings, helper_wbb_team_season_stats

FIX = Path(__file__).resolve().parents[1] / "fixtures" / "season_producers"


@pytest.fixture(scope="module")
def pair() -> tuple[pl.DataFrame, pl.DataFrame]:
    with gzip.open(FIX / "wbb_standings_2026_trimmed.json.gz", "rt", encoding="utf-8") as fh:
        mine = helper_wbb_standings(json.load(fh), season=2026)
    return mine, pl.read_parquet(FIX / "wbb_standings_2026_release.parquet")


def test_helper_wbb_standings_reproduces_the_r_release_values_2026(pair):
    mine, release = pair
    assert mine.columns == release.columns and mine.height == release.height == 1848
    as_text = [pl.col(c).cast(pl.Utf8) for c in mine.columns]
    a = mine.select(as_text).sort(mine.columns, nulls_last=True)
    b = release.select(as_text).sort(mine.columns, nulls_last=True)
    assert a.equals(b)
    print("WBB_STANDINGS_VALUES_OK", mine.height)


@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="EX-1.5-c -> task 5.1: helper_wbb_standings emits group_id String; the R release carries Int32",
)
def test_helper_wbb_standings_matches_the_r_release_dtypes(pair):
    mine, release = pair
    assert mine.schema == release.schema, {
        c: (mine.schema[c], release.schema[c]) for c in mine.columns if mine.schema[c] != release.schema[c]
    }


def test_game_roster_preserves_same_surname_players_and_unused_subs():
    from sportsdataverse.wbb.wbb_game_rosters import helper_wbb_game_rosters

    capture = FIX.parent / "espn/basketball_pbp/eras/wbb_401584565.json.gz"
    payload = json.loads(gzip.decompress(capture.read_bytes()))
    season = payload["header"]["season"]["year"]
    roster = helper_wbb_game_rosters(payload, season=season, game_id=401584565)
    johnsons = roster.filter(pl.col("athlete_display_name").str.ends_with(" Johnson"))
    assert johnsons["athlete_id"].n_unique() == 2
    assert roster["did_not_play"].sum() == 10
    assert roster.height == 26


@pytest.mark.parametrize(("season", "count"), [(2026, 45), (2027, 77)])
def test_team_stat_rows_follow_the_recorded_categories(season: int, count: int) -> None:
    with gzip.open(FIX / f"wbb_team_stats_{season}_52.json.gz", "rt", encoding="utf-8") as file:
        raw = json.load(file)
    categories = raw["results"]["stats"]["categories"]
    stats = helper_wbb_team_season_stats(raw, season=season, team_id="52")
    assert stats.height == count
    assert stats.select("season", "team_id", "team_display_name").unique().rows() == [
        (season, 52, raw["team"]["displayName"])
    ]
    assert stats.select("category", "stat_name", "display_value").rows() == [
        (cat["name"], stat["name"], stat.get("displayValue")) for cat in categories for stat in cat["stats"]
    ]

    # Lose a category and the first numeric value without losing the rest of the feed.
    categories.pop()
    categories[0]["stats"][0].pop("value")
    partial = helper_wbb_team_season_stats(raw, season=season, team_id=52)
    assert partial["value"][0] is None
    assert partial.slice(1).equals(stats.slice(1, partial.height - 1))
    categories.clear()
    assert helper_wbb_team_season_stats(raw, season=season, team_id=52).is_empty()


def test_malformed_siblings_preserve_all_reported_conference_rows(pair):
    with gzip.open(FIX / "wbb_standings_2026_trimmed.json.gz", "rt", encoding="utf-8") as fh:
        payload = json.load(fh)
    entries = payload["children"][0]["standings"]["entries"]
    entries[0]["stats"].insert(0, None)
    entries.insert(1, None)
    payload["children"].insert(0, None)
    assert helper_wbb_standings(payload, season=2026).equals(pair[0])

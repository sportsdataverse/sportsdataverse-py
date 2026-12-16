"""The released CFB team box's ``first_downs`` is graded against ESPN on the play-by-play's own floors.

The passing release is ESPN's committed box itself, every season of it, written as ``adv_team`` files; each
test breaks one thing about it.
"""

from __future__ import annotations

import json
from datetime import date

import polars as pl
import pytest

from sportsdataverse.validation.findings import CheckContext, Severity
from tools.validation.checks import boxscore_parity
from tools.validation.checks import boxscore_parity_team_box as tb

PARTS = ["passing_first_downs", "rushing_first_downs", "penalty_first_downs"]
ORACLE = pl.read_parquet(boxscore_parity.oracle_path("cfb_pbp"))
FLOORS = json.loads(boxscore_parity.floor_path("cfb_pbp").read_text(encoding="utf-8"))


@pytest.fixture
def release(tmp_path, monkeypatch):
    """``release(season, edit)`` rewrites one season's file with ``edit(box)``; None deletes it."""
    monkeypatch.setenv("SDV_VALIDATION_DATA_ROOT", str(tmp_path))
    monkeypatch.setattr(tb, "_today", lambda: date(2026, 12, 16))
    folder = tmp_path / "cfb" / "adv_team" / "parquet"
    folder.mkdir(parents=True)
    total = pl.col("espn_first_downs").fill_null(0)
    for (season,), rows in ORACLE.group_by("season"):
        rows.select(
            "game_id",
            pos_team_id="team_id",
            first_downs=total,
            passing_first_downs=total - 1,
            rushing_first_downs=pl.lit(1),
            penalty_first_downs=pl.lit(0),
        ).write_parquet(folder / f"adv_team_{season}.parquet")

    def edit(season, change):
        path = folder / f"adv_team_{season}.parquet"
        box = pl.read_parquet(path)
        path.unlink()
        if change is not None:
            change(box).write_parquet(path)

    edit.seasons = sorted(ORACLE.get_column("season").unique().to_list())
    return edit


def _run(dataset: str = "cfb_pbp"):
    ctx = CheckContext(domain="cfb", dataset=dataset, schema={})
    return tb.run(dataset, pl.DataFrame(), ctx)


def _faults():
    found = _run()
    assert all(f.severity is Severity.WARN for f in found)
    return [(f.locator["season"], f.locator["metric"]) for f in found]


def test_a_box_that_matches_espn_is_clean_and_other_datasets_are_ignored(release):
    assert _run() == [] and _run("cfb_passing") == []


def test_a_season_under_its_floor_fires(release):
    # touchdowns left out again: one first down short in every team-game
    release(2019, lambda b: b.with_columns(pl.col("first_downs", "passing_first_downs") - 1))
    (f,) = _run()
    assert f.locator["metric"] == "exact_pct" and f.expected == FLOORS["floors"]["first_downs"]["2019"]
    assert f.severity is Severity.WARN and f.actual < 1.0


@pytest.mark.parametrize("part", PARTS)
def test_parts_that_do_not_add_up_fire(release, part):
    release(2019, lambda b: b.with_columns(pl.col(part) + 1))
    assert _faults() == [(2019, "team_box")]


def test_a_null_part_is_not_a_sum_that_adds_up(release):
    release(2019, lambda b: b.with_columns(penalty_first_downs=pl.lit(None, pl.Int64)))
    assert _faults() == [(2019, "team_box")]


def test_lost_games_fire_though_the_rest_still_match(release):
    release(2019, lambda b: b.head(b.height - 20))
    assert _faults() == [(2019, "games_pct")]


@pytest.mark.parametrize(
    "change",
    [None, lambda b: b.clear(), lambda b: b.with_columns(game_id=pl.lit(None, pl.Int64)).unique()],
    ids=["no file", "empty file", "null game ids"],
)
def test_a_season_that_joins_nothing_fires(release, change):
    release(2019, change)
    assert {(2019, "games_pct"), (2019, "exact_pct")} <= set(_faults())


def test_rows_filed_under_another_season_fire(release):
    release(2019, None)
    moved = ORACLE.filter(pl.col("season") == 2019).select("game_id", pos_team_id="team_id")
    release(
        2018, lambda b: pl.concat([b, moved.with_columns(pl.lit(1).alias(c) for c in b.columns[2:]).cast(b.schema)])
    )
    assert (2019, "games_pct") in _faults()


def test_repeated_team_games_fire(release):
    release(2019, lambda b: pl.concat([b, b]))
    assert _faults() == [(2019, "team_box")]


def test_a_release_not_rebuilt_yet_is_info_until_the_deadline(release, monkeypatch):
    for season in release.seasons:
        release(season, lambda b: b.drop("first_downs", *PARTS))
    assert [f.severity for f in _run()] == [Severity.INFO]
    monkeypatch.setattr(tb, "_today", lambda: tb._REBUILD_BY)
    assert [f.severity for f in _run()] == [Severity.WARN]


def test_one_file_without_the_columns_warns(release):
    release(2018, lambda b: b.drop("first_downs"))
    assert _faults() == [(2018, "missing")]


def test_no_team_box_at_all_warns(release):
    for season in release.seasons:
        release(season, None)
    assert [f.severity for f in _run()] == [Severity.WARN]

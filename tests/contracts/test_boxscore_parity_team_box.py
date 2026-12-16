"""The released CFB team box's ``first_downs`` is graded against ESPN on the play-by-play's own floors."""

from __future__ import annotations

import json

import polars as pl
import pytest

from sportsdataverse.validation.findings import CheckContext, Severity
from tools.validation.checks import boxscore_parity
from tools.validation.checks import boxscore_parity_team_box as tb

PARTS = ("passing_first_downs", "rushing_first_downs", "penalty_first_downs")


@pytest.fixture
def root(tmp_path, monkeypatch):
    monkeypatch.setenv("SDV_VALIDATION_DATA_ROOT", str(tmp_path))
    (tmp_path / "cfb" / "adv_team" / "parquet").mkdir(parents=True)
    return tmp_path / "cfb" / "adv_team" / "parquet"


def _espn(season: int) -> pl.DataFrame:
    """The committed ESPN box of one season: real counts, every one of them a match when released as is."""
    oracle = pl.read_parquet(boxscore_parity.oracle_path("cfb_pbp")).filter(pl.col("season") == season)
    return oracle.drop_nulls("espn_first_downs").select(
        "game_id",
        pos_team_id="team_id",
        first_downs="espn_first_downs",
        passing_first_downs=pl.col("espn_first_downs") - 1,
        rushing_first_downs=pl.lit(1),
        penalty_first_downs=pl.lit(0),
    )


def _run(dataset: str = "cfb_pbp"):
    ctx = CheckContext(domain="cfb", dataset=dataset, schema={})
    return tb.run(dataset, pl.DataFrame(), ctx)


def test_a_box_that_matches_espn_is_clean_and_other_datasets_are_ignored(root):
    _espn(2019).write_parquet(root / "adv_team_2019.parquet")
    assert _run() == [] and _run("cfb_passing") == []


def test_a_season_under_its_floor_fires(root):
    # touchdowns left out again: one first down short in every team-game
    box = _espn(2019).with_columns(pl.col("first_downs", "passing_first_downs") - 1)
    box.write_parquet(root / "adv_team_2019.parquet")
    (f,) = _run()
    floor = json.loads(boxscore_parity.floor_path("cfb_pbp").read_text(encoding="utf-8"))["floors"]["first_downs"]
    assert f.severity is Severity.WARN and f.actual == 0.0 and f.expected == floor["2019"]


@pytest.mark.parametrize("part", PARTS)
def test_parts_that_do_not_add_up_fire(root, part):
    _espn(2019).with_columns(pl.col(part) + 1).write_parquet(root / "adv_team_2019.parquet")
    (f,) = _run()
    assert f.severity is Severity.WARN and "sum of its parts" in f.message


def test_a_null_part_is_not_a_sum_that_adds_up(root):
    box = _espn(2019).with_columns(penalty_first_downs=pl.lit(None, pl.Int64))
    box.write_parquet(root / "adv_team_2019.parquet")
    assert ["sum of its parts" in f.message for f in _run()] == [True]


def test_a_box_that_joins_no_espn_game_is_not_a_clean_run(root):
    _espn(2019).with_columns(pl.col("game_id") * 10).write_parquet(root / "adv_team_2019.parquet")
    (f,) = _run()
    assert f.severity is Severity.WARN and "joined none" in f.message


def test_a_release_not_rebuilt_yet_is_info_and_half_rebuilt_is_a_warning(root):
    old = _espn(2018).drop("first_downs", *PARTS)
    old.write_parquet(root / "adv_team_2018.parquet")
    assert [f.severity for f in _run()] == [Severity.INFO]
    _espn(2019).write_parquet(root / "adv_team_2019.parquet")
    assert [(f.severity, f.locator["season"]) for f in _run()] == [(Severity.WARN, 2018)]


def test_no_team_box_at_all_warns(root):
    assert [f.severity for f in _run()] == [Severity.WARN]

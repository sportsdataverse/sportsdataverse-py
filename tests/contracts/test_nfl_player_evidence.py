"""Incomplete ESPN NFL credits from the published 2026 loader and box-audit captures."""

import json
from pathlib import Path

import polars as pl
import pytest

from tools.validation import box_audit, box_report
from tools.validation.checks import boxscore_parity_sources as src

HERE = Path(__file__).parent


@pytest.fixture
def plays():
    return pl.read_parquet(HERE.parent / "fixtures/tag_release_loaders/espn_nfl_pbp/play_by_play_2026.parquet")


@pytest.fixture
def lines():
    data = json.loads((HERE / "fixtures/nfl_box_audit.json").read_bytes())
    return pl.DataFrame(data["raw"], schema_overrides={"completions/passingAttempts": pl.String})


def test_recorded_and_missing_completion_yards(plays):
    team, players = src.espn_nfl_box(plays)
    assert team["pass_yards"].item() == team["rec_yards"].item() == 13
    assert players.filter(player_id=4430878)["rec_yards"].item() == 13
    team, players = src.espn_nfl_box(plays.drop("yds_receiving"))
    assert team["pass_yards"].item() is None and team["rec_yards"].item() is None
    assert team["rush_yards"].item() == 13
    passer = players.filter(player_id=3912547).row(0, named=True)
    receiver = players.filter(player_id=4430878).row(0, named=True)
    assert passer["pass_yards"] is None and passer["completions"] == 1
    assert receiver["rec_yards"] is None and receiver["receptions"] == 1
    assert receiver["pass_yards"] == 0


@pytest.mark.parametrize("bad", [None, True, 1.25, float("nan"), float("inf")])
def test_bad_carry_preserves_counts_without_inventing_a_total(plays, bad):
    team, players = src.espn_nfl_box(plays.with_columns(yds_rushed=pl.lit(bad)))
    assert team["carries"].item() == 1 and team["rush_yards"].item() is None
    assert players.filter(player_id=4685512)["rush_yards"].item() is None
    assert team["pass_yards"].item() == 13


def test_one_unknown_gain_invalidates_only_the_affected_sum(plays):
    carry = plays.filter(pl.col("rush")).with_columns(yds_rushed=pl.lit(None, dtype=pl.Int64))
    team, players = src.espn_nfl_box(pl.concat([plays, carry]))
    assert team["carries"].item() == 2 and team["rush_yards"].item() is None
    assert players.filter(player_id=4685512)["rush_yards"].item() is None
    assert team["rec_yards"].item() == 13


@pytest.mark.parametrize("pair", ["1/0", "-1/2", "1/1/1", "1/", "1", "0/2.5"])
def test_partial_passing_pair_cannot_credit_a_single_half(plays, lines, pair):
    source = lines.with_columns(pl.lit(pair).alias("completions/passingAttempts"))
    _, box, _ = box_report._nfl(plays, source, raw=True)["player"]
    row = box.filter(player_id=3044720).row(0, named=True)
    assert row["completions"] is None and row["pass_attempts"] is None
    assert row["_reported_completions"] and row["rush_yards"] == "-2"


def test_missing_receiving_column_preserves_other_evidence(plays, lines):
    data = json.loads((HERE / "fixtures/nfl_box_audit.json").read_bytes())
    _, box, stats = box_report._nfl(plays, lines.drop("receivingYards"), raw=True)["player"]
    row = box.filter(player_id=4696044).row(0, named=True)
    assert row["receptions"] == "1" and row["rec_yards"] is None
    issues = box_audit.audit(pl.DataFrame(data["rebuilt"]), box, stats, player=True, sparse=True)
    missing = issues.filter(kind="unreported_official", stat="rec_yards")
    assert missing["player_id"].to_list() == [4696044]


@pytest.mark.parametrize("bad", [-1, 1.5, False])
def test_bad_receiving_count_cannot_become_a_valid_stat(plays, lines, bad):
    _, box, _ = box_report._nfl(plays, lines.with_columns(receptions=pl.lit(bad)))["player"]
    receiver = box.filter(player_id=4696044).row(0, named=True)
    assert receiver["receptions"] is None and receiver["rec_yards"] == 5


def test_malformed_text_remains_a_strict_grading_failure(plays, lines):
    bad = lines.with_columns(receivingYards=pl.lit("??"))
    _, raw, _ = box_report._nfl(plays, bad, raw=True)["player"]
    assert raw.filter(player_id=4696044)["rec_yards"].item() == "??"
    with pytest.raises(pl.exceptions.InvalidOperationError):
        box_report._nfl(plays, bad)

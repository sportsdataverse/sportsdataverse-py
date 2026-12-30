"""Reconcile CFB evidence through the box, harness and public report."""

from __future__ import annotations

import json

import polars as pl
import pytest

from sportsdataverse.validation import pbp_invariants, thresholds, validate_game
from sportsdataverse.validation.box_reconcile import evaluate_box
from sportsdataverse.validation.findings import CheckContext
from tests.validation.football_captures import load_summary, process_game

GAME = 401856682
PATH = f"cfb/fixtures/summary_{GAME}.json"
PLAY = 40185668214


@pytest.fixture(scope="module")
def college_game():
    proc, game = process_game("cfb", GAME, PATH)
    return proc.plays_frame, game["advBoxScore"]


@pytest.fixture(scope="module")
def missing_id(college_game):
    plays, _ = college_game
    assert plays.filter(pl.col("id") == PLAY)["type.id"].item() == "29"
    return plays.with_columns(pl.when(pl.col("id") == PLAY).then(None).otherwise(pl.col("type.id")).alias("type.id"))


def test_turnover_rows_for_both_sides_are_required_only_in_a_full_box(college_game):
    plays, box = college_game

    def results(data):
        return {r.rule: r for r in evaluate_box(plays, data, "cfb")}

    rule = "box.turnovers_match_flags"
    first, second = box["turnover"]
    assert {first["pos_team"], second["pos_team"]} == {194, 251}
    baseline = results(box)[rule]
    assert (baseline.n_checked, baseline.n_violations) == (6, 0)
    for rows in ([first], [first, first]):
        checks = results({**box, "turnover": rows})
        failures = checks[rule]
        assert (failures.n_checked, failures.n_violations) == (6, 3)
        assert {s["team_id"] for s in failures.samples} == {second["pos_team"]}
        assert {s["column"] for s in failures.samples} == {"Int_pbp", "turnovers_pbp", "fumbles_lost_pbp"}
        assert checks["box.team_ids_in_game"].n_violations == len(rows) - 1
    absent = results({k: v for k, v in box.items() if k != "turnover"})[rule]
    assert (absent.n_checked, absent.n_violations) == (6, 6)
    partial = results({"turnover": [first]})[rule]
    assert (partial.n_checked, partial.n_violations) == (3, 0)


def test_ordered_findings_keep_their_own_evidence(college_game, missing_id):
    _, box = college_game
    ctx = CheckContext(domain="cfb", dataset="pbp", schema={})
    findings = pbp_invariants.run("pbp", missing_id, ctx, summary=load_summary(PATH), box=box)
    evidence = [(f.locator["rule"], f.severity.value) for f in findings]
    assert ("timeouts.timeout_row_not_charged", "error") in evidence
    assert ("clock.monotone_within_period", "warn") in evidence
    assert evidence.index(("type.null_id", "error")) < evidence.index(("type.null_abbreviation", "warn"))
    finding = next(f for f in findings if f.locator["rule"] == "type.null_id")
    record = finding.to_dict()
    assert record["locator"]["n_checked"] == 180 and record["metric"] == 1
    assert [row["id"] for row in record["sample"]] == [PLAY]
    saved = json.loads(json.dumps(record, allow_nan=False))
    record["locator"].clear()
    record["sample"][0].clear()
    assert finding.to_dict() == saved


@pytest.mark.parametrize("source", ["espn", "CBS", " ESPN "])
def test_unknown_season_keeps_cfb_failure_and_normalizes_source(missing_id, source):
    report = validate_game(missing_id.drop("season"), "cfb", source=source)
    assert report.season is None and report.game_id == GAME and report.source == source.strip().lower()
    assert not report.ok and report.counts_by_rule["type.null_id"] == 1
    error = next(f for f in report.errors if f.rule_id == "type.null_id")
    assert error.n_checked == 180 and error.sample_row_ids == [PLAY]


@pytest.mark.parametrize("source", ["", None, "esnp"])
def test_unknown_source_cannot_silently_skip_every_rule(missing_id, source):
    with pytest.raises(ValueError, match="source must be"):
        validate_game(missing_id, "cfb", source=source)


@pytest.mark.parametrize("value", ["NaN", "inf", "-Infinity", "1e999"])
def test_packaged_tolerances_must_remain_finite(value):
    lines = thresholds.PATH.read_text(encoding="utf-8").splitlines()
    index = next(i for i, line in enumerate(lines) if line.strip().startswith("null_rate_warn:"))
    lines[index] = f"  null_rate_warn: {value}"
    with pytest.raises(ValueError, match=rf"line {index + 1}: .*not finite"):
        thresholds.parse("\n".join(lines))

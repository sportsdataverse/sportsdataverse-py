"""Archived v3 actions for the historical six-label correction, with targeted corruptions."""

import hashlib
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nba.nba_v3_descriptors import add_v3_descriptors
from tools.validation.basketball_turnovers import audit, main

_CAPTURE = Path(__file__).parents[1] / "fixtures/nba_engine/legacy_turnovers.csv"
_LABEL = "turnover_type_std"


def _captures(root: Path, league: str = "nba") -> tuple[Path, Path]:
    rows = pl.read_csv(_CAPTURE, schema_overrides={"game_id": pl.String})
    prefix = "00203" if league == "nba" else "10204"
    source, staged = root / "published.parquet", root / "staged.parquet"
    current = add_v3_descriptors(rows.filter(pl.col("game_id").str.starts_with(prefix)))
    # Replay the prior unspecified labels on the observed historical subtypes.
    old = pl.col("sub_type").is_in(
        ["Stolen Pass Turnover", "Double Personal Turnover", "Swinging Elbows Turnover", "Punched Ball Turnover"]
    )
    current.with_columns(pl.when(old).then(pl.lit("unspecified")).otherwise(_LABEL).alias(_LABEL)).write_parquet(source)
    current.write_parquet(staged)
    return source, staged


@pytest.mark.parametrize(("league", "n"), [("nba", 4), ("wnba", 3)])
def test_keyed_changes_and_paired_receipts(tmp_path, league, n):
    source, staged = _captures(tmp_path, league)
    before = audit(source, league, 2004)
    assert before["source_sha256"] == hashlib.sha256(source.read_bytes()).hexdigest()
    assert before["candidate_sha256"] is None
    assert before["remaining"] == before["historical"] == len(before["events"]) == n
    assert before["by_label"]["stolen_pass"] == 1
    assert before["other_differences"] == 0
    if league == "nba":
        first = before["events"][0]
        assert (first["game_id"], first["action_number"], first["order_index"]) == ("0020300015", 83, 87)
    after = audit(source, league, 2004, staged)
    assert after["candidate_sha256"] == hashlib.sha256(staged.read_bytes()).hexdigest()
    assert after["historical"] == n and after["remaining"] == 0
    assert not audit(staged, league, 2004)["events"]


def test_partial_evidence_cannot_shrink_the_turnover_denominator(tmp_path):
    source, _ = _captures(tmp_path)
    rows = pl.read_parquet(source)
    for league, season in (("wnba", 2004), ("nba", 2003)):
        with pytest.raises(ValueError, match="league or season"):
            audit(source, league, season)
    for broken in (
        pl.concat([rows, rows.head(1)]),
        rows.with_columns(action_number=pl.lit(None, dtype=pl.Int64)),
        rows.with_columns(is_turnover=pl.col("action_number") != 83),
        rows.with_columns(season=2003),
        rows.drop("sub_type"),
    ):
        broken.write_parquet(source)
        with pytest.raises(ValueError):
            audit(source, "nba", 2004)


def test_partial_repair_and_new_errors_cannot_offset_each_other(tmp_path):
    source, staged = _captures(tmp_path)
    rows = pl.read_parquet(staged)
    changed = pl.col("action_number").is_in([83, 123])
    label = pl.when(changed).then(pl.lit("unspecified")).otherwise(_LABEL)
    rows.with_columns(label.alias(_LABEL)).write_parquet(staged)
    report = audit(source, "nba", 2004, staged)
    assert report["historical"] == 4
    assert report["other_differences"] == 1
    assert {r["action_number"] for r in report["events"] if r["remaining"]} == {83, 123}
    # The unrelated illegal screen does not become part of the historical correction.
    assert audit(staged, "nba", 2004)["other_differences"] == 1


def test_cli_detects_non_label_mutation_or_missing_rows(tmp_path, monkeypatch, capsys):
    source, staged = _captures(tmp_path, "wnba")
    args = ["audit", "wnba", "2004", str(source)]
    monkeypatch.setattr("sys.argv", args)
    assert main() == 1
    assert json.loads(capsys.readouterr().out)["remaining"] == 3
    args.extend(["--candidate", str(staged)])
    assert main() == 0
    assert json.loads(capsys.readouterr().out)["remaining"] == 0
    rows = pl.read_parquet(staged)
    for broken in (
        rows.reverse(),
        rows.head(rows.height - 1),
        rows.with_columns(is_live_ball_turnover=~pl.col("is_live_ball_turnover")),
        rows.with_columns(pl.col(_LABEL).fill_null("unspecified")),
    ):
        broken.write_parquet(staged)
        with pytest.raises(SystemExit) as stopped:
            main()
        assert stopped.value.code == 2
        assert not capsys.readouterr().out


def test_missing_action_cannot_silently_drop_a_turnover(tmp_path):
    source, _ = _captures(tmp_path)
    rows = pl.read_parquet(source)
    keep = pl.col("action_number") != 83
    rows.with_columns(
        action_type=pl.when(keep).then("action_type"),
        is_turnover=pl.col("is_turnover") & keep,
        turnover_type_std=pl.when(keep).then(_LABEL),
    ).write_parquet(source)
    with pytest.raises(ValueError, match="missing action type"):
        audit(source, "nba", 2004)

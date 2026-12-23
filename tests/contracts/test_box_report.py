"""The weekly report-only box-score check."""

from __future__ import annotations

import json
from pathlib import Path

import polars as pl
import pytest

from tools.validation import box_report


def _box(rows: list[tuple[int, int, int]]) -> pl.DataFrame:
    return pl.DataFrame(rows, schema=["game_id", "team_id", "goals"], orient="row")


def test_grade_leaves_out_games_that_have_no_plays_yet() -> None:
    ours = _box([(1, 10, 3), (1, 11, 2)])
    official = _box([(1, 10, 3), (1, 11, 1), (2, 10, 5), (2, 11, 4)])
    got = box_report.grade({"team": (ours, official, ["goals"])})["team"]
    assert (got["games"], got["games_without_plays"], got["exact_pct"]) == (1, 1, 50.0)


def test_grade_says_so_when_no_game_is_on_both_sides() -> None:
    got = box_report.grade({"team": (_box([(1, 10, 3)]), _box([(2, 10, 3)]), ["goals"])})
    assert got == {"team": {"error": "no game is on both sides"}}


def test_newest_season_is_one_every_release_has() -> None:
    plays = ["play_by_play_2026.parquet", "play_by_play_2027.parquet", "play_by_play_2027.csv.gz"]
    assert box_report.newest_season([plays, ["team_box_2026.parquet", "manifest.json"]]) == (
        2026,
        ["play_by_play_2026.parquet", "team_box_2026.parquet"],
    )
    with pytest.raises(FileNotFoundError):
        box_report.newest_season([plays, ["team_box_2025.parquet"]])


def test_a_source_that_fails_is_a_row_and_the_run_still_passes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    good = {"team": (_box([(1, 10, 3)]), _box([(1, 10, 3)]), ["goals"])}

    def load(tags: list[str], folder: Path) -> tuple[int, list[pl.DataFrame]]:
        if tags == ["gone"]:
            raise FileNotFoundError("no season is in every release")
        return 2027, []

    monkeypatch.setattr(box_report, "_load", load)
    monkeypatch.setattr(box_report, "SOURCES", {"Gone": (["gone"], lambda: good), "Good": (["good"], lambda: good)})
    assert box_report.main(["--out", str(tmp_path / "r.json")]) == 0
    text = capsys.readouterr().out
    assert "| Gone | | | | not graded: FileNotFoundError: no season is in every release | |" in text
    assert "| Good | 2027 | team | 1 | 100.00% | goals 100.0% |" in text
    assert json.loads((tmp_path / "r.json").read_text("utf-8"))["sources"]["Good"]["season"] == 2027

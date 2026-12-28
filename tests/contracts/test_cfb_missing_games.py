"""NCAA and ESPN game 401628504, Ohio State vs Iowa.

The CSV preserves every 2024 NCAA drive/play key and projects descriptions
to their character counts. JSON holds the two original team box projections,
drive periods, line scores and ESPN schedule final. No generated plays.
"""

import json
from pathlib import Path

import polars as pl
import pytest

from tools.validation.cfb_missing_games import _compare

DATA = Path(__file__).parent / "fixtures" / "football_preflight"


def _capture() -> dict:
    capture = json.loads((DATA / "ncaa_401628504.json").read_bytes())
    capture["tables"]["pbp"] = pl.read_csv(
        DATA / "ncaa_401628504.csv", schema_overrides={"contest_id": pl.String}, infer_schema_length=None
    ).to_dicts()
    return capture


def test_both_sources_and_every_drive_match() -> None:
    capture = _capture()
    capture["tables"]["pbp"].reverse()
    result = _compare(**capture)
    assert result["drives"] == 22 and result["plays"] == 172
    assert not result["flags"] and not result["differences"]


def test_missing_drive_cannot_pass_on_matching_finals() -> None:
    capture = _capture()
    tables = capture["tables"]
    tables["pbp"] = [p for p in tables["pbp"] if p["drive_number"] != 1]
    result = _compare(**capture)
    assert result["missing_drives"] == [1]
    assert {"drive_coverage", "box_totals"} <= set(result["flags"])


def test_duplicate_play_and_missing_total() -> None:
    capture = _capture()
    tables = capture["tables"]
    tables["pbp"].append(tables["pbp"][0])
    assert "play_sequence" in _compare(**capture)["flags"]
    tables["team_stats"].pop()
    with pytest.raises(ValueError, match="NCAA totals"):
        _compare(**capture)


def test_team_mismatch_is_not_a_valid_contest() -> None:
    capture = _capture()
    boxes = capture["espn"]["boxscore"]["teams"]
    boxes[0]["team"], boxes[1]["team"] = boxes[1]["team"], boxes[0]["team"]
    assert "espn_identity" in _compare(**capture)["flags"]


def test_invalid_yardage_components_cannot_cancel_out() -> None:
    capture = _capture()
    totals = {r["stat"]: r for r in capture["tables"]["team_stats"] if r["period"] == "total"}
    gain, loss = (totals[k] for k in ("Rush Yds Gained", "Rush Yds Lost"))
    offset = int(loss["home_value"]) + 1
    for row in (gain, loss):
        row["home_value"] = str(int(row["home_value"]) - offset)
    with pytest.raises(ValueError, match="invalid NCAA totals"):
        _compare(**capture)

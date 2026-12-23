"""Usage regression from ESPN NFL summary 401873139 and the processed final.

December 22, 2026 capture. The fixture projects standing scrimmage rows for
Worthy, DeVito, Hollins and Stevenson from version 0.2.0+d9395a22.16 and
their rushing/receiving lines parsed separately from the ESPN box.
"""

from __future__ import annotations

import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.football._nfl_usage_yards import is_final, is_full_game
from sportsdataverse.football.usage_box import create_usage_box

_SOURCE = json.loads((Path(__file__).parents[1] / "fixtures/nfl_usage_yards_401873139.json").read_text(encoding="utf8"))
_PLAYS = pl.from_dicts(_SOURCE["plays"], infer_schema_length=None)
_LINES = _SOURCE["players"]


def _usage(official: list[dict] | None, league: str = "nfl") -> dict[str, dict]:
    result = create_usage_box(_PLAYS, league=league, official_players=official)
    return {row["player_id"]: row for row in result["player_usage"]}


def test_mixed_foul_aborted_and_lateral_deltas_only() -> None:
    before = _usage(None)
    after = _usage(_LINES)
    assert {
        (player, key): (old, after[player][key])
        for player, stats in before.items()
        for key, old in stats.items()
        if old != after[player][key]
    } == {
        ("4683062", "rush_yards"): (14, 2),
        ("4240391", "rush_yards"): (-1, 2),
        ("2991662", "receiving_yards"): (43, 33),
        ("4569173", "receiving_yards"): (33, 43),
    }
    for line in _LINES:
        stats = after[line["athlete_id"]]
        if line["category"] == "rushing":
            assert stats["rush_yards"] == line["rushingYards"]
            assert stats["rushes"] == line["rushingAttempts"]
        else:
            assert stats["receiving_yards"] == line["receivingYards"]
            assert stats["receptions"] == line["receptions"]
            assert stats["targets"] == line["receivingTargets"]


@pytest.mark.parametrize("field", ["receivingYards", "receivingTargets", "receptions"])
def test_transfer_requires_both_parties(field: str) -> None:
    recipient = next(row for row in _LINES if row["athlete_id"] == "4569173" and row["category"] == "receiving")
    partial = _usage([{**row, field: row[field] + 1} if row is recipient else row for row in _LINES])
    assert partial["2991662"]["receiving_yards"] == 43
    assert partial["4569173"]["receiving_yards"] == 33


def test_missing_duplicate_or_wrong_box_is_not_an_override() -> None:
    original = _usage(None)
    assert _usage([]) == original
    assert _usage(_LINES + _LINES) == original
    assert _usage([{**r, "team_id": 99} for r in _LINES]) == original
    assert _usage([{**r, "rushingYards": 99, "receivingYards": 99} for r in _LINES]) == original
    assert _usage(_LINES, "cfb") == _usage(None, "cfb")


def test_ambiguous_lateral_recipient_leaves_both_unchanged() -> None:
    receiver = next(line for line in _LINES if line["athlete_id"] == "4569173")
    ambiguous = _usage([*_LINES, {**receiver, "athlete_id": "999"}])
    assert ambiguous["2991662"]["receiving_yards"] == 43
    assert ambiguous["4569173"]["receiving_yards"] == 33


def test_float_spots_preserve_integral_foul_correction() -> None:
    fields = ["start.yardsToEndzone", "end.yardsToEndzone", "penalty_yards_net"]
    plays = _PLAYS.with_columns(pl.col(fields).cast(pl.Float64))
    box = create_usage_box(plays, league="nfl", official_players=_LINES)
    assert next(row for row in box["player_usage"] if row["player_id"] == "4683062")["rush_yards"] == 2


@pytest.mark.parametrize("name", [None, "Z.Unknown"])
def test_unresolved_second_lateral_prevents_partial_transfer(name: str | None) -> None:
    # Fault injection on another captured Hollins reception.
    catch = pl.col("id").cast(pl.String) == "4018731392022"
    plays = _PLAYS.with_columns(
        pl.when(catch).then(5).otherwise(pl.col("yds_lateral")).alias("yds_lateral"),
        pl.when(catch).then(pl.lit(name)).otherwise(pl.col("lateral_player_name")).alias("lateral_player_name"),
    )
    box = create_usage_box(plays, league="nfl", official_players=_LINES)
    players = {row["player_id"]: row for row in box["player_usage"]}
    assert players["2991662"]["receiving_yards"] == 43
    assert players["4569173"]["receiving_yards"] == 33


def test_only_complete_processing_frame_can_use_official_lines() -> None:
    assert is_full_game(_PLAYS, _PLAYS)
    assert is_full_game(_PLAYS.reverse(), _PLAYS)
    assert not is_full_game(_PLAYS.head(1), _PLAYS)
    assert not is_full_game(_PLAYS, _PLAYS.to_dicts())
    assert not is_full_game(_PLAYS.drop("id"), _PLAYS)
    assert not is_full_game(pl.concat([_PLAYS.head(1), _PLAYS.head(_PLAYS.height - 1)]), _PLAYS)


def test_official_yards_require_final_status() -> None:
    path = Path(__file__).parents[1] / "nfl/fixtures/summary_401872922.json"
    summary = json.loads(path.read_text(encoding="utf8"))
    assert is_final(summary)
    competitions = summary["header"]["competitions"]
    assert not is_final({"header": {"competitions": competitions * 2}})
    assert not is_final({"header": {"competitions": [{"status": None}]}})
    status = summary["header"]["competitions"][0]["status"]["type"]
    for flag in (False, 1, "true", None):
        status["completed"] = flag
        assert not is_final(summary)
    del status["completed"]
    assert not is_final(summary)
    assert not is_final(None)
    assert not is_final({"header": {"competitions": []}})

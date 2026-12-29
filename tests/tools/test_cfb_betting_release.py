"""Replay of cfbfastR-cfb-data tests/cfb_data_build/fixtures/final_401628455.json.

core_401628455.parquet is the scalar betting row from the archived odds_full
items through CFBPlayProcess (beda69f59ba), cfbfastR-cfb-raw capture_betting
and the cfbfastR-cfb-data Python reshaper. No live quote or manual labels.
"""

import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.cfb import cfb_loaders
from tools.validation.cfb_betting_release import receipt_candidates, verify, verify_captures, verify_response

CAPTURE = Path(__file__).parents[1] / "cfb" / "core_401628455.parquet"


def test_release_matches_loader_and_empty_schema(monkeypatch: pytest.MonkeyPatch) -> None:
    capture = pl.read_parquet(CAPTURE)
    monkeypatch.setattr(cfb_loaders, "_read_release_parquet", lambda _: capture)
    load = cfb_loaders.load_cfb_betting
    assert list(load([]).schema.items()) == list(capture.schema.items())
    for out in (load([2024]), pl.from_pandas(load([2024], return_as_pandas=True))):
        assert out.select("game_spread", "odds_provider", "odds_line_type").row(0) == (-48.5, "ESPN BET", "close")
        assert verify(out, 2024) == 1


def test_incomplete_release_is_not_ready() -> None:
    capture = pl.read_parquet(CAPTURE)
    with pytest.raises(ValueError, match="odds_provider"):
        verify(capture.drop("odds_provider", "odds_line_type"), 2024)
    with pytest.raises(ValueError, match="401628455"):
        verify(capture.with_columns(pl.lit(None, dtype=pl.String).alias("odds_line_type")), 2024)


@pytest.mark.parametrize("years", [[2023, 2024], [2024, 2023]])
def test_mixed_seasons_keep_unlabelled_legacy_rows(monkeypatch: pytest.MonkeyPatch, years: list[int]) -> None:
    old = pl.read_parquet(CAPTURE.with_name("betting_2023.parquet"))
    current = pl.read_parquet(CAPTURE)
    sources = {"betting_2023.parquet": old, "betting_2024.parquet": current}
    monkeypatch.setattr(cfb_loaders, "_read_release_parquet", lambda url: sources[url.rsplit("/", 1)[1]])
    mixed = cfb_loaders.load_cfb_betting(years)
    legacy = mixed.filter(pl.col("season") == 2023)
    assert legacy.height == 911
    assert legacy.select(old.columns).equals(old)
    for name in ("odds_provider", "odds_line_type", "over_under_available"):
        assert legacy[name].null_count() == 911
    assert verify(mixed.filter(pl.col("season") == 2024), 2024) == 1


def test_core_response_reproduces_only_the_named_game_and_quote() -> None:
    response = json.loads(CAPTURE.with_suffix(".json").read_bytes())
    row = pl.read_parquet(CAPTURE).row(0, named=True)
    verify_response(row, response)
    with pytest.raises(ValueError, match="Wrong game"):
        verify_response({**row, "game_id": 401523986}, response)
    with pytest.raises(ValueError, match="odds_line_type"):
        verify_response({**row, "odds_line_type": "open"}, response)
    with pytest.raises(ValueError, match="game_spread"):
        verify_response({**row, "game_spread": None}, response)
    with pytest.raises(ValueError, match="partial"):
        verify_response(row, {**response, "items": response["items"][:1]})
    for partial in ({"pageIndex": 2}, {"pageCount": True}):
        with pytest.raises(ValueError, match="partial"):
            verify_response(row, {**response, **partial})


def test_undated_historical_response_cannot_prove_a_pregame_observation(tmp_path: Path) -> None:
    response = json.loads(CAPTURE.with_suffix(".json").read_bytes())
    capture = {"kickoff": "2024-08-31T19:30Z", "response": response}
    path = tmp_path / "401628455.json"
    frame = pl.read_parquet(CAPTURE)
    path.write_text(json.dumps(capture), encoding="utf8")
    with pytest.raises(ValueError, match="timezone-aware"):
        verify_captures(frame, tmp_path)
    # At kickoff is already too late, even when recorded with another UTC offset.
    path.write_text(json.dumps({**capture, "observed_at": "2024-08-31T15:30-04:00"}), encoding="utf8")
    with pytest.raises(ValueError, match="before kickoff"):
        verify_captures(frame, tmp_path)


def test_receipt_audit_distinguishes_an_undated_response_from_a_missing_file(tmp_path: Path) -> None:
    keys = [{"season": 2024, "game": 401628455}, {"season": 2016, "game": 400869211}]
    response = json.loads(CAPTURE.with_suffix(".json").read_bytes())
    (tmp_path / "401628455.json").write_text(json.dumps({"response": response}), encoding="utf8")
    invalid, missing = receipt_candidates(keys, tmp_path)
    assert invalid["status"] == "invalid" and "timezone-aware" in invalid["reason"]
    assert missing == {**keys[1], "status": "missing"}
    with pytest.raises(NotADirectoryError):
        receipt_candidates(keys, tmp_path / "absent")


def test_receipt_must_match_independent_schedule(tmp_path: Path) -> None:
    """Use the raw collector's 1b2d45a4 capture, including the schedule at fc07711f6f."""
    pair = json.loads(CAPTURE.with_name("pregame_401874417.json").read_bytes())
    receipt = pair["receipt"]
    schedule = pl.DataFrame([pair["schedule"]])
    path = tmp_path / "401874417.json"
    path.write_text(json.dumps(receipt), encoding="utf8")
    games = [{"season": 2026, "game": 401874417}]
    (candidate,) = receipt_candidates(games, tmp_path, schedule=schedule)
    assert candidate["status"] == "candidate"
    assert (candidate["odds_provider"], candidate["odds_line_type"]) == ("DraftKings", "current")
    assert (candidate["game_spread"], candidate["over_under"]) == (-2.5, 42.5)
    for bad in (schedule.clear(), pl.concat([schedule, schedule]), schedule.with_columns(time_valid=pl.lit(False))):
        assert receipt_candidates(games, tmp_path, schedule=bad)[0]["status"] == "invalid"
    # Both times in the envelope can be ordered correctly while its claimed kickoff is wrong.
    receipt["kickoff"] = "2026-12-26T18:00Z"
    path.write_text(json.dumps(receipt), encoding="utf8")
    (rejected,) = receipt_candidates(games, tmp_path, schedule=schedule)
    assert rejected["status"] == "invalid" and "differs from schedule" in rejected["reason"]


def test_observation_alone_does_not_date_the_decision(tmp_path: Path) -> None:
    pair = json.loads(CAPTURE.with_name("pregame_401874417.json").read_bytes())
    receipt = pair["receipt"]
    schedule = pl.DataFrame([pair["schedule"]])
    path = tmp_path / "401874417.json"
    games = [{"season": 2026, "game": 401874417}]
    path.write_text(json.dumps(receipt), encoding="utf8")
    (missing,) = receipt_candidates(games, tmp_path, schedule=schedule, require_decision=True)
    assert missing["status"] == "invalid" and "timezone-aware" in missing["reason"]
    for decision in ("2026-12-25T01:41:26Z", "2026-12-26T12:00:00-05:00"):
        path.write_text(json.dumps({**receipt, "decided_at": decision}), encoding="utf8")
        (invalid,) = receipt_candidates(games, tmp_path, schedule=schedule, require_decision=True)
        assert invalid["status"] == "invalid" and "Decision" in invalid["reason"]

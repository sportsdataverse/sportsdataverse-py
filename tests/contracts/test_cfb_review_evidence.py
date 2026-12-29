"""Contested pass credits and pinned CFB season evidence from archived game projections."""

import hashlib
import json
from pathlib import Path

import polars as pl
import pytest

from tools.validation.cfb_passer_trace import _pass_evidence, _tag_claims, candidates
from tools.validation.football_snapshot import _college_error_keys, _college_plays

TESTS = Path(__file__).parents[1]
RULE = "passer_populated_on_pass"


def _pass():
    case = json.loads((TESTS / "cfb/fixtures/passer_400869336.json").read_bytes())
    return case["play"], case["scorebook"]


def _snapshot():
    capture = json.loads((TESTS / "fixtures/ci/cfb-play-keys.json").read_bytes())
    return pl.DataFrame(capture["rows"], schema_overrides={"passer_player_name": pl.String})


def test_missing_or_scalar_lookalikes_cannot_establish_passer_identity():
    play, book = _pass()
    row = next(p for p in book["pbp"] if p["play_number"] == 6)
    for key, invalid in (("pass_complete", 1), ("drive_number", True), ("passer", " "), ("yards_gained", -2.0)):
        original = row[key]
        row[key] = invalid
        assert not candidates(play, "Ball St.", book)
        row[key] = original
    play["start"]["distance"] = row["distance"] = None
    with pytest.raises(ValueError, match="Incomplete ESPN pass state"):
        candidates(play, "Ball St.", book)


def test_conflicting_drive_or_play_is_not_a_unique_source():
    play, book = _pass()
    book["drives"].append({**book["drives"][0], "team": "Miami (OH)"})
    assert not candidates(play, "Ball St.", book)
    book["drives"].pop()
    book["pbp"].append({**book["pbp"][-1], "no_play": True})
    assert not candidates(play, "Ball St.", book)


def test_one_candidate_is_still_disputed_if_another_play_also_claims_it():
    play, book = _pass()
    matches = candidates(play, "Ball St.", book)
    assert len(matches) == 1 and matches[0]["passer"] == "NEAL, Riley"
    first = {"contest": 200562, "candidates": matches}
    _tag_claims([first])
    assert first["match"] == "unique_on_panel"
    another = {"contest": 200562, "candidates": matches * 2}
    empty = {"contest": 200562, "candidates": []}
    _tag_claims([first, another, empty])
    assert first["match"] == "shared_candidate"
    assert another["match"] == "multiple_candidates"
    assert empty["match"] == "unmatched"


def test_removed_violation_reports_lost_keys_and_lost_evidence_separately():
    rows = _snapshot().sort("game_id", "id")
    revised = rows.slice(1).with_columns(pl.lit(None, dtype=pl.Boolean).alias("pass"))
    report = _college_plays(rows, revised.reverse(), rows["season"][0])
    evidence = report["removed_evidence"][RULE]
    assert len(evidence) == rows.height
    assert evidence[0] == {"game_id": rows["game_id"][0], "id": rows["id"][0], "state": "play_missing"}
    assert all(r["state"] == "play_present" and "pass" in r["null_inputs"] for r in evidence[1:])
    assert "start.distance" in report["skipped_rules"]["distance_non_negative"]


def test_imprecise_play_ids_cannot_match_even_when_unique():
    rows = _snapshot().head(1).with_columns(pl.col("id").cast(pl.Float64))
    with pytest.raises(ValueError, match="invalid CFB play key"):
        _college_plays(rows, rows, rows["season"][0])


def test_pinned_bytes_cannot_substitute_a_different_season_or_row_count(tmp_path):
    rows = _snapshot()
    root = tmp_path / "espn_cfb_model_pbp"
    root.mkdir()
    season = rows["season"][0]
    path = root / f"model_pbp_{season}.parquet"
    rows.write_parquet(path)
    errors = {f"definitional/{RULE}": {"violations": rows.height}}
    record = {"sha256": hashlib.sha256(path.read_bytes()).hexdigest(), "errors": errors, "rows": rows.height}
    assets = {f"cfb_model_pbp/{path.name}": record}
    assert len(_college_error_keys(tmp_path, assets)) == rows.height
    record["rows"] -= 1
    with pytest.raises(ValueError, match="row count mismatch"):
        _college_error_keys(tmp_path, assets)
    record["rows"] = rows.height
    moved = path.rename(root / f"model_pbp_{season + 1}.parquet")
    with pytest.raises(ValueError, match="Wrong or missing CFB season"):
        _college_error_keys(tmp_path, {f"cfb_model_pbp/{moved.name}": record})


def test_partial_passer_state_preserves_other_evidence_without_claiming_uniqueness():
    play, book = _pass()
    good = {"contest": 200562, **_pass_evidence(play, "Ball St.", book)}
    play["start"]["distance"] = None
    bad = {"contest": 200562, **_pass_evidence(play, "Ball St.", book)}
    _tag_claims([bad, good])
    assert bad["match"] == "invalid_evidence" and "Incomplete ESPN pass state" in bad["issue"]
    assert good["match"] == "incomplete_panel"
    assert good["candidates"][0]["passer"] == "NEAL, Riley"

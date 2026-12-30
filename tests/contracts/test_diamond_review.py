"""Cross-provider scorecards for the captured April 29 game."""

import gzip
import json
from pathlib import Path

from tools.validation.diamond_review import main, review

_GAME = Path(__file__).parents[1] / "fixtures/mlb_release/company_boxes_718399.json.gz"


def test_complete_scorecard(capsys):
    assert main([str(_GAME)]) == 0
    result = json.loads(capsys.readouterr().out)
    assert len(result["rows"]) == 28
    assert sum(len(r["values"]) for r in result["rows"]) == 86
    assert result["conflicts"] == result["missing_counts"] == 0


def test_missing_and_wrong_do_not_cancel(tmp_path, capsys):
    game = json.loads(gzip.decompress(_GAME.read_bytes()))
    del game["espn"]
    stats = game["yahoo"]["homeTeamGameStats"]["stats"]
    game["yahoo"]["homeTeamGameStats"]["stats"] = []
    game["yahoo"]["awayTeamGameStats"]["stats"] = stats
    path = tmp_path / "paired.json"
    path.write_text(json.dumps(game), encoding="utf8")
    assert main([str(path)]) == 1
    result = json.loads(capsys.readouterr().out)
    assert result["missing_counts"] == 27
    assert result["conflicts"] > 0
    assert result["failures"] == {"espn": "missing_payload"}


def test_bad_mlb_play_branch_keeps_other_boxes():
    game = json.loads(gzip.decompress(_GAME.read_bytes()))
    del game["mlb"]["liveData"]["plays"]
    result = review(game)
    assert result["missing_counts"] == 28
    assert list(result["failures"]) == ["plays"]
    assert result["status"] == "review"


def test_missing_game_identifier_requires_review():
    game = json.loads(gzip.decompress(_GAME.read_bytes()))
    del game["mlb"]["gamePk"]
    result = review(game)
    assert result["failures"]["game_pk"] == "invalid"
    assert result["status"] == "review"


def test_one_sided_feed_does_not_supply_zero_batting_counts():
    game = json.loads(gzip.decompress(_GAME.read_bytes()))
    plays = game["mlb"]["liveData"]["plays"]
    plays["allPlays"] = [p for p in plays["allPlays"] if p["about"]["halfInning"] == "top"]
    report = review(game)
    assert report["status"] == "review"
    assert report["failures"]["plays_home"] == "no_plate_appearances"
    hits = {r["side"]: r["values"]["plays"] for r in report["rows"] if r["stat"] == "h"}
    assert hits["away"] > 0 and hits["home"] is None


def test_optional_savant_rows_keep_independent_coverage():
    game = json.loads(gzip.decompress(_GAME.read_bytes()))
    rows = game.pop("statcast")
    assert review(game)["statcast"] is None
    game["statcast"] = rows[::-1]
    result = review(game)
    assert result["status"] == "clean"
    assert len(result["statcast"]) == 18
    game["statcast"] = [r for r in rows if r["inning_topbot"] == "Top"]
    assert review(game)["failures"]["statcast"] == "missing_half"
    game["statcast"] = rows[:25] + rows[26:]  # truncated PA has no batter credit
    assert review(game)["failures"] == {"statcast": "missing_at_bat"}


def test_savant_rejects_coerced_keys_mixed_games_and_divergent_totals():
    game = json.loads(gzip.decompress(_GAME.read_bytes()))
    rows = game["statcast"]
    rows[0]["at_bat_number"] = True
    assert review(game)["failures"]["statcast"] == "invalid_order"
    rows[0]["at_bat_number"] = 1
    for row in rows:
        row["game_pk"] = game["mlb"]["gamePk"] + 1
    assert review(game)["failures"]["statcast"] == "wrong_game"
    for row in rows:
        row["game_pk"] = game["mlb"]["gamePk"]
    rows[-1]["post_home_score"] += 1
    result = review(game)
    assert result["failures"] == {"statcast_box": "conflict"}
    assert result["conflicts"] == 0
    assert len(result["statcast"]) == 18


def test_minor_league_schedule_and_box_are_a_separate_evidence_scope(capsys):
    # Stats API feed/live and separately captured sport-season schedule game rows.
    # The gzip projections retain the original source hashes, batting fields, runner
    # movements, error credits and IDs. No ESPN or Yahoo coverage is implied.
    for game, sport in [(26193, 11), (785566, 14), (815177, 11)]:
        path = _GAME.with_name(f"milb_{game}.json.gz")
        assert main([str(path), "--minor-sport", str(sport)]) == 0
        report = json.loads(capsys.readouterr().out)
        assert report["scope"] == "minor_schedule_and_feed"
        assert report["game_pk"] == game
        assert len(report["rows"]) == 28
        assert all(set(r["values"]) == {"official", "plays"} for r in report["rows"])


def test_wrong_minor_league_schedule_cannot_confirm_agreeing_boxes():
    game = json.loads(gzip.decompress(_GAME.with_name("milb_815177.json.gz").read_bytes()))
    assert review(game)["status"] == "review"
    assert review(game, minor_sport=14)["failures"]["schedule"] == "away_club"
    schedule = game["schedule"]
    schedule["teams"]["home"]["score"] += 1
    report = review(game, minor_sport=11)
    assert report["conflicts"] == 0 and report["failures"] == {"schedule": "home_runs"}
    schedule["teams"]["away"]["team"]["id"] = schedule["teams"]["home"]["team"]["id"]
    assert review(game, minor_sport=11)["failures"]["schedule"] == "away_club"
    schedule["status"]["codedGameState"] = "I"
    assert review(game, minor_sport=11)["failures"]["schedule"] == "not_final"
    schedule["gamePk"] += 1
    assert review(game, minor_sport=11)["failures"]["schedule"] == "game_identity"
    del game["schedule"]
    assert review(game, minor_sport=11)["failures"]["schedule"] == "incomplete"

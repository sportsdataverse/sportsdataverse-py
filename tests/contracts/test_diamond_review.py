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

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


def test_minor_batter_reconciliation_includes_extra_innings_and_unplayed_final_half():
    for pk, sport, paired in [(26193, 11, 20), (785566, 14, 18), (815177, 11, 18)]:
        game = json.loads(gzip.decompress(_GAME.with_name(f"milb_{pk}.json.gz").read_bytes()))
        result = review(game, minor_sport=sport)
        assert result["minor_batters"] == {"paired": paired, "differences": []}
        plays = game["mlb"]["liveData"]["plays"]["allPlays"]
        plays[1]["about"]["atBatIndex"] = len(plays)
        assert review(game, minor_sport=sport)["failures"]["minor_plays"] == "incomplete_play_1"
        plays[1]["about"]["atBatIndex"] = 1
        plays[1]["about"]["inning"] = 2
        assert review(game, minor_sport=sport)["failures"]["minor_plays"] == "half_sequence_1"


def test_minor_bad_participant_ids_and_missing_rbi_are_not_credit():
    game = json.loads(gzip.decompress(_GAME.with_name("milb_815177.json.gz").read_bytes()))
    plays = game["mlb"]["liveData"]["plays"]["allPlays"]
    plays[0]["result"]["rbi"] = None
    assert review(game, minor_sport=11)["failures"]["minor_plays"] == "rbi_0"
    plays[0]["matchup"]["pitcher"]["id"] = plays[0]["matchup"]["batter"]["id"]
    assert review(game, minor_sport=11)["failures"]["minor_plays"] == "matchup_0"
    plays[0]["matchup"]["batter"]["id"] = plays[5]["matchup"]["batter"]["id"]
    assert review(game, minor_sport=11)["failures"]["minor_plays"] == "batting_side_0"


def test_minor_batter_swaps_surface_despite_identical_team_totals():
    game = json.loads(gzip.decompress(_GAME.with_name("milb_815177.json.gz").read_bytes()))
    players = game["mlb"]["liveData"]["boxscore"]["teams"]["home"]["players"]
    stats = [row["stats"]["batting"] for row in players.values()]
    credited = next(row for row in stats if row["runs"] > 0)
    other = next(row for row in stats if not row["runs"])
    credited["runs"] -= 1
    other["runs"] += 1
    result = review(game, minor_sport=11)
    assert result["conflicts"] == 0 and result["failures"] == {"batters": "different_credits"}
    assert len(result["minor_batters"]["differences"]) == 2


def test_minor_cross_side_batter_needs_review_even_when_team_totals_match():
    game = json.loads(gzip.decompress(_GAME.with_name("milb_815177.json.gz").read_bytes()))
    clubs = game["mlb"]["liveData"]["boxscore"]["teams"]
    first, second = [next(p for p in team["players"].values() if p["stats"].get("batting")) for team in clubs.values()]
    second["person"]["id"] = first["person"]["id"]
    result = review(game, minor_sport=11)
    assert result["status"] == "review"
    assert result["failures"]["minor_plays"] == "ambiguous_batter"


def test_minor_movement_requires_consistent_scoring_and_outs():
    import pytest
    from tools.validation.diamond_review import _minor_plays

    raw = gzip.decompress(_GAME.with_name("milb_26193.json.gz").read_bytes())
    for path, value, problem in [
        (("about", "halfInning"), "bottom", "half_label_0"),
        (("runners", 0, "movement", "end"), "1B", "runner_destination_0"),
        (("runners", 0, "movement", "isOut"), 1, "runner_destination_0"),
        (("runners", 0, "details", "earned"), True, "earned_run_0"),
        (("result", "rbi"), 1, "rbi_above_runs_0"),
    ]:
        game = json.loads(raw)
        node = game["mlb"]["liveData"]["plays"]["allPlays"][0]
        for key in path[:-1]:
            node = node[key]
        node[path[-1]] = value
        with pytest.raises(ValueError, match=problem):
            _minor_plays(game["mlb"])
        assert review(game, minor_sport=11)["status"] == "review"
    game = json.loads(raw)
    moves = game["mlb"]["liveData"]["plays"]["allPlays"][0]["runners"]
    moves[0]["movement"].update(isOut=False, end="1B")
    assert review(game, minor_sport=11)["failures"]["minor_plays"].startswith("unfinished_half_before_")
    moves[0]["movement"].update(isOut=True, end=None)
    moves.append(moves[0])
    assert review(game, minor_sport=11)["failures"]["minor_plays"].startswith("excess_outs_")


def test_minor_runner_links_allow_split_events_but_not_repeated_credits():
    import copy
    import pytest
    from tools.validation.diamond_review import _minor_events

    raw = gzip.decompress(_GAME.with_name("milb_26193.json.gz").read_bytes())
    plays = json.loads(raw)["mlb"]["liveData"]["plays"]["allPlays"]
    _minor_events(plays)  # Includes split movements and a caught stealing without a plate appearance.
    for field, value, issue in [
        ("playIndex", True, "invalid_runner_index"),
        ("playIndex", -1, "invalid_runner_index"),
        ("eventType", " ", "missing_runner_event"),
        ("eventType", "walk", "unlinked_batter_event"),
    ]:
        changed = copy.deepcopy(plays[0])
        changed["runners"][0]["details"][field] = value
        with pytest.raises(ValueError, match=issue + "_0"):
            _minor_events([changed])
    changed = copy.deepcopy(plays[0])
    changed["runners"].append(copy.deepcopy(changed["runners"][0]))
    with pytest.raises(ValueError, match="repeated_runner_movement_0"):
        _minor_events([changed])
    changed["runners"][1]["details"]["playIndex"] += 1
    with pytest.raises(ValueError, match="repeated_terminal_runner_0"):
        _minor_events([changed])
    game = json.loads(raw)
    game["mlb"]["liveData"]["plays"]["allPlays"][0]["result"]["eventType"] = " "
    assert review(game, minor_sport=11)["failures"]["minor_plays"] == "missing_result_0"


def test_minor_scorers_distinguish_final_half_dispositions():
    for pk, sport, finish in [
        (26193, 11, "walkoff_candidate"),
        (785566, 14, "complete_bottom"),
        (815177, 11, "unplayed_bottom"),
    ]:
        game = json.loads(gzip.decompress(_GAME.with_name(f"milb_{pk}.json.gz").read_bytes()))
        ending = review(game, minor_sport=sport)["minor_ending"]
        assert ending["finish"] == finish
        assert all(ending["runs"][side] == game["schedule"]["teams"][side]["score"] for side in ("home", "away"))
        if pk == 26193:
            assert ending["scoring"][-1] == dict(index=108, inning=13, top=False, runs=3, rbi=3, home=7, away=4)
    plays = game["mlb"]["liveData"]["plays"]["allPlays"]
    plays.pop()
    report = review(game, minor_sport=11)
    assert report["failures"]["minor_finish"] == "verify_shortened_or_incomplete"
    assert report["minor_batters"] is not None


def test_minor_no_fourth_out_in_same_half():
    game = json.loads(gzip.decompress(_GAME.with_name("milb_815177.json.gz").read_bytes()))
    plays = game["mlb"]["liveData"]["plays"]["allPlays"]
    final = next(
        play
        for play in plays
        if play["about"]["isTopInning"]
        and play["result"]["eventType"] == "single"
        and not any(r["movement"]["isOut"] for r in play["runners"])
    )
    plays.append(dict(final, about=dict(plays[-1]["about"], atBatIndex=len(plays))))
    assert review(game, minor_sport=11)["failures"]["minor_plays"] == "play_after_third_out_67"

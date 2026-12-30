"""Pitch release checks against archived MLB games and selected release rows."""

import gzip
import json
import sys
from pathlib import Path

import polars as pl
import pytest

from tools.validation.mlb_pitch_release import ABS, KEYS, _compare, _source, audit, main

TESTS = Path(__file__).parents[1]
API = TESTS / "fixtures/mlb_api"
RAW = TESTS / "contracts/fixtures/raw_captures/single/mlb_statsapi_824445.json.gz"


def _capture():
    """Project the recorded pitch fields directly. The team totals and box are independent."""
    feed = json.loads(gzip.decompress(RAW.read_bytes()))
    rows = []
    for play in feed["liveData"]["plays"]["allPlays"]:
        for event in play["playEvents"]:
            if event["isPitch"]:
                review = event.get("reviewDetails", {})
                rows.append(
                    (
                        feed["gamePk"],
                        play["atBatIndex"],
                        event["pitchNumber"],
                        event["details"]["call"]["code"],
                        review.get("challengeTeamId"),
                        review.get("player", {}).get("id"),
                        review.get("isOverturned"),
                    )
                )
    pitches = pl.DataFrame(rows, schema=KEYS + ["call_code", *ABS], orient="row", infer_schema_length=None)
    return feed, pitches.with_columns(is_placeholder=False)


def test_independent_release_and_source_agree_on_40_pitches():
    feed = json.loads((API / "feed_plays_716390.json").read_bytes())
    actual = pl.read_parquet(API / "release_pitches_716390.parquet")
    expected, _, _ = _source(feed["liveData"]["plays"]["allPlays"])
    assert len(expected) == actual.height == 40
    assert _compare(actual, expected) == {"missing": [], "extra": [], "changed": []}
    assert audit(actual, 2023, [])["challenges"] is None


def test_historical_placeholders_remain_visible_and_separate():
    rows = pl.read_parquet(TESTS / "fixtures/chain_maps/mlb_made_up_pitches.parquet")
    report = audit(rows, 1999, [])
    assert report["absent_context_columns"] == ["batter_id", "pitcher_id", "balls", "outs"]
    assert (report["rows"], report["placeholders"], report["unflagged"]) == (459, 129, 330)
    with pytest.raises(ValueError, match="placeholder"):
        audit(rows, 2000, [])
    with pytest.raises(ValueError, match="placeholder"):
        audit(rows.with_columns(is_placeholder=pl.lit(None, dtype=pl.Boolean)), 1999, [])


def test_bad_pitch_keys_and_partial_decisions_fail_closed():
    _, pitches = _capture()
    with pytest.raises(ValueError, match="Duplicate"):
        audit(pl.concat([pitches, pitches.head(1)]), 2026, [])
    with pytest.raises(ValueError, match="pitch_number"):
        audit(pitches.with_columns(pitch_number=pl.col("pitch_number") / 2), 2026, [])
    with pytest.raises(ValueError, match="challenge columns"):
        audit(pitches.drop(ABS), 2026, [])
    with pytest.raises(ValueError, match="Partial"):
        audit(pitches.with_columns(pl.lit(None, dtype=pl.Boolean).alias(ABS[2])), 2026, [])


def test_source_pitch_totals_exclude_pickoffs_and_stepoffs():
    feed, pitches = _capture()
    report = audit(pitches, 2026, [feed])
    assert report["rows"] == 250 and report["challenges"] == 1
    assert report["checked_games"][824445] == {"missing": [], "extra": [], "changed": []}
    missing = pitches.filter(pl.col(ABS[0]).is_null())
    assert audit(missing, 2026, [feed])["checked_games"][824445]["missing"] == [(31, 2)]
    reversed_call = pitches.with_columns(~pl.col(ABS[2]))
    assert audit(reversed_call, 2026, [feed])["checked_games"][824445]["changed"] == [(31, 2)]


def test_incomplete_source_cannot_confirm_published_counts():
    feed, pitches = _capture()
    feed["liveData"]["boxscore"]["teams"]["away"]["teamStats"]["pitching"]["numberOfPitches"] -= 1
    assert "away pitch total" in audit(pitches, 2026, [feed])["checked_games"][824445]["invalid_source"]
    feed, pitches = _capture()
    feed["gameData"]["absChallenges"]["away"]["usedSuccessful"] = 0
    assert "challenge counts" in audit(pitches, 2026, [feed])["checked_games"][824445]["invalid_source"]
    feed["liveData"]["plays"]["allPlays"].pop(1)
    assert "partial" in audit(pitches, 2026, [feed])["checked_games"][824445]["invalid_source"]


def test_blank_calls_and_swapped_boxes_are_unverified():
    feed, pitches = _capture()
    assert audit(pitches.with_columns(call_code=pl.lit(" ")), 2026, [])["missing_calls"] == pitches.height
    with pytest.raises(ValueError, match="call type"):
        audit(pitches.with_columns(call_code=1), 2026, [])
    teams = feed["liveData"]["boxscore"]["teams"]
    teams["home"]["team"]["id"] = teams["away"]["team"]["id"]
    assert "box team mismatch" in audit(pitches, 2026, [feed])["checked_games"][824445]["invalid_source"]


def test_unreadable_capture_does_not_hide_a_verified_game(tmp_path, monkeypatch, capsys):
    _, pitches = _capture()
    path, broken = tmp_path / "pitches.parquet", tmp_path / "truncated.json.gz"
    pitches.write_parquet(path)
    broken.write_bytes(RAW.read_bytes()[:15])
    monkeypatch.setattr(sys, "argv", ["mlb_pitch_release", "2026", str(path), str(broken), str(RAW)])
    assert main() == 1
    result = json.loads(capsys.readouterr().out)
    assert result["invalid_files"][0]["file"] == broken.name
    assert result["checked_games"]["824445"] == {"missing": [], "extra": [], "changed": []}


@pytest.mark.parametrize("field", ["batter_id", "pitcher_id", "balls", "strikes", "outs"])
def test_independent_pitch_context_is_compared_by_key(field):
    feed = json.loads((API / "feed_plays_716390.json").read_bytes())
    actual = pl.read_parquet(API / "release_pitches_716390.parquet")
    expected, _, _ = _source(feed["liveData"]["plays"]["allPlays"])
    # The first released pitch was a first-pitch flyout at 0-0 with no outs.
    changed = actual.with_columns(
        pl.when((pl.col("at_bat_index") == 0) & (pl.col("pitch_number") == 1))
        .then(pl.col(field) + 1)
        .otherwise(pl.col(field))
        .alias(field)
    )
    result = _compare(changed.reverse(), expected)
    assert result["changed"] == [(0, 1)]
    assert result["field_differences"] == [{"key": (0, 1), "fields": [field]}]


@pytest.mark.parametrize(
    "field,value", [("balls", 5), ("strikes", 4), ("outs", 4), ("pitcher_id", -1), ("batter_id", None)]
)
def test_invalid_release_context_does_not_need_a_feed(field, value):
    actual = pl.read_parquet(API / "release_pitches_716390.parquet")
    with pytest.raises(ValueError, match=field):
        audit(actual.with_columns(pl.lit(value, dtype=pl.Int64).alias(field)), 2023, [])


@pytest.mark.parametrize("defect", ["half", "partition", "offset", "missing_pitch", "duplicate"])
def test_corrupt_inning_or_pitch_indexes_cannot_certify_matching_release(defect):
    feed, pitches = _capture()
    plays = feed["liveData"]["plays"]
    play = plays["allPlays"][0]
    if defect == "half":
        play["about"]["isTopInning"] = False
    elif defect == "partition":
        plays["playsByInning"][0]["top"].pop()
    elif defect == "offset":
        play["playEvents"][0]["index"] = False
    elif defect == "missing_pitch":
        play["pitchIndex"].remove(next(e["index"] for e in play["playEvents"] if e["isPitch"]))
    else:
        play["pitchIndex"].append(play["pitchIndex"][-1])
    report = audit(pitches, 2026, [feed])
    assert "invalid_source" in report["checked_games"][824445]


def test_abs_challenge_cannot_credit_the_opposing_batter():
    feed, pitches = _capture()
    play = feed["liveData"]["plays"]["allPlays"][31]
    review = next(e["reviewDetails"] for e in play["playEvents"] if e.get("reviewDetails"))
    review["player"]["id"] = play["matchup"]["batter"]["id"]
    result = audit(pitches, 2026, [feed])
    assert "challenge player" in result["checked_games"][824445]["invalid_source"]


@pytest.mark.parametrize("defect", ["duplicate", "split", "team", "pitcher", "omitted"])
def test_pitcher_box_conflicts_block_team_totals_even_when_pitch_count_matches(defect):
    feed, pitches = _capture()
    box = feed["liveData"]["boxscore"]["teams"]["home"]
    pitcher = box["pitchers"][0]
    stats = box["players"][f"ID{pitcher}"]["stats"]["pitching"]
    if defect == "duplicate":
        box["pitchers"].append(pitcher)
    elif defect == "omitted":
        box["pitchers"].pop()
    elif defect == "split":
        stats["balls"] += 1
        stats["strikes"] -= 1
    elif defect == "team":
        box["teamStats"]["pitching"]["pitchesThrown"] -= 1
    else:
        stats["strikes"] += 1
    assert "home" in audit(pitches, 2026, [feed])["checked_games"][824445]["invalid_source"]


@pytest.mark.parametrize("role,side", [("pitcher", "away"), ("batter", "home")])
def test_matchup_must_belong_to_the_correct_club_even_on_a_narrow_release(role, side):
    feed, pitches = _capture()
    play = feed["liveData"]["plays"]["allPlays"][0]
    wrong = feed["liveData"]["boxscore"]["teams"][side]["pitchers"][-1]
    play["matchup"][role]["id"] = wrong
    assert "matchup player" in audit(pitches, 2026, [feed])["checked_games"][824445]["invalid_source"]


def test_pregame_actions_cannot_be_indexed_as_pitches():
    feed, pitches = _capture()
    first = feed["liveData"]["plays"]["allPlays"][0]
    assert first["playEvents"][0]["type"] == "action"
    first["pitchIndex"].insert(0, 0)
    assert "Non-pitch action" in audit(pitches, 2026, [feed])["checked_games"][824445]["invalid_source"]


def _invalid_source(feed, pitches):
    return audit(pitches, 2026, [feed])["checked_games"][824445]["invalid_source"]


def test_right_club_wrong_pitcher_cannot_hide_behind_matching_team_totals():
    feed, pitches = _capture()
    team = feed["liveData"]["boxscore"]["teams"]["home"]
    play = feed["liveData"]["plays"]["allPlays"][0]
    play["matchup"]["pitcher"]["id"] = team["pitchers"][-1]
    assert "pitch total disagrees with plays" in _invalid_source(feed, pitches)


def test_disagreeing_pitch_call_fields_cannot_certify_a_match():
    feed, pitches = _capture()
    play = feed["liveData"]["plays"]["allPlays"][0]
    pitch = next(event for event in play["playEvents"] if event["isPitch"])
    pitch["details"]["code"] = None
    assert "Conflicting pitch call" in _invalid_source(feed, pitches)


def test_review_cannot_be_reassigned_to_an_uninvolved_reliever():
    feed, pitches = _capture()
    play = feed["liveData"]["plays"]["allPlays"][31]
    review = next(event["reviewDetails"] for event in play["playEvents"] if event.get("reviewDetails"))
    review["player"]["id"] = feed["liveData"]["boxscore"]["teams"]["away"]["pitchers"][-1]
    assert "challenge player role" in _invalid_source(feed, pitches)


@pytest.mark.parametrize("damage", ["current", "innings", "half", "sequence"])
def test_final_inning_and_current_play_must_match_the_pitch_partition(damage):
    feed, pitches = _capture()
    live = feed["liveData"]
    line = live["linescore"]
    if damage == "current":
        live["plays"]["currentPlay"] = live["plays"]["allPlays"][-2]
    elif damage == "innings":
        line["innings"].pop()
    elif damage == "half":
        line["isTopInning"] = False
    else:
        line["innings"][0]["num"] = 2
    assert "inning" in _invalid_source(feed, pitches)


@pytest.mark.parametrize("damage", ["redistributed", "unplayed", "line", "batting", "pitching", "final"])
def test_run_mismatches_block_a_matching_pitch_count(damage):
    feed, pitches = _capture()
    live = feed["liveData"]
    line = live["linescore"]
    boxes = live["boxscore"]["teams"]
    if damage == "redistributed":
        # Preserve the total but move the recorded run to an earlier inning.
        scoring = next(row for row in line["innings"] if row["away"]["runs"])
        scoring["away"]["runs"] -= 1
        line["innings"][0]["away"]["runs"] += 1
    elif damage == "unplayed":
        assert "runs" not in line["innings"][-1]["home"]
        line["innings"][-1]["home"]["runs"] = 1
    elif damage == "line":
        line["teams"]["away"]["runs"] += 1
    elif damage == "batting":
        boxes["away"]["teamStats"]["batting"]["runs"] += 1
    elif damage == "pitching":
        boxes["home"]["teamStats"]["pitching"]["runs"] += 1
    else:
        live["plays"]["currentPlay"]["result"]["awayScore"] += 1
    assert _invalid_source(feed, pitches)


@pytest.mark.parametrize(
    ("problem", "reason"),
    [
        ("opponent", "Fielding side score"),
        ("rollback", "Invalid runs"),
        ("rbis", "Invalid runs or RBI"),
        ("flag", "scoring flag"),
        ("index", "Scoring index"),
        ("box", "batting RBI"),
    ],
)
def test_plate_appearance_score_evidence_cannot_borrow_the_inning_total(problem, reason):
    feed, pitches = _capture()
    live = feed["liveData"]
    plays = live["plays"]["allPlays"]
    assert plays[52]["result"]["rbi"] == 0 and plays[52]["about"]["isScoringPlay"]
    if problem == "opponent":
        plays[0]["result"]["homeScore"] += 1
    elif problem == "rollback":
        plays[0]["result"]["awayScore"] = 1
        plays[0]["about"]["isScoringPlay"] = True
    elif problem == "rbis":
        plays[23]["result"]["rbi"] += 1
    elif problem == "flag":
        plays[52]["about"]["isScoringPlay"] = 1
    elif problem == "index":
        live["plays"]["scoringPlays"].append(52)
    else:
        live["boxscore"]["teams"]["away"]["teamStats"]["batting"]["rbi"] += 1
    assert reason in _invalid_source(feed, pitches)


@pytest.mark.parametrize(
    "damage,problem",
    [
        ("duplicate", "playId"),
        ("missing", "playId"),
        ("mislabeled", "outcome flags"),
        ("unknown", "Ambiguous"),
        ("conflict", "Ambiguous"),
        ("swap", "balls disagree"),
    ],
)
def test_pitch_identity_and_split_cannot_hide_behind_pitch_totals(damage, problem):
    feed, pitches = _capture()
    first, second = [
        ev for play in feed["liveData"]["plays"]["allPlays"] for ev in play["playEvents"] if ev["isPitch"]
    ][:2]
    if damage == "duplicate":
        second["playId"] = first["playId"]
    elif damage == "missing":
        del first["playId"]
    elif damage == "mislabeled":
        first["details"].update(isInPlay=True, isStrike=False)
    elif damage == "unknown":
        first["details"]["isInPlay"] = 0
    elif damage == "conflict":
        first["details"]["isBall"] = True
    else:
        first["details"].update(isBall=True, isStrike=False, code="B")
        first["details"]["call"]["code"] = "B"
    assert problem in _invalid_source(feed, pitches)


@pytest.mark.parametrize(
    ("damage", "message"),
    [
        ("action", "action index"),
        ("duplicate_action", "action index"),
        ("runner", "runner index"),
        ("event", "Unlinked runner"),
        ("flag", "out marker disagrees"),
        ("number", "out number"),
        ("count", "out count"),
    ],
)
def test_invalid_runner_or_action_reference_is_localized(damage, message):
    feed, pitches = _capture()
    first = feed["liveData"]["plays"]["allPlays"][0]
    runner = first["runners"][0]
    if damage == "action":
        first["actionIndex"].append(first["pitchIndex"][0])
    elif damage == "duplicate_action":
        first["actionIndex"].append(first["actionIndex"][-1])
    elif damage == "runner":
        first["runnerIndex"].clear()
    elif damage == "event":
        runner["details"]["playIndex"] = len(first["playEvents"])
    elif damage == "flag":
        runner["movement"]["isOut"] = False
    elif damage == "count":
        first["count"]["outs"] = 4
    else:
        runner["movement"]["outNumber"] = 2
    assert f"{message} at plate appearance 0" in _invalid_source(feed, pitches)


@pytest.mark.parametrize(
    ("damage", "reason"),
    [
        ("flag", "score marker"),
        ("out", "score marker"),
        ("rbi", "RBI marker"),
        ("missing_id", "scoring runner"),
        ("repeat", "scoring runner"),
        ("missing", "Runner count disagrees with runs"),
        ("credit", "credits disagree with RBI"),
    ],
)
def test_runner_markers_independently_explain_scoring(damage, reason):
    feed, pitches = _capture()
    play = feed["liveData"]["plays"]["allPlays"][37]
    safe, first, second = play["runners"]
    if damage == "flag":
        first["details"]["isScoringEvent"] = 1
    elif damage == "out":
        first["movement"].update(isOut=True, outNumber=1)
        play["count"]["outs"] = 1
    elif damage == "rbi":
        safe["details"]["rbi"] = True
    elif damage == "missing_id":
        second["details"]["runner"].clear()
    elif damage == "repeat":
        second["details"]["runner"] = first["details"]["runner"]
    elif damage == "missing":
        play["runners"].pop()
        play["runnerIndex"].pop()
    else:
        first["details"]["rbi"] = False
    assert f"{reason} at plate appearance 37" in _invalid_source(feed, pitches)


@pytest.mark.parametrize(
    ("fault", "message"),
    [
        ("repeated", "repeated batter index"),
        ("unlisted", "unlinked batting line"),
        ("absent", "scoring credit without batting line"),
        ("runs", "runs disagree for batter"),
        ("rbi", "rbi disagree for batter"),
        ("null", "missing or invalid rbi"),
        ("boolean", "missing or invalid runs"),
    ],
)
def test_matching_team_score_cannot_hide_damaged_batting_lines(fault, message):
    feed, pitches = _capture()
    box = feed["liveData"]["boxscore"]["teams"]["home"]

    def line(player):
        return box["players"][f"ID{player}"]["stats"]["batting"]

    if fault == "repeated":
        box["batters"].append(677587)
    elif fault == "unlisted":
        box["batters"].remove(677587)
    elif fault == "absent":
        line(677587).clear()
    elif fault == "null":
        line(677587)["rbi"] = None
    elif fault == "boolean":
        line(800050)["runs"] = False
    else:
        line(677587 if fault == "runs" else 800050)[fault] -= 1
        line(680757)[fault] += 1
    assert message in _invalid_source(feed, pitches)


@pytest.mark.parametrize("stat", ["hits", "doubles", "triples", "homeRuns", "totalBases"])
def test_individual_hits_require_matching_event_types(stat):
    feed, pitches = _capture()
    side = feed["liveData"]["boxscore"]["teams"]["home"]
    lines = [p["stats"]["batting"] for p in side["players"].values() if p["stats"]["batting"]]
    lines[0][stat] += 1
    if any(line[stat] for line in lines[1:]):
        next(line for line in lines[1:] if line[stat])[stat] -= 1
    assert f"{stat} disagree for batter" in _invalid_source(feed, pitches)


def test_hit_credit_wrong_base_preserves_the_hit_total():
    feed, pitches = _capture()
    result = next(p["result"] for p in feed["liveData"]["plays"]["allPlays"] if p["result"]["eventType"] == "double")
    result["eventType"] = "single"
    assert "doubles disagree for batter" in _invalid_source(feed, pitches)


def test_missing_outcome_does_not_count_as_verified_out():
    feed, pitches = _capture()
    del feed["liveData"]["plays"]["allPlays"][0]["result"]["eventType"]
    assert "Missing batting outcome at plate appearance 0" in _invalid_source(feed, pitches)


@pytest.mark.parametrize(
    ("field", "key"),
    [
        ("battersFaced", "plateAppearances"),
        ("hits", "hits"),
        ("strikeOuts", "strikeOuts"),
        ("baseOnBalls", "baseOnBalls"),
        ("hitBatsmen", "hitByPitch"),
    ],
)
def test_team_pitching_requires_agreeing_opponent_batters(field, key):
    feed, pitches = _capture()
    teams = feed["liveData"]["boxscore"]["teams"]
    teams["away"]["teamStats"]["batting"][key] += 1
    assert f"home: {field} disagrees with away {key}" in _invalid_source(feed, pitches)


def test_pitching_outs_are_not_decimal_innings():
    feed, pitches = _capture()
    team = feed["liveData"]["boxscore"]["teams"]["away"]
    team["teamStats"]["pitching"]["inningsPitched"] = "7.3"
    assert "innings do not account for outs" in _invalid_source(feed, pitches)
    team["teamStats"]["pitching"]["inningsPitched"] = "8.0"
    pitching = team["players"][f"ID{team['pitchers'][0]}"]["stats"]["pitching"]
    pitching["outs"] += 3
    pitching["inningsPitched"] = f"{pitching['outs'] // 3}.{pitching['outs'] % 3}"
    assert "individual pitching totals" in _invalid_source(feed, pitches)

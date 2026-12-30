"""WNBA 2026 source slices from wehoop-wnba-stats-raw, wnba_stats/json.

The fixture retains the source schedule flags and, for each endpoint, the
team identifiers and first player's time or first matchup's time. Game
1022600241 has real null teams and zero-ID empty lists under true flags.
"""

import csv
import json
from pathlib import Path

import polars as pl
import pytest

from tools.validation.basketball_tracking import ENDPOINTS, classify, inspect, main


@pytest.fixture
def captures():
    return json.loads((Path(__file__).parent / "fixtures/bball_box_parity/wnba_tracking.json").read_bytes())


@pytest.mark.parametrize("endpoint", ENDPOINTS)
def test_valid_partial_and_empty(captures, endpoint):
    for game, status in (("1022600001", "present"), ("1022600241", "empty")):
        header = captures[game]["schedule"]
        source = captures[game][endpoint]
        team_ids = header["home_team_id"], header["away_team_id"]
        raw = json.dumps(source).encode()
        assert classify(raw, endpoint, game, *team_ids) == status
        assert classify(raw, endpoint, game, *reversed(team_ids)) == "schedule_conflict"
        assert classify(raw[:-5], endpoint, game, *team_ids) == "malformed"
        if status == "present":
            source[ENDPOINTS[endpoint]]["awayTeam"] = None
            assert classify(json.dumps(source).encode(), endpoint, game, *team_ids) == "partial"


def test_invalid_stats_and_duplicate(captures):
    game = "1022600001"
    endpoint = "boxscoreplayertrackv3"
    src = captures[game][endpoint]
    box = src[ENDPOINTS[endpoint]]
    players = box["homeTeam"]["players"]
    args = (endpoint, game, box["homeTeamId"], box["awayTeamId"])
    players.append(players[0])
    assert classify(json.dumps(src).encode(), *args) == "invalid_player"
    players.pop()
    players[0]["statistics"].clear()
    assert classify(json.dumps(src).encode(), *args) == "partial"


def test_report_preserves_good_endpoints(tmp_path, captures):
    captures.pop("clock_capture")
    schedule = tmp_path / "wnba_stats_schedule_master.parquet"
    rows = [v["schedule"] for v in captures.values()]
    pl.DataFrame(rows).write_parquet(schedule)
    for game, entry in captures.items():
        for endpoint in ENDPOINTS:
            folder = tmp_path / "json" / endpoint / "2026"
            folder.mkdir(exist_ok=True, parents=True)
            (folder / f"{game}.json").write_text(json.dumps(entry[endpoint]))
    out = tmp_path / "audit.csv"
    argv = ["--season", "2026", "--league", "wnba", "--root", str(tmp_path), "--out", str(out)]
    assert main(argv) == 1
    with out.open() as src:
        result = list(csv.DictReader(src))
    assert len(result) == 6
    assert all(v["listed"] == "True" for v in result)
    assert [v["status"] for v in result] == ["present"] * 3 + ["empty"] * 3
    assert [v["empty_candidate"] for v in result] == ["False"] * 3 + ["True"] * 3
    assert main(argv) == 2
    pl.DataFrame(rows[:1]).write_parquet(schedule)
    assert main([*argv[:-1], str(tmp_path / "clean.csv")]) == 0
    assert main([*argv[:-1], str(tmp_path / "full.csv"), "--require-opponents"]) == 1
    (tmp_path / "json/boxscoreplayertrackv3/2026/1022600001.json").unlink()
    assert main([*argv[:-1], str(tmp_path / "missing.csv")]) == 1
    pl.DataFrame([rows[0], rows[0]]).write_parquet(schedule)
    assert main([*argv[:-1], str(tmp_path / "ambiguous.csv")]) == 2


def test_noncanonical_minutes_are_distinct_from_missing(captures):
    # 5:60 is the observed value for player 1641656 in WNBA game 1022600003.
    endpoint = "boxscoredefensivev2"
    doc = captures["clock_capture"]
    box = doc[ENDPOINTS[endpoint]]
    assert (
        classify(json.dumps(doc).encode(), endpoint, box["gameId"], box["homeTeamId"], box["awayTeamId"])
        == "noncanonical_clock"
    )


def test_conflicting_empty_team_cannot_enter_recovery_queue(captures):
    game = "1022600241"
    for name, key in ENDPOINTS.items():
        raw = captures[game][name]
        box = raw[key]
        if isinstance(box["homeTeam"], dict):
            box["homeTeam"]["teamId"] = box["awayTeamId"]
            assert classify(json.dumps(raw).encode(), name, game, None, None) == "wrong_team"
            return
    pytest.fail("expected a captured empty team")


@pytest.mark.parametrize("league,season,label", [("nba", 2027, "2026-27"), ("wnba", 2027, "2027")])
def test_schedule_game_id_must_match_league_and_start_year(tmp_path, captures, league, season, label):
    row = dict(captures["1022600001"]["schedule"], season=label)
    pl.DataFrame([row]).write_parquet(tmp_path / f"{league}_stats_schedule_master.parquet")
    with pytest.raises(ValueError, match="schedule game"):
        inspect(tmp_path, league, season)


@pytest.mark.parametrize("value", ["NaN", "Infinity", "1e999", '0, "teamId": 0'])
def test_ambiguous_json_cannot_classify_as_empty(captures, value):
    game = "1022600241"
    name = "boxscoreplayertrackv3"
    raw = json.dumps(captures[game][name]).replace('"teamId": 0', f'"teamId": {value}', 1)
    assert classify(raw.encode(), name, game, None, None) == "malformed"


def test_opposing_players_are_checked_per_matchup(captures):
    game = "1022600001"
    name = "boxscorematchupsv3"
    doc = captures[game][name]
    box = doc[ENDPOINTS[name]]
    player = box["homeTeam"]["players"][0]
    away = box["awayTeam"]["players"][0]

    def status():
        return classify(json.dumps(doc).encode(), name, game, None, None, require_opponents=True)

    # The actual slice has only one player per team. Do not certify a full
    # matchup list from the subset, or claim these opponents are teammates.
    assert status() == "unlisted_opponent"
    player["matchups"][0]["personId"] = player["personId"]
    assert status() == "wrong_opponent"
    player["matchups"][0]["personId"] = away["personId"]
    away["matchups"][0]["personId"] = player["personId"]
    assert status() == "present"
    player["matchups"].append(player["matchups"][0])
    assert status() == "duplicate_matchup"
    player["matchups"].pop()
    player["matchups"][0]["teamId"] = box["homeTeamId"]
    assert status() == "wrong_opponent"
    player["teamId"] = box["awayTeamId"]
    assert status() == "wrong_team"


def test_preserve_empty_player_lists_with_evidence_and_unconfirmed_schedule(tmp_path, captures):
    game = "1022600241"
    entry = captures[game]
    name = "boxscoreplayertrackv3"
    doc = entry[name]
    folder = tmp_path / "json" / name / "2026"
    folder.mkdir(parents=True)
    (folder / f"{game}.json").write_text(json.dumps(doc))
    for change in ({"home_team_id": None}, {"has_" + name: False}, {"has_" + name: None}):
        pl.DataFrame([entry["schedule"] | change]).write_parquet(tmp_path / "wnba_stats_schedule_master.parquet")
        rows = inspect(tmp_path, "wnba", 2026)
        assert not any(row["empty_candidate"] for row in rows)
    box = doc[ENDPOINTS[name]]
    box["homeTeam"]["teamId"] = box["homeTeamId"]
    assert classify(json.dumps(doc).encode(), name, game, None, None) == "partial"
    box["homeTeam"]["teamId"] = 0
    first = captures["1022600001"][name][ENDPOINTS[name]]["homeTeam"]["players"][0]
    box["homeTeam"]["statistics"] = first["statistics"]
    assert classify(json.dumps(doc).encode(), name, game, None, None) == "partial"


def _captured(league: str, endpoint: str) -> dict:
    path = Path(__file__).parents[1] / "fixtures" / f"{league}_stats" / "endpoints" / f"{endpoint}.json"
    return json.loads(path.read_bytes())


def _result(doc: dict, endpoint: str) -> str:
    box = doc[ENDPOINTS[endpoint]]
    return classify(json.dumps(doc).encode(), endpoint, box["gameId"], box["homeTeamId"], box["awayTeamId"])


@pytest.mark.parametrize("league", ["nba", "wnba"])
@pytest.mark.parametrize("endpoint", ENDPOINTS)
def test_captured_stat_families(league: str, endpoint: str) -> None:
    # Two players per team from 0022300061 and 1022600128. WNBA includes
    # ordinary assists and FG% despite zero movement, touches and passes.
    doc = _captured(league, endpoint)
    expected = "zero_tracking" if league == "wnba" and endpoint == "boxscoreplayertrackv3" else "present"
    assert _result(doc, endpoint) == expected


@pytest.mark.parametrize(
    "key, value, expected",
    [
        ("matchupMinutesSort", 44, "clock_conflict"),
        ("matchupMinutesSort", False, "invalid_measurement"),
        ("partialPossessions", -1, "invalid_measurement"),
        ("matchupFieldGoalsMade", True, "invalid_shots"),
        ("matchupFieldGoalsPercentage", 0.33, "invalid_rate"),
        ("percentageTotalTimeBothOn", 1.1, "invalid_rate"),
        ("matchupFreeThrowsAttempted", -1, "invalid_shots"),
        ("playerPoints", 3, "scoring_conflict"),
        ("teamPoints", True, "invalid_count"),
    ],
)
def test_matchup_detail_is_not_validated_by_clock_alone(key, value, expected) -> None:
    endpoint = "boxscorematchupsv3"
    doc = _captured("nba", endpoint)
    matchup = doc[ENDPOINTS[endpoint]]["homeTeam"]["players"][0]["matchups"][0]
    matchup["statistics"][key] = value
    assert _result(doc, endpoint) == expected


def test_defensive_summary_has_only_a_scoring_floor() -> None:
    endpoint = "boxscoredefensivev2"
    doc = _captured("nba", endpoint)
    stats = doc[ENDPOINTS[endpoint]]["homeTeam"]["players"][0]["statistics"]
    # Five makes including two threes, 14 points and no free throw fields.
    assert _result(doc, endpoint) == "present"
    stats["playerPoints"] = 11
    assert _result(doc, endpoint) == "scoring_conflict"
    stats.update(matchupThreePointersAttempted=10, matchupThreePointerPercentage=0.2)
    assert _result(doc, endpoint) == "invalid_shots"
    del stats["matchupThreePointersAttempted"]
    assert _result(doc, endpoint) == "partial"


def test_sample_above_team_total_or_corrupt_team_line() -> None:
    endpoint = "boxscoreplayertrackv3"
    doc = _captured("nba", endpoint)
    team = doc[ENDPOINTS[endpoint]]["homeTeam"]
    team["statistics"]["assists"] = 6  # Two captured players already have seven.
    assert _result(doc, endpoint) == "above_team_total"
    team["statistics"]["assists"] = 7
    assert _result(doc, endpoint) == "present"
    team["statistics"]["contestedFieldGoalPercentage"] = 0
    assert _result(doc, endpoint) == "invalid_rate"
    team["statistics"] = None
    assert _result(doc, endpoint) == "partial"


def test_omitted_assists_are_not_counted_as_zero() -> None:
    endpoint = "boxscoreplayertrackv3"
    doc = _captured("nba", endpoint)
    player = doc[ENDPOINTS[endpoint]]["homeTeam"]["players"][0]
    del player["statistics"]["assists"]
    assert _result(doc, endpoint) == "partial"


def test_missing_team_aggregate_cannot_validate_player_totals() -> None:
    endpoint = "boxscoreplayertrackv3"
    doc = _captured("nba", endpoint)
    del doc[ENDPOINTS[endpoint]]["homeTeam"]["statistics"]
    assert _result(doc, endpoint) == "partial"


@pytest.mark.parametrize("league", ["nba", "wnba"])
def test_matchup_points_cannot_exceed_the_team_or_lose_the_denominator(league):
    endpoint = "boxscorematchupsv3"
    doc = _captured(league, endpoint)
    stats = doc[ENDPOINTS[endpoint]]["homeTeam"]["players"][0]["matchups"][0]["statistics"]
    stats["teamPoints"] = stats["playerPoints"] - 1
    assert _result(doc, endpoint) == "scoring_conflict"
    del stats["teamPoints"]
    assert _result(doc, endpoint) == "partial"


def test_rebound_chances_may_overlap_but_cannot_disappear_or_multiply():
    endpoint = "boxscoreplayertrackv3"
    doc = _captured("nba", endpoint)
    stats = doc[ENDPOINTS[endpoint]]["homeTeam"]["players"][0]["statistics"]
    # Porter has 21 total, not 23. His 15 defensive chances bound the total from below.
    assert _result(doc, endpoint) == "present"
    for changed in (14, 24):
        stats["reboundChancesTotal"] = changed
        assert _result(doc, endpoint) == "invalid_rebound_chances"
    del stats["reboundChancesTotal"]
    assert _result(doc, endpoint) == "partial"


@pytest.mark.parametrize("team", [True, False])
def test_combined_shooting_percentage_uses_attempts_not_an_average(team):
    endpoint = "boxscoreplayertrackv3"
    doc = _captured("nba", endpoint)
    side = doc[ENDPOINTS[endpoint]]["homeTeam"]
    stats = (side if team else side["players"][0])["statistics"]
    stats["fieldGoalPercentage"] = (
        stats["contestedFieldGoalPercentage"] + stats["uncontestedFieldGoalsPercentage"]
    ) / 2
    assert _result(doc, endpoint) == "invalid_rate"
    assert _result(_captured("wnba", endpoint), endpoint) == "zero_tracking"


def test_sample_misses_cannot_exceed_the_team_even_when_makes_and_attempts_fit():
    endpoint = "boxscoreplayertrackv3"
    doc = _captured("nba", endpoint)
    side = doc[ENDPOINTS[endpoint]]["homeTeam"]
    # The two players took 10 contested shots and missed one. Keep the team's rates internally consistent.
    side["statistics"].update(
        contestedFieldGoalsAttempted=23,
        contestedFieldGoalPercentage=1.0,
        fieldGoalPercentage=round(48 / 74, 3),
    )
    assert _result(doc, endpoint) == "above_team_total"
    stats = side["players"][0]["statistics"]
    for key in list(stats):
        if key.startswith("contestedFieldGoal"):
            del stats[key]
    assert _result(doc, endpoint) == "partial"


@pytest.mark.parametrize(("league", "duration"), [("nba", "48:00"), ("wnba", "40:00")])
def test_sampled_minutes_cannot_exceed_the_game_duration(league, duration):
    endpoint = "boxscoreplayertrackv3"
    doc = _captured(league, endpoint)
    stats = doc[ENDPOINTS[endpoint]]["homeTeam"]["players"][0]["statistics"]
    stats["minutes"] = duration
    assert _result(doc, endpoint) == ("present" if league == "nba" else "zero_tracking")
    stats["minutes"] = duration[:-1] + "1"
    assert _result(doc, endpoint) == "clock_conflict"


@pytest.mark.parametrize("field", ["distance", "speed"])
def test_tracking_measurements_cannot_disappear_for_one_player(field):
    endpoint = "boxscoreplayertrackv3"
    doc = _captured("nba", endpoint)
    del doc[ENDPOINTS[endpoint]]["homeTeam"]["players"][0]["statistics"][field]
    assert _result(doc, endpoint) == "partial"


def test_distance_lower_bound_respects_rounding_and_partial_rosters():
    endpoint = "boxscoreplayertrackv3"
    doc = _captured("nba", endpoint)
    side = doc[ENDPOINTS[endpoint]]["homeTeam"]
    assert sum(p["statistics"]["distance"] for p in side["players"]) == pytest.approx(4.60)
    side["statistics"]["distance"] = 4.59
    assert _result(doc, endpoint) == "present"
    side["statistics"]["distance"] = 4.58
    assert _result(doc, endpoint) == "above_team_total"


@pytest.mark.parametrize("league", ["nba", "wnba"])
def test_tracking_durations_must_cover_the_same_game(league):
    endpoint = "boxscoreplayertrackv3"
    doc = _captured(league, endpoint)
    side = doc[ENDPOINTS[endpoint]]["awayTeam"]
    side["statistics"]["minutes"] = "265:00"
    assert _result(doc, endpoint) == "clock_conflict"
    del side["statistics"]
    for player in side["players"]:
        player["statistics"] = {"minutes": player["statistics"]["minutes"]}
    assert _result(doc, endpoint) == "partial"


@pytest.mark.parametrize("league", ["nba", "wnba"])
@pytest.mark.parametrize("defect", ["block", "help", "assist", "missing_points", "missing_fg", "missing_threes"])
def test_partial_shot_context_does_not_hide_conflicts(league, defect):
    endpoint = "boxscorematchupsv3"
    doc = _captured(league, endpoint)
    stats = doc[ENDPOINTS[endpoint]]["homeTeam"]["players"][0]["matchups"][0]["statistics"]
    if defect == "block":
        stats["matchupBlocks"] = stats["matchupFieldGoalsAttempted"] + 1
    elif defect == "help":
        stats["helpBlocks"] = stats["helpFieldGoalsAttempted"] + 1
    elif defect == "assist":
        stats["matchupAssists"] = stats["teamPoints"] // 2
    elif defect == "missing_points":
        del stats["playerPoints"]
        stats["teamPoints"] = 0
    else:
        prefix = "matchupFieldGoals" if defect == "missing_fg" else "matchupThreePointers"
        for k in list(stats):
            if k.startswith(prefix):
                del stats[k]
        stats["playerPoints"] = 0
        stats["matchupFreeThrowsMade"] = stats["matchupFreeThrowsAttempted"] = 1
    assert _result(doc, endpoint) == ("invalid_blocks" if defect in ("block", "help") else "scoring_conflict")


@pytest.mark.parametrize("league", ["nba", "wnba"])
@pytest.mark.parametrize(
    ("endpoint", "prefix"),
    [
        ("boxscorematchupsv3", "helpFieldGoals"),
        ("boxscorematchupsv3", "percentageOffensiveTotalTime"),
        ("boxscorematchupsv3", "matchupMinutesSort"),
        ("boxscorematchupsv3", "matchupFreeThrows"),
        ("boxscoredefensivev2", "partialPossessions"),
        ("boxscoredefensivev2", "defensiveRebounds"),
        ("boxscoredefensivev2", "matchupFieldGoalPercentage"),
    ],
)
def test_unbalanced_coverage_in_either_roster_is_partial(league, endpoint, prefix):
    doc = _captured(league, endpoint)
    player = doc[ENDPOINTS[endpoint]]["awayTeam"]["players"][-1]
    detail = player.get("matchups", [player])[-1]["statistics"]
    for field in list(detail):
        if field.startswith(prefix):
            del detail[field]
    assert _result(doc, endpoint) == "partial"


def test_rate_alias_and_provider_extension_do_not_change_coverage():
    endpoint = "boxscoredefensivev2"
    doc = _captured("nba", endpoint)
    detail = doc[ENDPOINTS[endpoint]]["awayTeam"]["players"][-1]["statistics"]
    detail["matchupFieldGoalsPercentage"] = detail.pop("matchupFieldGoalPercentage")
    detail["unrelatedNewField"] = 1
    assert _result(doc, endpoint) == "present"

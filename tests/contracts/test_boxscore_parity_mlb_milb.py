"""The cross-company baseball box check, on one real game (718399, 2023-04-29) as MLB.com, ESPN, Yahoo and Statcast wrote it."""

from __future__ import annotations

import copy
import gzip
import json
import re
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from tools.validation.checks import boxscore_parity_mlb_milb as box

FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "mlb_release" / "company_boxes_718399.json.gz"


@pytest.fixture(scope="module")
def game() -> dict[str, Any]:
    return json.loads(gzip.decompress(FIXTURE.read_bytes()))


def _wrong(plays: box.Lines, official: box.Lines, checked: int) -> list[tuple[str, str, int, int]]:
    rows = box.compare_lines(plays, official)
    assert len(rows) == checked  # nothing dropped out of the comparison
    return [r for r in rows if r[2] != r[3]]


def test_mlb_plays_close_to_every_companys_box(game: dict[str, Any]) -> None:
    ours = box.feed_lines(game["mlb"])
    assert ours["away"]["h"] + ours["home"]["h"] == 24
    assert _wrong(ours, box.feed_box_lines(game["mlb"]), 28) == []
    assert _wrong(ours, box.espn_box_lines(game["espn"]), 24) == []
    assert _wrong(ours, box.yahoo_box_lines(game["yahoo"]), 6) == []


def test_other_companies_plays_close_to_mlbs_box(game: dict[str, Any]) -> None:
    official = box.feed_box_lines(game["mlb"])
    espn = [(p["period"]["type"] == "Top", p.get("text") or "") for p in game["espn"]["plays"]]
    assert (
        _wrong(box.company_play_lines(espn, (game["yahoo"]["awayScore"], game["yahoo"]["homeScore"])), official, 22)
        == []
    )
    yahoo = [
        (p["gamePeriod"]["shortDisplayName"].startswith("Top"), re.sub(r"\[mlb\.p\.(\d+)\]", r"P\1", p["text"]))
        for p in game["yahoo"]["playByPlay"]
        if p["playTypeId"] in {"RESULT", "RUNNER"}
    ]
    assert (
        _wrong(box.company_play_lines(yahoo, (game["yahoo"]["awayScore"], game["yahoo"]["homeScore"])), official, 22)
        == []
    )
    assert _wrong(box.statcast_lines(pl.DataFrame(game["statcast"], infer_schema_length=None)), official, 18) == []


def test_a_lost_play_shows(game: dict[str, Any]) -> None:
    short = copy.deepcopy(game["mlb"])
    plays = short["liveData"]["plays"]["allPlays"]
    plays.remove(next(p for p in plays if p["result"]["eventType"] == "home_run"))
    wrong = {r[1] for r in _wrong(box.feed_lines(short), box.espn_box_lines(game["espn"]), 24)}
    assert {"ab", "r", "h", "hr", "rbi"} <= wrong


@pytest.mark.parametrize(
    ("text", "result"),
    [
        ("Mayo struck out looking.", "so"),
        ("Durbin walked, Mayer to second, Story to third.", "bb"),
        ("S Podsednik grounded into double play, second to shortstop to first, D DeJesus out at second.", "out"),
        ("Hernández doubled to left on fan interference.", "2b"),
        ("Ohtani reached first base on catcher's interference.", "ci"),
        ("L Nix doubled to deep left, R Hernandez to third.", "2b"),
        ("Paredes hit sacrifice fly to center, Peña scored.", "sac"),
        ("P60129 popped out to second", "out"),
        ("M Aviles singled to right, J Kendall to second.", "1b"),
        ("C Jones to second on wild pitch by M Batista.", None),
        ("N Cruz out at second on runner's fielder's choice.", None),
        ("P60129 to second", None),
        ("Marte picked off and caught stealing first.", None),
    ],
)
def test_batter_result_reads_real_wordings(text: str, result: str | None) -> None:
    assert box.batter_result(text) == result


def test_a_dropped_foul_is_an_error_and_a_shared_error_counts_once() -> None:
    def move(runner: int) -> dict[str, Any]:
        credit = {"player": {"id": 9}, "credit": "f_throwing_error"}
        return {
            "movement": {"start": None, "end": "1B", "isOut": False},
            "details": {"eventType": "field_error", "playIndex": 3, "runner": {"id": runner}},
            "credits": [credit],
        }

    play = {
        "result": {"eventType": "field_error"},
        "about": {"halfInning": "top"},
        "matchup": {"batter": {"id": 1}, "pitcher": {"id": 2}},
        "runners": [move(1), move(5)],
        "playEvents": [{"details": {"eventType": "error"}}, {"details": {}}],
    }
    payload = {
        "gamePk": 1,
        "gameData": {"teams": {"away": {"id": 100}, "home": {"id": 200}}},
        "liveData": {"plays": {"allPlays": [play]}},
    }
    lines = box.feed_lines(payload)
    assert (lines["home"]["e"], lines["away"]["e"]) == (2, 0)


@pytest.mark.parametrize(
    ("play", "caught", "errors"),
    [
        ("safe_on_error", 1, 1),  # the fielder dropped the throw: still a caught stealing, and an error
        ("ordinary_caught_stealing", 1, 0),
        ("trailing_runner", 1, 0),  # a second runner moved up on the same event: one caught stealing, not two
        ("catcher_interference", 0, 1),  # charged to the catcher as an error
        ("infield_interference", 0, 1),
        ("interference_listed_twice", 0, 1),  # an infielder's, on the runner's row and as a line of the at-bat
    ],
)
def test_charges_the_box_makes_when_nobody_is_out(play: str, caught: int, errors: int) -> None:
    payload = json.loads(gzip.decompress(FIXTURE.with_name("mlb_feed_plays_charged.json.gz").read_bytes()))[play]
    top = payload["liveData"]["plays"]["allPlays"][0]["about"]["isTopInning"]
    batting, fielding = ("away", "home") if top else ("home", "away")
    lines = box.feed_lines(payload)
    assert (lines[batting]["cs"], lines[fielding]["e"]) == (caught, errors)
    assert (lines[fielding]["cs"], lines[batting]["e"]) == (0, 0)


@pytest.mark.parametrize("event", ["caught_stealing_2b", "pickoff_1b", "pickoff_caught_stealing_home"])
def test_runner_ending_an_inning_does_not_cost_the_batter_an_at_bat(game: dict[str, Any], event: str) -> None:
    pitches = pl.DataFrame(game["statcast"], infer_schema_length=None)
    before = box.statcast_lines(pitches)
    out = pitches.filter(pl.col("events") == "field_out").row(0, named=True)
    side = "away" if out["inning_topbot"] == "Top" else "home"
    target = (pl.col("at_bat_number") == out["at_bat_number"]) & (pl.col("events") == "field_out")
    changed = pitches.with_columns(events=pl.when(target).then(pl.lit(event)).otherwise("events"))
    before[side]["ab"] -= 1
    assert box.statcast_lines(changed) == before


def test_statcast_uses_last_score_even_after_a_correction(game: dict[str, Any]) -> None:
    pitches = pl.DataFrame(game["statcast"], infer_schema_length=None)
    prior = pl.col("at_bat_number") == pl.col("at_bat_number").min()
    corrected = pitches.with_columns(post_home_score=pl.when(prior).then(2).otherwise("post_home_score"))
    assert box.statcast_lines(corrected.reverse()) == box.statcast_lines(pitches)
    missing = pitches.with_columns(post_home_score=pl.when(pl.col("at_bat_number") < 87).then("post_home_score"))
    with pytest.raises(ValueError, match="whole count"):
        box.statcast_lines(missing)


def test_statcast_rejects_ambiguous_order_identity_and_result(game: dict[str, Any]) -> None:
    pitches = pl.DataFrame(game["statcast"], infer_schema_length=None)
    for invalid in (
        pl.concat([pitches, pitches.head(1)]),
        pitches.with_columns(game_pk=pl.col("at_bat_number")),
        pitches.with_columns(pitch_number=pl.lit(None, dtype=pl.Int64)),
        pitches.with_columns(inning_topbot=pl.lit(None, dtype=pl.String)),
        pitches.with_columns(events=pl.lit("unknown")),
    ):
        with pytest.raises(ValueError, match="Statcast"):
            box.statcast_lines(invalid)


def test_unreported_errors_and_bad_batting_cells_cannot_become_zero(game: dict[str, Any]) -> None:
    mlb = copy.deepcopy(game["mlb"])
    del mlb["liveData"]["boxscore"]["teams"]["away"]["teamStats"]["fielding"]["errors"]
    with pytest.raises(ValueError, match="fielding errors"):
        box.feed_box_lines(mlb)
    yahoo = copy.deepcopy(game["yahoo"])
    yahoo["awayTeamGameStats"]["stats"][0]["value"] = False
    with pytest.raises(ValueError, match="whole count"):
        box.yahoo_box_lines(yahoo)
    espn = copy.deepcopy(game["espn"])
    stats = espn["boxscore"]["teams"][0]["statistics"][0]["stats"]
    at_bats = next(s for s in stats if s["name"] == "atBats")
    at_bats["displayValue"] = 0
    side = espn["boxscore"]["teams"][0]["homeAway"]
    assert box.espn_box_lines(espn)[side]["ab"] == 0
    at_bats["displayValue"] = "0.5"
    with pytest.raises(ValueError, match="whole count"):
        box.espn_box_lines(espn)


def test_feed_requires_matching_team_ids(game: dict[str, Any]) -> None:
    payload = copy.deepcopy(game["mlb"])
    teams = payload["liveData"]["boxscore"]["teams"]
    teams["home"], teams["away"] = teams["away"], teams["home"]
    with pytest.raises(ValueError, match="away MLB team ID"):
        box.feed_box_lines(payload)
    ids = payload["gameData"]["teams"]
    ids["home"]["id"] = ids["away"]["id"]
    for extract in (box.feed_box_lines, box.feed_lines):
        with pytest.raises(ValueError, match="distinct positive"):
            extract(payload)


def test_missing_or_repeated_batters_are_not_zero_or_double_counted(game: dict[str, Any]) -> None:
    payload = copy.deepcopy(game["mlb"])
    players = payload["liveData"]["boxscore"]["teams"]["home"]["players"]
    players["duplicate"] = next(p for p in players.values() if p["stats"].get("batting"))
    with pytest.raises(ValueError, match="repeated home batter"):
        box.feed_box_lines(payload)
    players.clear()
    with pytest.raises(ValueError, match="missing home batting"):
        box.feed_box_lines(payload)


@pytest.mark.parametrize("value", [None, False, -1, 0.5, ""])
def test_invalid_player_counts_do_not_disappear_in_team_totals(game: dict[str, Any], value: Any) -> None:
    payload = copy.deepcopy(game["mlb"])
    players = payload["liveData"]["boxscore"]["teams"]["away"]["players"]
    player = next(p for p in players.values() if p["stats"].get("batting"))
    player["stats"]["batting"]["hits"] = value
    with pytest.raises(ValueError, match="invalid away batter .* hits"):
        box.feed_box_lines(payload)


def test_missing_hitter_shows_against_a_reported_team_total(game: dict[str, Any]) -> None:
    payload = copy.deepcopy(game["mlb"])
    team = payload["liveData"]["boxscore"]["teams"]["away"]
    # The trimmed MLB capture omits team batting totals. Use the same game's ESPN box.
    team["teamStats"]["batting"] = {"hits": box.espn_box_lines(game["espn"])["away"]["h"]}
    assert box.feed_box_lines(payload) == box.feed_box_lines(game["mlb"])
    players = team["players"]
    hitter = next(key for key, player in players.items() if (player["stats"].get("batting") or {}).get("hits"))
    del players[hitter]
    with pytest.raises(ValueError, match="away hits differs"):
        box.feed_box_lines(payload)


def test_damaged_play_identity_is_rejected_before_awarding_stats(game: dict[str, Any]) -> None:
    payload = copy.deepcopy(game["mlb"])
    plays = payload["liveData"]["plays"]["allPlays"]
    plays[0]["about"]["isTopInning"] = False
    with pytest.raises(ValueError, match="half-inning"):
        box.feed_lines(payload)
    plays[0]["about"].update(isTopInning=True, atBatIndex=0)
    plays.append(plays[0].copy())
    with pytest.raises(ValueError, match="repeated MLB at-bat"):
        box.feed_lines(payload)
    plays.clear()
    with pytest.raises(ValueError, match="missing MLB plays"):
        box.feed_lines(payload)


def test_company_plays_require_two_offenses_and_valid_scores(game: dict[str, Any]) -> None:
    plays = [(p["period"]["type"] == "Top", p.get("text") or "") for p in game["espn"]["plays"]]
    score = game["yahoo"]["awayScore"], game["yahoo"]["homeScore"]
    with pytest.raises(ValueError, match="missing company batting"):
        box.company_play_lines((p for p in plays if p[0]), score)
    with pytest.raises(ValueError, match="whole count"):
        box.company_play_lines(plays, (score[0], False))

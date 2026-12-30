"""Yahoo basketball play-by-play: saved games against their box scores, and each reading rule on its own."""

from __future__ import annotations

import collections
import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse._yahoo_basketball import PBP_SCHEMA, parse_yahoo_basketball_pbp
from sportsdataverse.mbb import yahoo_mbb_pbp
from sportsdataverse.nba import yahoo_nba_pbp
from sportsdataverse.wbb import yahoo_wbb_pbp
from sportsdataverse.wnba import yahoo_wnba_pbp

FIXTURES = Path(__file__).parents[1] / "fixtures" / "yahoo_basketball"
BOX = json.loads((FIXTURES / "box.json").read_text(encoding="utf-8"))
GETTER = "sportsdataverse.providers.yahoo.yahoo_shangrila.yahoo_playbook_boxscore"

#: Team totals Yahoo cannot give: no assists or blocks in college before 2022-23, and one foul it never listed.
MISSING = {
    ("ncaab.g.202111180577", side, stat): 0 for side in ("home", "away") for stat in ("ast", "blk")
} | {("ncaaw.g.202302110617", "away", "pf"): 16}  # fmt: skip


def _load(game_id: str) -> dict:
    return json.loads(gzip.decompress((FIXTURES / f"{game_id}.json.gz").read_bytes()))


def _totals(rows: list[dict]) -> dict:
    t: dict = collections.defaultdict(collections.Counter)
    for r in rows:
        if r["is_repeat"]:
            continue
        me = {r["home_team_id"]: "home", r["away_team_id"]: "away"}.get(r["team_id"])
        opp = {"home": "away", "away": "home"}.get(me)
        shot = {1: "ft", 2: "fg", 3: "fg"}.get(r["shot_value"])
        if shot:
            t[me][f"{shot}a"] += 1
            t[me][f"{shot}m"] += r["is_made"]
            t[me]["pts"] += r["shot_value"] * r["is_made"]
        if r["shot_value"] == 3:
            t[me]["fg3a"] += 1
            t[me]["fg3m"] += r["is_made"]
        t[me]["ast"] += r["assist_player_id"] is not None
        t[opp]["blk"] += r["block_player_id"] is not None
        t[opp]["stl"] += r["play_type"] == "STEAL"
        if r["player_id"]:
            t[me]["orb"] += r["rebound_type"] == "offensive"
            t[me]["drb"] += r["rebound_type"] == "defensive"
            t[me]["tov"] += r["is_turnover"]
            t[me]["pf"] += r["is_technical"] is False
    return t


@pytest.mark.parametrize("game_id", sorted(BOX))
def test_team_totals_equal_the_box(game_id: str) -> None:
    got = _totals(parse_yahoo_basketball_pbp(_load(game_id)))
    for side, stats in BOX[game_id].items():
        want = {k: MISSING.get((game_id, side, k), v) for k, v in stats.items()}
        assert {k: got[side][k] for k in want} == want, side


def _game(plays: list[dict]) -> dict:
    """A payload with players 1 and 2 at home, 8 and 9 away; ``plays`` oldest first."""
    lineup = [[{"player": {"playerId": f"nba.p.{n}", "displayName": f"P{n}"}} for n in ns] for ns in ((1, 2), (8, 9))]
    return {
        "gameId": "nba.g.1",
        "homeTeamId": "nba.t.1",
        "awayTeamId": "nba.t.2",
        "homeTeamLineup": [*lineup[0], {"player": None}],
        "awayTeamLineup": lineup[1],
        "playByPlay": [{"period": 1, "gameClock": "5:00", "teamId": "nba.t.1", **p} for p in reversed(plays)],
    }


def _foul(play_id: int, clock: str, who: int | None = 1, kind: str = "PERSONAL", text: str | None = None) -> dict:
    said = text or ("Personal foul" + (f" on [nba.p.{who}]" if who else ""))
    info = {"foulTypeId": f"FOUL_{kind}", "foulingPlayerId": f"nba.p.{who or 0}", "fouledPlayerId": "nba.p.0"}
    return {"playId": play_id, "playTypeId": "FOUL", "gameClock": clock, "text": said, "playInfo": info}


def _shot(play_id: int, text: str, points: int, made: bool = True, **info: str) -> dict:
    said = {"points": points, "ifShotMade": made, "shootingPlayerId": "nba.p.1", **info}
    return {"playId": play_id, "playTypeId": "SHOT", "text": text, "playInfo": said}


def _repeats(*plays: dict) -> list[bool]:
    return [r["is_repeat"] for r in parse_yahoo_basketball_pbp(_game(list(plays)))]


def test_final_version_replaces_the_live_ones() -> None:
    live = _foul(50_000_001, "3:47", None), _foul(50_000_002, "3:45")
    assert _repeats(*live, _foul(50_100_000, "3:44")) == [True, True, False]


def test_a_live_foul_far_from_the_final_one_is_its_own_foul() -> None:
    assert _repeats(_foul(50_000_001, "3:45", 1), _foul(50_100_000, "3:20", 2)) == [False, False]


def test_live_versions_without_a_final_one_keep_the_last() -> None:
    assert _repeats(_foul(50_000_001, "3:47", None), _foul(50_000_002, "3:45")) == [True, False]
    assert _repeats(_foul(50_000_001, "3:47", 1), _foul(50_000_002, "3:45", None)) == [False, True]


def test_a_shot_between_two_fouls_keeps_both() -> None:
    shot = _shot(50_050_000, "[nba.p.1] misses a layup", 2, made=False)
    assert _repeats(_foul(50_000_001, "3:47"), shot, _foul(50_100_000, "3:45")) == [False, False, False]


def test_two_players_whistled_together_are_two_fouls() -> None:
    assert _repeats(_foul(1001, "3:45", 1), _foul(1002, "3:45", 8)) == [False, False]
    assert _repeats(_foul(1001, "3:45"), _foul(1002, "3:45", kind="TECHNICAL", text="Technical foul on [nba.p.1]")) == [
        False,
        False,
    ]


def test_the_same_words_on_one_clock_reading_are_one_play() -> None:
    first = _shot(1002, "[nba.p.1] misses the first free throw", 1, made=False)
    again = _shot(1004, "[nba.p.1] misses the first free throw", 1, made=False)
    trip = _foul(1001, "5:00", 8, text="Personal foul on [nba.p.8]. [nba.p.1] to shoot 2 free throws")
    assert _repeats(trip, first, _foul(1003, "5:00", 8), again) == [False, False, True, True]
    made = "[nba.p.1] makes a 26-foot three-pointer"
    assert _repeats(_shot(1001, made, 3), _shot(1002, made, 3)) == [False, True]


def test_plays_that_can_happen_twice_are_not_repeats() -> None:
    throw = "[nba.p.1] hits a free throw"
    assert _repeats(_shot(1001, throw, 1), _shot(1002, throw, 1)) == [False, False]
    tip = "[nba.p.1] misses a tip shot"
    assert _repeats(_shot(1001, tip, 2, made=False), _shot(1002, tip, 2, made=False)) == [False, False]


def test_the_final_version_wins_when_the_live_one_has_the_same_words() -> None:
    # nba.g.2026031816, 6:12 of the 4th: the delay of game technical must not take the live foul's place
    late = _foul(50_050_000, "3:45", None, "DELAY_TECHNICAL", "Delay of game")
    assert _repeats(_foul(50_000_001, "3:45"), late, _foul(50_100_000, "3:45")) == [True, False, False]
    assert _repeats(_foul(50_000_001, "3:45"), late) == [False, False]


def test_a_foul_listed_again_between_its_free_throws_is_one_foul() -> None:
    full = _foul(3124, "1:46", text="Personal foul on [nba.p.1]. [nba.p.8] to shoot 2 free throws")
    throw = _shot(3125, "[nba.p.8] makes the first free throw", 1)
    assert _repeats(full, throw, _foul(3126, "1:46")) == [False, False, True]


def test_one_player_can_foul_twice_on_one_clock_reading() -> None:
    # nba.g.2016022620, 3:47 of the 3rd (two personal fouls); nba.g.2014051811, 9:22 (a shooting foul and a flagrant)
    assert _repeats(_foul(294, "3:47"), _foul(295, "3:47")) == [False, False]
    assert _repeats(_foul(319, "9:22", kind="SHOOTING"), _foul(320, "9:22", kind="FLAGRANT_TYPE_1")) == [False, False]
    # from 2022-23 the same rows are versions of one foul
    assert _repeats(_foul(50_000_001, "3:47"), _foul(50_000_002, "3:47")).count(True) == 1


def test_a_row_already_marked_still_shows_the_unnamed_one_is_the_same_play() -> None:
    """nba.g.2025122326, rows 501 to 503."""
    lost = {"playTypeId": "TURNOVER", "gameClock": "3:45", "playInfo": {}}
    unnamed = {**lost, "playId": 122_086_001, "text": "Turnover: Turnover"}
    named = {**lost, "playId": 122_086_002, "text": "Turnover: Turnover on [nba.p.1]"}
    shot = _shot(122_087_000, "[nba.p.8] misses a layup", 2, made=False)
    assert _repeats(unnamed, named, shot, {**named, "playId": 122_090_000}) == [True, True, False, False]


@pytest.mark.parametrize("kind", ["SHOT", "REBOUND", "JUMPBALL", "PERIOD"])
def test_two_unnamed_turnovers_need_live_play_between_them(kind: str) -> None:
    lost = {"playTypeId": "TURNOVER", "text": "Turnover: Shot clock violation", "playInfo": {}}
    live = {"playId": 1002, "playTypeId": kind, "text": "play", "playInfo": {"points": 2, "ifShotMade": False}}
    assert _repeats({"playId": 1001, **lost}, {"playId": 1003, **lost}).count(True) == 1
    assert _repeats({"playId": 1001, **lost}, live, {"playId": 1003, **lost}) == [False, False, False]


def test_old_ids_need_the_same_clock_to_be_one_whistle() -> None:
    assert _repeats(_foul(1001, "3:47", None), _foul(1002, "3:45")) == [False, False]
    assert _repeats(_foul(1001, "3:45", None), _foul(1002, "3:45")) == [True, False]


def test_every_column_of_a_shot_and_a_foul() -> None:
    shot = _shot(
        1001,
        "[nba.p.1] makes a 26-foot three-pointer. [nba.p.2] assists",
        3,
        assistingPlayerId="nba.p.2",
        sideOfBasket="RIGHT",
        sidelineOffsetPercentage="0.25",
        baselineOffsetPercentage="0.75",
    )
    foul = _foul(1002, "0:30.5", kind="SHOOTING")
    foul["playInfo"]["fouledPlayerId"] = "nba.p.8"
    score = {"homeScore": 3, "awayScore": 2, "period": 2}
    rows = parse_yahoo_basketball_pbp(_game([{**shot, **score}, {**foul, **score}]))
    game = {"game_id": "nba.g.1", "home_team_id": "nba.t.1", "away_team_id": "nba.t.2", "is_repeat": False}
    game |= {"period": 2, "home_score": 3, "away_score": 2, "team_id": "nba.t.1", "player_id": "nba.p.1"}
    game |= {"player_name": "P1", "is_turnover": False}
    blank = dict.fromkeys(PBP_SCHEMA)
    assert rows[0] == blank | game | {
        "play_id": 1001,
        "play_number": 1,
        "clock": "5:00",
        "clock_seconds": 300.0,
        "play_type": "SHOT",
        "text": "P1 makes a 26-foot three-pointer. P2 assists",
        "is_field_goal": True,
        "is_free_throw": False,
        "is_made": True,
        "shot_value": 3,
        "shot_distance": 26,
        "assist_player_id": "nba.p.2",
        "assist_player_name": "P2",
        "side_of_basket": "right",
        "sideline_offset": 0.25,
        "baseline_offset": 0.75,
    }
    assert rows[1] == blank | game | {
        "play_id": 1002,
        "play_number": 2,
        "clock": "0:30.5",
        "clock_seconds": 30.5,
        "play_type": "FOUL",
        "text": "Personal foul on P1",
        "is_field_goal": False,
        "is_free_throw": False,
        "foul_type": "shooting",
        "is_technical": False,
        "fouled_player_id": "nba.p.8",
        "fouled_player_name": "P8",
    }


def test_a_temporary_player_id_becomes_the_real_one() -> None:
    """wnba.g.20220506009: the texts call Crystal Dangerfield 900201, ``playInfo`` 6373."""
    shot = _shot(1001, "[nba.p.900201] misses a layup", 2, made=False)
    lost = {"playId": 1002, "playTypeId": "TURNOVER", "text": "[nba.p.900201] turnover", "playInfo": {}}
    rows = parse_yahoo_basketball_pbp(_game([shot, {**lost, "teamId": "nba.t.2"}]))
    assert [(r["player_id"], r["player_name"], r["team_id"]) for r in rows] == [("nba.p.1", "P1", "nba.t.1")] * 2
    assert rows[1]["text"] == "P1 turnover"


def test_a_steal_from_a_player_no_lineup_has_goes_to_the_other_team() -> None:
    steal = {"playId": 1, "playTypeId": "STEAL", "text": "[nba.p.8] steals the ball from [nba.p.77]", "playInfo": {}}
    assert parse_yahoo_basketball_pbp(_game([steal]))[0]["team_id"] == "nba.t.1"


def test_nobodys_team_is_null() -> None:
    timeout = {"playId": 1, "playTypeId": "TIMEOUT", "text": "Official timeout", "teamId": "nba.t.0"}
    assert parse_yahoo_basketball_pbp(_game([timeout]))[0]["team_id"] is None


def test_odd_plays_do_not_break_the_game() -> None:
    bare = {"playTypeId": "SHOT", "text": "[nba.p.1] makes a layup", "playInfo": None}
    throw = {"playTypeId": "SHOT", "text": "[nba.p.1] makes a free throw", "playInfo": None}
    game = _game([{**bare, "playId": "1001"}, {**throw, "playId": "x"}])
    game["playByPlay"].append(None)
    rows = parse_yahoo_basketball_pbp(game)
    assert [(r["play_id"], r["is_made"], r["is_field_goal"], r["shot_value"]) for r in rows] == [
        (1001, None, True, None),
        (None, None, False, None),
    ]


def test_play_info_settles_what_the_text_leaves_out() -> None:
    throw = _shot(1001, "[nba.p.1] makes a 15-foot shot in the lane", 1)
    miss = _shot(1002, "[nba.p.1] misses a 12-foot jumper", 2, made=False, blockerId="nba.p.8")
    free, blocked = parse_yahoo_basketball_pbp(_game([throw, miss]))
    assert (free["is_free_throw"], free["is_field_goal"], free["shot_value"]) == (True, False, 1)
    assert (blocked["block_player_id"], blocked["block_player_name"], blocked["shot_distance"]) == ("nba.p.8", "P8", 12)
    assert blocked["assist_player_id"] is None


def test_a_steal_is_charged_to_the_team_that_lost_the_ball() -> None:
    steal = {"playId": 1, "playTypeId": "STEAL", "text": "[nba.p.8] steals the ball from [nba.p.1]", "playInfo": {}}
    (row,) = parse_yahoo_basketball_pbp(_game([{**steal, "teamId": "nba.t.2"}]))
    assert (row["team_id"], row["player_name"], row["steal_player_name"], row["is_turnover"]) == (
        "nba.t.1",
        "P1",
        "P8",
        True,
    )
    assert row["text"] == "P8 steals the ball from P1"


@pytest.mark.parametrize("with_turnover_row", [True, False])
def test_a_short_steal_names_the_thief_only_beside_a_turnover(with_turnover_row: bool) -> None:
    steal = {"playId": 2, "playTypeId": "STEAL", "teamId": "nba.t.2", "text": "[nba.p.8] steal", "playInfo": {}}
    lost = {"playId": 1, "playTypeId": "TURNOVER", "text": "[nba.p.1] turnover", "playInfo": {}}
    row = parse_yahoo_basketball_pbp(_game([lost, steal] if with_turnover_row else [steal]))[-1]
    if with_turnover_row:
        assert (row["steal_player_name"], row["player_name"], row["team_id"]) == ("P8", None, "nba.t.1")
    else:
        assert (row["steal_player_name"], row["player_name"], row["team_id"]) == (None, "P8", "nba.t.2")
    assert row["is_turnover"] is not with_turnover_row


@pytest.mark.parametrize(
    ("text", "kind"),
    [
        ("Turnover: Traveling on [nba.p.1]", "traveling"),
        ("Turnover: Shot clock violation", "shot clock violation"),
        ("Turnover: Turnover on [nba.p.1]", None),
        ("[nba.p.1] turnover", None),
        ("Bad pass by [nba.p.1]", "bad pass"),
        ("[nba.p.1] goes out of bounds", "out of bounds"),
        ("[nba.p.1] loses the ball", "lost ball"),
    ],
)
def test_turnover_type(text: str, kind: str | None) -> None:
    play = {"playId": 1, "playTypeId": "TURNOVER", "text": text, "playInfo": {}}
    assert parse_yahoo_basketball_pbp(_game([play]))[0]["turnover_type"] == kind


def test_correction_clock_cutoff_and_missing_clock() -> None:
    from sportsdataverse._yahoo_basketball import _near

    plays = {row["play_id"]: row for row in parse_yahoo_basketball_pbp(_load("nba.g.2026022601"))}
    earlier, final = plays[112839001], plays[112901000]
    assert earlier["clock_seconds"] - final["clock_seconds"] == 4
    assert _near(earlier, final) is True
    assert earlier["is_repeat"] and not final["is_repeat"]
    assert _near(plays[91679001], plays[91764000]) is False  # five seconds
    assert _near(dict(earlier, clock_seconds=None), final) is True
    assert _near(final, dict(earlier, clock_seconds=None)) is True


def test_clock_seconds() -> None:
    rows = parse_yahoo_basketball_pbp(_game([_foul(1, "3:45"), _foul(2, ":44.1", 8), _foul(3, "", 2)]))
    assert [r["clock_seconds"] for r in rows] == [225.0, 44.1, None]


@pytest.mark.parametrize(
    ("fetch", "flag"),
    [
        (yahoo_nba_pbp, "is_pro_basketball"),
        (yahoo_wnba_pbp, "is_pro_basketball"),
        (yahoo_mbb_pbp, "is_college_basketball"),
        (yahoo_wbb_pbp, "is_college_basketball"),
    ],
)
def test_wrappers(monkeypatch: pytest.MonkeyPatch, fetch, flag: str) -> None:
    sent = {}

    def fake(**kwargs):
        sent.update(kwargs)
        return _load("nba.g.2026022601")

    monkeypatch.setattr(GETTER, fake)
    frame = fetch("nba.g.2026022601", timeout=5)
    assert sent == {"game_id": "nba.g.2026022601", "return_parsed": False, flag: "true", "timeout": 5}
    assert frame.schema == pl.Schema(PBP_SCHEMA) and frame.height > 400
    assert frame["play_number"].to_list() == list(range(1, frame.height + 1))
    assert fetch("nba.g.2026022601", return_as_pandas=True).shape == frame.shape
    assert "data" in fetch("nba.g.2026022601", return_parsed=False)


@pytest.mark.parametrize("payload", [{"data": {"games": []}}, {"data": {"games": [{"playByPlay": []}]}}, {}])
def test_no_plays_gives_the_columns_and_no_rows(monkeypatch: pytest.MonkeyPatch, payload: dict) -> None:
    monkeypatch.setattr(GETTER, lambda **_: payload)
    frame = yahoo_nba_pbp("nba.g.1")
    assert frame.height == 0 and frame.schema == pl.Schema(PBP_SCHEMA)

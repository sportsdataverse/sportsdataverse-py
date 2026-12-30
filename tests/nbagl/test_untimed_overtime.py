"""G League overtimes, on eight real games: 2:00 ones, ones without a clock, and ones that count down from 99:00.

Also fourth quarters without a clock, made from the timed ones of the same games.

Capture notes: ``tests/fixtures/nbagl_engine/README.md``.
"""

import gzip
import json
import pathlib
from typing import Any

import polars as pl
import pytest

import sportsdataverse.nbagl.nbagl_engine as G
from sportsdataverse._basketball_possession_context import v3_possession_context
from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload
from sportsdataverse.nba.nba_lineups import (
    _on_court_rotation_else_pbp,
    boxscore_home_away,
    parse_rotation_resultsets,
    players_on_court_from_rotation,
)
from sportsdataverse.nba.nba_play_context import add_play_context, build_play_context_shots
from sportsdataverse.nba.nba_possessions import build_possessions

FIXTURES = pathlib.Path("tests/fixtures/nbagl_engine/overtime")
TWO_MINUTES = ("2022100419", "2052100022")
FROM_99 = {"2022200007": 167.0, "2022500001": 153.0}  # seconds played, the first clock less the last
#: Overtime possessions, counted by reading each game's plays.
NO_CLOCK = {"2052200047": 11, "2022400023": 15, "2052400011": 15, "2022500047": 14}
GAMES = (*TWO_MINUTES, *FROM_99, *NO_CLOCK)
SLOTS = [f"{side}_player_{i}" for side in ("home", "away") for i in range(1, 6)]
OVERTIME = pl.col("period") > 4


def _raw(gid: str, endpoint: str) -> dict[str, Any]:
    return json.loads(gzip.decompress((FIXTURES / gid / f"{endpoint}.json.gz").read_bytes()))


def _enhanced(gid: str) -> pl.DataFrame:
    return enhanced_pbp_from_payload(_raw(gid, "playbyplayv3"), league_id="20")


def _with_lineups(gid: str, enhanced: pl.DataFrame | None = None) -> pl.DataFrame:
    enhanced, box = _enhanced(gid) if enhanced is None else enhanced, _raw(gid, "boxscoretraditionalv3")
    home, away = boxscore_home_away(box)
    rotation = parse_rotation_resultsets(_raw(gid, "gamerotation"))
    lineups = _on_court_rotation_else_pbp(enhanced, rotation, box, home_team_id=home, away_team_id=away, league_id="20")
    return enhanced.join(lineups.select("order_index", *SLOTS), on="order_index", validate="1:1").sort("order_index")


def _box_seconds(gid: str) -> dict[int, int]:
    box = _raw(gid, "boxscoretraditionalv3")["boxScoreTraditional"]
    players = [p for side in ("homeTeam", "awayTeam") for p in box[side]["players"] if p["statistics"]["minutes"]]
    return {p["personId"]: _seconds(p["statistics"]["minutes"]) for p in players}


def _seconds(clock: str) -> int:
    minutes, seconds = clock.split(":")
    return 60 * int(minutes) + int(seconds)


def _floor_seconds(rows: pl.DataFrame) -> dict[int, float]:
    """Seconds each player was on the floor, from the time between one play and the next."""
    seconds: dict[int, float] = {}
    plays = rows.to_dicts()
    for play, following in zip(plays, plays[1:], strict=False):
        if play["period"] == following["period"]:
            for slot in SLOTS:
                player = following[slot]
                gone = play["seconds_remaining"] - following["seconds_remaining"]
                seconds[player] = seconds.get(player, 0.0) + gone
    return seconds


@pytest.mark.parametrize("gid", GAMES)
def test_possession_points_are_the_final_score_and_overtime_offense_alternates(gid: str) -> None:
    possessions = build_possessions(_enhanced(gid))
    box = _raw(gid, "boxscoretraditionalv3")["boxScoreTraditional"]
    final = {box[side]["teamId"]: box[side]["statistics"]["points"] for side in ("homeTeam", "awayTeam")}
    assert dict(possessions.group_by("offense_team_id").agg(pl.col("points").sum()).iter_rows()) == final
    for _, overtime in possessions.filter(OVERTIME).group_by("period"):
        offense = overtime.sort("possession_number")["offense_team_id"].to_list()
        assert all(a != b for a, b in zip(offense, offense[1:], strict=False))


@pytest.mark.parametrize(("gid", "count"), NO_CLOCK.items())
def test_an_overtime_without_a_clock_has_its_possessions_and_no_time(gid: str, count: int) -> None:
    enhanced = _enhanced(gid)
    plays, possessions = enhanced.filter(OVERTIME), build_possessions(enhanced).filter(OVERTIME)
    # the feed's order, but for the one free-throw repair 2052400011 needs in any period
    moved = {"2052400011": ["sub_before_last_ft"]}.get(gid, [])
    assert plays["order_repair"].drop_nulls().to_list() == moved
    if not moved:
        assert plays["action_id"].is_sorted()
    assert plays["clock"].unique().to_list() == ["PT00M00.00S"]  # as the feed sent it
    assert plays["seconds_remaining"].null_count() == plays.height
    assert possessions.height == count
    assert possessions["count_as_possession"].all()
    for column in ("start_seconds_remaining", "end_seconds_remaining"):
        assert possessions[column].null_count() == count
    # regulation keeps its clock
    assert enhanced.filter(~OVERTIME)["seconds_remaining"].null_count() == 0


@pytest.mark.parametrize(("gid", "played"), FROM_99.items())
def test_an_overtime_that_counts_down_from_99_minutes_ends_at_zero(gid: str, played: float) -> None:
    plays = _enhanced(gid).filter(OVERTIME)
    assert (plays["seconds_remaining"][0], plays["seconds_remaining"][-1]) == (played, 0.0)
    assert plays["clock"][0] == "PT99M00.00S"


@pytest.mark.parametrize("gid", GAMES)
def test_overtime_lineups_are_full_and_hold_every_player_who_acts(gid: str) -> None:
    _assert_full_and_acting(_with_lineups(gid).filter(OVERTIME))


def _rotation_lineups(gid: str, enhanced: pl.DataFrame, rotation: dict[str, list[dict[str, Any]]]) -> pl.DataFrame:
    home, away = boxscore_home_away(_raw(gid, "boxscoretraditionalv3"))
    return players_on_court_from_rotation(enhanced, rotation, home_team_id=home, away_team_id=away, league_id="20")


def _without_overtime_clock(gid: str, silent: int | None = None) -> pl.DataFrame:
    """A real game with every overtime play at 0:00, and without the overtime rows of player *silent*, his substitutions apart."""
    payload = _raw(gid, "playbyplayv3")
    payload["game"]["actions"] = [
        a | ({"clock": "PT00M00.00S"} if a["period"] > 4 else {})
        for a in payload["game"]["actions"]
        if a["period"] < 5 or a["personId"] != silent or a["actionType"] == "Substitution"
    ]
    return enhanced_pbp_from_payload(payload, league_id="20")


def test_a_rotation_seats_an_overtime_without_a_clock_by_order_not_by_time() -> None:
    # 2052100022's two overtimes are timed; read by time with every play at 0:00 they seat the wrong five on 10 of 65
    blind = _with_lineups("2052100022", _without_overtime_clock("2052100022")).filter(OVERTIME)
    timed = _with_lineups("2052100022").filter(OVERTIME)
    assert blind["action_id"].to_list() == timed["action_id"].to_list()
    assert [set(five) for five in blind.select(SLOTS).iter_rows()] == [set(f) for f in timed.select(SLOTS).iter_rows()]


@pytest.mark.parametrize("gid", NO_CLOCK)
def test_the_rotation_opens_an_overtime_whose_starter_has_no_play(gid: str) -> None:
    """Taking a starter's rows out leaves the plays unable to name him; the rotation still can."""
    rotation = parse_rotation_resultsets(_raw(gid, "gamerotation"))
    whole = _rotation_lineups(gid, _enhanced(gid), rotation)
    assert whole.height == _enhanced(gid).height
    opening = whole.filter(OVERTIME).row(0, named=True)
    ends = {int(s["PERSON_ID"]) for side in rotation.values() for s in side if s["OUT_TIME_REAL"] == 31800.0}
    stayed = [opening[s] for s in SLOTS if opening[s] in ends]
    assert stayed
    for player in stayed:
        lineups = _rotation_lineups(gid, _without_overtime_clock(gid, silent=player), rotation)
        assert set(lineups.filter(OVERTIME).select(SLOTS).row(0)) == {opening[s] for s in SLOTS}


def test_rotation_lineups_around_a_clockless_overtime_keep_the_rows_of_the_frame() -> None:
    gid = "2022500047"
    enhanced, rotation = _enhanced(gid), parse_rotation_resultsets(_raw(gid, "gamerotation"))
    lineups = _rotation_lineups(gid, enhanced, rotation)
    assert lineups["order_index"].to_list() == enhanced["order_index"].to_list()
    turned = _rotation_lineups(gid, enhanced.reverse(), rotation)
    assert turned.equals(lineups.reverse())
    # an order the frame doesn't fully carry is not passed on, in the overtime no more than before it
    holed = enhanced.with_columns(order_index=pl.when(pl.col("order_index") != 5).then(pl.col("order_index")))
    assert _rotation_lineups(gid, holed, rotation)["order_index"].null_count() == enhanced.height


def test_a_rotation_that_cannot_open_a_period_without_a_clock_is_rejected() -> None:
    gid = "2052200047"
    enhanced, rotation = _enhanced(gid), parse_rotation_resultsets(_raw(gid, "gamerotation"))
    assert not _rotation_lineups(gid, enhanced, rotation).is_empty()
    home = rotation["HomeTeam"]
    starter = next(s for s in home if s["IN_TIME_REAL"] == 28800.0)
    four = rotation | {"HomeTeam": [s for s in home if s is not starter]}
    assert _rotation_lineups(gid, enhanced, four).is_empty()
    short = rotation | {"HomeTeam": home[3:]}  # stints missing from the timed quarters
    assert _rotation_lineups(gid, enhanced, short).is_empty()
    bench = next(p for p in {int(s["PERSON_ID"]) for s in home} if p not in _overtime_players(rotation))
    wrong = rotation | {"HomeTeam": [s | {"PERSON_ID": bench} if s is starter else s for s in home]}
    assert _rotation_lineups(gid, enhanced, wrong).is_empty()  # the player who really started acts


def _overtime_players(rotation: dict[str, list[dict[str, Any]]]) -> set[int]:
    sides = rotation.values()
    return {
        int(s["PERSON_ID"]) for side in sides for s in side if s["OUT_TIME_REAL"] > 28800.0 or s["IN_TIME_REAL"] < 0
    }


@pytest.mark.parametrize("lost", ["subType", "actionId"])
def test_a_payload_with_a_field_missing_still_reads(lost: str) -> None:
    payload = _raw("2022500047", "playbyplayv3")
    actions = payload["game"]["actions"]
    if lost == "subType":
        payload["game"]["actions"] = [{k: v for k, v in a.items() if k != lost} for a in actions]
    else:  # one id missing: the whole game is ordered by actionNumber
        next(a for a in actions if a["period"] == 5)[lost] = None
    plays = enhanced_pbp_from_payload(payload, league_id="20").filter(OVERTIME)
    assert plays["seconds_remaining"].null_count() == plays.height
    if lost == "actionId":
        assert plays["action_number"].is_sorted()


def _assert_full_and_acting(rows: pl.DataFrame) -> None:
    assert rows.select(SLOTS).null_count().sum_horizontal().item() == 0
    acts = rows.filter(
        pl.col("event_type").is_in(["made_shot", "missed_shot", "free_throw", "rebound", "turnover", "foul"]),
        pl.col("person_id").is_between(1, 1_600_000_000),  # not a team's own row
    )
    assert acts.height > 10
    off = [r["description"] for r in acts.to_dicts() if r["person_id"] not in {r[s] for s in SLOTS}]
    assert off == []


@pytest.mark.parametrize("gid", ["2052100022", *FROM_99])
def test_floor_time_is_the_box_score_to_the_second_where_overtime_has_a_clock(gid: str) -> None:
    # 2022100419's rotation contradicts its substitutions in one of four overtimes, so it is not here
    floor, box = _floor_seconds(_with_lineups(gid)), _box_seconds(gid)
    assert floor.keys() == box.keys()
    assert max(abs(floor[p] - box[p]) for p in box) < 1.0  # the box score has whole seconds


def test_play_context_reads_an_overtime_without_a_clock() -> None:
    enhanced = _enhanced("2022500047")
    possessions = add_play_context(enhanced)
    overtime = possessions.filter(OVERTIME)
    assert overtime["seconds_to_first_play"].null_count() == overtime.height
    for flag in ("is_transition_ctg", "is_heave_possession"):  # neither can be told without a time
        assert not overtime[flag].any() and overtime[flag].null_count() == 0
    shots = build_play_context_shots(possessions, enhanced).filter(OVERTIME)
    assert shots["shot_context"].unique().to_list() == ["misc"]
    assert shots["is_putback"].to_list() == [False] * shots.height  # no one shoots off his own rebound here
    assert shots["is_second_chance_shot"].sum() == 1  # Edwards' layup after Goodwin's rebound


@pytest.mark.parametrize(
    ("gid", "trips"),
    [
        ("2052200047", ["shooting", "shooting", "shooting", "shooting"]),
        ("2022400023", ["shooting"]),
        ("2052400011", ["shooting", "bonus"]),
        ("2022500047", ["shooting", "shooting"]),
    ],
)
def test_free_throw_trips_of_an_overtime_without_a_clock(gid: str, trips: list[str]) -> None:
    enhanced = _enhanced(gid)
    rows = v3_possession_context(enhanced, build_possessions(enhanced)).filter(OVERTIME).sort("order_index")
    shot = rows.filter(pl.col("is_free_throw")).group_by("ft_trip_id", maintain_order=True)
    assert shot.agg(pl.col("ft_trip_kind").first())["ft_trip_kind"].to_list() == trips
    for column in ("seconds_into_possession", "is_foul_to_give", "is_intentional_foul"):
        assert rows[column].null_count() == rows.height


def test_a_live_countdown_overtime_has_no_time_until_it_ends() -> None:
    payload = _raw("2022500001", "playbyplayv3")
    whole = enhanced_pbp_from_payload(payload, league_id="20").filter(OVERTIME)
    actions = payload["game"]["actions"]
    first = next(i for i, a in enumerate(actions) if a["period"] == 5)
    for plays in (1, 5, 20):
        payload["game"]["actions"] = actions[: first + plays]
        live = enhanced_pbp_from_payload(payload, league_id="20").filter(OVERTIME)
        assert live["seconds_remaining"].null_count() == live.height == plays
        assert live["action_id"].to_list() == whole["action_id"].to_list()[:plays]


def test_nbagl_possessions_attaches_lineups_to_an_overtime_without_a_clock(monkeypatch: pytest.MonkeyPatch) -> None:
    for name, endpoint in (
        ("_fetch_pbp", "playbyplayv3"),
        ("_fetch_rotation", "gamerotation"),
        ("_fetch_box", "boxscoretraditionalv3"),
    ):
        monkeypatch.setattr(G, name, lambda gid, endpoint=endpoint: _raw(gid, endpoint))
    overtime = G.nbagl_possessions("2022500047").filter(OVERTIME)
    players = [c for c in overtime.columns if c.startswith(("off_player_", "def_player_"))]
    assert overtime.height == 14 and len(players) == 10
    assert overtime.select(players).null_count().sum_horizontal().item() == 0


def _regulation(gid: str) -> dict[str, Any]:
    """The four timed quarters of a real game, numbered 5 to 8 so that they are read as overtimes."""
    if gid in GAMES:
        payload = _raw(gid, "playbyplayv3")
    else:
        payload = json.loads((FIXTURES.parent / gid / "playbyplayv3.json").read_text())
    payload["game"]["actions"] = [
        a | {"period": a["period"] + 4} for a in payload["game"]["actions"] if a["period"] < 5
    ]
    return payload


def _possession_ends(enhanced: pl.DataFrame) -> dict[int, tuple[int, int]]:
    """``{action_id of the last play: (offense, points)}`` of the possessions."""
    ends = build_possessions(enhanced).join(
        enhanced.select("order_index", "action_id"), left_on="end_order_index", right_on="order_index", validate="1:1"
    )
    return {r["action_id"]: (r["offense_team_id"], r["points"]) for r in ends.to_dicts()}


@pytest.mark.parametrize("gid", ["2022400003", "2022400009", *GAMES])
def test_taking_the_clock_out_of_a_timed_game_leaves_its_plays_and_possessions(gid: str) -> None:
    """The working clock against the real one: about 200 possessions a game, whose times are known."""
    timed = enhanced_pbp_from_payload(_with_real_clock(_regulation(gid)), league_id="20")
    payload = _regulation(gid)
    payload["game"]["actions"] = [a | {"clock": "PT00M00.00S"} for a in payload["game"]["actions"]]
    untimed = enhanced_pbp_from_payload(payload, league_id="20")
    assert untimed["seconds_remaining"].null_count() == untimed.height
    assert untimed["action_id"].to_list() == timed["action_id"].to_list()

    known, blind = (v3_possession_context(e, build_possessions(e)) for e in (timed, untimed))
    for column in ("is_and_one", "ft_trip_kind"):
        assert known[column].to_list() == blind[column].to_list()

    real, worked = _possession_ends(timed), _possession_ends(untimed)
    assert len(real) > 180
    differ = {a for a in real.keys() | worked.keys() if real.get(a) != worked.get(a)}
    # a heave's rebound at the buzzer ends nothing: a rule for a period that has a last second
    seconds = dict(timed.select("action_id", "seconds_remaining").iter_rows())
    late = {a for a in differ if seconds[a] <= 3.0}
    assert len(late) <= 2
    # 2022100419: a flagrant foul 2:30 before the end, between one free throw and the next
    assert len(differ - late) == (2 if gid == "2022100419" else 0)


def _without_fourth_quarter_clock(gid: str) -> pl.DataFrame:
    """A real game with its fourth quarter as the feed gives those of 2052200241 to 2052200271: all at 0:00."""
    payload = _raw(gid, "playbyplayv3")
    payload["game"]["actions"] = [
        a | ({"clock": "PT00M00.00S"} if a["period"] == 4 else {}) for a in payload["game"]["actions"]
    ]
    return enhanced_pbp_from_payload(payload, league_id="20")


@pytest.mark.parametrize("gid", GAMES)
def test_a_fourth_quarter_without_a_clock_keeps_its_plays_possessions_and_lineups(gid: str) -> None:
    timed, blind = _enhanced(gid), _without_fourth_quarter_clock(gid)
    fourth = pl.col("period") == 4
    assert blind.filter(fourth)["seconds_remaining"].null_count() == blind.filter(fourth).height > 100
    assert blind.filter(~fourth)["seconds_remaining"].to_list() == timed.filter(~fourth)["seconds_remaining"].to_list()
    assert blind["action_id"].to_list() == timed["action_id"].to_list()

    real, worked = _possession_ends(timed), _possession_ends(blind)
    differ = {a for a in real.keys() | worked.keys() if real.get(a) != worked.get(a)}
    # 2022100419: the flagrant foul of test_taking_the_clock_out_of_a_timed_game_leaves_its_plays_and_possessions
    assert len(differ) == (2 if gid == "2022100419" else 0)

    # the row of a substitution can hold the five before or after it; every other play has the same ten
    plays = fourth & ~pl.col("is_substitution")
    seated = [_with_lineups(gid, e).filter(plays).select(SLOTS).iter_rows() for e in (timed, blind)]
    assert all(set(a) == set(b) for a, b in zip(*seated, strict=True))


def test_clutch_time_is_unknown_in_a_fourth_quarter_without_a_clock() -> None:
    timed, blind = _enhanced("2022500047"), _without_fourth_quarter_clock("2022500047")
    known, unknown = (v3_possession_context(e, build_possessions(e)) for e in (timed, blind))
    lead = (pl.col("score_home").cast(pl.Int64, strict=False) - pl.col("score_away").cast(pl.Int64, strict=False)).abs()
    both = blind.select("period", close=lead.forward_fill().shift(1).fill_null(0) <= 5).with_columns(
        known=known["is_clutch"], unknown=unknown["is_clutch"]
    )
    fourth = both.filter(period=4)
    assert fourth["known"].any()
    assert 0 < fourth["close"].sum() < fourth.height
    assert fourth["unknown"].to_list() == [None if close else False for close in fourth["close"]]
    rest = both.filter(pl.col("period") != 4)
    assert rest["known"].to_list() == rest["unknown"].to_list()
    late = blind.filter(pl.col("period") > 1)  # a frame without the first quarter, which tells quarters from halves
    context = v3_possession_context(late, build_possessions(late)).filter(period=4)
    assert context["is_clutch"].null_count() == fourth["unknown"].null_count()


def _with_real_clock(payload: dict[str, Any]) -> dict[str, Any]:
    """The same game under an NBA id, whose periods are read by the clock the feed gives them."""
    return payload | {"game": payload["game"] | {"gameId": "00" + payload["game"]["gameId"][2:]}}

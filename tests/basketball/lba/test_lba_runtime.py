"""The Lega Basket runtime: season mapping, politeness per attempt, Retry-After, and every refusal (mocked transport)."""

from __future__ import annotations

import copy
import json
from pathlib import Path
from typing import Any, Dict, List, Optional

import pytest
import requests

from sportsdataverse.basketball import basketball_runtime as bb
from sportsdataverse.basketball import lba
from sportsdataverse.basketball.lba import lba_runtime as rt
from sportsdataverse.basketball.lba.lba_parsers import parse_lba_box_score, parse_lba_calendar
from sportsdataverse.errors import AssetFetchError, NoDataError

FIX = Path(__file__).resolve().parents[2] / "fixtures" / "legabasket"
API = "https://www.legabasket.it/api"


def _load(name: str) -> Any:
    return json.loads((FIX / name).read_text(encoding="utf-8"))


def _response(status: int = 200, body: Any = None, *, text: Optional[str] = None, headers: Optional[dict] = None):
    resp = requests.Response()
    resp.status_code = status
    resp._content = (text if text is not None else json.dumps(body)).encode()
    resp.headers.update(headers or {"Content-Type": "application/json"})
    resp.url = API
    return resp


class Transport:
    """Replaces ``requests.Session.request``: answers from a script and records every attempt."""

    def __init__(self, *answers):
        self.answers = list(answers)
        self.calls: List[Dict[str, Any]] = []

    def __call__(self, method, url, *args, **kwargs):
        self.calls.append({"url": url, "params": dict(kwargs.get("params") or {})})
        answer = self.answers.pop(0) if len(self.answers) > 1 else self.answers[0]
        if isinstance(answer, Exception):
            raise answer
        return answer


@pytest.fixture
def transport(monkeypatch):
    """Install a scripted transport under the real session; no polite wait, no retry sleep."""

    def install(*answers):
        t = Transport(*answers)
        monkeypatch.setattr(requests.Session, "request", t)
        return t

    monkeypatch.setattr(bb, "_polite_wait", lambda *a, **k: None)
    monkeypatch.setattr("time.sleep", lambda s: None)
    return install


def _get(route: str, params: Optional[dict] = None):
    return rt._get(f"{API}{route}", params)


# --- seasons -------------------------------------------------------------------------------------------------------


def test_end_year_is_sent_as_the_start_year_and_stamped_on_the_body(transport):
    body = _load("full/teams__2026.json")
    t = transport(_response(body=body))
    out = _get("/teams/get-teams", {"year": 2027, "items": 50})
    assert t.calls[0]["params"]["year"] == 2026 and t.calls[0]["params"]["items"] == 50
    assert out["_request"] == {"season": 2027}


def test_s_param_maps_too_and_other_params_pass_through(transport):
    body = _load("full/players_statistics__points.json")
    t = transport(_response(body=body))
    _get("/statistics/get-players-statistics", {"s": 2027, "cs_id": 1, "cat": "points"})
    assert t.calls[0]["params"] == {"s": 2026, "cs_id": 1, "cat": "points"}


@pytest.mark.parametrize("bad", ["abc", 1800, 2300, True, 2026.5, []])
def test_a_season_that_is_not_an_end_year_is_a_value_error_before_any_request(bad, transport):
    t = transport(_response(body={}))
    with pytest.raises(ValueError, match="END year"):
        _get("/teams/get-teams", {"year": bad})
    assert t.calls == []


def test_a_playoff_round_is_known_by_its_day_serial(transport):
    """Round 2001 is game 1 of the quarterfinals: ``number`` is 1 there."""
    cal = _load("full/calendar__595__d2001.json")
    transport(_response(body=cal))
    body = _get("/championships/get-championships-calendar-by-id", {"id": 595, "d": 2001})
    assert [(m["day_serial"], m["number"]) for m in body["matches"]] == [(2001, 1)] * 4
    transport(_response(body=cal))
    with pytest.raises(AssetFetchError, match="day_serial"):  # game 1 of the semifinals has the same number
        _get("/championships/get-championships-calendar-by-id", {"id": 595, "d": 3001})


def test_no_season_means_no_stamp(transport):
    transport(_response(body=_load("full/calendar__602__d1.json")))
    assert "_request" not in _get("/championships/get-championships-calendar-by-id", {"id": 602, "d": 1})


# --- politeness -----------------------------------------------------------------------------------------------------


def test_every_attempt_waits_its_turn_retries_included(monkeypatch):
    waits: List[tuple] = []
    monkeypatch.setattr(bb, "_polite_wait", lambda url, interval=bb.MIN_INTERVAL: waits.append((url, interval)))
    monkeypatch.setattr("time.sleep", lambda s: None)
    t = Transport(
        _response(503, text="busy", headers={}),
        _response(503, text="busy", headers={}),
        _response(200, _load("full/teams__2026.json")),
    )
    monkeypatch.setattr(requests.Session, "request", t)
    _get("/teams/get-teams", {"year": 2027})
    assert len(t.calls) == 3 and len(waits) == 3  # one wait per attempt, not one per call
    assert {w[1] for w in waits} == {rt.INTERVAL} and rt.INTERVAL == 2.0  # robots.txt Crawl-delay: 2


def test_retry_after_is_honoured_on_429_and_503(monkeypatch):
    slept: List[float] = []
    monkeypatch.setattr(bb, "_polite_wait", lambda *a, **k: None)
    monkeypatch.setattr("time.sleep", slept.append)
    for status in (429, 503):
        slept.clear()
        t = Transport(
            _response(status, text="slow", headers={"Retry-After": "7"}), _response(200, _load("full/teams__2026.json"))
        )
        monkeypatch.setattr(requests.Session, "request", t)
        _get("/teams/get-teams", {"year": 2027})
        assert 7.0 in slept, (status, slept)


def test_the_session_spaces_two_requests_by_the_interval(monkeypatch):
    state = {"now": 1000.0, "slept": []}
    monkeypatch.setattr(bb.time, "monotonic", lambda: state["now"])
    monkeypatch.setattr(
        bb.time, "sleep", lambda s: (state["slept"].append(s), state.__setitem__("now", state["now"] + s))
    )
    monkeypatch.setattr(bb, "_last", {})
    monkeypatch.setattr(requests.Session, "request", Transport(_response(200, {})))
    rt.SESSION.request("GET", f"{API}/a")
    rt.SESSION.request("GET", f"{API}/b")
    assert state["slept"] == [pytest.approx(rt.INTERVAL)]


# --- the HTTP error vocabulary -----------------------------------------------------------------------------------------


def test_an_unknown_id_is_a_500_that_is_not_retried_and_is_an_asset_fetch_error(transport):
    t = transport(_response(500, text="Internal Server Error", headers={"Content-Type": "text/plain"}))
    with pytest.raises(AssetFetchError, match="500"):
        _get("/championships/get-championships-matches-by-id", {"id": 1})
    assert len(t.calls) == 1


def test_404_is_no_data_and_400_is_a_value_error(transport):
    transport(_response(404, text="nope", headers={}))
    with pytest.raises(NoDataError):
        _get("/teams/get-teams", {"year": 2027})
    transport(_response(422, text="bad", headers={}))
    with pytest.raises(ValueError):
        _get("/teams/get-teams", {"year": 2027})


def test_a_non_json_or_empty_200_is_an_asset_fetch_error(transport):
    transport(_response(200, text="<html>maintenance</html>", headers={"Content-Type": "text/html"}))
    with pytest.raises(AssetFetchError):
        _get("/teams/get-teams", {"year": 2027})
    transport(_response(200, text="", headers={}))
    with pytest.raises(AssetFetchError):
        _get("/teams/get-teams", {"year": 2027})


def test_a_dead_connection_is_an_asset_fetch_error(monkeypatch):
    monkeypatch.setattr(bb, "_polite_wait", lambda *a, **k: None)
    monkeypatch.setattr("time.sleep", lambda s: None)
    monkeypatch.setattr(requests.Session, "request", Transport(requests.ConnectionError("boom")))
    with pytest.raises(AssetFetchError):
        rt._get(f"{API}/teams/get-teams", {"year": 2027}, num_retries=1)


@pytest.mark.parametrize("envelope", [{"error": "x"}, {"message": "Internal server error", "statusCode": 500}, [1, 2]])
def test_an_error_envelope_or_a_non_object_is_an_asset_fetch_error(envelope, transport):
    transport(_response(200, envelope))
    with pytest.raises(AssetFetchError):
        _get("/teams/get-teams", {"year": 2027})


# --- nothing here: NoDataError ----------------------------------------------------------------------------------------------


def _pbp() -> Dict[str, Any]:
    return _load("full/pbp__25602.json")


def test_old_seasons_answer_empty_and_that_is_no_data(transport):
    body = _pbp()
    body["pbp"]["actions"] = []
    transport(_response(body=body))
    with pytest.raises(NoDataError, match="pbp.actions"):
        _get("/championships/get-championships-matches-play-by-play", {"id": 25602, "info": "true"})
    rank = _load("full/ranking__602__d3.json")
    rank["standings"], rank["teams_matches_series"] = None, None
    transport(_response(body=rank))
    with pytest.raises(NoDataError, match="standings"):
        _get("/championships/get-championship-ranking", {"id": 602})
    transport(_response(body={"competitions": [], "pagination": {"count": 0}}))
    with pytest.raises(NoDataError):
        _get("/championships/get-championships", {"s": 2099, "cs_id": 1, "items": 1000})


# --- wrong scope and partial answers: AssetFetchError ------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("route", "params", "mutate", "needle"),
    [
        (
            "/championships/get-championships-matches-play-by-play",
            {"id": 25602, "info": "true"},
            lambda b: b["match"].update(id=25603),
            "match.id",
        ),
        (
            "/championships/get-championships-matches-scores-by-id",
            {"id": 25602, "info": "true"},
            lambda b: b["match"].clear(),
            "match.id",
        ),
        (
            "/matches/get-championship-matches-shots-by-id",
            {"id": 25602, "info": 1},
            lambda b: b["match"].update(id=1),
            "match.id",
        ),
    ],
)
def test_a_body_for_another_game_is_refused_not_returned_empty(route, params, mutate, needle, transport):
    body = (
        _load("full/matches__25602.json")
        if "shots" not in route
        else _load("captures/2026/matches__get-championship-matches-shots-by-id.json")
    )
    if "play-by-play" in route:
        body = _pbp()
    mutate(body)
    transport(_response(body=body))
    with pytest.raises(AssetFetchError, match=needle):
        _get(route, params)


def test_a_game_that_is_not_final_is_refused_on_the_stat_routes_but_not_the_header(transport):
    for route, params, body in (
        (
            "/championships/get-championships-matches-scores-by-id",
            {"id": 25602, "info": "true"},
            _load("full/matches__25602.json"),
        ),
        ("/championships/get-championships-matches-play-by-play", {"id": 25602, "info": "true"}, _pbp()),
        (
            "/matches/get-championship-matches-shots-by-id",
            {"id": 25602, "info": 1},
            _load("captures/2026/matches__get-championship-matches-shots-by-id.json"),
        ),
    ):
        body["match"]["game_status"] = "1"
        transport(_response(body=body))
        with pytest.raises(AssetFetchError, match="not final"):
            _get(route, params)
    header = _load("full/matches__25602.json")
    header["match"]["game_status"] = "0"
    transport(_response(body=header))
    assert _get("/championships/get-championships-matches-by-id", {"id": 25602, "sc": 1})["match"]["game_status"] == "0"


def test_wrong_season_championship_round_team_player_and_category_are_refused(transport):
    teams = _load("full/teams__2026.json")
    transport(_response(body=teams))
    with pytest.raises(AssetFetchError, match="year"):
        _get("/teams/get-teams", {"year": 2026 + 2, "items": 50})  # asked for 2027-28 = START 2027, body says 2026
    cal = _load("full/calendar__602__d1.json")
    transport(_response(body=cal))
    with pytest.raises(AssetFetchError, match="competition.id"):
        _get("/championships/get-championships-calendar-by-id", {"id": 603, "d": 1})
    transport(_response(body=cal))
    with pytest.raises(AssetFetchError, match="matches"):
        _get("/championships/get-championships-calendar-by-id", {"id": 602, "d": 2})
    roster = _load("captures/2026/teams__get-team-roster.json")
    transport(_response(body=roster))
    with pytest.raises(AssetFetchError, match="team.id"):
        _get("/teams/get-team-roster", {"id": 1})
    transport(_response(body=_load("full/player_matches__969.json")))
    with pytest.raises(AssetFetchError, match="player.id"):
        _get("/players/get-player-matches", {"id": 970, "s": 2027, "cs_id": 1})
    transport(_response(body=_load("full/player_matches__969.json")))
    with pytest.raises(AssetFetchError, match="season"):
        _get("/players/get-player-matches", {"id": 969, "s": 2025, "cs_id": 1})  # START 2024; the game codes say 2026
    transport(_response(body=_load("full/players_statistics__points.json")))
    with pytest.raises(AssetFetchError, match="category"):
        _get("/statistics/get-players-statistics", {"s": 2027, "cs_id": 1, "cat": "assists"})


def test_standings_must_sit_on_the_round_asked_for(transport):
    rank = _load("full/ranking__602__d3.json")
    transport(_response(body=rank))
    assert _get("/championships/get-championship-ranking", {"id": 602, "d": 3})["standings"]
    transport(_response(body=rank))
    with pytest.raises(AssetFetchError, match="past round 2"):
        _get("/championships/get-championship-ranking", {"id": 602, "d": 2})
    mixed = copy.deepcopy(rank)
    mixed["standings"][0]["championships_day_id"] = 1
    transport(_response(body=mixed))
    with pytest.raises(AssetFetchError, match="several rounds"):
        _get("/championships/get-championship-ranking", {"id": 602, "d": 3})


def test_a_truncated_list_page_is_refused_and_a_requested_page_is_not(transport):
    body = _load("full/teams__2026.json")
    body["pagination"]["count"] = 40
    transport(_response(body=body))
    with pytest.raises(AssetFetchError, match="truncated"):
        _get("/teams/get-teams", {"year": 2027, "items": 50})
    transport(_response(body=body))
    assert _get("/teams/get-teams", {"year": 2027, "items": 50, "page": 1})["teams"]


def test_the_full_fixtures_pass_their_own_checks(transport):
    cases = {
        "/championships/get-championships": ("full/championships__s2026.json", {"s": 2027, "cs_id": 1, "items": 1000}),
        "/championships/get-championships-calendar-by-id": ("full/calendar__602__d1.json", {"id": 602, "d": 1}),
        "/championships/get-championships-matches-by-id": ("full/matches__25602.json", {"id": 25602, "sc": 1}),
        "/championships/get-championships-matches-play-by-play": (
            "full/pbp__25602.json",
            {"id": 25602, "info": "true"},
        ),
        "/championships/get-championship-ranking": ("full/ranking__602__d3.json", {"id": 602, "d": 3}),
        "/teams/get-teams": ("full/teams__2026.json", {"year": 2027}),
        "/teams/get-team-players-stats": ("full/team_players_stats__1764.json", {"id": 1764, "s": 2027, "cs_id": 1}),
        "/players/get-player-matches": ("full/player_matches__969.json", {"id": 969, "s": 2027, "cs_id": 1}),
        "/statistics/get-players-statistics": (
            "full/players_statistics__points.json",
            {"s": 2027, "cs_id": 1, "cat": "points"},
        ),
        "/statistics/get-teams-statistics-by-type": (
            "full/teams_statistics__offensive.json",
            {"type": "teams_offensive", "s": 2027, "cs_id": 1},
        ),
    }
    for route, (fixture, params) in cases.items():
        transport(_response(body=_load(fixture)))
        assert _get(route, params), route


STAGES = {5: "Quarti", 6: "Semifinali", 7: "Finale"}


@pytest.mark.parametrize("pandas", [False, True])
def test_regular_season_and_each_playoff_stage_keep_their_calendar(monkeypatch, pandas):
    """The stage IDs and playoff game order come from the 2023–24 league calendar."""
    calendars = [
        ("602__d1", {"id": 602, "d": 1}),
        ("529__ph5__cut", {"id": 529, "ph_id": 5}),
        ("529__ph6__cut", {"id": 529, "ph_id": 6}),
        ("529__ph7__cut", {"id": 529, "ph_id": 7}),
    ]
    pages = [_load(f"full/calendar__{name}.json") for name, _ in calendars]
    t = Transport(*[_response(body=page) for page in pages])
    monkeypatch.setattr(requests.Session, "request", t)
    waits = []
    monkeypatch.setattr(bb, "_polite_wait", lambda url, interval: waits.append((url, interval)))
    regular = lba.lba_calendar(championship_id=602, round=1, return_as_pandas=pandas)
    stages = [lba.lba_calendar(championship_id=529, stage=k, return_as_pandas=pandas) for k in STAGES]
    route = f"{API}/championships/get-championships-calendar-by-id"
    assert t.calls == [{"url": route, "params": params} for _, params in calendars]
    assert waits == [(route, rt.INTERVAL)] * 4
    assert [len(df) for df in [regular, *stages]] == [8, 17, 7, 4]
    for frame, page in zip([regular, *stages], pages, strict=True):
        for key, raw in [
            ("game_id", "id"),
            ("day_serial", "day_serial"),
            ("home_final_score", "home_final_score"),
            ("visitor_final_score", "visitor_final_score"),
        ]:
            assert frame[key].to_list() == [row[raw] for row in page["matches"]]
    game_ids = [gid for frame in stages for gid in frame["game_id"].to_list()]
    assert len(set(game_ids)) == 28
    assert [df["day_name"].to_list()[0].split(" - ")[0] for df in stages] == [
        "Quarti di Finale",
        "Semifinali",
        "Finale",
    ]


def test_empty_calendar_does_not_invent_a_stage(transport):
    t = transport(_response(body=_load("full/calendar__596.json")))
    with pytest.raises(NoDataError):
        lba.lba_calendar(championship_id=596, stage=7)
    assert [call["params"] for call in t.calls] == [{"id": 596, "ph_id": 7}]


def test_a_stage_of_the_playoffs_has_its_games_only(transport):
    page = _load("full/calendar__529__ph5__cut.json")
    transport(_response(body=page))
    df = lba.lba_calendar(championship_id=529, stage=5)
    assert df.height == 17 and df["day_name"].str.starts_with("Quarti").all()
    first = {**page, "matches": [m for m in page["matches"] if m["day_serial"] == 1]}
    transport(_response(body=first))
    assert lba.lba_calendar(championship_id=529, round=1, stage=5).height == 4
    for stage in (7, 1):  # the site answers with another stage, or it has no such stage
        transport(_response(body=page))
        with pytest.raises(AssetFetchError, match=f"asked for stage {stage} of .*Quarti di Finale"):
            lba.lba_calendar(championship_id=529, stage=stage)
    transport(_response(body={**page, "matches": []}))
    with pytest.raises(NoDataError, match="no rows"):  # not "no current round"
        lba.lba_calendar(championship_id=529, stage=7)


def test_the_semifinals_are_named_in_the_singular_in_most_seasons(transport):
    text = json.dumps(_load("full/calendar__529__d1__cut.json")).replace("Semifinali - ", "Semifinale - ")
    transport(_response(body=json.loads(text)))
    df = lba.lba_calendar(championship_id=529, round=1, stage=6)
    assert df["day_name"].to_list() == ["Semifinale - Gara  1"] * 2


def test_a_round_that_several_stages_have_needs_its_stage(transport):
    """The 2023-24 playoffs: "round 1" answers with the semifinals, as if that were all."""
    page = _load("full/calendar__529__d1__cut.json")
    assert [m["day_name"] for m in page["matches"]] == ["Semifinali - Gara  1"] * 2
    transport(_response(body=page))
    with pytest.raises(AssetFetchError, match=r"several stages have a round 1; pass stage too, one of \{5: 'Quarti'"):
        lba.lba_calendar(championship_id=529, round=1)
    days = page["filters"]["days"]
    two = [day for day in days if not day["name"].startswith("Finale")]
    transport(_response(body={**page, "filters": {**page["filters"], "days": two}}))
    with pytest.raises(AssetFetchError, match="several stages have a round 1"):  # two of them are enough
        lba.lba_calendar(championship_id=529, round=1)


def test_a_round_that_the_list_of_rounds_lacks_is_refused(transport):
    """Nothing then tells whether several stages have it."""
    page = _load("full/calendar__529__d1__cut.json")
    for days in ([], None, [d for d in page["filters"]["days"] if str(d["code"]) != "1"]):
        transport(_response(body={**page, "filters": {**page["filters"], "days": days}}))
        with pytest.raises(AssetFetchError, match="has games but doesn't list round 1"):
            lba.lba_calendar(championship_id=529, round=1)


@pytest.mark.parametrize("phases", [None, [], [{"id": 6, "phase_name": "SEMIFINALI"}], [{"id": 6, "phase_name": ""}]])
def test_a_shared_round_is_refused_without_a_usable_list_of_stages(transport, phases):
    page = _load("full/calendar__529__d1__cut.json")
    page["filters"]["phases"] = phases
    transport(_response(body=page))
    with pytest.raises(AssetFetchError, match="several stages have a round 1; pass stage too$"):
        lba.lba_calendar(championship_id=529, round=1)
    transport(_response(body=page))
    with pytest.raises(AssetFetchError, match="asked for stage 6"):  # nothing proves whose games these are
        lba.lba_calendar(championship_id=529, stage=6)


@pytest.mark.parametrize("stage", ["Finale", "7", [7], True, 7.0])
def test_a_stage_that_is_no_number_is_refused_before_the_request(monkeypatch, stage):
    monkeypatch.setattr(bb, "_get", lambda *a, **k: pytest.fail("asked the site"))
    with pytest.raises(ValueError, match="stage must be a whole number"):
        lba.lba_calendar(championship_id=529, stage=stage)


def test_finished_playoffs_name_their_rounds_and_stages(transport):
    page = {**_load("full/calendar__529__ph5__cut.json"), "matches": None}
    transport(_response(body=page))
    with pytest.raises(NoDataError) as said:
        lba.lba_calendar(championship_id=529)
    assert str(said.value).endswith(f"pass round, one of [1, 2, 3, 4, 5], or stage, one of {STAGES}")


def test_a_finished_regular_season_lists_its_rounds_and_no_games(transport):
    """Asked without a round it has no games; that must not read as a championship without any."""
    page, route = _load("full/calendar__596.json"), "/championships/get-championships-calendar-by-id"
    assert page["matches"] is None
    transport(_response(body=page))
    body = _get(route, {"id": 596})
    assert [d["event_serial"] for d in body["filters"]["days"]] == list(range(1, 31))
    with pytest.raises(NoDataError, match=r"pass round, one of \[1, .*30\]$"):  # its two halves are no stages
        parse_lba_calendar(body)
    # a round without games, and a championship without rounds, are still nothing; another championship is wrong
    transport(_response(body=page))
    with pytest.raises(NoDataError, match="no rows"):
        _get(route, {"id": 596, "d": 1})
    transport(_response(body={**page, "filters": {"days": []}}))
    with pytest.raises(NoDataError, match="no rows"):
        _get(route, {"id": 596})
    # a round without a number: the runtime refuses it, and the parser alone has no rows
    for day in (None, {}, *({"event_serial": n} for n in (None, "", "not-a-round", True, 0, -1, 1.5, [1], {"a": 1}))):
        odd = {**page, "filters": {"days": [page["filters"]["days"][0], day]}}
        transport(_response(body=odd))
        with pytest.raises(AssetFetchError, match="a round of championship 596 has no number"):
            _get(route, {"id": 596})
        assert parse_lba_calendar(odd).height == 0
    transport(_response(body=page))
    with pytest.raises(AssetFetchError, match="not the calendar of championship 595"):
        _get(route, {"id": 595})


def _box(game: int) -> Any:
    return _load(f"full/scores__{game}__cut.json")


def _rows_of(box: Any, player: int) -> List[Dict[str, Any]]:
    return [r for wire in ("ht", "vt") for r in box["scores"][wire]["rows"] if r["player_id"] == player]


def _sums(df: Any, stat: str) -> Dict[str, int]:
    return {side: df.filter(side=side)[stat].sum() for side in ("home", "visitor")}


# (game, a player whom the site lists for both clubs, the club that the play-by-play has him in)
MOVED = [(24681, 7455, "home"), (24683, 7008, "home"), (24725, 1875, "visitor")]


@pytest.mark.parametrize(("game", "player", "side"), MOVED)
def test_a_player_listed_for_both_clubs_is_kept_where_his_points_count(transport, game, player, side):
    box = _box(game)
    assert len(_rows_of(box, player)) == 2
    transport(_response(body=box))
    df = lba.lba_box_score(game_id=game)
    listed = sum(len(box["scores"][wire]["rows"]) for wire in ("ht", "vt"))
    assert df.filter(player_id=player)["side"].to_list() == [side] and df.height == listed - 1
    assert _sums(df, "pun") == {s: box["match"][f"{s}_final_score"] for s in ("home", "visitor")}
    assert _sums(df, "min") == {s: box["scores"][w]["totals"]["min"] for s, w in (("home", "ht"), ("visitor", "vt"))}
    assert parse_lba_box_score(box).equals(df)


def _scoreless(box: Any) -> List[Dict[str, Any]]:
    """Take the 13 points of the player listed twice away; his two lines."""
    box["match"]["home_final_score"] -= 13
    rows = _rows_of(box, 7455)
    for row in rows:
        row["pun"] = 0
    return rows


def test_minutes_prove_the_club_of_a_player_without_points():
    box = _box(24681)
    _scoreless(box)
    assert parse_lba_box_score(box).filter(player_id=7455)["side"].to_list() == ["home"]


def test_a_player_who_did_not_play_is_dropped_from_both_clubs():
    """Nothing can prove his club, and no total misses him. The other players keep their places."""
    box = _box(24681)
    box["scores"]["ht"]["totals"]["min"] -= _rows_of(box, 7455)[0]["min"]
    listed = sum(len(box["scores"][wire]["rows"]) for wire in ("ht", "vt"))
    for row in _scoreless(box):
        row.update(min=0, player_num=9)
    df = parse_lba_box_score(box)
    assert df.height == listed - 2 and df["player_id"].is_unique().all() and 7455 not in df["player_id"]
    assert _sums(df, "pun") == {s: box["match"][f"{s}_final_score"] for s in ("home", "visitor")}
    del box["match"]["home_final_score"]  # nothing has to be proven for him
    assert parse_lba_box_score(box).equals(df)


@pytest.mark.parametrize("empty", [0, 1])
def test_a_line_of_zeros_for_the_other_club_does_not_drop_him(empty):
    """He played, so his real line counts, whichever club has the zeros."""
    box = _box(24681)
    if empty == 0:  # his real line is the visitors'
        points, minutes = (_rows_of(box, 7455)[0][stat] for stat in ("pun", "min"))
        for wire, side, sign in (("ht", "home", -1), ("vt", "visitor", 1)):
            box["match"][f"{side}_final_score"] += sign * points
            box["scores"][wire]["totals"]["min"] += sign * minutes
    _rows_of(box, 7455)[empty].update(pun=0, min=0)
    mine = parse_lba_box_score(box).filter(player_id=7455)
    assert mine["side"].to_list() == [["visitor", "home"][empty]] and mine["pun"].item() == 13


def test_statistics_sent_as_text_do_not_make_a_player_vanish():
    box = _box(24681)
    for row in _rows_of(box, 7455):
        row.update(pun=str(row["pun"]), min=str(row["min"]))
    with pytest.raises(AssetFetchError, match=r"listed for both clubs.*\(7455\)"):
        parse_lba_box_score(box)


def test_two_players_listed_for_both_clubs():
    box = _box(24681)
    other = max((r for r in box["scores"]["vt"]["rows"] if r["player_id"] != 7455), key=lambda r: r["pun"])
    box["scores"]["ht"]["rows"].append({**other})
    df = parse_lba_box_score(box)
    assert df.filter(player_id=7455)["side"].to_list() == ["home"]
    assert df.filter(player_id=other["player_id"])["side"].to_list() == ["visitor"]


def _more(box: Any, count: int) -> None:
    """List ``count`` more home players for the visitors too."""
    rest = [r for r in box["scores"]["ht"]["rows"] if r["player_id"] != 7455 and r["min"]]
    box["scores"]["vt"]["rows"] += [{**r} for r in sorted(rest, key=lambda r: -r["pun"])[:count]]


def test_five_players_listed_for_both_clubs_are_still_sorted_out():
    box = _box(24681)
    _more(box, 4)
    df = parse_lba_box_score(box)
    assert df["player_id"].is_unique().all() and _sums(df, "pun")["home"] == box["match"]["home_final_score"]


def _change(box: Any, why: str) -> None:
    match, home, visitor = box["match"], box["scores"]["ht"], box["scores"]["vt"]
    if why == "the points do not add up for the home club":
        match["home_final_score"] += 1
    elif why == "nor for the visitors":
        match["visitor_final_score"] += 1
    elif why == "no final score":
        match["home_final_score"] = None
    elif why == "the minutes say that he played for the visitors":
        minutes = _rows_of(box, 7455)[0]["min"]
        home["totals"]["min"] -= minutes
        visitor["totals"]["min"] += minutes
    elif why == "no points and no total of the minutes":
        _scoreless(box)
        home["totals"]["min"] = None
        del visitor["totals"]
    elif why == "a foul, but no minutes":
        home["totals"]["min"] -= _rows_of(box, 7455)[0]["min"]
        for row in _scoreless(box):
            row.update(min=0, falli_c=1)
    else:
        _more(box, 5)


@pytest.mark.parametrize(
    "why",
    [
        "the points do not add up for the home club",
        "nor for the visitors",
        "no final score",
        "the minutes say that he played for the visitors",
        "no points and no total of the minutes",
        "a foul, but no minutes",
        "six players are too many",
    ],
)
def test_a_player_whose_club_is_not_proven_refuses_the_players_only(transport, why):
    box = _box(24681)
    _change(box, why)
    transport(_response(body=box))
    with pytest.raises(AssetFetchError, match=r"game 24681: listed for both clubs.*DREZNJAK \(7455\)"):
        lba.lba_box_score(game_id=24681)
    transport(_response(body=box))
    assert lba.lba_team_box_score(game_id=24681).height  # it lists no players


def test_points_are_enough_where_the_site_has_no_total_of_the_minutes():
    box = _box(24681)
    for wire in ("ht", "vt"):
        box["scores"][wire]["totals"] = None
    assert parse_lba_box_score(box).filter(player_id=7455)["side"].to_list() == ["home"]


def test_a_box_score_that_lists_nobody_twice_is_not_checked():
    """Neither a wrong score nor lines without an id stop it."""
    box = _box(24681)
    box["scores"]["vt"]["rows"] = [r for r in box["scores"]["vt"]["rows"] if r["player_id"] != 7455]
    box["match"]["home_final_score"] = 1
    for wire in ("ht", "vt"):
        box["scores"][wire]["rows"][0]["player_id"] = None
    assert parse_lba_box_score(box).height == sum(len(box["scores"][wire]["rows"]) for wire in ("ht", "vt"))

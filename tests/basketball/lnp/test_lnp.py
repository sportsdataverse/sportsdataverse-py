"""Offline tests for the Italian Serie A2 (``lnp``) flat-API family, on the real pages in ``tests/fixtures/lnp``."""

from __future__ import annotations

import json
import re
import sys
from datetime import datetime
from pathlib import Path
from typing import Any, Callable, Dict, List, Tuple
from urllib.parse import parse_qs, parse_qsl, urlsplit

import polars as pl
import pytest
import requests
import yaml
from requests.adapters import HTTPAdapter

import sportsdataverse.basketball.lnp as pkg
from sportsdataverse import dl_utils
from sportsdataverse.basketball import basketball_runtime
from sportsdataverse.basketball.lnp import lnp_parsers as P
from sportsdataverse.basketball.lnp import lnp_runtime as R
from sportsdataverse.errors import AssetFetchError, NoDataError

ROOT = Path(__file__).parents[3]
sys.path.insert(0, str(ROOT / "tools" / "codegen"))
import gen_lnp as gen  # noqa: E402

SHORTS = sorted(P.SCHEMAS)
#: (season, competition, game_id, home score, away score, overtimes) of every saved game with plays.
GAMES = [
    (2027, "ita2", "ita2_565", 74, 56, 0),
    (2026, "ita2_ply", "ita2_ply_76", 74, 75, 1),
    (2024, "ita2_a", "ita2_a_1361", 88, 92, 1),
    (2021, "ita2_a", "ita2_a_4", 96, 101, 1),
    (2019, "ita2_b", "ita2_b_7", 94, 81, 0),
    (2018, "ita2_a", "ita2_a_5", 67, 73, 0),
    (2013, "italega2", "ita2_3564", 86, 66, 0),
]
#: Players the site's plays link to a placeholder instead of their id, with the points they scored.
PLACEHOLDERS = {"ita2_a_1361": {"Aristide Landi": 8}, "ita2_b_7": {"Brad Tinsley": 3}}


def _parser(short: str) -> Any:
    return getattr(P, f"parse_lnp_{short}")


def _side_points(plays: pl.DataFrame) -> List[int]:
    return [plays.filter(pl.col("is_home") == home)["points"].sum() for home in (True, False)]


# ------------------------------------------------------------------------------------------------- games
@pytest.mark.parametrize("season,competition,game_id,home,away,overtimes", GAMES)
def test_plays_add_up_to_the_box_score(season, competition, game_id, home, away, overtimes):
    box = gen.game_raw(season, competition, game_id)
    plays = P.parse_lnp_pbp(gen.game_raw(season, competition, game_id, plays=True))
    game = P.parse_lnp_game(box).row(0, named=True)
    assert (game["home_score"], game["away_score"], game["overtimes"]) == (home, away, overtimes)
    assert game["periods_match_final"] is True
    assert P.parse_lnp_box_teams(box)["points"].to_list() == _side_points(plays) == [home, away]

    # the running score: counted row by row, and at the end of every period
    counted = plays.select(
        (pl.col("points") * pl.col("is_home").fill_null(False)).cum_sum().alias("home"),
        (pl.col("points") * ~pl.col("is_home").fill_null(True)).cum_sum().alias("away"),
    )
    assert counted.rows() == plays.select("home_score", "away_score").rows()
    ends = plays.group_by("period", maintain_order=True).agg(pl.col("home_score", "away_score").last())
    line = P.parse_lnp_periods(box).select("period", pl.col("home_score", "away_score").cum_sum())
    assert ends.rows() == line.rows() and line.height == 4 + overtimes

    players = P.parse_lnp_box_players(box)
    if season == 2013:  # that season's plays name nobody and carry no time
        assert plays["player_name"].null_count() == plays["clock"].null_count() == plays.height
        assert players["player_id"].null_count() == players.height
        return
    scored = plays.filter(pl.col("player_id").is_not_null()).group_by("player_id").agg(pl.col("points").sum())
    both = players.join(scored, on="player_id", how="left", suffix="_plays").with_columns(
        pl.col("points_plays").fill_null(0)
    )
    wrong = both.filter(pl.col("points") != pl.col("points_plays"))
    assert dict(wrong.select("player_name", "points").iter_rows()) == PLACEHOLDERS.get(game_id, {})
    assert set(scored["player_id"]) <= set(players["player_id"])


@pytest.mark.parametrize("game", [g[:3] for g in GAMES if g[0] > 2013])
def test_the_clock_runs_through_every_period(game):
    plays = P.parse_lnp_pbp(gen.game_raw(*game, plays=True))
    assert plays["period"].is_sorted() and (plays["seconds_elapsed"].diff().drop_nulls() >= 0).all()
    assert plays["seconds_remaining"].is_between(0, 600).all()
    assert plays.filter(pl.col("event_type") == "period_end")["period"].to_list() == plays["period"].unique().to_list()
    assert not set(plays["event_type"]) & {"other", "unlabeled"}


def test_rows_out_of_game_order_are_put_back():
    """The 2020-21 overtime page files the overtime under period 1, ahead of the second quarter."""
    raw = gen.game_raw(2021, "ita2_a", "ita2_a_4", plays=True)
    plays = P.parse_lnp_pbp(raw)
    assert plays["is_reordered"].all() and plays["period"].max() == 5
    assert plays.filter(pl.col("period") == 1).select("home_score", "away_score").row(-1) == (21, 27)
    assert not P.parse_lnp_pbp(gen.game_raw(2024, "ita2_a", "ita2_a_1361", plays=True))["is_reordered"].any()


def _play(period, elapsed, text, side=None):
    return {"period": period, "elapsed": elapsed, "text": text, "side": side, "player_name": None}


def _ordered(rows, line=()):
    """(period, text) of the rows in game order, the game's last end-of-period row added."""
    end = _play(4, 2400, "")
    return [(p["period"], p["text"]) for p in P._put_in_order([dict(r) for r in [*rows, end]], list(line), 4)][:-1]


def test_a_buzzer_play_belongs_to_the_period_that_ended():
    rows = [_play(1, 600, ""), _play(2, 600, "Cambio"), _play(2, 600, "Palla persa"), _play(1, 700, "Assist")]
    assert _ordered(rows) == [(1, "Palla persa"), (1, ""), (2, "Cambio"), (2, "Assist")]
    assert _ordered([_play(1, 600, "Cambio"), _play(1, 600, "")]) == [(1, "Cambio"), (1, "")]  # as the page files it
    basket = [_play(1, 600, ""), _play(2, 600, "Schiacciata", 0)]
    assert _ordered(basket, [[2, 0], [0, 0], [0, 0], [0, 0]]) == [(1, "Schiacciata"), (1, "")]
    assert _ordered(basket, [[0, 0], [2, 0], [0, 0], [0, 0]]) == [(1, ""), (2, "Schiacciata")]
    # neither agrees at the end of the first period, so the basket goes where the page files it
    assert _ordered(basket, [[1, 0], [1, 0], [0, 0], [0, 0]]) == [(1, "Schiacciata"), (1, "")]


def test_every_period_end_is_decided_on_its_own():
    rows = [
        *(_play(1, 600, ""), _play(2, 600, "Schiacciata", 0), _play(2, 600, "Assist", 0)),
        *(_play(2, 1200, ""), _play(3, 1200, "Palla persa", 0), _play(3, 1200, "Tiro libero segnato", 1)),
        *(_play(3, 1200, "Fallo tecnico", 0), _play(3, 1200, "Tiro libero sbagliato", 1)),
        *(_play(3, 1200, "Tiro libero segnato", 1), _play(3, 1200, "Rimbalzo difensivo", 0)),
    ]
    assert _ordered(rows, [[2, 0], [0, 1], [0, 1], [0, 0]]) == [
        *((1, "Schiacciata"), (1, "Assist"), (1, "")),
        *((2, "Palla persa"), (2, "Tiro libero segnato"), (2, "")),
        # the second trip to the line opens the third quarter, with its foul, its miss and what follows
        *((3, "Fallo tecnico"), (3, "Tiro libero sbagliato"), (3, "Tiro libero segnato"), (3, "Rimbalzo difensivo")),
    ]


def test_page_labels_are_mapped_to_real_periods():
    """2020-21 overtime pages file quarters 2 to 4 under 3 to 5, and the overtime with the first quarter under 1."""
    inside = [_play(1, 300, "Assist"), _play(3, 900, "Assist"), _play(4, 1500, "Assist"), _play(5, 2100, "Assist")]
    inside.append(_play(1, 2500, "Assist"))
    ends = [_play(3, 600, "Cambio"), _play(3, 1200, "Cambio"), _play(1, 2400, "Cambio"), _play(1, 600, "Timeout")]
    line = [[0, 0]] * 5
    played = P._put_in_order([*inside, *ends, _play(2, 2700, "")], line, 5)
    found = {(p["elapsed"], p["text"]): p["period"] for p in played if p["text"] != "Assist"}
    assert found == {(600, "Cambio"): 2, (600, "Timeout"): 1, (1200, "Cambio"): 2, (2400, "Cambio"): 5, (2700, ""): 5}


def test_a_second_end_of_period_row_is_dropped():
    assert _ordered([_play(1, 600, ""), _play(1, 600, "")]) == [(1, "")]
    html = gen.text(f"{PLAYS}.html")
    row = [m[0] for m in re.finditer(r"<tr data-period.*?</tr>", html, re.S) if "40:00" in m[0]][-1]
    path = "/wp/match/ita2_565/ita2/x2627/play-by-play"
    once, twice = P._plays_page(html, path), P._plays_page(html.replace(row, row + row, 1), path)
    assert once == twice and once["plays"][-1]["text"] == ""


def test_buzzer_plays_of_a_real_game():
    """The page files the shot at the first-quarter buzzer and its rebound under the second quarter."""
    plays = P.parse_lnp_pbp(gen.game_raw(2019, "ita2_b", "ita2_b_7", plays=True))
    opening = plays.filter((pl.col("period") > 1) & (pl.col("clock") == "10:00"))
    assert set(opening["event_type"]) == {"substitution_in"} and plays["is_reordered"].all()
    last = plays.filter(pl.col("period") == 1).tail(3)
    assert last["event_type"].to_list() == ["shot", "defensive_rebound", "period_end"]


def _head(periods: int) -> Dict[str, Any]:
    line = [[0, 0]] * periods
    return {"periods": line, "score": [1, 0], "game_date": "2019-05-12", "line_is_incomplete": False}


@pytest.mark.parametrize(
    "elapsed,periods,match",
    [(2399, 4, "stop before the end"), (2400, 5, "stop before the end"), (2700, 4, "a period the game did not have")],
)
def test_the_last_play_is_at_the_end_of_the_last_period(elapsed, periods, match):
    """Without another page as proof."""
    with pytest.raises(P._NotParsed, match=match):
        P._last_period(_head(periods), elapsed, P._no_proof, P._no_proof)


@pytest.mark.parametrize("game", [g[:3] for g in GAMES])
def test_points_by_period_agree_with_the_period_line(game):
    raw = gen.game_raw(*game, plays=True)["rows"]
    assert P._by_period(raw["plays"], len(raw["game"]["periods"])) == raw["game"]["periods"]


def test_a_period_line_of_one_row_is_the_final_score():
    path = "/wp/match/PATH"
    root = P._dom(re.sub(r'action="/wp/match[^"]*"', f'action="{path}"', gen.text("plays_none_x1415_ita2_ply.html")))
    head = P._match_head(root, "lnp-play-by-play-form", path)
    assert head["score"] == [90, 83] and head["periods"] == []


def test_blocks():
    old = P.parse_lnp_pbp(gen.game_raw(2013, "italega2", "ita2_3564", plays=True))
    box = P.parse_lnp_box_teams(gen.game_raw(2013, "italega2", "ita2_3564"))
    assert not set(old["event_type"]) & {"block", "block_received"}
    assert old.filter(pl.col("event_type") == "block_or_received").height == 2 * box["blocks"].sum() == 10
    # 2018 and 2019: a blocked shot has no missed-shot row
    for game in ((2018, "ita2_a", "ita2_a_5"), (2019, "ita2_b", "ita2_b_7")):
        plays, box = P.parse_lnp_pbp(gen.game_raw(*game, plays=True)), P.parse_lnp_box_teams(gen.game_raw(*game))
        shots = plays.filter(pl.col("event_type") == "shot").height
        assert (
            shots + box["blocks_received"].sum()
            == box.select("two_points_attempted", "three_points_attempted").sum().sum_horizontal()[0]
        )


def test_play_columns():
    plays = P.parse_lnp_pbp(gen.game_raw(2026, "ita2_ply", "ita2_ply_76", plays=True))
    shots = plays.filter(pl.col("event_type") == "shot")
    assert set(shots["shot_zone"]) == {"area", "outside_area", "three", "dunk"}
    assert set(shots.filter(pl.col("shot_zone") == "three")["shot_value"]) == {3}
    assert plays.filter(~pl.col("shot_made"))["points"].sum() == 0
    box = P.parse_lnp_box_teams(gen.game_raw(2026, "ita2_ply", "ita2_ply_76"))
    for event, column in (
        ("offensive_rebound", "offensive_rebounds"),
        ("defensive_rebound", "defensive_rebounds"),
        ("assist", "assists"),
        ("steal", "steals"),
        ("block", "blocks"),
    ):
        hits = plays.filter(pl.col("event_type") == event)
        assert [hits.filter(pl.col("is_home") == h).height for h in (True, False)] == box[column].to_list(), event


def test_the_oldest_box_score():
    raw = gen.game_raw(2002, "italega2", "italega2_1")
    game = P.parse_lnp_game(raw).row(0, named=True)
    assert (game["home_team"], game["home_score"], game["away_score"], game["overtimes"]) == ("Rida", 86, 83, 0)
    assert game["periods_match_final"] is None and P.parse_lnp_periods(raw).is_empty()
    players = P.parse_lnp_box_players(raw)
    assert players.height == 19 and players["is_starter"].sum() == 10
    assert players.group_by("is_home").agg(pl.col("points").sum()).sort("is_home")["points"].to_list() == [83, 86]


def test_box_totals_are_the_players_and_the_team_line():
    raw = gen.game_raw(2027, "ita2", "ita2_565")
    players, teams = P.parse_lnp_box_players(raw), P.parse_lnp_box_teams(raw)
    stats = ("points", "fouls", "two_points_made", "three_points_attempted", "free_throws_made", "assists", "steals")
    summed = players.group_by("team_id", maintain_order=True).agg(pl.col(*stats).sum())
    assert summed.rows() == teams.select("team_id", *stats).rows()
    assert (teams["rebounds"] == teams["offensive_rebounds"] + teams["defensive_rebounds"]).all()
    assert teams["team_id"].to_list() == [13088, 7] and teams["minutes"].to_list() == [200, 200]


# ------------------------------------------------------------------------------------------- other pages
def test_postseason_feed():
    games = P.parse_lnp_schedule(gen.fixture("schedule"))
    playoffs = games.filter(pl.col("competition") == "ita2_ply")
    assert playoffs.height == 29 and set(playoffs["stage"]) == {"playoff"} and playoffs["is_finished"].all()
    row = playoffs.filter(pl.col("game_id") == "ita2_ply_76").row(0, named=True)
    assert (row["home_team_id"], row["away_team_id"], row["home_score"], row["away_score"]) == (1, 13051, 74, 75)
    second = games.filter(pl.col("stage") == "second_phase")
    assert second.height == 3 and set(second["group"]) == {"GIALLO"} and set(second["season"]) == {2021}


def test_standings_from_the_feed():
    table = P.parse_lnp_standings(gen.fixture("standings"))
    assert table["position"].to_list() == list(range(1, table.height + 1)) and table["team_id"].null_count() == 0
    assert (table["wins"] + table["losses"] == table["games"]).all()
    assert (table["home_wins"] + table["away_wins"] == table["wins"]).all()
    assert table["points_for"].sum() == table["points_against"].sum()


def test_roster_and_player():
    roster = P.parse_lnp_roster(gen.fixture("roster"))
    assert roster["player_id"].null_count() == 0 and set(roster["season"]) == {2027}
    row = roster.filter(pl.col("player_id") == "A53578").row(0, named=True)
    player = P.parse_lnp_player(gen.fixture("player")).row(0, named=True)
    for column in ("player_name", "jersey_number", "birth_date", "height_cm", "team_id", "team"):
        assert row[column] == player[column], column
    assert (player["position"], str(player["birth_date"]), player["height_cm"]) == ("Centro", "1995-03-04", 205)
    career = P.parse_lnp_player_seasons(gen.fixture("player_seasons"))
    first = career.row(0, named=True)
    assert (first["season"], first["competition"], first["team_id"], first["points"]) == (2027, "ita2", 13088, 97)
    assert career["season"].min() == 2015 and career.height == 25
    made = 2 * career["two_points_made"] + 3 * career["three_points_made"] + career["free_throws_made"]
    assert (made == career["points"]).all()


# --------------------------------------------------------------------------------------------- the contract
BAD: List[Any] = [
    {},
    [],
    None,
    "x",
    7,
    [1, 2],
    {"rows": []},
    {"rows": {}},
    {"rows": {"game": 1}},
    {"rows": {"plays": [1]}},
]


@pytest.mark.parametrize("short", SHORTS)
@pytest.mark.parametrize("bad", BAD)
def test_empty_or_malformed_input_is_the_typed_zero_row_frame(short, bad):
    df = _parser(short)(bad)
    assert df.height == 0 and dict(df.schema) == P.SCHEMAS[short]


@pytest.mark.parametrize("short", SHORTS)
def test_frames_match_the_schema_in_polars_and_pandas(short):
    import pandas as pd

    df = _parser(short)(gen.fixture(short))
    assert df.height and dict(df.schema) == P.SCHEMAS[short]
    out = _parser(short)(gen.fixture(short), return_as_pandas=True)
    assert isinstance(out, pd.DataFrame) and list(out.columns) == list(P.SCHEMAS[short])
    doc = _parser(short).__doc__ or ""
    assert all(part in doc for part in ("Args:", "Returns:", "Example:", "::"))


def test_schemas_and_descriptions_cover_every_column():
    notes = yaml.safe_load(gen.NOTES.read_text(encoding="utf-8"))
    manual = yaml.safe_load((ROOT / "tools/codegen/manual_column_descriptions.yaml").read_text(encoding="utf-8"))
    for short, columns in P.SCHEMAS.items():
        path = ROOT / "tools/codegen/schemas/native/lnp" / f"{short}.yaml"
        schema = yaml.safe_load(path.read_text(encoding="utf-8"))
        assert [c["name"] for c in schema["columns"]] == list(columns)
        assert set(notes[f"lnp_{short}"]) == set(columns)
        assert manual[f"lnp_{short}"] == notes[f"lnp_{short}"]


def test_the_wrapper_module_is_the_rendered_yaml(tmp_path):
    import generate
    import spec

    api = spec.load_flat_api(ROOT / "tools/codegen/endpoints/lnp.yaml", {})
    out = tmp_path / f"{api.module}.py"
    out.write_text(generate.render_flat_module(api, league_prefix="lnp"), encoding="utf-8", newline="\n")
    generate._ruff_format_dir(tmp_path)
    live = (ROOT / "sportsdataverse/basketball/lnp/lnp.py").read_text(encoding="utf-8")
    assert live == out.read_text(encoding="utf-8")
    assert set(re.findall(r"^def (lnp_\w+)\(", live, re.M)) == {f"lnp_{s}" for s in SHORTS}


# --------------------------------------------------------------------------------------------- the runtime
Answer = Tuple[int, str]


class Site(HTTPAdapter):
    """A stand-in for both hosts: ``answer(path, query and form fields)`` -> (status, body)."""

    def __init__(self, answer: Callable[[str, Dict[str, str]], Answer]) -> None:
        super().__init__()
        self.answer = answer
        self.calls: List[Tuple[str, Dict[str, str]]] = []

    def send(self, request: requests.PreparedRequest, **kwargs: Any) -> requests.Response:  # type: ignore[override]
        url, body = urlsplit(str(request.url)), request.body or ""
        fields = dict(parse_qsl(url.query) + parse_qsl(body.decode() if isinstance(body, bytes) else str(body)))
        self.calls.append((url.path, fields))
        resp = requests.Response()
        resp.status_code, text = self.answer(url.path, fields)
        resp._content = text.encode("utf-8")
        resp.url, resp.request, resp.encoding = str(request.url), request, "utf-8"
        return resp


@pytest.fixture
def site(monkeypatch):
    monkeypatch.setattr(basketball_runtime, "_polite_wait", lambda url, *a, **k: None)
    monkeypatch.setattr(dl_utils.time, "sleep", lambda s: None)

    def install(answer: Any) -> Site:
        adapter = Site(answer if callable(answer) else lambda path, fields: answer)
        session = basketball_runtime.SpacedSession(R.CRAWL_DELAY, clock=R.HOST)
        session.mount("https://", adapter)
        monkeypatch.setattr(R, "SESSION", session)
        return adapter

    return install


def page(name: str) -> Answer:
    return 200, gen.text(f"{name}.html")


def feed(name: str) -> Answer:
    return (404 if name == "no_file" else 200), gen.text(f"feed_{name}.json")


def test_both_hosts_wait_ten_seconds_on_one_clock(monkeypatch):
    waits: List[Tuple[str, float]] = []
    monkeypatch.setattr(basketball_runtime, "_polite_wait", lambda url, gap: waits.append((url, gap)))
    session = R.SESSION
    assert isinstance(session, basketball_runtime.SpacedSession)
    monkeypatch.setattr(HTTPAdapter, "send", lambda *a, **k: (_ for _ in ()).throw(requests.ConnectionError("x")))
    for url in (R.HOST, R.FEED):
        with pytest.raises(requests.ConnectionError):
            session.get(url)
    assert waits == [(R.HOST, 10.0)] * 2


def test_every_request_names_the_package(monkeypatch):
    """Through the runtime's own session, for a page, a form and a feed file."""
    monkeypatch.setattr(basketball_runtime, "_polite_wait", lambda url, *a, **k: None)
    sent: List[Any] = []

    def send(self: Any, request: requests.PreparedRequest, **kwargs: Any) -> requests.Response:
        sent.append((request.method, request.headers["User-Agent"]))
        resp = requests.Response()
        resp.status_code, resp._content, resp.url, resp.request = 200, b"{}", str(request.url), request
        return resp

    monkeypatch.setattr(HTTPAdapter, "send", send)
    R._fetch(R.HOST + "/serie/1/calendario")
    R._fetch(R.HOST + "/serie/1/archivio-storico", form={"round": "1"})
    R._fetch(R.FEED, params={"task": "schedule"}, feed=True)
    assert sent == [(method, "sportsdataverse-py") for method in ("GET", "POST", "GET")]


def test_a_game_takes_one_page_and_a_page_for_another_game_is_refused(site):
    adapter = site(page("box_x2526_ita2_ply_76"))
    raw = pkg.lnp_game(season=2026, competition="ita2_ply", game_id="ita2_ply_76", return_parsed=False)
    assert adapter.calls == [("/wp/match/ita2_ply_76/ita2_ply/x2526", {})]
    assert P.parse_lnp_box_teams(raw)["points"].to_list() == [74, 75]
    for other in (
        dict(season=2026, competition="ita2_ply", game_id="ita2_ply_77"),
        dict(season=2025, competition="ita2_ply", game_id="ita2_ply_76"),
        dict(season=2026, competition="ita2", game_id="ita2_ply_76"),
    ):
        with pytest.raises(AssetFetchError, match="the page is for"):
            pkg.lnp_box_players(**other)


def _broken(name: str, old: str, new: str, count: int = 1) -> Answer:
    text = gen.text(f"{name}.html")
    assert old in text
    return 200, text.replace(old, new, count)


BOX, PLAYS = "box_x2627_ita2_565", "plays_x2627_ita2_565"


@pytest.mark.parametrize(
    "func,answer,error,match",
    [
        ("lnp_game", page("box_not_played"), AssetFetchError, "not finished"),
        ("lnp_game", page("plays_no_game"), NoDataError, "no such game"),
        ("lnp_pbp", page("plays_no_game"), NoDataError, "no such game"),
        ("lnp_game", _broken(BOX, "23/12/2026", "23/12/2025"), AssetFetchError, "not in season"),
        ("lnp_game", _broken(BOX, '">56</span>', '">74</span>'), AssetFetchError, "level"),
        ("lnp_game", _broken(BOX, '">56</span>', '">57</span>'), AssetFetchError, "final score differ"),
        ("lnp_box_players", _broken(BOX, ">OER<", ">X<", 9), AssetFetchError, "columns changed"),
        ("lnp_box_players", _broken(BOX, ">200<", ">150<"), AssetFetchError, "not finished"),
        ("lnp_pbp", _broken(PLAYS, ">Minuto<", ">Tempo<"), AssetFetchError, "columns changed"),
        ("lnp_game", (404, "gone"), NoDataError, "No data found"),
        ("lnp_game", (403, "no"), AssetFetchError, "403"),
        ("lnp_game", (400, "no"), ValueError, "400"),
        ("lnp_game", (200, "<html></html>"), AssetFetchError, "title"),
    ],
)
def test_wrong_answers(site, func, answer, error, match):
    adapter = site(answer)
    with pytest.raises(error, match=match):
        getattr(pkg, func)(season=2027, competition="ita2", game_id="ita2_565")
    assert len(adapter.calls) == 1


def test_an_unknown_event_keeps_its_row_and_text(site):
    site(_broken(PLAYS, "Palla recuperata", "Palla contesa", 99))
    plays = pkg.lnp_pbp(season=2027, competition="ita2", game_id="ita2_565")
    other = plays.filter(pl.col("event_type") == "other")
    assert other.height > 0 and set(other["event_text"]) == {"Palla contesa"}


def test_a_season_without_plays(site):
    site(page("plays_none_x1617"))
    with pytest.raises(NoDataError, match="no play-by-play"):
        pkg.lnp_pbp(season=2017, competition="ita2_a", game_id="ita2_a_10000")


def _swapped() -> str:
    """The newest game's plays page with a basket printed ahead of the older play before it, scores still rising."""
    html, path = gen.text(f"{PLAYS}.html"), "/wp/match/ita2_565/ita2/x2627/play-by-play"
    rows = [m[0] for m in re.finditer(r"<tr data-period.*?</tr>", html, re.S)]
    plays = P._plays_page(html, path)["plays"]
    at = next(i for i in range(1, len(plays)) if P._points(plays[i]) and plays[i - 1]["elapsed"] < plays[i]["elapsed"])
    old, new = ("{}-{}".format(*plays[i]["score"]) for i in (at - 1, at))
    return (
        html.replace(rows[at - 1] + "", "@@", 1)
        .replace(rows[at], rows[at - 1].replace(old, new, 1), 1)
        .replace("@@", rows[at], 1)
    )


def test_the_running_score_is_counted_again_after_sorting(site):
    site((200, _swapped()))
    plays = pkg.lnp_pbp(season=2027, competition="ita2", game_id="ita2_565")
    good = P.parse_lnp_pbp(gen.game_raw(2027, "ita2", "ita2_565", plays=True))
    assert plays["is_reordered"].all() and plays.drop("is_reordered").equals(good.drop("is_reordered"))


def test_scores_that_disagree_with_the_plays_are_warned_about(site):
    game = dict(season=2027, competition="ita2", game_id="ita2_565")
    html = gen.text(f"{PLAYS}.html")
    row = next(m[0] for m in re.finditer(r"<tr data-period.*?</tr>", html, re.S) if ">35-28<" in m[0])
    site((200, html.replace(row, row.replace("35-28", "99-0"), 1)))
    with pytest.warns(UserWarning, match="1 printed running scores"):
        pkg.lnp_pbp(**game)
    line = re.search(r"match-result-periods.*?</table>", html, re.S)[0]
    wrong = line.replace(">15<", ">16<", 1).replace(">20<", ">19<", 1)
    assert wrong != line
    site((200, html.replace(line, wrong, 1)))
    with pytest.warns(UserWarning, match="by period, the page's own line"):
        pkg.lnp_pbp(**game)


def _without(rows_out: Callable[[List[Any]], List[Any]]) -> Answer:
    """The newest game's plays page without some of its rows."""
    html = gen.text(f"{PLAYS}.html")
    for row in rows_out(list(re.finditer(r"<tr data-period.*?</tr>", html, re.S))):
        html = html.replace(row[0], "", 1)
    return 200, html


@pytest.mark.parametrize(
    "answer,match",
    [
        # everything at 40:00: nothing was scored there, so only the clock tells
        (_without(lambda rows: [r for r in rows if "40:00" in r[0]]), "stop before the end"),
        (_without(lambda rows: rows[100:200]), "the plays add up to"),
        (_broken(PLAYS, "74-56", "74-57", 99), "the running score ends at"),
    ],
)
def test_incomplete_plays_are_refused(site, answer, match):
    other = {"/wp/match/ita2_565/ita2/x2627": page(BOX)}
    site(lambda path, fields: answer if path.endswith("/play-by-play") else other.get(path) or feed("no_file"))
    with pytest.raises(AssetFetchError, match=match):
        pkg.lnp_pbp(season=2027, competition="ita2", game_id="ita2_565")


MERGED, OMITTED = (2018, "ita2_a", "ita2_a_207"), (2018, "ita2_b", "ita2_b_5")
BROKEN_LINE, NO_END = (2018, "ita2_a", "ita2_a_132"), (2019, "ita2_ply", "ita2_ply_42")


def _saved(
    game: Tuple[int, str, str],
    box: Callable[[str], str] = str,
    plays: Callable[[str], str] = str,
    entry: Dict[str, Any] = {},
    status: Dict[str, int] = {},
) -> Callable[..., Answer]:
    """The saved pages of a game and its schedule file, changed by the functions and with ``entry`` in the schedule."""

    def answer(path: str, fields: Dict[str, str]) -> Answer:
        if fields.get("task") == "schedule":
            if "schedule" in status:
                return status["schedule"], ""
            rows = json.loads(gen.text("feed_x1819_ita2_ply.json"))
            return 200, json.dumps([{**r, **entry} if r["gameid"] == game[2] else r for r in rows])
        kind, change = ("plays", plays) if path.endswith("/play-by-play") else ("box", box)
        if kind in status:
            return status[kind], ""
        html = gen.text(f"{kind}_{P.season_code(game[0])}_{game[2]}.html")
        changed = change(html)
        assert change is str or changed != html
        return 200, changed

    return answer


def _swap(old: str, new: str, count: int = -1) -> Callable[[str], str]:
    return lambda html: html.replace(old, new, count)


def _args(game: Tuple[int, str, str]) -> Dict[str, Any]:
    return dict(zip(("season", "competition", "game_id"), game))


@pytest.mark.parametrize(
    "game,score,periods,line,match_final,requests_made",
    [
        (MERGED, [94, 87], 6, 5, True, 2),
        (OMITTED, [80, 72], 5, 4, False, 2),
        (BROKEN_LINE, [79, 64], 4, 0, None, 2),
        (NO_END, [77, 85], 4, 4, True, 3),
    ],
)
def test_games_whose_line_or_end_mark_is_wrong(site, game, score, periods, line, match_final, requests_made):
    adapter = site(_saved(game))
    plays = pkg.lnp_pbp(**_args(game))
    assert len(adapter.calls) == requests_made
    assert _side_points(plays) == score and plays["period"].unique().sort().to_list() == list(range(1, periods + 1))
    head = pkg.lnp_game(**_args(game)).row(0, named=True)
    assert (head["overtimes"], head["periods_match_final"]) == (periods - 4, match_final)
    assert pkg.lnp_periods(**_args(game)).height == line


def test_plays_by_period_where_the_line_lost_a_quarter(site):
    """The page's line reads 8-9, 32-20, 14-17 and a blank row: the first quarter is gone, and 18-9 lost its 1."""
    site(_saved(BROKEN_LINE))
    plays = pkg.lnp_pbp(**_args(BROKEN_LINE))
    found = [_side_points(plays.filter(pl.col("period") == n)) for n in (1, 2, 3, 4)]
    assert found == [[15, 18], [18, 9], [32, 20], [14, 17]]


@pytest.mark.parametrize("game,minutes", [(MERGED, "250"), (OMITTED, "225")])
@pytest.mark.parametrize("wrong", ["200", "249", "275", ""])
def test_overtimes_off_the_line_need_the_exact_minutes_of_both_teams(site, game, minutes, wrong):
    for count in (1, -1):  # one team's total, then every one
        site(_saved(game, box=_swap(f">{minutes}<", f">{wrong}<", count)))
        with pytest.raises(AssetFetchError, match="a period the game did not have|minutes"):
            pkg.lnp_pbp(**_args(game))


def test_overtimes_off_the_line_need_a_level_score_after_four_quarters():
    side = {"totals": {"minutes": "225"}}
    head = {"periods": [[20, 20], [20, 20], [20, 20], [20, 20]], "score": [90, 88]}
    assert P._periods_played(head, [side, side]) == 5
    head["periods"][3] = [30, 28]
    assert P._periods_played(head, [side, side]) == 4
    merged = {"periods": [[20, 20]] * 4 + [[20, 15]], "score": [100, 95]}
    two = {"totals": {"minutes": "250"}}
    assert P._periods_played(merged, [two, two]) == 6
    assert P._periods_played({**merged, "periods": [[20, 21], *merged["periods"][1:]]}, [two, two]) == 5
    assert P._periods_played(merged, [two, side]) == 5


def _on(monkeypatch: pytest.MonkeyPatch, day: str) -> None:
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.fromisoformat(day).replace(tzinfo=tz)

    monkeypatch.setattr(P, "datetime", Clock)


@pytest.mark.parametrize(
    "changes",
    [
        {"entry": {"game_status": "live"}},
        {"entry": {"score_home": "76"}},
        {"entry": {"score_home": "", "score_away": ""}},
        {"entry": {"date": "20/05/2019"}},
        {"entry": {"gameid": "ita2_ply_9999"}},
        {"box": _swap(">200<", ">199<")},
        {"box": _swap(">200<", ">199<", 1)},
    ],
)
def test_a_game_under_way_is_refused_near_its_end(site, changes):
    """The plays stop at 39:41 and add up to the score of the moment, as they would in a game under way."""
    adapter = site(_saved(NO_END, **changes))
    with pytest.raises(AssetFetchError, match="not finished"):
        pkg.lnp_pbp(**_args(NO_END))
    assert len(adapter.calls) == (3 if "entry" in changes else 2)  # a playoff has one file, asked for once


@pytest.mark.parametrize(
    "game,why", [(NO_END, "not finished"), (MERGED, "a period the game did not have"), (BROKEN_LINE, "not finished")]
)
def test_the_box_score_page_must_be_of_the_same_game(site, game, why):
    score = {NO_END: "77", MERGED: "94", BROKEN_LINE: "79"}[game]
    day = re.search(r"(\d\d/\d\d/20\d\d) \d\d:\d\d", _saved(game)("box", {})[1])[1]
    site(_saved(game, box=_swap(day, "03/03/20" + day[-2:], 1)))
    with pytest.raises(AssetFetchError, match=why):
        pkg.lnp_pbp(**_args(game))


@pytest.mark.parametrize("proof", ["box", "schedule"])
@pytest.mark.parametrize("status", [204, 400])
def test_a_proof_page_that_fails_is_not_an_answer(site, proof, status):
    site(_saved(NO_END, status={proof: status}))
    with pytest.raises(AssetFetchError, match="needs the"):
        pkg.lnp_pbp(**_args(NO_END))


def _proven(minutes: str) -> Callable[[Dict[str, Any], int], int]:
    side = {"totals": {"minutes": minutes}}
    return lambda head, end: P._last_period(head, end, lambda: {"game": head, "sides": [side, side]}, P._no_proof)


def test_overtime_plays_need_a_line_that_is_level_after_four_quarters():
    head = {**_head(4), "score": [90, 88]}
    assert _proven("225")(head, 2700) == 5
    with pytest.raises(P._NotParsed, match="a period the game did not have"):
        _proven("250")({**head, "periods": [[0, 0]] * 3 + [[2, 0]]}, 3000)
    long = {"periods": [[0, 0]] * 6, "score": [0, 0]}
    side = {"totals": {"minutes": "275"}}
    assert P._periods_played(long, [side, side]) == 6


def test_overtimes_of_a_game_of_today_are_refused(site, monkeypatch):
    """In overtime or between two of them the score need not be level, and the box score can show any minutes."""
    adapter = site(_saved(OMITTED))
    head = P._match_head(P._dom(gen.text("box_x1718_ita2_b_5.html")), "lnp-boxscore-form", _path(OMITTED)[:-13])
    _on(monkeypatch, f"{head['game_date']}T23:59")
    for func in (pkg.lnp_pbp, pkg.lnp_game, pkg.lnp_periods, pkg.lnp_box_players, pkg.lnp_box_teams):
        with pytest.raises(AssetFetchError, match="not finished"):
            func(**_args(OMITTED))
    assert len(adapter.calls) == 5
    with pytest.raises(P._NotParsed, match="its day is not over"):  # the plays page checks by itself too
        P._last_period(head, 2700, P._no_proof, P._no_proof)


def _path(game: Tuple[int, str, str]) -> str:
    return f"/wp/match/{game[2]}/{game[1]}/{P.season_code(game[0])}/play-by-play"


def _proof(game: Tuple[int, str, str]) -> Tuple[Callable[[], Any], Callable[[], Any]]:
    return lambda: gen.game_raw(*game)["rows"], P._no_proof


def test_points_between_merged_overtimes_open_the_next_one():
    """A free throw of 45:11, moved to the buzzer of the first overtime and filed under the second one."""
    html = gen.text("plays_x1718_ita2_a_207.html")
    row = next(
        m[0] for m in re.finditer(r"<tr data-period.*?</tr>", html, re.S) if ">45:11<" in m[0] and "segnato" in m[0]
    )
    moved = html.replace(row, re.sub(r'data-period="\d+"', 'data-period="6"', row.replace("45:11", "45:00")), 1)
    assert moved != html
    plays = P._plays_page(moved, _path(MERGED), *_proof(MERGED))["plays"]
    after = P._after(P._by_period(plays, 6))
    assert after[3][0] == after[3][1] and after[4][0] == after[4][1] and after[5] == [94, 87]


def test_an_overtime_that_is_not_the_last_and_does_not_end_level_warns():
    html = gen.text("plays_x1718_ita2_a_207.html")
    row = next(
        m[0] for m in re.finditer(r"<tr data-period.*?</tr>", html, re.S) if ">45:11<" in m[0] and "segnato" in m[0]
    )
    with pytest.warns(UserWarning, match="overtimes were played, but the plays give"):
        P._plays_page(html.replace(row, row.replace("45:11", "44:50"), 1), _path(MERGED), *_proof(MERGED))


@pytest.mark.parametrize("last,line", [(6, []), (4, [])])
def test_plays_without_a_period_line_stay_where_the_clock_puts_them(last, line):
    """No line: nothing says that a score at the end of a period is wrong, so only substitutions open the next one."""
    made = {"side": 0, "text": "Tiro libero segnato", "elapsed": 2400 if last > 4 else 600}
    period = made["elapsed"] // 600
    rows = [{**made, "period": period}, {**made, "text": "Cambio", "period": period}]
    assert P._points(rows[0]) == 1
    assert P._opens_next(rows, rows, period, line) == rows[1:]


@pytest.mark.parametrize(
    "change",
    [
        lambda rows: rows[:3],  # no fourth row
        lambda rows: [rows[3], *rows[:3]],  # another row is blank
        lambda rows: [*rows, rows[3]],  # two blank rows
    ],
)
def test_only_a_blank_fourth_row_is_a_line_that_lost_a_quarter(site, change):
    def cut(html):
        line = html[html.index("match-result-periods") :]
        rows = [r for r in re.findall(r"<tr.*?</tr>", line, re.S) if "<td" in r][:4]
        both = html[html.index(rows[0]) : html.index(rows[3], html.index(rows[2])) + len(rows[3])]
        return html.replace(both, "".join(change(rows)), 1)

    site(_saved(BROKEN_LINE, box=cut))
    with pytest.raises(AssetFetchError, match="3 periods played"):
        pkg.lnp_game(**_args(BROKEN_LINE))


def test_plays_without_a_clock_do_not_prove_a_blank_fourth_quarter(site):
    site(_saved(BROKEN_LINE, plays=lambda html: re.sub(r">\d+:\d\d<", ">0:00<", html)))
    with pytest.raises(AssetFetchError, match="not finished"):
        pkg.lnp_pbp(**_args(BROKEN_LINE))


def test_a_game_of_today_without_its_end_mark_is_refused(site, monkeypatch):
    """Whatever the schedule and the box score say: some schedule files have no status, only the score."""
    adapter = site(_saved(NO_END))
    _on(monkeypatch, "2019-05-12T23:59")
    with pytest.raises(AssetFetchError, match="not finished"):
        pkg.lnp_pbp(**_args(NO_END))
    assert len(adapter.calls) == 1
    _on(monkeypatch, "2019-05-13T00:00")
    assert pkg.lnp_pbp(**_args(NO_END)).height


def test_plays_that_stop_before_the_last_minute_ask_for_no_proof(site):
    def cut(html):
        rows = [r for r in re.finditer(r"<tr data-period.*?</tr>", html, re.S) if re.search(r">39:\d\d<", r[0])]
        for row in rows:
            html = html.replace(row[0], "", 1)
        return html

    path = "/wp/match/ita2_ply_42/ita2_ply/x1819/play-by-play"
    html = cut(gen.text("plays_x1819_ita2_ply_42.html"))
    plays = [int(m) for m in re.findall(r"<tr data-period.*?>\s*(\d+):\d\d\s*<", html, re.S)]
    assert max(plays) == 38
    asked = []
    with pytest.raises(P._NotParsed, match="the plays add up to"):  # the score is checked first
        P._plays_page(html, path, lambda: asked.append("box"), lambda: asked.append("schedule"))
    with pytest.raises(P._NotParsed, match="stop before the end"):
        P._last_period(_head(4), 2339, lambda: asked.append("box"), lambda: asked.append("schedule"))
    assert not asked


def test_a_blank_fourth_quarter_without_tables_is_not_an_empty_answer(site):
    """A game under way whose box score or plays are not there yet: unfinished, not "the site has nothing"."""
    no_rows = _swap("<tr data-period", "<tr data-x")
    site(_saved(BROKEN_LINE, box=_swap("table-left", "table-x"), plays=no_rows))
    for func in (pkg.lnp_game, pkg.lnp_pbp):
        with pytest.raises(AssetFetchError, match="not finished"):
            func(**_args(BROKEN_LINE))


@pytest.mark.parametrize("minutes", ["199", "225", ""])
def test_a_blank_fourth_quarter_needs_a_finished_game(site, monkeypatch, minutes):
    site(_saved(BROKEN_LINE, box=_swap(">200<", f">{minutes}<")))
    for func in (pkg.lnp_game, pkg.lnp_pbp):
        with pytest.raises(AssetFetchError, match="not finished|no minutes total"):
            func(**_args(BROKEN_LINE))
    site(_saved(BROKEN_LINE))
    day = pkg.lnp_game(**_args(BROKEN_LINE))["game_date"][0]
    _on(monkeypatch, f"{day}T23:00")
    for func in (pkg.lnp_game, pkg.lnp_pbp):
        with pytest.raises(AssetFetchError, match="not finished"):
            func(**_args(BROKEN_LINE))


def test_plays_whose_box_score_is_missing_are_refused_not_empty(site):
    empty = page("plays_no_game")
    saved = _saved(MERGED)
    site(lambda path, fields: saved(path, fields) if path.endswith("/play-by-play") else empty)
    with pytest.raises(AssetFetchError, match="needs the box score"):
        pkg.lnp_pbp(**_args(MERGED))


def test_the_schedule_is_gone_through_up_to_the_games_round(monkeypatch):
    asked = []
    files = {"1": [{"game_id": "ita2_b_1"}], "2": [{"game_id": "ita2_b_9"}]}
    monkeypatch.setattr(R, "_feed", lambda season, competition, round_: asked.append(round_) or files.get(round_))
    assert R._listed_game(2019, "ita2_b", "ita2_b_9") == {"game_id": "ita2_b_9"}
    assert R._listed_game(2019, "ita2_b", "ita2_b_10") is None
    assert asked == ["1", "2", "1", "2", "3"]


def test_an_overtime_game_needs_its_overtime_minutes(site):
    site(_broken("box_x2526_ita2_ply_76", ">225<", ">200<", 9))
    with pytest.raises(AssetFetchError, match="200 of 225 minutes"):
        pkg.lnp_game(season=2026, competition="ita2_ply", game_id="ita2_ply_76")


@pytest.mark.parametrize("minutes,match", [("198", "198 of 200 minutes"), ("", "no minutes total")])
def test_a_box_score_needs_its_minutes(site, minutes, match):
    site(_broken(BOX, ">200<", f">{minutes}<"))
    with pytest.raises(AssetFetchError, match=match):
        pkg.lnp_game(season=2027, competition="ita2", game_id="ita2_565")


def test_an_old_box_score_may_lack_its_minutes_total():
    html = gen.text("box_x1213_ita2_3564.html")
    path = re.search(r'action="(/wp/match[^"]*)"', html)[1]
    assert ">200<" in html
    assert P._match_page(html.replace(">200<", "><"), path)["game"]["score"] == [86, 66]


def test_a_nameless_row_with_points_is_refused(site):
    name = gen.game_raw(2027, "ita2", "ita2_565")["rows"]["sides"][0]["players"]
    top = max(name, key=lambda p: int(p["points"] or 0))["player_name"]
    html = gen.text(f"{BOX}.html")
    cell = re.search(rf"<td[^>]*>(?:(?!</td>).)*{re.escape(top)}(?:(?!</td>).)*</td>", html, re.S)[0]
    site((200, html.replace(cell, "<td></td>", 1)))
    with pytest.raises(AssetFetchError, match="points and no name"):
        pkg.lnp_box_players(season=2027, competition="ita2", game_id="ita2_565")


#: The four playoff games of 2001-02 whose page prints one player's line twice: score, players a team, whose line.
REPEATED = {
    "4": ([91, 71], [10, 10], "Beta 10"),
    "11": ([94, 59], [10, 10], "Beta 07"),
    "13": ([84, 97], [8, 10], "Beta 07"),
    "17": ([93, 79], [10, 10], "Beta 07"),
}
COUNTS = [i for i, (c, _d) in enumerate(P._BOX_ORDER) if c and c != "offensive_efficiency"]
STEALS = [c for c, _d in P._BOX_ORDER].index("steals")
Rows = List[List[str]]


def _repeated(number: str) -> Tuple[str, str]:
    return gen.text(f"box_x0102_italega2_ply_{number}.html"), f"/wp/match/italega2_ply_{number}/italega2_ply/x0102"


def _retabled(html: str, change: Callable[[List[Rows], List[Rows]], None]) -> str:
    """The page after ``change(names, lines)`` on both teams' rows, with the totals and the final score that fit them.

    The row that was last, the one without a name, counts in the totals and not in the score, as on the real pages.
    """
    tables = [list(P._dom(html).findall("td", f"table-{side}")) for side in ("left", "right")]
    names, lines = ([[P._texts(r) for r in P._rows_of(t)[2:-1]] for t in both] for both in tables)
    copies = [team[-1] for team in names]
    change(names, lines)
    blocks, score = [], []
    for who, rows, copy in zip(names, lines, copies):
        totals = [str(sum(int(r[i]) for r in rows)) if i in COUNTS else "" for i in range(23)]
        blocks += [[*who, ["", "", "Totali"]], [*rows, totals]]
        score.append(sum(int(r[0]) for w, r in zip(who, rows) if w is not copy))

    def body(found: "re.Match[str]") -> str:
        rows = "".join(f"<tr>{''.join(f'<td>{c}</td>' for c in r)}</tr>" for r in blocks.pop(0))
        return f"{found[1]}<tbody>{rows}</tbody>"

    html = re.sub(r'(<td[^>]*class="table-(?:left|right)">.*?</thead>\s*)<tbody>.*?</tbody>', body, html, flags=re.S)
    assert not blocks
    return re.sub(r'(<span class="score[^>]*>)\d+', lambda m: f"{m[1]}{score.pop(0)}", html)


@pytest.mark.parametrize("number", REPEATED)
def test_a_players_line_that_stands_twice_counts_once(number):
    html, path = _repeated(number)
    raw = {"rows": P._match_page(html, path)}
    score, sizes, name = REPEATED[number]
    teams, players = P.parse_lnp_box_teams(raw), P.parse_lnp_box_players(raw)
    assert teams["points"].to_list() == score and teams["minutes"].to_list() == [200, 200]
    assert players["player_name"].null_count() == 0
    assert players["team"].value_counts(sort=False).sort("team")["count"].to_list() == sizes
    columns = [P._BOX_ORDER[i][0] for i in COUNTS]
    assert (
        players.group_by("team").agg(pl.col(columns).sum()).sort("team").rows() == teams.select("team", *columns).rows()
    )
    assert teams["offensive_efficiency"].null_count() == 2 and players["offensive_efficiency"].null_count() == 0

    # the page itself: the line without a name is that player's, and the site's totals count it
    lefts, rights = (list(P._dom(html).findall("td", f"table-{side}")) for side in ("left", "right"))
    lines = {
        P._texts(w)[2]: P._texts(s) for a, b in zip(lefts, rights) for w, s in zip(P._rows_of(a)[2:], P._rows_of(b)[2:])
    }
    assert lines[""] == lines[name] and int(lines["Totali"][0]) == score[1] + int(lines[name][0])


def _nothing(names, lines):
    pass


def _near_copy(names, lines):
    for rows in lines:
        rows[-1][STEALS] = str(int(rows[-1][STEALS]) + 1)


def _two_players(names, lines):
    at = min(range(8), key=lambda i: int(lines[0][i][1]))
    lines[0][at] = list(lines[0][-1])


def _other_line_in_one_team(names, lines):
    lines[1][-1] = list(lines[1][0])


def _in_one_team_only(names, lines):
    lines[1][-1] = ["0"] * 23


def _of_the_team_line(names, lines):
    names[1][lines[1].index(lines[1][-1])][2] = "Squadra"  # what the site calls a line no player is charged with


def _with_a_number(names, lines):
    for rows in names:
        rows[-1][0] = "14"


def _with_a_star(names, lines):
    for rows in names:
        rows[-1][1] = "*"


def _not_the_last_row(names, lines):
    names[1].insert(0, names[1].pop())
    lines[1].insert(0, lines[1].pop())


def test_the_rebuilt_page_reads_like_the_real_one():
    for number in REPEATED:
        html, path = _repeated(number)
        assert P._match_page(_retabled(html, _nothing), path) == P._match_page(html, path)


@pytest.mark.parametrize(
    "change",
    [
        *(_near_copy, _two_players, _other_line_in_one_team, _in_one_team_only),
        *(_with_a_number, _with_a_star, _not_the_last_row, _of_the_team_line),
    ],
)
@pytest.mark.parametrize("number", REPEATED)
def test_any_other_line_without_a_name_is_refused(number, change):
    html, path = _repeated(number)
    with pytest.raises(P._NotParsed, match="points and no name"):
        P._match_page(_retabled(html, change), path)


def test_a_line_below_the_totals_is_refused():
    """The nameless line is the last but one in both tables, but no totals follow it."""
    html, path = _repeated("17")
    more = iter([["", "", "Zeta"], ["0"] * 23] * 2)

    def below(found: "re.Match[str]") -> str:
        line, totals = found[1], found[2]
        return f"{totals}{line}<tr>{''.join(f'<td>{c}</td>' for c in next(more))}</tr></tbody>"

    row = r"(<tr>(?:<td>[^<]*</td>)+</tr>)"
    html, tables = re.subn(f"{row}{row}</tbody>", below, _retabled(html, _nothing))
    assert tables == 4
    with pytest.raises(P._NotParsed, match="points and no name"):
        P._match_page(html, path)


@pytest.mark.parametrize("column", COUNTS)
@pytest.mark.parametrize("side", [0, 1])
def test_a_repeated_line_must_fit_every_total(side, column):
    html, path = _repeated("13")
    total = f"<tr><td>{'114' if side else '101'}</td>"
    head, start, rest = _retabled(html, _nothing).partition(total)
    cells = [total[4:], *re.findall(r"<td>.*?</td>", rest)]
    number = int(re.search(r"\d+", cells[column])[0])
    cells[column] = f"<td>{number + 1}</td>"
    broken = f"{head}<tr>{''.join(cells[:23])}{rest[rest.index('</tr>') :]}"
    assert start and broken != html
    with pytest.raises(P._NotParsed, match=f"the totals of {P._BOX_ORDER[column][0]} don't fit"):
        P._match_page(broken, path)


def test_a_player_without_a_name_is_refused():
    """The shape of a 2014-15 page: a starter with a number and points, but no name. Refused, as it always was."""
    html, path = _repeated("17")

    def change(names, lines):
        for rows in (names, lines):
            for team in rows:
                team.pop()
        names[1][0][:] = ["14", "*", ""]
        names[0].append(["", "", ""])
        lines[0].append(["0"] * 23)
        names[1].append(["", "", ""])
        lines[1].append(["0"] * 23)

    with pytest.raises(P._NotParsed, match="Beta: a box score row with points and no name"):
        P._match_page(_retabled(html, change), path)


@pytest.mark.parametrize("minutes", ["0", "1", "5"])
def test_a_line_without_points_is_not_a_repeated_one(minutes):
    """Old pages end both tables with a nameless row of zeros; a player without points can have the same line."""
    html, path = _repeated("17")

    def change(names, lines):
        for rows in lines:
            rows[-1] = ["0", minutes, *["0"] * 21]
        names[0].insert(0, ["", "", "Alfa 00"])
        lines[0].insert(0, list(lines[0][-1]))

    html = _retabled(html, change).replace("<td></td></tr></tbody>", "<td>0.99</td></tr></tbody>")
    sides = P._match_page(html, path)["sides"]
    assert [s["totals"]["offensive_efficiency"] for s in sides] == ["0.99", "0.99"]
    assert [s["totals"]["minutes"] for s in sides] == [str(200 + 2 * int(minutes)), str(200 + int(minutes))]


def test_a_career_table_that_differs_from_its_menu(site):
    site(_broken("player_A53578", 'selected="selected">Serie A2 26/27', 'selected="selected">Serie A2 25/26'))
    with pytest.raises(AssetFetchError, match="career table and its menu differ"):
        pkg.lnp_player_seasons(player_id="A53578")


def test_arguments():
    for call in (
        lambda: pkg.lnp_schedule(season="x"),
        lambda: pkg.lnp_roster(team_id="abc"),
        lambda: pkg.lnp_player(player_id="53578"),
        lambda: pkg.lnp_game(season=2026, competition="a b", game_id="x"),
    ):
        with pytest.raises(ValueError):
            call()
    with pytest.raises(NoDataError, match="2001-02"):
        pkg.lnp_schedule(season=2001)
    with pytest.raises(TypeError):
        pkg.lnp_player(player_id="A1", foo=1)
    with pytest.raises(TypeError, match="page"):  # no route takes a query, so one is refused, not dropped
        pkg.lnp_player(player_id="A1", params={"page": 2})


def test_roster_and_player_pages_for_someone_else(site):
    site(page("roster_13088"))
    assert pkg.lnp_roster(team_id=13088).height == 12
    with pytest.raises(AssetFetchError, match="team 13088"):
        pkg.lnp_roster(team_id=7)
    site(page("player_A53578"))
    with pytest.raises(AssetFetchError, match="player A53578"):
        pkg.lnp_player(player_id="A1")


# ------------------------------------------------------------------------------------------- the schedule
def _rounds(html: str, keep: List[str]) -> str:
    """An archive page whose round menu holds only ``keep``."""
    head, start, rest = html.partition('id="edit-round"')
    menu, end, tail = rest.partition("</select>")
    options = [o for o in re.findall(r"<option.*?</option>", menu, re.S) if re.search(r'value="([^"]*)"', o)[1] in keep]
    return head + start + menu[: menu.index("<option")] + "".join(options) + end + tail


def test_schedule_of_the_running_season(site):
    def answer(path, fields):
        if path == "/serie/1/archivio-storico":
            return page("archive")
        if path == "/serie/1/calendario":
            status, html = page("calendar")
            settings = re.sub(r'"round_options": \{.*?\}', '"round_options": {"17": "17a", "18": "18a"}', html)
            return status, settings
        assert (path, fields["year"], fields["league"]) == ("/getstatisticsfiles", "x2627", "ita2")
        return feed("no_file" if "pl" in fields else f"x2627_ita2_{fields['round']}")

    adapter = site(answer)
    games = pkg.lnp_schedule(season=2027)
    assert games.height == games["game_id"].n_unique() == 20 and set(games["stage"]) == {"regular"}
    assert games["is_finished"].to_list() == [True] * 10 + [False] * 10
    ready = games.filter(~pl.col("is_finished"))
    assert ready["home_score"].null_count() == ready["away_score"].null_count() == 10
    assert [f.get("pl") for _p, f in adapter.calls[-3:]] == ["ply", "pli", "plo"]
    with pytest.raises(NoDataError, match="lists no season 2030"):
        pkg.lnp_schedule(season=2030)


def test_schedule_follows_the_postseason_tabs(site):
    regular = _rounds(gen.text("archive_x2425_ita2_1.html"), ["1"]).replace("x2425", "x2526")
    regular = regular.replace(' selected="selected"', "").replace(" selected", "")
    regular = regular.replace('value="x2526-ita2"', 'value="x2526-ita2" selected', 1)

    def answer(path, fields):
        if path == "/serie/1/archivio-storico":
            return (200, regular) if fields else page("archive")
        if path.startswith("/serie/1/playoff-playout/2026/"):
            tab = path.rsplit("/", 1)[1]
            return page(f"postseason_2026_{'start' if tab == 'ita2_a_poff' else tab}")
        assert (fields["task"], fields["year"], fields["league"]) == ("schedule", "x2526", "ita2")
        if fields.get("pl") == "ply":
            return feed("x2526_ita2_ply")
        kind, body = fields.get("pl"), gen.text("feed_x2021_ita2_2ph_giallo_1.json")
        body = re.sub(r"/20(20|21)", "/2026", body).replace("ita2_2ph", f"ita2_{kind or 'reg'}")
        return 200, body

    adapter = site(answer)
    games = pkg.lnp_schedule(season=2026)
    stages = dict(games.group_by("stage").len().iter_rows())
    assert stages == {"regular": 3, "playoff": 29, "play_in": 3, "playout": 3}
    assert set(games["competition"]) == {"ita2", "ita2_ply", "ita2_pli", "ita2_plo"}
    paths = [path for path, _f in adapter.calls]
    assert len(paths) == len({(p, tuple(sorted(f.items()))) for p, f in adapter.calls})
    assert sum(p.startswith("/serie/1/playoff-playout/") for p in paths) == 4


def test_a_listed_round_without_a_file_is_refused(site):
    site(
        lambda path, fields: (
            page("archive_x2425_ita2_1" if fields else "archive") if "archivio" in path else feed("no_file")
        )
    )
    with pytest.raises(AssetFetchError, match="round 1 of season 2025 without a file"):
        pkg.lnp_schedule(season=2025)


_TABS = "/serie/1/playoff-playout/"


def _pages(answers: Dict[str, Answer], feeds: Callable[[Dict[str, str]], Answer]) -> Callable[..., Answer]:
    return lambda path, fields: answers[path.removeprefix(_TABS)] if path.startswith(_TABS) else feeds(fields)


def test_both_playoff_brackets_and_the_second_phase_are_found(site):
    """2023-24: the archive links one bracket; the other and the relegation phase are tabs of that page."""

    def feeds(fields):
        if fields.get("pl") == "ply":
            return feed(f"x2324_{fields['league']}_ply")
        assert fields["league"] == "ita2_2ph"
        body = gen.text("feed_x2324_ita2_2ph_1.json").replace('"round":"1"', f'"round":"{fields["round"]}"')
        return 200, body.replace("ita2_2ph_", f"ita2_2ph_{fields['round']}0")

    tabs = {
        "2024/ita2_a_poff": page("postseason_2024_ita2_a_poff"),
        "2024/ita2_b_poff": page("postseason_2024_ita2_b_poff"),
        "2024/ita2_pout": page("postseason_2024_ita2_pout"),
    }
    adapter = site(_pages(tabs, feeds))
    games = R._postseason([f"{_TABS}2024/ita2_a_poff"], 2024, {"ita2_a", "ita2_b", "ita2_clock"})
    counts = {c: sum(g["competition"] == c for g in games) for c in {g["competition"] for g in games}}
    assert counts == {"ita2_a_ply": 25, "ita2_b_ply": 24, "ita2_2ph": 30}
    assert len(adapter.calls) == 3 + 2 + 10

    # The menu's own groups of a second phase stand for the tab that shows them all.
    adapter = site(page("postseason_2024_ita2_pout"))
    assert R._postseason([f"{_TABS}2024/ita2_pout"], 2024, {"ita2_2ph_salvezza"}, running=True) == []
    assert not [f for path, f in adapter.calls if not path.startswith(_TABS)]


def test_postseason_pages_that_name_nothing_or_another_season(site):
    cover = page("postseason_2026_start")
    site(cover)  # every tab answers with the cover
    with pytest.raises(AssetFetchError, match=r"ita2_\w+: the postseason page names no competition"):
        R._postseason([f"{_TABS}2026/ita2_a_poff"], 2026, set())
    site(page("postseason_2026_ita2_poff"))
    with pytest.raises(AssetFetchError, match="the page is for x2526, not x2425"):
        R._postseason([f"{_TABS}2025/ita2_poff"], 2025, set())


def test_a_playoff_file_is_asked_for_once(site):
    adapter = site(feed("x2526_ita2_ply"))
    assert len(R._feed_rounds(2026, "ita2_ply", ["1", "2", "3"])) == 29 and len(adapter.calls) == 1


def test_the_running_season_before_its_postseason_has_data(site):
    """The link is there first: a cover, tabs that name nothing, a bracket without a file."""

    def renamed(name: str) -> Answer:
        return 200, gen.text(f"{name}.html").replace("/2026/", "/2027/").replace("x2526", "x2627")

    archive, tabs = renamed("archive")[1], []

    def answer(path, fields):
        if path == "/serie/1/archivio-storico":
            return 200, archive.replace("x2627-ita2", "x2526-ita2")
        if path == "/serie/1/calendario":
            status, html = page("calendar")
            return status, re.sub(r'"round_options": \{.*?\}', '"round_options": {"17": "17a"}', html)
        if path.startswith(_TABS):
            tabs.append(path)
            return renamed("postseason_2026_ita2_poff" if path.endswith("/ita2_poff") else "postseason_2026_start")
        return feed("no_file" if "pl" in fields else "x2627_ita2_17")

    site(answer)
    games = pkg.lnp_schedule(season=2027)
    assert games.height == 10 and set(games["stage"]) == {"regular"} and len(tabs) >= 3


def test_an_empty_answer_does_not_empty_a_season(site):
    site((204, ""))
    with pytest.raises(AssetFetchError):
        pkg.lnp_schedule(season=2026)
    with pytest.raises(AssetFetchError):
        pkg.lnp_standings(season=2026, competition="ita2")
    good = page("archive")
    site(lambda path, fields: (204, "") if fields else good)
    with pytest.raises(AssetFetchError):
        pkg.lnp_schedule(season=2025)


def test_the_clock_rounds_come_from_the_archive_table(site):
    adapter = site(page("archive_x2324_ita2_clock_all"))
    games = R._listed(P._archive_page(gen.text("archive.html")), 2024, "ita2_clock")
    assert len(games) == 120 and {g["stage"] for g in games} == {"clock_round"} and len(adapter.calls) == 1


def test_a_game_listed_twice(monkeypatch):
    menu = {"form": {}, "menu": {"x1516-ita2_a": "", "x1516-ita2_b": ""}, "postseason": []}
    monkeypatch.setattr(R, "_archive_get", lambda path: menu)
    row = {"stage": "regular", "game_id": "g1", "competition": "ita2_a"}
    monkeypatch.setattr(R, "_listed", lambda page, season, c: [dict(row), dict(row)])
    assert R._schedule(2016) == [row]
    monkeypatch.setattr(R, "_listed", lambda page, season, c: [{**row, "competition": c}])
    with pytest.raises(AssetFetchError, match="g1 is listed twice"):
        R._schedule(2016)


def test_an_archive_round_without_games(monkeypatch):
    first = P._archive_page(gen.text("archive_x0102_italega2_1.html"))
    monkeypatch.setattr(R, "_archive_post", lambda *a: first)
    monkeypatch.setattr(
        R, "_archive_round", lambda path, page, choice, r: page if r == "1" else {**page, "table": page["table"][:1]}
    )
    with pytest.raises(AssetFetchError, match="listed without games: round 2, 3, .*, 30; 7 different games of 210"):
        R._archived_competition(first, 2002, "italega2")


def test_an_empty_first_round_does_not_drop_the_competition(monkeypatch):
    first = P._archive_page(gen.text("archive_x0102_italega2_1.html"))
    asked = []

    def answer(path, page, choice, round_):
        asked.append(round_)
        return {**first, "round": round_, "table": first["table"][:1] if round_ in ("1", "2") else first["table"]}

    monkeypatch.setattr(R, "_archive_post", lambda *a: first)
    monkeypatch.setattr(R, "_archive_round", answer)
    with pytest.raises(AssetFetchError, match="listed without games: round 1, 2; 7 different games of 210"):
        R._archived_competition(first, 2002, "italega2")
    assert asked == ["1", "30", *map(str, range(2, 30))]  # no round twice


Rows2002 = Dict[str, List[str]]


@pytest.fixture
def rounds_2002() -> Rows2002:
    """The table rows of every round of 2001-02: round 25 is empty, its games are under round 23.

    Rounds 26 to 29 have not been fetched: here 26 is empty (176 to 182 are under 24 and 30), and 27 to 29 are the
    first three rounds once more, with the game numbers and days still open.
    """
    rounds = json.loads(gen.text("archive_x0102_italega2_rounds.json"))
    rounds["26"], number = [], iter(range(183, 204))
    for new, old, day in (("27", "1", "03"), ("28", "2", "10"), ("29", "3", "17")):
        rows = [re.sub(r"italega2_\d+", f"italega2_{next(number)}", row) for row in rounds[old]]
        rounds[new] = [re.sub(r"\d\d/\d\d/\d{4}", f"{day}/03/2002", row) for row in rows]
    return rounds


def _page_2002(rounds: Rows2002, round_: str) -> str:
    """The site's page of round 1 with another round chosen and that round's rows."""
    html = gen.text("archive_x0102_italega2_1.html")
    head, start, rest = html.partition('id="edit-round"')
    menu, end, tail = rest.partition("</select>")
    menu = menu.replace(' selected="selected"', "").replace(
        f'value="{round_}"', f'value="{round_}" selected="selected"'
    )
    before, table, after = tail.partition("<table")
    top = after[: after.index("</tr>") + len("</tr>")]
    return head + start + menu + end + before + table + top + "".join(rounds[round_]) + after[after.index("</table>") :]


def _season_2002(site: Any, rounds: Rows2002, **other: Answer) -> List[Dict[str, Any]]:
    """The season read through the runtime; ``other`` answers for a round (``r25=...``) in place of its page."""
    menu = P._archive_page(gen.text("archive.html"))
    site(lambda path, f: other.get(f"r{f['round']}") or (200, _page_2002(rounds, f["round"])))
    return R._archived_competition(menu, 2002, "italega2")


def _number(row: str) -> str:
    return re.search(r"italega2_\d+", row)[0]


def test_a_round_whose_games_are_under_other_rounds(site, rounds_2002):
    said = "listed without games: round 25, 26; their games are under rounds with more than 7: "
    with pytest.warns(UserWarning, match=said + "round 23 has 14, round 24 has 13, round 30 has 8$"):
        games = _season_2002(site, rounds_2002)
    assert sorted(int(g["game_id"].removeprefix("italega2_")) for g in games) == list(range(1, 211))
    # The round stays the site's: the games of February 17 were round 25's.
    assert {g["game_id"]: g["round"] for g in games if g["game_date"] == "2002-02-17"} == {
        f"italega2_{n}": "23" for n in range(169, 176)
    }


def test_only_rounds_with_too_many_games_are_named(site, rounds_2002):
    rounds_2002["12"].append(rounds_2002["5"].pop())  # round 5 has 6 games then
    with pytest.warns(
        UserWarning, match="more than 7: round 12 has 8, round 23 has 14, round 24 has 13, round 30 has 8$"
    ):
        assert len(_season_2002(site, rounds_2002)) == 210


def test_an_empty_round_with_a_game_missing(site, rounds_2002):
    del rounds_2002["5"][0]
    with pytest.raises(AssetFetchError, match=r"round 25, 26; 209 different games of 210; .* 29, \S.* 29$"):
        _season_2002(site, rounds_2002)


def test_an_empty_round_with_a_game_twice(site, rounds_2002):
    rounds_2002["6"].append(rounds_2002["5"][0])
    with pytest.raises(AssetFetchError, match=r"round 25, 26; 210 different games of 210; .* 31, \S.* 31$"):
        _season_2002(site, rounds_2002)


def test_an_empty_round_with_a_number_twice(site, rounds_2002):
    """Every team has 30 games, no two alike: only the game number tells."""
    rounds_2002["27"][0] = re.sub(r"italega2_\d+", _number(rounds_2002["1"][0]), rounds_2002["27"][0])
    with pytest.raises(AssetFetchError, match="209 different games of 210; teams without 30 games: none$"):
        _season_2002(site, rounds_2002)


def test_an_empty_round_with_a_game_under_two_numbers(site, rounds_2002):
    """Every team has 30 games and every number is there once: only the day and the teams tell."""
    number = _number(rounds_2002["27"][0])
    rounds_2002["27"][0] = re.sub(r"italega2_\d+", number, rounds_2002["1"][0])
    with pytest.raises(AssetFetchError, match="209 different games of 210; teams without 30 games: none$"):
        _season_2002(site, rounds_2002)


def test_an_empty_first_round_asks_with_the_key_of_the_page_before(site, rounds_2002):
    """The last round's page comes second then, and the rounds after it are asked from that page."""
    rounds_2002["2"] += rounds_2002["1"]
    rounds_2002["1"] = []
    menu = P._archive_page(gen.text("archive.html"))
    sent = []

    def answer(path, f):
        sent.append((f["round"], f["form_build_id"]))
        page = _page_2002(rounds_2002, f["round"])
        return 200, re.sub(r'(name="form_build_id" value=")[^"]+', rf"\g<1>key-of-{f['round']}", page)

    site(answer)
    with pytest.warns(
        UserWarning, match="round 1, 25, 26; their games are under rounds with more than 7: round 2 has 14, "
    ):
        assert len(R._archived_competition(menu, 2002, "italega2")) == 210
    order = ["1", "30", *map(str, range(2, 30))]
    assert sent == list(zip(order, [menu["form"]["form_build_id"], *(f"key-of-{r}" for r in order[:-1])]))


def test_named_rounds_do_not_count_for_the_season(monkeypatch, rounds_2002):
    """Two rounds of a season, the first empty and both under the second, and a final."""
    pages = {"1": "25", "2": "23", "f1": "5"}
    pages = {new: P._archive_page(_page_2002(rounds_2002, old)) for new, old in pages.items()}
    menu = {"rounds": {"1": "1", "2": "2", "f1": "Finale Gara 1"}}
    pages = {r: {**page, **menu, "round": r} for r, page in pages.items()}
    monkeypatch.setattr(R, "_archive_post", lambda *a: pages["1"])
    monkeypatch.setattr(R, "_archive_round", lambda path, page, choice, r: pages[r])
    with pytest.warns(UserWarning, match="round 1; their games are under rounds with more than 7: round 2 has 14$"):
        assert len(R._archived_competition(pages["1"], 2002, "italega2")) == 21


def test_the_warning_points_at_the_caller(site, rounds_2002):
    menu = gen.text("archive.html").replace("x0102-italega2_ply", "x0102-ita3_ply")  # without its playoffs
    site(lambda path, f: (200, _page_2002(rounds_2002, f["round"]) if f else menu))
    with pytest.warns(UserWarning, match="round 25, 26; their games") as seen:
        assert pkg.lnp_schedule(season=2002).height == 210
    assert [w.filename for w in seen] == [__file__]


def test_only_a_named_round_has_games(monkeypatch):
    first = P._archive_page(gen.text("archive_x0102_italega2_1.html"))
    first["rounds"] = {"1": "1", "2": "2", "f1": "Finale Gara 1"}
    monkeypatch.setattr(R, "_archive_post", lambda *a: first)
    monkeypatch.setattr(
        R,
        "_archive_round",
        lambda path, page, choice, r: {**first, "round": r, "table": first["table"][: None if r == "f1" else 1]},
    )
    with pytest.raises(AssetFetchError, match="listed without games: round 1, 2; no other round has games$"):
        R._archived_competition(first, 2002, "italega2")


def test_a_second_empty_round_that_no_other_makes_up(site, rounds_2002):
    rounds_2002["10"] = []
    with pytest.raises(AssetFetchError, match="round 10, 25, 26; 203 different games of 210"):
        _season_2002(site, rounds_2002)


def test_a_round_page_that_fails_or_is_cut_off_is_no_empty_round(site, rounds_2002):
    whole = _page_2002(rounds_2002, "25")
    cut = whole[: whole.index("</table>")]
    assert R._p._archive_games(R._p._archive_page(cut + "</html>"), 2002, "italega2", "25") == []  # it would pass
    with pytest.raises(AssetFetchError, match="the page is cut off"):
        _season_2002(site, rounds_2002, r25=(200, cut))
    with pytest.raises(AssetFetchError, match="500"):
        _season_2002(site, rounds_2002, r25=(500, whole))


def test_a_page_from_the_sites_cache_is_whole():
    html = gen.text("archive_x0102_italega2_1.html").rstrip()
    assert html.endswith("</html>")
    page = P._archive_page(html + "\n\n<!-- Page cached by Boost @ 2026-12-28 07:07:09, lifetime 3 ore -->")
    assert len(P._archive_games(page, 2002, "italega2", "1")) == 7


def test_an_empty_first_game_of_a_series_is_warned_about(monkeypatch):
    first = P._archive_page(gen.text("archive_x1415_ita2_ply_first.html"))

    def answer(path, page, choice, round_):
        return {**first, "round": round_, "table": first["table"][: 1 if round_.startswith("semi") else None]}

    monkeypatch.setattr(R, "_archive_post", lambda *a: first)
    monkeypatch.setattr(R, "_archive_round", answer)
    with pytest.warns(UserWarning, match="without games: Semifinali Gara 1$"):
        assert R._archived_competition(first, 2015, "ita2_ply")


def test_a_season_without_a_way_to_its_postseason(monkeypatch):
    archive = P._archive_page(gen.text("archive.html"))
    archive["postseason"] = [link for link in archive["postseason"] if "/2023/" not in link]
    monkeypatch.setattr(R, "_archive_get", lambda path: archive)
    monkeypatch.setattr(R, "_listed", lambda page, s, c: [{"stage": P._stage(c), "game_id": c, "competition": c}])
    with pytest.raises(AssetFetchError, match="postseason of 2023"):
        R._schedule(2023)
    assert len(R._schedule(2020)) == 2  # no postseason was played


def test_archive_answers_for_another_competition_or_refused(site):
    menu = P._archive_page(gen.text("archive.html"))
    site(page("archive_x0102_italega2_1"))
    with pytest.raises(AssetFetchError, match="asked for x0203-italega2, the page shows x0102-italega2"):
        R._archive_post(R._ARCHIVE, menu, "x0203-italega2", "1")
    first = P._archive_page(gen.text("archive_x0102_italega2_1.html"))
    alert = '<div class="alert alert-danger">scelta non valida</div></body>'
    html = gen.text("archive_x0102_italega2_1.html").replace("</body>", alert)
    site((200, html))
    with pytest.raises(AssetFetchError, match="asked for round 1"):
        R._archive_round(R._ARCHIVE, {**first, "round": "2"}, "x0102-italega2", "1")


def test_an_archived_game_at_nil_nil_was_not_played():
    html = gen.text("archive_x0102_italega2_1.html")
    assert "86 - 69" in html
    games = P._archive_games(P._archive_page(html.replace("86 - 69", "0 - 0", 1)), 2002, "italega2", "1")
    open_ = [g for g in games if not g["is_finished"]]
    assert len(open_) == 1 and open_[0]["home_score"] is open_[0]["away_score"] is None


def test_feed_files_that_miss_a_field():
    import json

    game = {"gameid": "g", "teamid_home": 1, "date": "01/10/2025", "time": "20:30", "game_status": "finished"}
    with pytest.raises(P._NotParsed, match="g: finished, but without a score"):
        P._feed_games([{**game, "score_home": None, "score_away": "60"}], 2026, "ita2", "1")
    table = json.loads(gen.text("feed_standings_x2526_ita2.json"))
    rows = list(table.values()) if isinstance(table, dict) else table
    for column in ("position", "points", "games"):
        with pytest.raises(P._NotParsed, match="layout changed"):
            P._feed_standings([{k: v for k, v in r.items() if k != column} for r in rows])


def test_feed_files_of_another_season_or_round():
    import json

    rows = json.loads(gen.text("feed_x2627_ita2_17.json"))
    with pytest.raises(P._NotParsed, match="not in season 2026"):
        P._feed_games(rows, 2026, "ita2", "17")
    with pytest.raises(P._NotParsed, match="round 17, not 18"):
        P._feed_games(rows, 2027, "ita2", "18")


@pytest.mark.parametrize("score,played", [((20, 0), True), ((0, 20), True), ((0, 0), False), ((None, None), False)])
def test_a_forfeit_is_a_finished_game(score, played):
    row = {"gameid": "g", "teamid_home": 1, "date": "01/10/2018", "time": "20:30"}
    game = P._feed_games([{**row, "score_home": score[0], "score_away": score[1]}], 2019, "ita2_a", "1")[0]
    assert game["is_finished"] is played and game["home_score"] == (score[0] if played else None)


def test_an_old_playoff_round_is_asked_from_the_form_that_lists_it(site):
    first = _rounds(gen.text("archive_x1415_ita2_ply_first.html"), ["finale-5"])
    key = re.search(r'name="form_build_id" value="([^"]+)"', first)[1]

    def answer(path, fields):
        if fields["round"] == "1":
            return 200, first
        return page("archive_x1415_ita2_ply_" + ("finale-5" if fields.get("form_build_id") == key else "refused"))

    site(answer)
    menu = P._archive_page(gen.text("archive.html"))
    games = R._archived_competition(menu, 2015, "ita2_ply")
    assert [(g["game_id"], g["round_name"], g["home_score"]) for g in games] == [
        ("ita2_ply_523", "Finale Gara 5", "93")
    ]

    # The answer without the key: the 2014-15 title over 2025-26 games.
    refused = page("archive_x1415_ita2_ply_refused")
    site(lambda path, fields: (200, first) if fields["round"] == "1" else refused)
    with pytest.raises(AssetFetchError, match="asked for round finale-5"):
        R._archived_competition(menu, 2015, "ita2_ply")
    with pytest.raises(P._NotParsed, match="not ours"):
        P._archive_games(P._archive_page(refused[1]), 2015, "ita2_ply", "finale-5")


def test_old_seasons_come_from_the_archive_form(site):
    site(page("archive_x0203_italega2_all"))
    menu = P._archive_page(gen.text("archive.html"))
    raw = {"rows": R._archived_competition(menu, 2003, "italega2"), "_request": {"season": 2003}}
    games = P.parse_lnp_schedule(raw)
    assert games.height == games["game_id"].n_unique() == 224 and set(games["stage"]) == {"regular"}
    assert games["home_score"].null_count() == 0 and games["home_team_id"].null_count() == 224
    assert games["game_date"].min().year == 2002 and games["tipoff_local"].null_count() == 224


def test_a_season_the_site_lists_without_games(site):
    empty = gen.text("archive_x0304_italega2_1.html")
    rounds = list(P._archive_page(empty)["rounds"])
    last = _rounds(empty, rounds[-1:]).replace(f'value="{rounds[-1]}"', f'value="{rounds[-1]}" selected="selected"')
    adapter = site(lambda path, fields: (200, empty if fields["round"] == "1" else last))
    menu = P._archive_page(gen.text("archive.html"))
    with pytest.warns(UserWarning, match="LEGADUE - 03/04 but holds none"):
        assert R._listed(menu, 2004, "italega2") == []
    assert [fields["round"] for _path, fields in adapter.calls] == ["1", rounds[-1]]


def test_cups_and_the_third_level_are_left_out():
    menu = P._archive_page(gen.text("archive.html"))["menu"]
    kept = {c.partition("-")[2] for c in menu if not R._NOT_LEAGUE.search(c.partition("-")[2])}
    assert not [c for c in kept if "cup" in c or "asg" in c or c.startswith("ita3")]
    assert {"ita2", "ita2_a", "ita2_b", "ita2_clock", "ita2_2ph_giallo", "italega2", "italega2_ph2"} <= kept
    assert {P._stage(c) for c in kept} == {"regular", "second_phase", "clock_round", "playoff", "playout"}


def test_standings_of_an_archived_season(site):
    def answer(path, fields):
        if path == "/getstatisticsfiles":
            return feed("no_file")
        return page(f"standings_x1718_ita2_a_{fields['round']}" if fields else "standings_archive")

    adapter = site(answer)
    table = pkg.lnp_standings(season=2018, competition="ita2_a")
    assert table.row(0, named=True)["team"] == "Alma Pallacanestro Trieste" and table["games"].unique().to_list() == [
        30
    ]
    assert table["points_for"].sum() == table["points_against"].sum() and table["team_id"].null_count() == 16
    assert (table["home_wins"] + table["away_wins"] == table["wins"]).all()
    assert len(adapter.calls) == 4
    with pytest.raises(NoDataError, match="no standings for x1718-ita9"):
        pkg.lnp_standings(season=2018, competition="ita9")


def test_the_feed_is_asked_first(site):
    adapter = site(feed("standings_x2526_ita2"))
    assert pkg.lnp_standings(season=2026, competition="ita2")["team_id"].null_count() == 0
    assert adapter.calls == [
        ("/getstatisticsfiles", {"task": "standings", "year": "x2526", "league": "ita2", "round": "ista"})
    ]
    assert parse_qs(urlsplit(R.FEED).query) == {}

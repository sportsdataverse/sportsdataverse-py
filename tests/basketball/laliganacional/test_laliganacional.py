"""Offline tests for the ``laliganacional`` flat-API family, on the real pages in ``tests/fixtures/laliganacional``."""

from __future__ import annotations

import copy
import gzip
import re
import sys
from pathlib import Path
from typing import Any, List

import polars as pl
import pytest
import requests
import yaml
from requests.adapters import HTTPAdapter

import sportsdataverse.basketball.laliganacional as pkg
from sportsdataverse import dl_utils
from sportsdataverse.basketball import basketball_runtime
from sportsdataverse.basketball.laliganacional import laliganacional_parsers as P
from sportsdataverse.basketball.laliganacional import laliganacional_runtime as R
from sportsdataverse.errors import AssetFetchError, NoDataError

ROOT = Path(__file__).parents[3]
sys.path.insert(0, str(ROOT / "tools" / "codegen"))
import gen_laliganacional as gen  # noqa: E402

SHORTS = sorted(P.SCHEMAS)
#: fixture -> (league, final score, periods)
GAMES = {
    "game_men": ("laliga", (93, 108), 4),
    "game_men_overtime": ("laliga", (88, 92), 5),
    "game_women": ("lfb", (74, 70), 4),
}


def _parser(short: str) -> Any:
    return getattr(P, f"parse_laliganacional_{short}")


def _game(name: str) -> Any:
    return gen.record(name, gen._GAME_PATH, league=GAMES[name][0], game_token="token")


def _page(name: str) -> str:
    return gzip.decompress((gen.FIXTURES / f"{name}.html.gz").read_bytes()).decode("utf-8")


@pytest.mark.parametrize("league,games,played", [("laliga", 303, 118), ("lfb", 135, 135)])
def test_schedule(league, games, played):
    raw = gen.record(f"schedule_{league}", "/api/fixture/{league}", league=league)
    df = P.parse_laliganacional_schedule(raw)
    assert df.height == df["game_id"].n_unique() == df["game_token"].n_unique() == games
    assert df["home_score"].drop_nulls().len() == df["away_score"].drop_nulls().len() == played
    assert df["season"].unique().to_list() == [2027] and df["league"].unique().to_list() == [league]
    assert df["game_date"].is_sorted() and df["home_score"].drop_nulls().min() > 0


def test_schedule_leaves_an_unset_time_and_score_null():
    last = P.parse_laliganacional_schedule(gen.fixture("schedule")).row(-1, named=True)
    assert (str(last["game_date"]), last["tipoff_local"], last["home_score"]) == ("2027-04-27", None, None)


@pytest.mark.parametrize("name", GAMES)
def test_points_agree_in_plays_box_score_periods_and_header(name):
    _league, final, periods = GAMES[name]
    raw = _game(name)
    game = P.parse_laliganacional_game(raw).row(0, named=True)
    assert (game["home_score"], game["away_score"]) == final and game["league"] == GAMES[name][0]
    assert None not in (game["venue"], game["home_coach"], game["away_coach"])
    teams, players = P.parse_laliganacional_box_teams(raw), P.parse_laliganacional_box_players(raw)
    plays, by_period = P.parse_laliganacional_pbp(raw), P.parse_laliganacional_periods(raw)
    ids = (game["home_team_id"], game["away_team_id"])
    assert teams["team_id"].to_list() == list(ids) and tuple(teams["points"]) == final
    assert by_period["period"].to_list() == list(range(1, periods + 1))
    assert (by_period["home_score"].sum(), by_period["away_score"].sum()) == final
    scored = dict(plays.group_by("team_id").agg(pl.col("points").sum()).iter_rows())
    assert (scored[ids[0]], scored[ids[1]]) == final
    # every player too, and the running score ends at the final one
    by_player = plays.group_by("player_id").agg(pl.col("points").sum().alias("from_plays"))
    both = players.join(by_player, on="player_id", how="left").with_columns(pl.col("from_plays").fill_null(0))
    assert (both["points"] == both["from_plays"]).all()
    assert plays.drop_nulls("home_score").select("home_score", "away_score").row(-1) == final
    assert players.group_by("team_id").agg(pl.col("is_starter").sum())["is_starter"].to_list() == [5, 5]
    assert teams["minutes"].to_list() == [200.0 + 25 * (periods - 4)] * 2


@pytest.mark.parametrize("name", GAMES)
def test_plays_run_forward_and_shots_join_them(name):
    raw = _game(name)
    plays, shots = P.parse_laliganacional_pbp(raw), P.parse_laliganacional_shots(raw)
    assert plays["action_number"].n_unique() == plays.height and plays["event_type"][0] == "INICIO-PARTIDO"
    timed = plays.drop_nulls("seconds_remaining")
    assert timed["period"].is_sorted() and timed["seconds_remaining"].max() <= 600
    teams = P.parse_laliganacional_box_teams(raw)
    attempts = teams["fg2_attempted"].sum() + teams["fg3_attempted"].sum()
    assert shots.height == attempts and shots["clock"].null_count() == 0
    joined = shots.join(plays, on="action_number", suffix="_play")
    assert joined.height == shots.height
    for col in ("player_id", "team_id", "period", "shot_value", "shot_made"):
        assert (joined[col] == joined[f"{col}_play"]).all(), col
    assert shots.select(pl.col("x_percent", "y_percent").is_between(0, 100).all()).row(0) == (True, True)
    assert (shots.filter("is_home")["x_percent"] < 50).mean() > 0.95


def test_a_coach_is_not_a_player():
    plays = P.parse_laliganacional_pbp(_game("game_men"))
    bench = plays.filter(pl.col("event_type").str.starts_with("TBANQUILLO"))
    assert bench.height == 2 and bench["player_id"].null_count() == 2 and bench["coach_id"].null_count() == 0
    assert plays["coach_id"].drop_nulls().len() == 2


def test_shots_that_differ_from_the_plays_keep_their_own_facts_only():
    raw = copy.deepcopy(_game("game_men"))
    raw["rows"]["shots"].pop(3)
    shots = P.parse_laliganacional_shots(raw)
    assert shots.height == 127 and shots["clock"].null_count() == shots["action_number"].null_count() == 127
    assert shots["shot_value"].null_count() == shots["player_id"].null_count() == 0


def test_tables_and_roster():
    phases = P.parse_laliganacional_phases(gen.fixture("phases"))
    assert phases.height == 3 and 21913 in phases["phase_id"].to_list()
    groups = P.parse_laliganacional_groups(gen.fixture("groups"))
    assert groups["group"].to_list() == ["CONFERENCIA NORTE", "CONFERENCIA CENTRO", "CONFERENCIA SUR"]
    assert groups["phase_id"].unique().to_list() == [21913]
    table = P.parse_laliganacional_standings(gen.fixture("standings"))
    assert table["position"].to_list() == list(range(1, 19)) and table["group_id"].unique().to_list() == [41209]
    assert (table["wins"] + table["losses"] == table["games"]).all()
    assert (table["points"] == 2 * table["wins"] + table["losses"]).all()
    assert table["points_for"].sum() == table["points_against"].sum()
    assert table["win_percentage"][0] == 83.3 and set(
        P.parse_laliganacional_schedule(gen.fixture("schedule"))["home_team_id"]
    ) == set(table["team_id"])
    roster = P.parse_laliganacional_roster(gen.fixture("roster"))
    box = P.parse_laliganacional_box_players(_game("game_men")).filter("is_home")
    assert roster["team_id"].unique().to_list() == [112566]
    assert len(set(box["player_id"]) & set(roster["player_id"])) >= 10


@pytest.mark.parametrize("short", SHORTS)
@pytest.mark.parametrize(
    "bad", [{}, [], None, "x", 7, [1, 2], {"rows": []}, {"rows": {}}, {"rows": {"game": 1, "box": 2, "plays": [3]}}]
)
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
        path = ROOT / "tools/codegen/schemas/native/laliganacional" / f"{short}.yaml"
        schema = yaml.safe_load(path.read_text(encoding="utf-8"))
        assert [c["name"] for c in schema["columns"]] == list(columns)
        assert set(notes[f"laliganacional_{short}"]) == set(columns)
        assert manual[f"laliganacional_{short}"] == notes[f"laliganacional_{short}"]


def test_the_wrapper_module_is_the_rendered_yaml(tmp_path):
    import generate
    import spec

    api = spec.load_flat_api(ROOT / "tools/codegen/endpoints/laliganacional.yaml", {})
    out = tmp_path / f"{api.module}.py"
    out.write_text(generate.render_flat_module(api, league_prefix="laliganacional"), encoding="utf-8", newline="\n")
    generate._ruff_format_dir(tmp_path)
    live = (ROOT / "sportsdataverse/basketball/laliganacional/laliganacional.py").read_text(encoding="utf-8")
    assert live == out.read_text(encoding="utf-8")
    assert set(re.findall(r"^def (laliganacional_\w+)\(", live, re.M)) == {f"laliganacional_{s}" for s in SHORTS}


class Site(HTTPAdapter):
    def __init__(self, status: int, body: str) -> None:
        super().__init__()
        self.status, self.body = status, body
        self.sent: List[requests.PreparedRequest] = []

    def send(self, request: requests.PreparedRequest, **kwargs: Any) -> requests.Response:  # type: ignore[override]
        self.sent.append(request)
        resp = requests.Response()
        resp.status_code, resp._content = self.status, self.body.encode("utf-8")
        resp.url, resp.request, resp.encoding = str(request.url), request, "utf-8"
        return resp


@pytest.fixture
def site(monkeypatch):
    monkeypatch.setattr(basketball_runtime, "_polite_wait", lambda url, *a, **k: None)
    monkeypatch.setattr(dl_utils.time, "sleep", lambda s: None)

    def install(status: int, body: str) -> Site:
        adapter = Site(status, body)
        monkeypatch.setitem(R.SESSION.adapters, "https://", adapter)
        return adapter

    return install


def test_requests_name_the_client_and_ask_for_the_right_page(site):
    adapter = site(200, _page("game_women"))
    pkg.laliganacional_periods(league="lfb", game_token="v2ab-C_d==")
    adapter.body = _page("standings_laliga")
    pkg.laliganacional_standings(league="laliga", phase_id=21871, group_id=41209)
    adapter.body = _page("roster_laliga")
    pkg.laliganacional_roster(league="laliga", club_id=46, team_id=112566)
    assert [requests.utils.unquote(str(r.url)).removeprefix(R.HOST) for r in adapter.sent] == [
        "/lfb/partido/v2ab-C_d==/x",
        "/laliga?handler=Clasificacion&faseId=21871&grupoId=41209",
        "/laliga/equipo/46/112566/x/roster",
    ]
    assert {r.headers["User-Agent"] for r in adapter.sent} == {"sportsdataverse-py"}


@pytest.mark.parametrize(
    "status,body,error",
    [
        (404, "", NoDataError),
        (403, "", AssetFetchError),
        (200, "<html><body>Hola</body></html>", AssetFetchError),
        (200, "unplayed", NoDataError),
    ],
)
def test_a_page_that_is_no_finished_game_raises(site, status, body, error):
    adapter = site(status, _page("game_unplayed") if body == "unplayed" else body)
    with pytest.raises(error):
        pkg.laliganacional_game(league="laliga", game_token="t")
    assert len(adapter.sent) == 1


@pytest.mark.parametrize(
    "old,new",
    [
        ("tabla-estadisticas", "tabla-nueva"),
        ('"accion ', '"jugada '),
        ("tiros = [", "lanzamientos = ["),
        ("periodos = [", "cuartos = ["),
        ("Cuarto 4 - ", "Q4 - "),
        ("/fotos/", "/imagenes/"),
    ],
)
def test_a_changed_game_page_raises_and_is_not_an_empty_table(old, new):
    page = _page("game_men")
    assert old in page
    with pytest.raises(AssetFetchError):
        R.game_page(page.replace(old, new))


@pytest.mark.parametrize(
    "old,new,message",
    [
        (r'(id="score-local"[^>]*>)\s*93\s*<', r"\1<", "the final score is"),
        (r'(id="score-local"[^>]*>)\s*93\s*<', r"\g<1>39<", "the final score is"),
        (r"periodos = \[\{.*?\}\];", "periodos = [];", "no periods"),
        (r"/fotos/\d+", "/imagenes/none", "not readable"),
    ],
)
def test_a_game_page_whose_parts_disagree_raises(old, new, message):
    page, changed = re.subn(old, new, _page("game_men"), flags=re.DOTALL)
    assert changed
    with pytest.raises(AssetFetchError, match=message):
        R.game_page(page)


def test_plays_that_miss_a_basket_warn():
    page = _page("game_men").replace(" CANASTA-2P", " MATE-2P", 3)
    with pytest.warns(UserWarning, match="the plays add up to"):
        R.game_page(page)


def test_one_play_without_a_photo_keeps_the_game():
    page = _page("game_men")
    first = page.index("/fotos/", page.index("CANASTA-2P accion-"))
    plays = R.game_page(page[:first] + "/imagenes/" + page[first + 7 :])["plays"]
    lost = [p for p in plays if p["jersey_number"] and not p["person_id"]]
    assert len(lost) == 1 and lost[0]["person_name"]


def test_a_table_row_with_a_cell_missing_raises():
    page = re.sub(r"<td[^>]*>\s*\d+\s*</td>", "", _page("standings_laliga"), count=1)
    with pytest.raises(AssetFetchError, match="a row has"):
        R._standings(page, "laliga", "table")


def test_pages_of_another_league_or_team_raise(site):
    adapter = site(200, _page("game_women"))
    with pytest.raises(AssetFetchError, match="other league, lfb"):
        pkg.laliganacional_game(league="laliga", game_token="t")
    adapter.body = _page("standings_laliga")
    with pytest.raises(AssetFetchError, match="league asked for"):
        pkg.laliganacional_standings(league="lfb", phase_id=21913, group_id=41315)
    adapter.body = _page("standings_laliga").replace(">PG<", ">G<")
    with pytest.raises(AssetFetchError, match="columns"):
        pkg.laliganacional_standings(league="laliga", phase_id=21871, group_id=41209)
    for page, team in (("roster_laliga", 2), ("renamed", 112566)):
        adapter.body = _page("roster_laliga").replace(
            "tarjeta-jugador", "ficha" if page == "renamed" else "tarjeta-jugador"
        )
        with pytest.raises(AssetFetchError, match="team asked for"):
            pkg.laliganacional_roster(league="laliga", club_id=46, team_id=team)


def test_a_game_without_a_date_stays_in_the_schedule():
    raw = copy.deepcopy(gen.fixture("schedule"))
    raw["rows"][0]["fecha"] = "A confirmar"
    df = P.parse_laliganacional_schedule(raw)
    assert df.height == 303 and df["game_date"].null_count() == df["game_id"].null_count() == 1
    assert df.row(-1, named=True)["game_token"] == raw["rows"][0]["idPartido"]


def test_a_box_score_of_other_teams_raises():
    page = _page("game_men").replace("/equipo/46/112566/", "/equipo/46/1/")
    with pytest.raises(AssetFetchError, match="box score"):
        R.game_page(page)


@pytest.mark.parametrize("body,error", [('{"partidos": [], "total": 0}', NoDataError), ('{"a": 1}', AssetFetchError)])
def test_an_empty_or_wrong_game_list_raises(site, body, error):
    site(200, body)
    with pytest.raises(error):
        pkg.laliganacional_schedule(league="lfb")
    site(200, '{"partidos": [{"idPartido": "x"}], "total": "2"}')
    with pytest.raises(AssetFetchError, match="whole"):
        pkg.laliganacional_schedule(league="lfb")


def test_an_answer_without_content_is_an_empty_frame(site):
    adapter = site(204, "")
    assert pkg.laliganacional_game(league="laliga", game_token="t").is_empty()
    assert pkg.laliganacional_groups(phase_id=21871).is_empty()
    assert len(adapter.sent) == 2


def test_a_phase_that_is_a_bracket_has_no_table(site):
    adapter = site(200, _page("standings_lfb_bracket"))
    with pytest.raises(NoDataError, match="bracket"):
        pkg.laliganacional_standings(league="lfb", phase_id=24240, group_id=44190)
    adapter.body = "<html><body><div>El enfrentamiento no existe</div></body></html>"  # neither of the two
    with pytest.raises(AssetFetchError, match="not the page asked for"):
        pkg.laliganacional_standings(league="lfb", phase_id=24240, group_id=44190)


def test_bad_arguments_never_reach_the_site(site):
    adapter = site(200, "")
    for call in (
        lambda: pkg.laliganacional_schedule(league="nba"),
        lambda: pkg.laliganacional_groups(phase_id="abc"),
        lambda: R._get(R.HOST + "/laliga/partido/a/b"),
        lambda: R._get("https://example.com/laliga"),
    ):
        with pytest.raises(ValueError):
            call()
    with pytest.raises(TypeError, match="page"):  # no route takes a query, so one is refused, not dropped
        R._get(R.HOST + "/laliga", params={"page": 2})
    assert adapter.sent == []

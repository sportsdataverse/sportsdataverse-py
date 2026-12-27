"""Offline tests for the PLK (``plk``) flat-API family: parsers, runtime, YAML and rendered module.

Parsers run on real bodies in ``tests/fixtures/plk`` (see its README): one game per play-by-play format, the 2025-26
season pages. The runtime is driven through a scripted ``requests`` adapter on a ``PoliteSession``. No network.
"""

from __future__ import annotations

import copy
import json
import re
import sys
from pathlib import Path
from typing import Any, Dict, List

import polars as pl
import pytest
import requests
import yaml
from requests.adapters import HTTPAdapter

import sportsdataverse.basketball.plk as plk_pkg
from sportsdataverse import dl_utils
from sportsdataverse.basketball import basketball_runtime
from sportsdataverse.basketball.plk import plk_parsers as P
from sportsdataverse.basketball.plk import plk_runtime as R
from sportsdataverse.errors import AssetFetchError, NoDataError

ROOT = Path(__file__).parents[3]
sys.path.insert(0, str(ROOT / "tools" / "codegen"))
import gen_plk  # noqa: E402

SNAKE = re.compile(r"^[a-z0-9]+(_[a-z0-9]+)*$")
#: game id -> (season, home score, away score, rows of plays, shots, canceled rows)
GAMES = {
    9885: (2004, 74, 82, 0, 0, 0),
    10358: (2007, 75, 100, 386, 0, 10),
    10845: (2009, 74, 85, 576, 0, 12),
    11632: (2012, 84, 67, 501, 0, 0),
    13515: (2013, 87, 82, 634, 121, 0),
    26647: (2015, 117, 83, 502, 110, 0),
    55976: (2018, 77, 84, 475, 133, 0),
    200474: (2026, 74, 66, 502, 117, 0),
}
#: The site's own list for 10358 misses four home points.
SHORT_OF_PLAYS = {10358: (71, 100)}


def _game(gid: int) -> Dict[str, Any]:
    return gen_plk.fixture(f"game_{gid}")


def _points(df: pl.DataFrame) -> tuple:
    return tuple(df.filter(pl.col("is_home") == home)["points"].sum() for home in (True, False))


def _parser(short: str) -> Any:
    return getattr(P, f"parse_plk_{short}")


# --- season pages ---------------------------------------------------------------------------------


def test_games_2026():
    df = P.parse_plk_games(gen_plk.fixture("games_2026"))
    assert df.height == df["game_id"].n_unique() == 285 and df["season"].unique().to_list() == [2026]
    assert dict(df["competition_id"].value_counts().iter_rows()) == {2: 275, 22: 7, 29: 3}  # league, cup, supercup
    assert df["is_finished"].all() and df["home_score"].null_count() == 0
    row = df.filter(pl.col("game_id") == 200474).row(0, named=True)
    assert (row["home_score"], row["away_score"]) == (74, 66)


def test_standings_2026():
    df = P.parse_plk_standings(gen_plk.fixture("standings_2026"))
    assert df["position"].to_list() == list(range(1, df.height + 1)) and df["team_id"].n_unique() == df.height
    assert (df["wins"] + df["losses"] == df["games"]).all()
    assert (df["home_wins"] + df["away_wins"] == df["wins"]).all()
    assert df["points_for"].sum() == df["points_against"].sum()


def test_players_2026():
    df = P.parse_plk_players(gen_plk.fixture("players_2026"))
    assert df["player_id"].null_count() == 0 and df["player_name"].null_count() == 0
    assert df["birth_date"].drop_nulls().dt.year().is_between(1970, 2012).all()
    assert df["height_cm"].drop_nulls().is_between(150, 230).all()


# --- one game -------------------------------------------------------------------------------------


@pytest.mark.parametrize("gid", sorted(GAMES))
def test_points_agree_across_the_score_the_box_and_the_plays(gid):
    raw = _game(gid)
    season, home, away, n_plays, n_shots, n_canceled = GAMES[gid]
    head, box, teams = P.parse_plk_game(raw), P.parse_plk_box_players(raw), P.parse_plk_box_teams(raw)
    pbp, shots = P.parse_plk_pbp(raw), P.parse_plk_shots(raw)
    assert head.select("season", "home_score", "away_score").row(0) == (season, home, away)
    assert _points(box) == _points(teams) == (home, away)
    assert (pbp.height, shots.height, pbp["is_canceled"].sum()) == (n_plays, n_shots, n_canceled)
    if n_plays:
        assert _points(pbp) == SHORT_OF_PLAYS.get(gid, (home, away))
        assert pbp["event_index"].to_list() == list(range(1, n_plays + 1))
        assert pbp.filter(pl.col("is_canceled"))["points"].null_count() == n_canceled
    for df in (box, pbp, shots):  # a player row always has a team, and one of the two
        ids = {head["home_team_id"][0], head["away_team_id"][0]}
        assert set(df.filter(pl.col("player_id").is_not_null())["team_id"]) <= ids


@pytest.mark.parametrize("gid", [10845, 11632, 13515, 26647, 55976, 200474])
def test_plays_count_the_same_events_as_the_box(gid):
    raw = _game(gid)
    teams = P.parse_plk_box_teams(raw)
    plays = P.parse_plk_pbp(raw).filter(pl.col("is_canceled") == False)  # noqa: E712
    for kind, col in {
        "shot": "field_goals_attempted",
        "offensive_rebound": "offensive_rebounds",
        "defensive_rebound": "defensive_rebounds",
        "assist": "assists",
        "steal": "steals",
        "block": "blocks",
        "turnover": "turnovers",
        "foul": "personal_fouls",
    }.items():
        for home in (True, False):
            got = plays.filter((pl.col("event_type") == kind) & (pl.col("is_home") == home)).height
            assert got == teams.filter(pl.col("is_home") == home)[col][0], (kind, home)


def test_clock_and_period_by_era():
    early = P.parse_plk_pbp(_game(10845))
    assert early["period"].null_count() == early["clock"].null_count() == early.height
    for gid in (11632, 13515, 26647, 55976, 200474):
        df = P.parse_plk_pbp(_game(gid))
        assert df["period"].is_sorted() and df["seconds_remaining"].null_count() == 0
        assert (df["seconds_remaining"] <= pl.Series([600.0])).all() and (df["seconds_remaining"] >= 0).all()
        back = df.filter(pl.col("seconds_remaining").diff().over("period") > 0)
        assert back.height == (2 if gid == 13515 else 0)  # the scorers set that game's clock back twice


def test_overtimes_filed_under_the_fourth_quarter_get_their_own_period():
    df = P.parse_plk_pbp(_game(13515))
    assert sorted(df["period"].unique().to_list()) == [1, 2, 3, 4, 5, 6]
    assert df.filter(pl.col("period") > 4)["seconds_remaining"].max() == 300


def test_a_sentence_becomes_one_row_per_player():
    df = P.parse_plk_pbp(_game(13515))
    both = df.filter(pl.col("event_number").is_in(df.filter(pl.col("event_type") == "steal")["event_number"].to_list()))
    for _n, part in both.group_by("event_number"):
        assert part["team_id"].drop_nulls().n_unique() == 2  # the turnover's team and the steal's
    named = df.filter(pl.col("player_name").is_not_null())
    assert named["player_id"].null_count() == 0


def test_a_cancellation_flags_the_play_it_takes_back():
    df = P.parse_plk_pbp(_game(10845)).filter(pl.col("is_canceled"))
    kinds = df["event_type"].to_list()
    assert kinds.count("cancellation") == 6 and len(kinds) == 12


def _early(*plays: tuple) -> pl.DataFrame:
    """Plays of a 2005-06 body, oldest first: ``(text, player id, home score, away score)``; the site sends no team."""
    rows = [
        {"no": n, "actionType": text, "playerId": pid, "teamId": 0, "pointsHome": home, "pointsGuest": away}
        | {"isPointsChanged": home is not None}
        for n, (text, pid, home, away) in enumerate(plays, 1)
    ]
    teams = {
        side: {"id": tid, "name": side, "players": [{"id": pid, "firstName": "A", "lastName": str(pid)}]}
        for side, tid, pid in (("homeTeam", 1, 11), ("guestTeam", 2, 22))
    }
    body = {"id": 5, "seasonId": 3, "actionsAndShots": [{"quarterNumber": 1, "playByPlay": rows[::-1]}], **teams}
    return P.parse_plk_pbp({"rows": body})


def test_the_running_score_names_the_team_of_a_nameless_basket():
    df = _early(("rzut celny za 2", 11, 2, 0), ("rzut celny za 3", 0, 2, 3), ("faul", 0, None, None))
    assert df["team_id"].to_list() == [1, 2, None] and df["points"].to_list() == [2, 3, None]


def test_a_running_score_that_moves_for_both_names_nobody():
    df = _early(("rzut celny za 2", 22, 0, 2), ("rzut celny za 3", 0, 3, 5))
    assert df["team_id"].to_list() == [2, None]


def test_only_a_basket_is_taken_back_under_another_name():
    df = _early(("faul", 11, None, None), ("anulowanie faulu", 0, None, None))
    assert df["is_canceled"].to_list() == [False, True]


def test_a_canceled_team_rebound_is_flagged_and_its_kind_is_the_box_scores():
    df = _early(
        ("drużynowa zbiórka w ataku", 11, None, None),
        ("drużynowa zbiórka w obronie", 11, None, None),
        ("anulowanie drużynowej zbiórki w ataku", 11, None, None),
    )
    assert df["event_type"].to_list() == ["defensive_rebound", "offensive_rebound", "cancellation"]
    assert df["is_canceled"].to_list() == [True, False, True]


def test_a_shot_without_a_player_still_counts():
    raw = _game(200474)
    want = P.parse_plk_pbp(raw)
    stripped = 0
    for period in raw["rows"]["actionsAndShots"]:
        for row in period["playByPlay"]:
            word, _, kind = str(row.get("actionSubType")).partition(" ")
            if word in ("celny", "niecelny"):
                row.update(playerId=0, actionType=kind, actionSubType=None)
                stripped += 1
            if stripped == 60:  # the rest keeps the game in its format
                break
    got = P.parse_plk_pbp(raw)
    assert stripped >= 60 and got["player_id"].null_count() > want["player_id"].null_count()
    same = ["event_type", "team_id", "shot_value", "shot_made", "points"]
    assert got.select(same).equals(want.select(same))


def test_a_basket_canceled_under_another_name_is_the_teams_latest_of_that_kind():
    df = _early(
        ("rzut celny za 3", 11, 3, 0),
        ("rzut celny za 2", 11, 5, 0),
        ("rzut celny za 3", 22, 5, 3),
        ("anulowanie rzutu celnego za 3", 0, 2, 3),
    )
    assert df["is_canceled"].to_list() == [True, False, False, True]
    assert df["points"].to_list() == [None, 2, 3, None]


def test_an_edit_in_between_does_not_hide_the_team_of_a_nameless_basket():
    df = _early(("rzut celny za 2", 22, 0, 2), ("rzut celny za 3", 0, 3, 3))  # the away score moved by an edit
    assert df["team_id"].to_list() == [2, 1]


def test_a_canceled_starting_five_and_team_rebound_are_flagged():
    df = _early(
        ("pierwsza piątka", 11, None, None),
        ("anulowanie pierwszej piątki", 11, None, None),
        ("zbiórka drużyny", 22, None, None),
        ("anulowanie zbiórki drużyny", 22, None, None),
    )
    assert df["is_canceled"].all()


def test_a_name_two_teammates_share_never_goes_to_the_opponent():
    raw = copy.deepcopy(_game(26647))
    home, away = (raw["rows"][side]["players"] for side in ("homeTeam", "guestTeam"))
    home[0].update(firstName="Marek", lastName="Kowal")
    home[1].update(firstName="Michał", lastName="Kowal")
    away[0].update(firstName="Marcin", lastName="Kowal")
    game = P._Game(raw)
    [row] = P._sentence(game, 0, "M. Kowal - celny rzut za 2 pkt.")
    assert row[:3] == (0, None, "M. Kowal")


def test_a_player_the_plays_give_another_id_is_the_rosters():
    raw = copy.deepcopy(_game(200474))
    scorer = P.parse_plk_box_players(raw).sort("points", descending=True).row(0, named=True)
    pid = scorer["player_id"]
    for period in raw["rows"]["actionsAndShots"]:
        for row in period["playByPlay"] + period["shots"]:
            if row["playerId"] == pid:
                row["playerId"] = 999
    for df in (P.parse_plk_pbp(raw), P.parse_plk_shots(raw)):
        mine = df.filter(pl.col("player_id") == pid)
        assert mine.height and set(mine["player_name"]) == {scorer["player_name"]}
        assert 999 not in df["player_id"]
    assert P.parse_plk_pbp(raw).filter(pl.col("player_id") == pid)["points"].sum() == scorer["points"]


def test_a_player_under_another_first_name_is_found_by_shirt_and_surname():
    raw = copy.deepcopy(_game(200474))
    scorer = P.parse_plk_box_players(raw).sort("points", descending=True).row(0, named=True)
    pid = scorer["player_id"]
    for side in ("homeTeam", "guestTeam"):
        for p in raw["rows"][side]["players"]:
            if p["id"] == pid:
                p["firstName"] = "Ździsław"
    for period in raw["rows"]["actionsAndShots"]:
        for row in period["playByPlay"]:
            if row["playerId"] == pid:
                row["playerId"] = 999
    mine = P.parse_plk_pbp(raw).filter(pl.col("player_id") == pid)
    assert mine["points"].sum() == scorer["points"]


def test_what_was_not_scored_is_null():
    old, new = (P.parse_plk_box_players(_game(gid)) for gid in (9885, 200474))
    assert old["plus_minus"].null_count() == old.height and new["plus_minus"].null_count() == 0
    assert new.group_by("team_id").agg(pl.col("is_starter").sum())["is_starter"].to_list() == [5, 5]
    raw = copy.deepcopy(_game(200474))
    for player in raw["rows"]["homeTeam"]["gameStatistics"]["playersStatistics"]:
        player["isStart5"] = False
    df = P.parse_plk_box_players(raw)
    assert df.filter(pl.col("is_starter").is_null())["is_home"].unique().to_list() == [True]


def test_points_by_source_start_after_2018():
    assert P.parse_plk_box_teams(_game(55976))["points_in_the_paint"].null_count() == 2
    assert P.parse_plk_box_teams(_game(200474))["points_in_the_paint"].null_count() == 0


def test_an_overtime_game_with_late_shots_has_none_after_the_fourth_quarter():
    assert P.parse_plk_shots(_game(13515))["period"].unique().sort().to_list() == [1, 2, 3, 4]


def test_shot_positions():
    new, old = P.parse_plk_shots(_game(200474)), P.parse_plk_shots(_game(26647))
    assert new["coordinate_system"].unique().to_list() == ["court_percent"]
    assert new["x"].drop_nulls().is_between(0, 100).all() and new["y"].drop_nulls().is_between(0, 100).all()
    assert old["coordinate_system"].unique().to_list() == ["half_court_pixels"]
    assert sorted(old["period"].unique().to_list()) == [1, 2, 3]  # the site has no shots for the last period
    for df in (new, old):
        assert df["shot_made"].null_count() == 0 and set(df["shot_value"]) == {2, 3}
    made = (
        P.parse_plk_pbp(_game(200474))
        .filter(
            (pl.col("event_type") == "shot") & (pl.col("shot_made") == True)  # noqa: E712
        )
        .height
    )
    assert new["shot_made"].sum() == made


# --- the parser contract --------------------------------------------------------------------------


@pytest.mark.parametrize("short", sorted(P.SCHEMAS))
@pytest.mark.parametrize("bad", [{}, [], None, "x", 7, [1, 2], {"rows": []}, {"rows": {}}, {"rows": None}])
def test_empty_or_malformed_input_is_the_typed_zero_row_frame(short, bad):
    df = _parser(short)(bad)
    assert df.height == 0 and dict(df.schema) == P.SCHEMAS[short]


@pytest.mark.parametrize("short", sorted(P.SCHEMAS))
def test_frames_match_the_schema_in_polars_and_pandas(short):
    import pandas as pd

    raw = gen_plk.fixture(gen_plk.ENDPOINTS[short][1])
    df = _parser(short)(raw)
    assert df.height and dict(df.schema) == P.SCHEMAS[short] and all(SNAKE.match(c) for c in df.columns)
    out = _parser(short)(raw, return_as_pandas=True)
    assert isinstance(out, pd.DataFrame) and list(out.columns) == list(P.SCHEMAS[short])


def test_every_public_parser_has_the_docstring_sections():
    for name in P.__all__:
        doc = getattr(P, name).__doc__ or ""
        assert all(part in doc for part in ("Args:", "Returns:", "Example:", "::")), name
    assert set(P.__all__) == {f"parse_plk_{s}" for s in P.SCHEMAS} and set(P.__all__) <= set(plk_pkg.__all__)


# --- the YAML, the schemas and the descriptions ---------------------------------------------------


def test_schemas_and_descriptions_cover_every_column():
    notes = yaml.safe_load(gen_plk.NOTES.read_text(encoding="utf-8"))
    assert set(notes) == {f"plk_{s}" for s in P.SCHEMAS}
    manual = yaml.safe_load((ROOT / "tools/codegen/manual_column_descriptions.yaml").read_text(encoding="utf-8"))
    for short, columns in P.SCHEMAS.items():
        path = ROOT / "tools/codegen/schemas/native/plk" / f"{short}.yaml"
        schema = yaml.safe_load(path.read_text(encoding="utf-8"))
        assert [c["name"] for c in schema["columns"]] == list(columns)
        assert set(notes[f"plk_{short}"]) == set(columns)
        assert manual[f"plk_{short}"] == notes[f"plk_{short}"]


def test_the_wrapper_module_is_the_rendered_yaml(tmp_path):
    import generate
    import spec

    api = spec.load_flat_api(ROOT / "tools/codegen/endpoints/plk.yaml", {})
    out = tmp_path / f"{api.module}.py"
    out.write_text(generate.render_flat_module(api, league_prefix="plk"), encoding="utf-8", newline="\n")
    generate._ruff_format_dir(tmp_path)
    live = (ROOT / "sportsdataverse/basketball/plk/plk.py").read_text(encoding="utf-8")
    assert live == out.read_text(encoding="utf-8")
    assert set(re.findall(r"^def (plk_\w+)\(", live, re.M)) == {f"plk_{s}" for s in P.SCHEMAS}


# --- runtime: a scripted transport ----------------------------------------------------------------


class Site(HTTPAdapter):
    def __init__(self, status: int, body: Any) -> None:
        super().__init__()
        self.status, self.body = status, body
        self.urls: List[str] = []

    def send(self, request: requests.PreparedRequest, **kwargs: Any) -> requests.Response:  # type: ignore[override]
        self.urls.append(str(request.url))
        resp = requests.Response()
        resp.status_code = self.status
        text = self.body if isinstance(self.body, str) else json.dumps(self.body)
        resp._content = text.encode("utf-8")
        resp.url, resp.request, resp.encoding = str(request.url), request, "utf-8"
        return resp


@pytest.fixture
def site(monkeypatch):
    monkeypatch.setattr(basketball_runtime, "_polite_wait", lambda url, *a, **k: None)
    monkeypatch.setattr(dl_utils.time, "sleep", lambda s: None)

    def install(status: int, body: Any) -> Site:
        adapter = Site(status, body)
        session = basketball_runtime.PoliteSession()
        session.mount("https://", adapter)
        monkeypatch.setattr(R, "SESSION", session)
        return adapter

    return install


def _page(wire: int, key: str, value: Any) -> str:
    data = json.dumps({"selectedSeason": str(wire), key: value}, separators=(",", ":"))
    half = len(data) // 2  # the site splits its data over several scripts
    pushes = (f"<script>self.__next_f.push([1,{json.dumps(part)}])</script>" for part in (data[:half], data[half:]))
    return "<html>" + "".join(pushes)


def test_site_season_skips_the_ids_the_site_never_used():
    assert [R.site_season(y) for y in (2004, 2013, 2014, 2026, "2027")] == [1, 10, 16, 28, 29]
    with pytest.raises(NoDataError):
        R.site_season(2003)
    for bad in (True, "x", 26, None):
        with pytest.raises(ValueError):
            R.site_season(bad)


def test_a_season_page_keeps_its_own_season_once(site):
    game = {"id": 1, "seasonId": 28}
    rounds = [{"queues": [{"games": [game, {"id": 2, "seasonId": 29}]}, {"games": [game]}]}]
    adapter = site(200, _page(28, "rounds", rounds))
    raw = plk_pkg.plk_games(season=2026, return_parsed=False)
    assert adapter.urls == ["https://plk.pl/archiwum/28/terminarz"]
    assert raw == {"rows": [game], "_request": {"kind": "terminarz", "season": 2026}}


def test_standings_and_players_pages(site):
    site(200, _page(28, "table", {"title": "t", "entries": [{"position": 1, "teamId": 5}]}))
    assert plk_pkg.plk_standings(season=2026).select("season", "position", "team_id").row(0) == (2026, 1, 5)
    site(200, _page(28, "playerAcronyms", [{"players": [{"id": 7, "email": "x", "team": {"phone": "1"}}]}]))
    assert plk_pkg.plk_players(season=2026, return_parsed=False)["rows"] == [{"id": 7, "team": {}}]


def test_a_page_for_another_season_or_without_rows_is_refused(site):
    site(200, _page(27, "rounds", []))
    with pytest.raises(AssetFetchError):
        plk_pkg.plk_games(season=2026)
    site(200, _page(28, "rounds", []))
    with pytest.raises(NoDataError):
        plk_pkg.plk_games(season=2026)
    site(200, "<html>nothing</html>")
    with pytest.raises(AssetFetchError):
        plk_pkg.plk_games(season=2026)


def test_a_game_is_the_one_asked_for_and_finished(site):
    body = copy.deepcopy(_game(200474)["rows"])
    body["homeTeam"]["phone"] = "1"
    site(200, {"game": body})
    raw = plk_pkg.plk_game(game_id=200474, return_parsed=False)
    assert "phone" not in raw["rows"]["homeTeam"] and raw["_request"]["game_id"] == 200474
    with pytest.raises(AssetFetchError):
        plk_pkg.plk_game(game_id=1)
    site(200, {"game": {**body, "isFinished": False}})
    with pytest.raises(AssetFetchError):
        plk_pkg.plk_game(game_id=200474)


@pytest.mark.parametrize("status,error", [(404, NoDataError), (403, AssetFetchError), (500, AssetFetchError)])
def test_http_errors(site, status, error):
    for call in (lambda: plk_pkg.plk_games(season=2026), lambda: plk_pkg.plk_game(game_id=5)):
        adapter = site(status, "{}")
        with pytest.raises(error):
            call()
        assert status == 500 or len(adapter.urls) == 1  # a refusal is never retried


def test_a_query_is_refused_not_dropped(site):
    adapter = site(200, "{}")
    with pytest.raises(TypeError, match="page"):
        plk_pkg.plk_game(game_id=5, params={"page": 2})
    assert adapter.urls == []


def test_fixtures_hold_no_contact_details():
    for path in gen_plk.FIXTURES.glob("*.json.gz"):
        raw = gen_plk.fixture(path.name[: -len(".json.gz")])
        assert raw == R._scrub(raw), path.name

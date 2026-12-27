"""Offline tests for the ``kls`` flat-API family, on the real pages in ``tests/fixtures/kls``."""

from __future__ import annotations

import gzip
import re
import sys
from datetime import date, datetime
from pathlib import Path
from typing import Any

import polars as pl
import pytest
import requests
import yaml

import sportsdataverse.basketball.kls as pkg
from sportsdataverse import dl_utils
from sportsdataverse.basketball import basketball_runtime
from sportsdataverse.basketball.kls import kls_parsers as P
from sportsdataverse.basketball.kls import kls_runtime as R
from sportsdataverse.errors import AssetFetchError, NoDataError

ROOT = Path(__file__).parents[3]
sys.path.insert(0, str(ROOT / "tools" / "codegen"))
import gen_kls as gen  # noqa: E402

SHORTS = sorted(P.SCHEMAS)
PLAYS = "/{game_id}/play_by_play.php"
#: game -> (final score, periods): regular season of the first and the newest season, playoffs, overtime.
GAMES = {
    "2024-1-1": ((98, 104), 4),
    "2027-1-93": ((91, 80), 4),
    "2026-2-10": ((79, 92), 4),
    "2026-2-12": ((73, 76), 5),
}


def _parser(short: str) -> Any:
    return getattr(P, f"parse_kls_{short}")


def _page(name: str) -> str:
    return gzip.decompress((gen.FIXTURES / f"{name}.html.gz").read_bytes()).decode("utf-8")


def _asked(game_id: str) -> dict:
    season, phase, number = game_id.split("-")
    return {"game_id": game_id, "season": season, "phase": phase, "game_number": number}


@pytest.mark.parametrize("season,playoffs,played", [(2026, 12, 252), (2027, 0, 93)])
def test_schedule(season, playoffs, played):
    df = P.parse_kls_schedule(gen.record("/{season}/rezultati.php", season=season))
    assert df.height == 240 + playoffs and df["game_id"].n_unique() == df.height
    assert df.filter(pl.col("phase") == 2).height == playoffs
    assert df["home_score"].count() == df["away_score"].count() == played
    regular = df.filter(pl.col("phase") == 1)
    assert regular["round"].unique().sort().to_list() == list(range(1, 31))
    assert regular["game_number"].to_list() == list(range(1, 241))
    assert regular["game_date"].drop_nulls().is_between(date(season - 1, 8, 1), date(season, 7, 31)).all()
    assert df.filter(pl.col("phase") == 2)["game_date"].null_count() == playoffs
    timed = df.drop_nulls("tipoff_local")
    assert timed.height and (timed["tipoff_local"].dt.date() == timed["game_date"]).all()


def test_a_date_without_an_hour_has_no_tipoff():
    pages = [_page(f"s2627_{name}") for name in ("rezultati", "kalendar")]
    rows = R.regular_season(*pages, season="2027")
    assert any(r["game_date"] and r["tipoff_local"] is None for r in rows)
    assert all(datetime.fromisoformat(r["tipoff_local"]) for r in rows if r["tipoff_local"])


def test_a_postponed_game_has_no_date():
    df = P.parse_kls_schedule(gen.record("/{season}/rezultati.php", season=2027))
    postponed = df.filter(pl.col("is_postponed"))
    assert postponed.height == 5 and postponed["game_date"].null_count() == postponed["home_score"].null_count() == 5
    assert df.filter(pl.col("game_date").is_null()).height == 5


def test_schedule_pages_that_do_not_fit_raise():
    results, calendar = _page("s2627_rezultati"), _page("s2627_kalendar")
    other = calendar.replace("KOLUBARA", "NIŠ", 1)  # one team of one game; every date stays
    assert other != calendar
    for page in (other, _page("s2526_kalendar")):
        with pytest.raises(AssetFetchError, match="same games"):
            R.regular_season(results, page, season="2027")
    with pytest.raises(AssetFetchError, match="date is of another season"):
        R.regular_season(results, calendar, season="2026")
    with pytest.raises(AssetFetchError, match="lists no games"):
        R.regular_season("<html><body>Hola</body></html>", calendar, season="2027")


@pytest.mark.parametrize("game_id", GAMES)
def test_points_agree_in_plays_box_score_periods_and_header(game_id):
    score, periods = GAMES[game_id]
    raw = gen.record(PLAYS, game_id=game_id)
    game = P.parse_kls_game(raw).row(0, named=True)
    teams, players, plays = P.parse_kls_box_teams(raw), P.parse_kls_box_players(raw), P.parse_kls_pbp(raw)
    split = P.parse_kls_periods(raw)
    assert (game["home_score"], game["away_score"]) == score and game["status"] == "final"
    assert split.height == periods and (split["home_score"].sum(), split["away_score"].sum()) == score
    assert tuple(teams["points"]) == score
    for is_home, points in ((True, score[0]), (False, score[1])):
        assert plays.filter(pl.col("is_home") == is_home)["points"].sum() == points
        side = players.filter(pl.col("is_home") == is_home)
        total = teams.filter(pl.col("is_home") == is_home).row(0, named=True)
        for col in ("points", "fg2_attempted", "fg3_made", "ft_made", "offensive_rebounds", "turnovers", "fouls"):
            assert side[col].sum() == total[col], col
    scored = dict(plays.drop_nulls("player_id").group_by("player_id").agg(pl.col("points").sum()).iter_rows())
    assert all(scored.get(p["player_id"], 0) == p["points"] for p in players.iter_rows(named=True))
    by_period = plays.filter(pl.col("points") > 0).group_by("period", "is_home").agg(pl.col("points").sum())
    for period, is_home, points in by_period.iter_rows():
        row = split.filter(pl.col("period") == period).row(0, named=True)
        assert row["home_score" if is_home else "away_score"] == points


@pytest.mark.parametrize("game_id", GAMES)
def test_plays_run_forward_inside_their_period(game_id):
    df = P.parse_kls_pbp(gen.record(PLAYS, game_id=game_id))
    assert df["event_index"].to_list() == list(range(1, df.height + 1))
    assert df["event_type"][0] in ("starter", "game_start") and df["event_type"][-1] == "game_end"
    assert df.filter(pl.col("event_type") == "period_end").height == GAMES[game_id][1]
    assert df.filter(pl.col("event_type") == "starter").height == 10
    timed = df.drop_nulls("minute").filter(pl.col("event_type") != "starter")
    assert timed["minute"].is_sorted()
    first = pl.when(pl.col("period") <= 4).then(10 * pl.col("period") - 9).otherwise(5 * pl.col("period") + 16)
    last = pl.when(pl.col("period") <= 4).then(10 * pl.col("period")).otherwise(5 * pl.col("period") + 20)
    # a substitution in a break carries the last minute played
    early = (pl.col("event_type") == "substitution").cast(pl.Int64)
    assert timed.filter(~pl.col("minute").is_between(first - early, last)).height == 0
    running = df.drop_nulls("home_score").with_columns(
        home=(pl.col("points").fill_null(0) * pl.col("is_home").cast(pl.Int64)).cum_sum(),
        away=(pl.col("points").fill_null(0) * (~pl.col("is_home")).cast(pl.Int64)).cum_sum(),
    )
    assert running["home"].equals(running["home_score"]) and running["away"].equals(running["away_score"])


def test_a_play_names_both_players():
    df = P.parse_kls_pbp(gen.record(PLAYS, game_id="2026-2-10"))
    sides = {p["player_id"]: p["is_home"] for p in P.parse_kls_box_players(gen.fixture("pbp")).iter_rows(named=True)}
    for event, same in (("foul", False), ("block", False), ("substitution", True)):
        rows = df.filter(pl.col("event_type") == event)
        assert rows.height and rows["other_player_id"].null_count() == 0, event
        assert all((sides[r["other_player_id"]] == r["is_home"]) is same for r in rows.iter_rows(named=True))
    shots = df.filter(pl.col("event_type").str.starts_with("field_goal"))
    assert shots["shot_zone"].is_between(1, 6).all() and shots["shot_zone"].null_count() == 0


def test_an_awarded_game_has_a_header_only():
    raw = gen.record("/{game_id}/box.php", game_id="2024-2-13")
    game = P.parse_kls_game(raw).row(0, named=True)
    assert (game["home_score"], game["away_score"], game["status"]) == (0, 20, "awarded")
    assert all(_parser(s)(raw).height == 0 for s in ("periods", "box_players", "box_teams"))
    with pytest.raises(NoDataError):
        gen.record(PLAYS, game_id="2024-2-13")


def test_standings():
    df = P.parse_kls_standings(gen.record("/{season}/tabela.php", season=2024))
    assert df.height == 16 and df["position"].to_list() == list(range(1, 17))
    assert (df["games"] == 30).all() and (df["wins"] + df["losses"] == df["games"]).all()
    assert (df["points"] == 2 * df["wins"] + df["losses"]).all()
    assert df["points_for"].sum() == df["points_against"].sum()


def test_another_seasons_table_raises():
    with pytest.raises(AssetFetchError, match="another season"):
        gen.record("/{season}/tabela.php", season=2026)


def test_team_and_player_pages_agree_with_the_box_scores():
    team, player = gen.fixture("team_games"), gen.fixture("player_games")
    games, line = P.parse_kls_team_games(team), P.parse_kls_player_games(player)
    boxes = [gen.record("/{game_id}/box.php", game_id=g) for g in games["game_id"]]
    totals = pl.concat([P.parse_kls_box_teams(b) for b in boxes]).filter(pl.col("team_id") == 5)
    people = pl.concat([P.parse_kls_box_players(b) for b in boxes])
    for col in ("points", "assists", "steals", "turnovers", "blocks", "fouls", "defensive_rebounds"):
        assert totals[col].to_list() == games[col].to_list(), col
    mine = people.filter(pl.col("player_id") == 25, pl.col("game_id").is_in(line["game_id"].to_list()))
    assert mine.sort("game_id")["points"].to_list() == line.sort("game_id")["points"].to_list()
    season = P.parse_kls_player_season_stats(team)
    assert season["player_id"].n_unique() == season.height
    assert season["points"].sum() == games["points"].sum()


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
        path = ROOT / "tools/codegen/schemas/native/kls" / f"{short}.yaml"
        schema = yaml.safe_load(path.read_text(encoding="utf-8"))
        assert [c["name"] for c in schema["columns"]] == list(columns)
        assert set(notes[f"kls_{short}"]) == set(columns)
        assert manual[f"kls_{short}"] == notes[f"kls_{short}"]


def test_the_wrapper_module_is_the_rendered_yaml(tmp_path):
    import generate
    import spec

    api = spec.load_flat_api(ROOT / "tools/codegen/endpoints/kls.yaml", {})
    out = tmp_path / f"{api.module}.py"
    out.write_text(generate.render_flat_module(api, league_prefix="kls"), encoding="utf-8", newline="\n")
    generate._ruff_format_dir(tmp_path)
    live = (ROOT / "sportsdataverse/basketball/kls/kls.py").read_text(encoding="utf-8")
    assert live == out.read_text(encoding="utf-8")
    assert set(re.findall(r"^def (kls_\w+)\(", live, re.M)) == {f"kls_{s}" for s in SHORTS}


class Site(gen.Pages):
    """The committed pages, or one fixed answer; keeps every request."""

    def __init__(self) -> None:
        super().__init__()
        self.sent: list = []
        self.answer: Any = None

    def send(self, request: requests.PreparedRequest, **kwargs: Any) -> requests.Response:  # type: ignore[override]
        self.sent.append(request)
        if self.answer is None:
            return super().send(request, **kwargs)
        resp = requests.Response()
        resp.status_code, body, headers = self.answer
        resp._content, resp.url, resp.request, resp.encoding = body.encode("utf-8"), str(request.url), request, "utf-8"
        resp.headers.update(headers)
        return resp


@pytest.fixture
def site(monkeypatch):
    monkeypatch.setattr(basketball_runtime, "_polite_wait", lambda url, *a, **k: None)
    monkeypatch.setattr(dl_utils.time, "sleep", lambda s: None)
    adapter = Site()
    monkeypatch.setitem(R.SESSION.adapters, "https://", adapter)
    return adapter


def test_requests_name_the_client_and_ask_for_the_right_page(site):
    pkg.kls_pbp(game_id="2026-2-10")
    pkg.kls_standings(season=2027)
    pkg.kls_player_season_stats(season=2026, phase=2, team_id=5)
    pkg.kls_player_games(season=2026, phase=2, player_id=25)
    assert [str(r.url).removeprefix(R.HOST) for r in site.sent] == [
        "/s2526/ukkls/box.php?lg=2&id=10",
        "/s2526/ukkls/play_by_play.php?lg=2&id=10",
        "/s2627/ukkls/tabela.php",
        "/s2627/ukkls/rezultati.php",
        "/s2526/ukkls/tim_podaci.php?lg=2&id=5",
        "/s2526/ukkls/igrac_stat.php?lg=2&igrac=25",
    ]
    assert {r.headers["User-Agent"] for r in site.sent} == {"sportsdataverse-py"}


def test_a_redirect_to_another_season_is_not_followed(site):
    site.answer = (302, "", {"Location": "https://kss-live.com/s2526/ukkls/rezultati.php"})
    with pytest.raises(AssetFetchError, match="302"):
        pkg.kls_schedule(season=2025)
    assert len(site.sent) == 1


def test_the_playoff_walk_stops_after_two_missing_games(site):
    pkg.kls_schedule(season=2026)
    assert [str(r.url).split("id=")[1] for r in site.sent if "box.php" in str(r.url)] == [str(n) for n in range(1, 15)]


@pytest.mark.parametrize(
    "status,page,error",
    [
        (404, "", NoDataError),
        (400, "", ValueError),
        (422, "", ValueError),
        (403, "", AssetFetchError),
        (206, "s2526_box_2_10", AssetFetchError),
        (200, "", AssetFetchError),
        (200, "<!-- -->", AssetFetchError),
        (200, "<html><body>Hola</body></html>", AssetFetchError),
        (200, "no_such_game", NoDataError),
        (200, "s2526_box_2_9", AssetFetchError),
    ],
)
def test_a_page_that_is_not_the_game_raises(site, status, page, error):
    site.answer = (status, page if page.startswith("<") or not page else _page(page), {})
    with pytest.raises(error):
        pkg.kls_game(game_id="2026-2-10")
    assert len(site.sent) == 1


def test_another_database_error_is_not_a_missing_game():
    body = _page("no_such_game").replace("Undefined variable: liga", "")
    with pytest.raises(AssetFetchError, match="database"):
        R.box_page(body, _asked("2026-2-13"))


def test_an_unplayed_game_raises():
    with pytest.raises(NoDataError, match="not been played"):
        gen.record("/{game_id}/box.php", game_id="2027-1-240")


def test_unfinished_plays_raise():
    game = R.box_page(_page("s2526_box_2_10"), _asked("2026-2-10"))
    body = _page("s2526_play_by_play_2_10")
    last = R.plays_page(body, game)[-1]
    assert (last["event_type"], last["period"]) == ("game_end", 4)
    for old, new in (("kraj utakmice", "minut: 40"), ("asistencija", "nešto novo"), ("Mijailovic Uros", "Niko Nikic")):
        assert old in body
        with pytest.raises(AssetFetchError):
            R.plays_page(body.replace(old, new), game)


@pytest.mark.parametrize(
    "name,old,new",
    [
        ("s2526_box_2_10", ">200<", ">187<"),
        ("s2526_box_2_12", ">225<", ">210<"),  # inside an overtime
        ("s2526_box_2_10", "(<span id=.rhome.><b>)79", r"\g<1>92"),  # level after four quarters
    ],
)
def test_a_game_that_has_not_ended_is_live(name, old, new):
    body, asked = _page(name), _asked(f"2026-2-{name.rsplit('_', 1)[1]}")
    cut = re.sub(old, new, body)
    assert cut != body and R.box_page(body, asked)["game"]["status"] == "final"
    assert R.box_page(cut, asked)["game"]["status"] == "live"


def test_a_playoff_game_without_full_minutes_keeps_no_score_and_warns(monkeypatch):
    page = _page("s2526_box_2_12").replace(">225<", ">224<")

    def box(asked, where, required):
        if asked["game_number"] != "1":
            raise NoDataError("no such game")
        return R.box_page(page, _asked("2026-2-12"))

    monkeypatch.setattr(R, "_box", box)
    with pytest.warns(UserWarning, match="2026-2-1 has a score but not the minutes"):
        rows = R._playoffs("2026", "schedule")
    assert [(r["home_score"], r["away_score"]) for r in rows] == [(None, None)]


def test_a_team_page_whose_players_have_no_links_raises():
    page = _page("s2526_tim_podaci_2_5").replace("/igrac/?", "/player/?")
    with pytest.raises(AssetFetchError, match="not readable"):
        R.stat_page(page, {"season": "2026", "phase": "2", "team_id": "5"})


@pytest.mark.parametrize("missing", ["kalendar", "box"])
def test_a_page_the_season_must_have_is_not_no_data(site, monkeypatch, missing):
    def send(self, request, **kwargs):
        self.answer = (404, "", {}) if f"/{missing}.php" in request.url else None
        return Site.send(self, request, **kwargs)

    monkeypatch.setattr(site, "send", send.__get__(site))
    with pytest.raises(AssetFetchError, match=f"{missing}.php is missing"):
        pkg.kls_schedule(season=2026)


def test_bad_arguments_never_reach_the_site(site):
    for bad in ("2026-3-1", "2026-2-0", "2026-2", "x", "2026-2-10/../1"):
        with pytest.raises(ValueError):
            pkg.kls_game(game_id=bad)
    with pytest.raises(ValueError):
        pkg.kls_schedule(season=26)
    with pytest.raises(ValueError):
        pkg.kls_team_games(season=2026, phase=2, team_id=0)
    with pytest.raises(TypeError):
        R._get(R.HOST + "/2026/rezultati.php", page=2)
    with pytest.raises(TypeError, match="page"):  # a query is refused, not dropped
        R._get(R.HOST + "/2026/rezultati.php", {"page": 2})
    assert not site.sent

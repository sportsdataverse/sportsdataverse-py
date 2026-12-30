"""KenPom transport: a dead session's login page is a failed fetch, not data (A-M19, task 4.4).

``tests/fixtures/kenpom/summary_logged_out.html`` is what kenpom.com answers a member page
with when the session cookie is missing, expired, or replaced by a second login (KenPom keeps
one live session per account): HTTP 200, the login form, no table. Before task 4.4 the
logged-out check ran only inside ``login()``, so ``get_html`` handed this page to
``parse_kenpom_page`` and a caller got ``{}`` with no exception, from a cached session that
kept failing for its whole 30-minute life.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import List

import polars as pl
import pytest
import requests
import yaml

from sportsdataverse import _subscription_http as sh
from sportsdataverse.errors import AssetFetchError
from sportsdataverse.mbb import kenpom_runtime

_FIX = Path(__file__).resolve().parents[1] / "fixtures" / "kenpom"
_LOGGED_OUT = (_FIX / "summary_logged_out.html").read_text(encoding="utf-8")
_MEMBER_PAGE = (_FIX / "ratings_2025.trim.html").read_text(encoding="utf-8")


class _LoginSession:
    """A ``requests.Session`` stand-in whose login round trip succeeds."""

    def __init__(self) -> None:
        self.headers: dict = {}
        self.proxies: dict = {}

    def _answer(self, text: str) -> requests.Response:
        resp = requests.Response()
        resp.status_code = 200
        resp._content = text.encode("utf-8")
        resp.encoding = "utf-8"
        return resp

    def get(self, url, **kwargs):
        return self._answer('<form action="handlers/login_handler.php"><input name="email"></form>')

    def post(self, url, data=None, headers=None, **kwargs):
        return self._answer("<html><body>Welcome back</body></html>")


@pytest.fixture
def logins(monkeypatch) -> List[_LoginSession]:
    """Every session a login created; credentials from the environment, cache cleared."""
    created: List[_LoginSession] = []

    def _new() -> _LoginSession:
        created.append(_LoginSession())
        return created[-1]

    monkeypatch.setenv("KENPOM_EMAIL", "u@example.com")
    monkeypatch.setenv("KENPOM_PW", "fake-pw")
    monkeypatch.setattr("sportsdataverse._subscription_http.requests.Session", _new)
    sh.clear_session_cache()
    yield created
    sh.clear_session_cache()


def _serve(monkeypatch, body: str) -> None:
    def download(url, **kwargs):
        resp = requests.Response()
        resp.status_code = 200
        resp._content = body.encode("utf-8")
        resp.encoding = "utf-8"
        resp.url = url
        return resp

    monkeypatch.setattr("sportsdataverse._subscription_http.download", download)


def test_the_captured_logged_out_page_is_the_login_form() -> None:
    assert sh._looks_logged_out(_LOGGED_OUT, kenpom_runtime.KENPOM)
    assert kenpom_runtime.parse_kenpom_page(_LOGGED_OUT) == {}  # what callers got before 4.4


def test_logged_out_page_raises_instead_of_parsing(monkeypatch, logins) -> None:
    _serve(monkeypatch, _LOGGED_OUT)
    with pytest.raises(AssetFetchError, match=r"KenPom answered kenpom.com/summary.php with its logged-out page"):
        kenpom_runtime._get("https://kenpom.com/summary.php", {"y": 2025})


def test_logged_out_page_drops_the_cached_session(monkeypatch, logins) -> None:
    _serve(monkeypatch, _LOGGED_OUT)
    with pytest.raises(AssetFetchError):
        kenpom_runtime._get("https://kenpom.com/summary.php", {"y": 2025})
    assert sh._sessions == {}
    _serve(monkeypatch, _MEMBER_PAGE)
    kenpom_runtime._get("https://kenpom.com/summary.php", {"y": 2025})
    assert len(logins) == 2  # the dead session was not reused: the second call logged in again


def test_member_page_is_not_mistaken_for_logged_out(monkeypatch, logins) -> None:
    _serve(monkeypatch, _MEMBER_PAGE)
    assert kenpom_runtime._get("https://kenpom.com/index.php", {"y": 2025}) == _MEMBER_PAGE
    assert len(logins) == 1 and len(sh._sessions) == 1  # the live session stays cached


# winprob.php draws its chart from an embedded script, not a table: a real capture of game 3577
# (Kansas at Baylor, 2025-02-01; captured 2026-12-15, README "Re-captures") through the port of hoopR's
# kp_winprob().
_WINPROB = json.loads((_FIX / "win_probability.json").read_text(encoding="utf-8"))


def test_win_probability_parses_the_embedded_script() -> None:
    wp = kenpom_runtime.parse_kenpom_win_probability(_WINPROB)
    assert set(wp) == {"winprob_dataset", "game_data", "runs"}
    plays, game, runs = wp["winprob_dataset"], wp["game_data"], wp["runs"]
    assert plays.height == 152 and runs.height == 5 and game.height == 1
    assert plays.columns[:9] == [
        "period",
        "wp",
        "time_left",
        "visitor_score",
        "home_score",
        "visitor_scoring",
        "home_scoring",
        "possession_team",
        "possession_number",
    ]
    assert plays.row(0, named=True)["wp"] == 0.5337 and plays.row(0, named=True)["time_left"] == 40.0
    last = plays.row(-1, named=True)
    assert (last["visitor_score"], last["home_score"], last["wp"]) == (70, 81, 0.0)  # Baylor won: visitor WP 0
    g = game.row(0, named=True)
    assert (g["team1"], g["team2"], g["team1score"], g["team2score"]) == ("Kansas", "Baylor", 70, 81)
    assert (g["venue"], g["city"], g["date"]) == ("Foster Pavilion", "Waco, TX", "2025-02-01")
    assert runs.row(0, named=True) == {
        "start": 35.53,
        "end": 29.23,
        "visitor": 22,
        "home": 3,
        "game_id": 3577,
        "year": 2025,
    }
    for frame in wp.values():  # one id dtype across the three frames, so they join
        assert frame.schema["game_id"] == pl.Int64 and frame["game_id"].unique().to_list() == [3577]


_POLARS_OF = {"integer": pl.Int64, "double": pl.Float64, "character": pl.Utf8}


def _returns_schema(short: str) -> dict:
    """The committed returns schema of one KenPom wrapper as ``{table: {column: polars dtype}}``."""
    path = Path(__file__).resolve().parents[2] / "tools/codegen/schemas/native/kenpom" / f"{short}.yaml"
    doc = yaml.safe_load(path.read_text(encoding="utf-8"))
    return {f["section"]: {c["name"]: _POLARS_OF[c["type"]] for c in f["columns"]} for f in doc["frames"]}


def _edited(*pairs: tuple) -> str:
    """The captured page with each ``(pattern, replacement)`` applied exactly once."""
    page = _WINPROB
    for pattern, new in pairs:
        page, n = re.subn(pattern, lambda _m, new=new: new, page, count=1, flags=re.DOTALL)
        assert n == 1, pattern
    return page


_NO_RUNS = (r"var runs=\[.*?\];", "var runs=[];")


@pytest.mark.parametrize(
    "edits",
    [(), (_NO_RUNS,), ((r"minWP:'0\.0426'", "minWP:'0.0000'"),), ((r"rank1:'8'", "rank1:'NR'"),)],
    ids=["as_captured", "no_runs", "integral_min_wp", "unranked"],
)
def test_win_probability_dtypes_do_not_depend_on_the_game(edits: tuple) -> None:
    """Each game was typed by its own values: an empty ``runs`` came back all text, a '0.0000' min_wp Int64."""
    wp = kenpom_runtime.parse_kenpom_win_probability(_edited(*edits))
    assert {name: dict(frame.schema) for name, frame in wp.items()} == _returns_schema("win_probability")
    as_captured = kenpom_runtime.parse_kenpom_win_probability(_WINPROB)
    for name, frame in wp.items():  # so a season of games stacks, and a game's frames join
        assert pl.concat([as_captured[name], frame]).height == as_captured[name].height + frame.height
    joined = wp["runs"].join(wp["game_data"], on=["game_id", "year"], how="left")
    assert joined.height == (0 if _NO_RUNS in edits else 5)


def test_win_probability_reads_js_null_and_double_quoted_strings() -> None:
    page = _edited(
        (r"venue:'Foster Pavilion'", 'venue:"St. John\'s \\"Main\\" Arena, North"'),
        (r"city:'Waco, TX'", "city:null"),
        (r"gameTime:'4:00 PM'", "gameTime:'null'"),
        (r"favchg:'7'", "favchg:null"),
    )
    game = kenpom_runtime.parse_kenpom_win_probability(page)["game_data"].row(0, named=True)
    assert game["venue"] == 'St. John\'s "Main" Arena, North'  # was cut at the first space
    assert game["city"] is None and game["favchg"] is None  # was the text "null"
    assert game["game_time"] == "null"  # a quoted string stays text
    assert (game["team1"], game["team1score"]) == ("Kansas", 70)


def test_team_returns_schema_keeps_its_text_columns() -> None:
    """The fixture's 8-row trim leaves these columns without a value, so a schema read off it said ``double``;
    the full page has "113.4 43" (value and rank) in the scouting report."""
    schema = _returns_schema("team")
    assert schema["report_table"]["offense"] == schema["report_table"]["defense"] == pl.Utf8
    assert schema["schedule_table"]["6"] == schema["schedule_table"]["10"] == pl.Utf8
    assert schema["depth_chart"]["number"] == pl.Utf8


def test_a_schedule_with_no_overtime_stacks_with_one_that_has_it() -> None:
    """The fixture's games all ended in regulation: its marker columns have no value and used to be Float64."""
    page = json.loads((_FIX / "team.json").read_text(encoding="utf-8"))
    regulation = kenpom_runtime.parse_kenpom_page(page)["schedule_table"]
    overtime = kenpom_runtime.parse_kenpom_page(page.replace("<td>&nbsp</td>", "<td>OT</td>", 1))["schedule_table"]
    assert regulation["6"].null_count() == regulation.height and overtime["6"].drop_nulls().to_list() == ["OT"]
    assert regulation.schema == overtime.schema == _returns_schema("team")["schedule_table"]
    assert pl.concat([regulation, overtime]).height == 2 * regulation.height


def test_depth_chart_number_is_text_when_every_number_is_null() -> None:
    """An all-null column has no value to take a dtype from; it must still stack with a normal page's."""
    page = json.loads((_FIX / "team.json").read_text(encoding="utf-8"))
    as_captured = kenpom_runtime.parse_kenpom_page(page)["depth_chart"]
    nulled, n = re.subn(r'"Number":"\d+"', '"Number":null', page)
    frame = kenpom_runtime.parse_kenpom_page(nulled)["depth_chart"]
    assert n >= frame.height == as_captured.height and frame["number"].null_count() == frame.height
    assert frame.schema == as_captured.schema and frame.schema["number"] == pl.Utf8
    assert pl.concat([as_captured, frame]).height == 2 * frame.height


def test_box_fouls_drawn_pairs_use_a_plain_hyphen() -> None:
    """The box page serves FD-S as ``4&#8209;2`` (a non-breaking hyphen); the career page serves ``4-2``."""
    html = json.loads((_FIX / "box.json").read_text(encoding="utf-8"))
    assert "&#8209;" in html or "\u2011" in html  # the capture carries the odd hyphen
    tables = [t for t in kenpom_runtime.parse_kenpom_page(html).values() if "fd_s" in t.columns]
    assert len(tables) == 2
    for table in tables:
        assert table["fd_s"].str.contains(r"^\d+-\d+$").all()


def test_game_plan_position_tables_keep_the_team_row() -> None:
    """The team's cells hold a value and its rank ("16.0 294"), the ``D-I Avg`` row's only a value."""
    html = json.loads((_FIX / "game_plan.json").read_text(encoding="utf-8"))
    tables = kenpom_runtime.parse_kenpom_page(html)
    shares = {"table_1": "pct_points_c", "table_2": "pct_off_rebs_c", "table_3": "pct_def_rebs_c"}
    team = {"table_1": (16.0, 294), "table_2": (48.5, 17), "table_3": (25.3, 201)}
    average = {"table_1": 19.4, "table_2": 35.7, "table_3": 25.9}
    for name, column in shares.items():
        table = tables[name].select("column_0", column, f"{column}_rk")
        assert table.rows() == [("Duke", *team[name]), ("D-I Avg", average[name], None)]
        assert table.schema == {"column_0": pl.Utf8, column: pl.Float64, f"{column}_rk": pl.Int64}


def test_win_probability_without_the_script_is_empty() -> None:
    assert kenpom_runtime.parse_kenpom_win_probability(_MEMBER_PAGE) == {}
    assert kenpom_runtime.parse_kenpom_page(_WINPROB) == {}  # why the generic parser could not serve this page


# A logged-in account whose subscription lapsed gets a renewal notice for every member page (HTTP 200, no login
# form), which parsed to {} without a word. README "Lapsed-subscription notice": reconstructed from the real page.
_LAPSED = (_FIX / "subscription_lapsed_notice.html").read_text(encoding="utf-8")


def test_lapsed_notice_is_not_the_logged_out_page() -> None:
    assert not sh._looks_logged_out(_LAPSED, kenpom_runtime.KENPOM)  # why the logged-out check missed it
    assert kenpom_runtime.parse_kenpom_page(_LAPSED) == {}  # what callers got before


def test_lapsed_notice_raises_and_names_the_renewal(monkeypatch, logins) -> None:
    _serve(monkeypatch, _LAPSED)
    with pytest.raises(
        AssetFetchError, match=r"subscribers-only notice: the account is logged in but its subscription has lapsed"
    ):
        kenpom_runtime._get("https://kenpom.com/winprob.php", {"g": 3577, "y": 2025})
    assert len(logins) == 1  # logged in once; a fresh login would get the same notice, so none is attempted


def test_member_page_is_not_mistaken_for_lapsed() -> None:
    assert not re.search(kenpom_runtime.KENPOM.lapsed_marker, _MEMBER_PAGE)
    assert not re.search(kenpom_runtime.KENPOM.lapsed_marker, _WINPROB)


def test_win_probability_accepts_an_explicit_statement_terminator():
    import re

    terminated = re.sub(r"}\s*makeWP", "};\nmakeWP", _WINPROB)
    assert terminated != _WINPROB
    parsed = kenpom_runtime.parse_kenpom_win_probability(terminated)
    for key, frame in kenpom_runtime.parse_kenpom_win_probability(_WINPROB).items():
        assert parsed[key].equals(frame)

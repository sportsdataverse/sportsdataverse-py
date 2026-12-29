"""A failed fetch raises; it never reaches a parser as data (CLAUDE.md "Error vocabulary").

Every getter here is driven through the REAL ``dl_utils.download`` (retry loop, ESPN
``code: 404`` probe) with only ``requests.Session.get`` replaced, serving the real error
bodies in ``tests/fixtures/runtime_errors/`` where one could be captured.

The vocabulary: 2xx JSON -> the body; 204/205 -> ``{}``; 404 (and ESPN's 200 with
``code: 404``) -> ``NoDataError``; 400/422 -> ``ValueError``; any other non-2xx after
retries, a connection failure after retries, an empty 200 or a non-JSON 2xx ->
``AssetFetchError``.
"""

from __future__ import annotations

import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Tuple, Union

import pytest
import requests

from sportsdataverse._codegen_runtime import _get
from sportsdataverse.errors import AssetFetchError, NoDataError

FIX = Path(__file__).resolve().parents[1] / "fixtures" / "runtime_errors"
FOX_KEY = "jE7yBJVRNAwdDesMgTzTXUUSx1It41Fq"
Answer = Tuple[int, str, str]


def _body(name: str) -> str:
    return (FIX / name).read_text(encoding="utf-8")


def _route(monkeypatch, answer: Callable[[str], Union[Answer, Exception]]) -> List[str]:
    """Answer every ``requests.Session.get`` with ``answer(url)``; return the URLs hit."""
    import sportsdataverse.cache as _cache

    calls: List[str] = []

    def get(self, url, params=None, **kwargs):
        full = requests.Request("GET", url, params=params).prepare().url
        calls.append(full)
        out = answer(full)
        if isinstance(out, Exception):
            raise out
        status, body, ctype = out
        resp = requests.Response()
        resp.status_code = status
        resp._content = body.encode("utf-8")
        resp.encoding = "utf-8"
        resp.headers["Content-Type"] = ctype
        resp.url = full
        return resp

    monkeypatch.setattr(_cache, "get_cache_mode", lambda: "off")
    monkeypatch.setattr("sportsdataverse.dl_utils.time.sleep", lambda *a, **k: None)
    monkeypatch.setattr(requests.Session, "get", get)
    return calls


def _serve(monkeypatch, status: int, body: str = "", ctype: str = "application/json") -> List[str]:
    return _route(monkeypatch, lambda url: (status, body, ctype))


# --------------------------------------------------------------------------------------
# the shared getter, through generated wrappers of three families
# --------------------------------------------------------------------------------------


def test_2xx_json_is_returned_unchanged(monkeypatch):
    _serve(monkeypatch, 200, '{"team": {"id": "13"}, "athletes": []}')
    from sportsdataverse.nba import espn_nba_team_roster

    assert espn_nba_team_roster(team_id=13, return_parsed=False) == {"team": {"id": "13"}, "athletes": []}


def test_2xx_json_array_is_returned_unchanged(monkeypatch):
    _serve(monkeypatch, 200, "[1, 2]")
    assert _get("https://example.test/x") == [1, 2]


@pytest.mark.parametrize("status", [204, 205])
def test_no_content_is_a_deliberate_nothing(monkeypatch, status):
    _serve(monkeypatch, status, "")
    assert _get("https://example.test/x") == {}


def test_empty_200_is_a_failed_fetch(monkeypatch):
    # barttorvik's block, pro.nfl.com's rejected params and stats-host throttling all
    # answer a blank 200; that is not "nothing here".
    _serve(monkeypatch, 200, "  ")
    with pytest.raises(AssetFetchError, match="example.test/x answered HTTP 200 with an empty body"):
        _get("https://example.test/x")


def test_a_json_array_where_a_yahoo_object_belongs_is_a_failed_fetch(monkeypatch):
    # A-L18: it became {} ("nothing here").
    from sportsdataverse.providers.yahoo import yahoo_shangrila_runtime as rt

    _serve(monkeypatch, 200, "[]")
    with pytest.raises(AssetFetchError, match="JSON array where an object was expected"):
        rt._get("https://graphite-secure.sports.yahoo.com/v1/query/shangrila/leagueNames")


def test_statcast_html_leaderboards_still_return_their_page(monkeypatch):
    # A-L63 refuses a page from a CSV endpoint; the two HTML leaderboards keep theirs.
    from sportsdataverse.mlb import mlb_statcast_runtime as rt

    page = (FIX.parent / "mlb_statcast" / "player_page.html").read_text(encoding="utf-8")
    _serve(monkeypatch, 200, page, "text/html")
    assert rt._get("https://baseballsavant.mlb.com/leaderboard/fielding-run-value") == page
    with pytest.raises(AssetFetchError, match="a page, not data"):
        rt._get("https://baseballsavant.mlb.com/leaderboard/expected_statistics")


@pytest.mark.parametrize(
    ("board", "kwargs", "sent"),
    [
        ("expected_stats", {"type": "batter", "year": 2024}, {"type": "batter", "year": "2024"}),
        ("catcher_blocking", {"year": 2024}, {"season_start": "2024", "season_end": "2024"}),
        (
            "catcher_framing",
            {"type": "catcher", "year": 2024},
            {"type": "catcher", "seasonStart": "2024", "seasonEnd": "2024"},
        ),
        ("arm_angles", {"year": 2024}, {"season": "2024"}),
        ("swing_timing", {"year": 2024}, {"season[]": "2024"}),
        ("swing_take", {"type": "Pitcher", "year": 2024}, {"group": "Pitcher", "year": "2024"}),
        ("home_runs", {"type": "Pitcher", "year": 2024}, {"player_type": "Pitcher", "year": "2024"}),
        # a name the caller sends itself wins over ``year``
        (
            "catcher_blocking",
            {"year": 2024, "params": {"season_start": 2022}},
            {"season_start": "2022", "season_end": "2024"},
        ),
    ],
)
def test_statcast_leaderboards_send_the_season_and_type_the_board_reads(monkeypatch, board, kwargs, sent):
    # Savant ignores a name it does not know and answers the CURRENT season with a 200.
    from urllib.parse import parse_qsl, urlsplit

    from sportsdataverse.mlb import mlb_statcast

    calls = _serve(monkeypatch, 200, "player_id,pa\n1,2\n", "text/csv")
    getattr(mlb_statcast, f"mlb_statcast_leaderboard_{board}")(**kwargs)
    query = dict(parse_qsl(urlsplit(calls[0]).query))
    assert query.pop("csv") == "true"
    assert query == sent


def test_statcast_query_names_cover_real_leaderboard_paths():
    # A renamed path would silently drop out of the table.
    import yaml

    from sportsdataverse.mlb.mlb_statcast_runtime import _QUERY_NAMES

    spec = Path(__file__).resolve().parents[2] / "tools" / "codegen" / "endpoints" / "mlb_statcast.yaml"
    paths = {e["path"] for e in yaml.safe_load(spec.read_text(encoding="utf-8"))["endpoints"]}
    assert set(_QUERY_NAMES) <= paths
    # every name as the release producer sent it (baseballr-data stage 07, all seasons captured):
    # a plausible wrong one fails silently, with the current season and a 200
    assert {path.removeprefix("/leaderboard/"): names for path, names in _QUERY_NAMES.items()} == {
        "baserunning": {"year": ("season_start", "season_end")},
        "baserunning-run-value": {"year": ("season_start", "season_end")},
        "basestealing-run-value": {"year": ("season_start", "season_end")},
        "catcher-blocking": {"year": ("season_start", "season_end")},
        "catcher-throwing": {"year": ("season_start", "season_end")},
        "pitch-tempo": {"year": ("season_start", "season_end")},
        "pitcher-running-game": {"year": ("season_start", "season_end")},
        "bat-tracking": {"year": ("seasonStart", "seasonEnd")},
        "bat-tracking/swing-path-attack-angle": {"year": ("seasonStart", "seasonEnd")},
        "catcher-framing": {"year": ("seasonStart", "seasonEnd")},
        "catcher-stance": {"year": ("seasonStart", "seasonEnd")},
        "fielding-run-value": {"year": ("seasonStart", "seasonEnd")},
        "bat-tracking/swing-timing-miss-distance": {"year": ("season[]",)},
        "pitch-timer-infractions": {"year": ("season",)},
        "pitcher-arm-angles": {"year": ("season",)},
        "home-runs": {"type": ("player_type",)},
        "statcast-year-to-year": {"type": ("group",)},
        "swing-take": {"type": ("group",)},
    }


def test_statcast_start_end_boards_refuse_several_seasons(monkeypatch):
    from sportsdataverse.mlb import mlb_statcast_leaderboard_catcher_blocking

    calls = _serve(monkeypatch, 200, "player_id,pa\n1,2\n", "text/csv")
    with pytest.raises(ValueError, match="one year per call"):
        mlb_statcast_leaderboard_catcher_blocking(year=[2022, 2024])
    assert calls == []


@pytest.mark.parametrize(
    "url",
    [
        "https://baseballsavant.mlb.com/leaderboard/expected_statistics?next=/leaderboard/fielding-run-value",
        "https://baseballsavant.mlb.com/leaderboard/fielding-run-value-extra",
    ],
)
def test_statcast_html_allowance_is_the_path_not_a_substring(monkeypatch, url):
    # A query or a longer path that merely names an HTML leaderboard is still a CSV endpoint.
    from sportsdataverse.mlb import mlb_statcast_runtime as rt

    _serve(
        monkeypatch, 200, (FIX.parent / "mlb_statcast" / "player_page.html").read_text(encoding="utf-8"), "text/html"
    )
    with pytest.raises(AssetFetchError, match="a page, not data"):
        rt._get(url)


@pytest.mark.parametrize(
    ("fixture", "ctype", "call"),
    [
        ("cbs_napi_404.json", "application/json", lambda: _get("https://api.cbssports.com/napi/resource/nope")),
        ("nhl_api_web_404.html", "text/html", lambda: __import__("sportsdataverse.nhl", fromlist=["x"]).nhl_web_pbp(1)),
        ("espn_core_event_404.json", "application/json", lambda: _get("https://sports.core.api.espn.com/v2/x")),
    ],
)
def test_404_is_no_data(monkeypatch, fixture, ctype, call):
    calls = _serve(monkeypatch, 404, _body(fixture), ctype)
    with pytest.raises(NoDataError):
        call()
    assert len(calls) == 1  # a definitive answer: never retried


def test_espn_200_with_code_404_body_is_no_data(monkeypatch):
    _serve(monkeypatch, 200, _body("espn_site_summary_404.json"))
    from sportsdataverse.nfl import espn_nfl_summary

    with pytest.raises(NoDataError):
        espn_nfl_summary(event_id=1)


def test_fox_401_error_body_is_a_failed_fetch(monkeypatch):
    # Before: {"fault": {"faultstring": "Invalid ApiKey", ...}} came back as the payload.
    calls = _serve(monkeypatch, 401, _body("fox_bifrost_401_invalid_apikey.json"))
    from sportsdataverse.providers.fox import fox_api_scoreboard

    with pytest.raises(AssetFetchError) as ei:
        fox_api_scoreboard(sport="nfl", return_parsed=False)
    msg = str(ei.value)
    assert "api.foxsports.com/bifrost/v1/nfl/scoreboard/main" in msg
    assert "HTTP 401" in msg and "Invalid ApiKey" in msg
    assert FOX_KEY not in msg
    assert len(calls) == 1  # 401 is not retried
    assert FOX_KEY in calls[0]  # ...and the key really was on the request


@pytest.mark.parametrize("status", [400, 422])
def test_rejected_request_is_a_value_error(monkeypatch, status):
    # The request itself is wrong (real ESPN 400 body): no retry, not "no data".
    calls = _serve(monkeypatch, status, _body("espn_site_roster_400.json"))
    from sportsdataverse.nba import espn_nba_team_roster

    with pytest.raises(
        ValueError, match=rf"site\.api\.espn\.com/.*/teams/99999/roster rejected the request: HTTP {status}"
    ):
        espn_nba_team_roster(team_id=99999)
    assert len(calls) == 1


@pytest.mark.parametrize("status", [403, 429, 503])
def test_retryable_status_after_retries_is_a_failed_fetch(monkeypatch, status):
    calls = _serve(monkeypatch, status, '{"error": "rate limited", "token": "s3cr3t-value-123"}')
    from sportsdataverse.providers.fox import fox_api_scoreboard

    with pytest.raises(AssetFetchError, match=f"HTTP {status}") as ei:
        fox_api_scoreboard(sport="nfl", num_retries=2)  # parsed path: no empty frame either
    assert len(calls) == 3  # retried, then surfaced
    assert "s3cr3t-value-123" not in str(ei.value)


def test_connection_failure_after_retries_is_a_failed_fetch(monkeypatch):
    # download() re-raises the last requests exception once its budget is spent.
    boom = requests.ConnectionError("Max retries exceeded with url: /x?apikey=" + FOX_KEY)
    calls = _route(monkeypatch, lambda url: boom)
    with pytest.raises(AssetFetchError, match="example.test/x: fetch failed after retries: ConnectionError") as ei:
        _get("https://example.test/x", params={"apikey": FOX_KEY}, num_retries=2)
    assert len(calls) == 3
    assert isinstance(ei.value.__cause__, requests.ConnectionError)
    assert FOX_KEY not in str(ei.value) and FOX_KEY not in str(ei.value.__cause__)


def test_transport_errors_redacts_a_curl_cffi_style_error_before_chaining():
    # A curl_cffi transport raises past download(), so nothing had redacted the chained cause.
    from sportsdataverse._codegen_runtime import _transport_errors

    secret = "pr0xy-pa55word"
    with pytest.raises(AssetFetchError) as ei:
        with _transport_errors("https://example.test/x"):
            raise OSError(f"Failed to perform via http://user:{secret}@proxy:8080 for /x?apikey={FOX_KEY}")
    cause = str(ei.value.__cause__)
    assert isinstance(ei.value.__cause__, OSError)
    assert secret not in cause and FOX_KEY not in cause


def test_espn_404_probe_skips_a_large_body():
    # ESPN's 200-with-code:404 envelope is tiny; a multi-MB body was decoded just to look for it.
    from sportsdataverse.errors import no_espn_data

    class _Big:
        status_code = 200
        url = "https://site.api.espn.com/x"
        headers = {"Content-Type": "application/json"}
        content = b'{"code": 404, "pad": "' + b"x" * 5000 + b'"}'

        def json(self):
            raise AssertionError("a large body must not be decoded")

    resp = _Big()
    assert no_espn_data(resp) is resp


def test_non_json_2xx_is_a_failed_fetch_without_the_decode_error(monkeypatch):
    _serve(monkeypatch, 200, "<html>Service Unavailable</html>", "text/html")
    with pytest.raises(AssetFetchError, match="example.test/x answered HTTP 200 with a non-JSON body") as ei:
        _get("https://example.test/x", params={"apikey": FOX_KEY})
    # Not chained at all: a JSONDecodeError's ``.doc`` is the whole body.
    assert ei.value.__context__ is None and ei.value.__cause__ is None
    assert FOX_KEY not in str(ei.value)


def test_message_never_quotes_a_query_string_the_url_carries(monkeypatch):
    # ESPN $ref links arrive with their own query string; a key may ride in it.
    url = (
        f"http://sports.core.api.espn.com/v2/sports/football/leagues/nfl/athletes/1?lang=en&region=us&apikey={FOX_KEY}"
    )
    _serve(monkeypatch, 503, "{}")
    with pytest.raises(AssetFetchError) as ei:
        _get(url, num_retries=0)
    msg = str(ei.value)
    assert msg.startswith("sports.core.api.espn.com/v2/sports/football/leagues/nfl/athletes/1 answered HTTP 503")
    assert "lang=en" not in msg and "region" not in msg and FOX_KEY not in msg


def test_failed_fetch_is_never_an_empty_frame(monkeypatch):
    _serve(monkeypatch, 503, '{"message": "Service Unavailable"}')
    from sportsdataverse.nhl import nhl_web_pbp

    with pytest.raises(AssetFetchError):  # before: a zero-row frame indistinguishable from "no plays"
        nhl_web_pbp(2023030417, num_retries=0)


# --------------------------------------------------------------------------------------
# every other runtime getter that had the bug
# --------------------------------------------------------------------------------------

_JSON = ["mlb_api_extra", "mls", "nwsl", "yahoo", "on3", "nfl_api", "nhl_scoreboard", "nhl_records"]
_TEXT = ["statcast", "torvik", "kenpom", "statcast_player"]


def _getter(name: str) -> Callable[[], Any]:
    from sportsdataverse import _subscription_http
    from sportsdataverse.cfb import on3_runtime
    from sportsdataverse.mbb import kenpom_runtime, torvik_runtime
    from sportsdataverse.mlb import mlb_api_extra, mlb_statcast_extra, mlb_statcast_runtime
    from sportsdataverse.nfl import nfl_api_runtime
    from sportsdataverse.nhl import nhl_api_web_extra, nhl_records_extra
    from sportsdataverse.soccer.mls import mls_api_runtime
    from sportsdataverse.soccer.nwsl import nwsl_api_runtime
    from sportsdataverse.providers.yahoo import yahoo_shangrila_runtime

    return {
        "mlb_api_extra": lambda: mlb_api_extra._get("/api/v1/teams", num_retries=0),
        "mls": lambda: mls_api_runtime._get("https://stats-api.mlssoccer.com/competitions", num_retries=0),
        "nwsl": lambda: nwsl_api_runtime._get("https://api-sdp.nwslsoccer.com/v1/x", num_retries=0),
        "yahoo": lambda: yahoo_shangrila_runtime._get(
            "https://graphite-secure.sports.yahoo.com/v1/query/x", num_retries=0
        ),
        "on3": lambda: on3_runtime._get("https://api.on3.com/public/rdb/v1/x", num_retries=0),
        "nfl_api": lambda: nfl_api_runtime._get("https://api.nfl.com/football/v2/x", headers={}, num_retries=0),
        "nhl_scoreboard": lambda: nhl_api_web_extra.nhl_scoreboard(return_parsed=False, num_retries=0),
        "nhl_records": lambda: nhl_records_extra._fetch("/fastest-goals", num_retries=0),
        "statcast": lambda: mlb_statcast_runtime._get("https://baseballsavant.mlb.com/leaderboard/x", num_retries=0),
        "torvik": lambda: torvik_runtime._get("https://barttorvik.com/x.csv", num_retries=0),
        "kenpom": lambda: _subscription_http.get_html(
            kenpom_runtime.KENPOM, "https://kenpom.com/index.php", session=requests.Session(), num_retries=0
        ),
        "statcast_player": lambda: mlb_statcast_extra._player_page_html(545361, num_retries=0),
    }[name]


def test_nfl_api_2xx_graphql_errors_are_a_failed_fetch(monkeypatch):
    # api.nfl.com's experience/v2 gamedetails can answer 200 with data AND errors (WB-providers R4.1b-9)
    from sportsdataverse.nfl import nfl_api_runtime

    _serve(monkeypatch, 200, '{"data": {"viewer": {}}, "errors": [{"message": "partial"}]}')
    with pytest.raises(AssetFetchError, match="GraphQL errors"):
        nfl_api_runtime._get("https://api.nfl.com/experience/v2/gamedetails/x", headers={}, num_retries=0)
    _serve(monkeypatch, 200, '{"data": {"x": 1}, "errors": []}')
    assert nfl_api_runtime._get("https://api.nfl.com/x", headers={}, num_retries=0) == {"data": {"x": 1}, "errors": []}


@pytest.mark.parametrize("name", _JSON + _TEXT)
@pytest.mark.parametrize("status", [401, 503])
def test_other_getters_raise_on_a_failed_fetch(monkeypatch, name, status):
    _serve(monkeypatch, status, '{"errors": [{"message": "nope"}]}')
    with pytest.raises(AssetFetchError, match=f"HTTP {status}"):
        _getter(name)()


@pytest.mark.parametrize("name", _JSON + _TEXT)
@pytest.mark.parametrize("status", [400, 422])
def test_other_getters_raise_value_error_on_a_rejected_request(monkeypatch, name, status):
    # Yahoo answers a bad persisted query with HTTP 400 {"errors": [...]}: not data.
    _serve(monkeypatch, status, '{"errors": [{"message": "PersistedQueryNotFound"}]}')
    with pytest.raises(ValueError, match=f"rejected the request: HTTP {status}"):
        _getter(name)()


@pytest.mark.parametrize("name", _JSON + _TEXT)
def test_other_getters_404_is_no_data(monkeypatch, name):
    # on3 and yahoo used to swallow this into ``{}``.
    _serve(monkeypatch, 404, "")
    with pytest.raises(NoDataError):
        _getter(name)()


@pytest.mark.parametrize("name", _JSON + _TEXT)
def test_other_getters_raise_on_an_empty_200(monkeypatch, name):
    _serve(monkeypatch, 200, "", "text/html")
    with pytest.raises(AssetFetchError, match="empty body"):
        _getter(name)()


@pytest.mark.parametrize("name", _JSON + _TEXT)
def test_other_getters_raise_on_a_connection_failure(monkeypatch, name):
    _route(monkeypatch, lambda url: requests.ReadTimeout("read timed out"))
    with pytest.raises(AssetFetchError, match="fetch failed after retries: ReadTimeout") as ei:
        _getter(name)()
    assert isinstance(ei.value.__cause__, requests.ReadTimeout)


@pytest.mark.parametrize("name", _JSON)
def test_other_json_getters_raise_on_a_non_json_2xx(monkeypatch, name):
    _serve(monkeypatch, 200, "<html>Access Denied</html>", "text/html")
    with pytest.raises(AssetFetchError, match="non-JSON body") as ei:
        _getter(name)()
    assert ei.value.__context__ is None


@pytest.mark.parametrize("name", ["statcast", "torvik"])
def test_text_getters_raise_on_a_json_labelled_body_that_will_not_decode(monkeypatch, name):
    # The decode failure used to fall through to the text branch, which parsed to an empty frame.
    _serve(monkeypatch, 200, "<html>Service Unavailable</html>", "application/json")
    with pytest.raises(AssetFetchError, match="non-JSON body") as ei:
        _getter(name)()
    assert ei.value.__context__ is None


@pytest.mark.parametrize("name", ["statcast", "torvik"])
def test_text_getters_keep_csv_text_and_json(monkeypatch, name):
    _serve(monkeypatch, 200, "team,conf\nDuke,ACC\n", "text/csv")
    assert _getter(name)() == "team,conf\nDuke,ACC\n"
    _serve(monkeypatch, 200, '{"data": [1]}', "application/json; charset=utf-8")
    assert _getter(name)() == {"data": [1]}


# --------------------------------------------------------------------------------------
# on3's Next.js data route: a 404 first means "buildId rotated", then means "absent"
# --------------------------------------------------------------------------------------

_ON3 = "https://www.on3.com/rivals/rankings/player/football/2026.json"


def _on3(monkeypatch, page: Callable[[int], Answer], data: Callable[[str], Answer]) -> List[str]:
    from sportsdataverse.cfb import on3_runtime

    monkeypatch.setattr(on3_runtime, "_build_id", None)
    pages = iter(range(100))

    def answer(url: str) -> Answer:
        return page(next(pages)) if "/db/rankings/" in url else data(url)

    return _route(monkeypatch, answer)


def _page(build_id: str) -> Answer:
    return 200, f'<script id="__NEXT_DATA__">{{"buildId":"{build_id}"}}</script>', "text/html"


def test_on3_refreshes_a_rotated_build_id_then_reads(monkeypatch):
    from sportsdataverse.cfb import on3_runtime

    _on3(
        monkeypatch,
        lambda n: _page("old" if n == 0 else "new"),
        lambda url: (200, '{"pageProps": {"ok": 1}}', "application/json") if "/new/" in url else (404, "", "text/html"),
    )
    assert on3_runtime._scrape_get(_ON3, num_retries=0) == {"pageProps": {"ok": 1}}


def test_on3_second_404_after_a_refresh_is_no_data(monkeypatch):
    from sportsdataverse.cfb import on3_runtime

    calls = _on3(monkeypatch, lambda n: _page("old" if n == 0 else "new"), lambda url: (404, "", "text/html"))
    with pytest.raises(NoDataError):
        on3_runtime._scrape_get(_ON3, num_retries=0)
    assert sum("/_next/data/" in c for c in calls) == 2


def test_on3_404_with_an_unchanged_build_id_is_no_data(monkeypatch):
    from sportsdataverse.cfb import on3_runtime

    calls = _on3(monkeypatch, lambda n: _page("same"), lambda url: (404, "", "text/html"))
    with pytest.raises(NoDataError):
        on3_runtime._scrape_get(_ON3, num_retries=0)
    assert sum("/_next/data/" in c for c in calls) == 1


def test_on3_challenge_page_without_a_build_id_is_a_failed_fetch(monkeypatch):
    from sportsdataverse.cfb import on3_runtime

    _on3(monkeypatch, lambda n: (200, "<html>Just a moment...</html>", "text/html"), lambda url: (500, "", "text/html"))
    with pytest.raises(AssetFetchError, match="no Next.js buildId"):
        on3_runtime._scrape_get(_ON3, num_retries=0)


def test_on3_page_failure_is_a_failed_fetch(monkeypatch):
    from sportsdataverse.cfb import on3_runtime

    _on3(monkeypatch, lambda n: (403, "<html>Forbidden</html>", "text/html"), lambda url: (500, "", "text/html"))
    with pytest.raises(AssetFetchError, match="HTTP 403"):
        on3_runtime._scrape_get(_ON3, num_retries=0)


# --------------------------------------------------------------------------------------
# (status, text) transports: 247Sports (curl_cffi) and the LEGACY PFF premium runtime
# --------------------------------------------------------------------------------------


def _tuple_transport(status: int, text: str) -> Callable[..., Tuple[int, str]]:
    return lambda *a, **k: (status, text)


def _tuple_calls(t: Callable[..., Any]) -> List[Callable[[], Any]]:
    from sportsdataverse.cfb import sports247_runtime, sports247_site_pages_runtime
    from sportsdataverse.nfl import pff_runtime

    return [
        lambda: sports247_runtime._get("https://ipa.247sports.com/rdb/v1/x/", transport=t, auth=False),
        lambda: sports247_site_pages_runtime._get("https://247sports.com/Institution/1.json", transport=t),
        lambda: pff_runtime._get("https://premium.pff.com/api/v1/x", {}, cookies={"_premium_key": "PK"}, transport=t),
    ]


@pytest.mark.parametrize(
    ("status", "text", "err"),
    [
        (404, "", NoDataError),
        (400, '{"message": "bad"}', ValueError),
        (422, "", ValueError),
        (403, "Forbidden", AssetFetchError),
        (500, "{}", AssetFetchError),
        (200, "<html>", AssetFetchError),
        (200, "", AssetFetchError),
    ],
)
def test_tuple_transport_getters(status, text, err):
    for call in _tuple_calls(_tuple_transport(status, text)):
        with pytest.raises(err):
            call()


def test_tuple_transport_failure_is_a_failed_fetch():
    def down(*a: Any, **k: Any) -> Tuple[int, str]:
        raise TimeoutError("curl: (28) Operation timed out")

    for call in _tuple_calls(down):
        with pytest.raises(AssetFetchError, match="fetch failed after retries: TimeoutError"):
            call()


def test_tuple_transport_getters_keep_json_and_no_content():
    for call in _tuple_calls(_tuple_transport(200, '{"Key": 1}')):
        assert call() == {"Key": 1}
    for call in _tuple_calls(_tuple_transport(204, "")):
        assert call() == {}


def test_247_refused_after_a_failed_remint_is_a_failed_fetch(monkeypatch):
    from sportsdataverse.cfb import sports247_runtime as rt

    monkeypatch.setattr(rt, "_jwt", "expired")
    monkeypatch.setattr(rt, "_mint_guest_jwt", lambda *a, **k: None)
    with pytest.raises(AssetFetchError, match="HTTP 401"):
        rt._get("https://ipa.247sports.com/rdb/v1/x/", transport=_tuple_transport(401, '{"message": "expired"}'))


def test_the_two_errors_stay_distinct():
    assert not issubclass(NoDataError, AssetFetchError)
    assert not issubclass(AssetFetchError, NoDataError)


# --------------------------------------------------------------------------------------
# every ``*_runtime.py`` getter, DISCOVERED (A-M5): a new runtime is enrolled by construction
# --------------------------------------------------------------------------------------

_PKG = Path(__file__).resolve().parents[2] / "sportsdataverse"
# ``*_runtime.py`` modules that define no ``_get``: main's per-competition factories and id crosswalks (#862), and
# the Retrosheet file reader, whose fetch tests/mlb/test_mlb_retrosheet.py runs through ``_CASES``.
# test_non_getter_runtimes_have_no_getter fails the day one of them grows a ``_get``.
_NOT_GETTERS = {
    "atrium_competitions_runtime",
    "fiba_competitions_runtime",
    "genius_competitions_runtime",
    "ha_crosswalk_runtime",
    "khl_crosswalk_runtime",
    "mlb_retrosheet_runtime",
}
_ALL_RUNTIMES = sorted(
    p.relative_to(_PKG.parent).with_suffix("").as_posix().replace("/", ".") for p in _PKG.rglob("*_runtime.py")
)
_RUNTIMES = [m for m in _ALL_RUNTIMES if m.rsplit(".", 1)[1] not in _NOT_GETTERS]
_JSON_CT = "application/json"
_CASES = {  # case -> (status, body, content type, the vocabulary's answer)
    "400": (400, '{"message": "bad request"}', _JSON_CT, ValueError),
    "404": (404, "", "text/html", NoDataError),
    "403": (403, "<html>Forbidden</html>", "text/html", AssetFetchError),
    "429": (429, '{"error": "rate limited"}', _JSON_CT, AssetFetchError),
    "503": (503, '{"message": "Service Unavailable"}', _JSON_CT, AssetFetchError),
    "204": (204, "", _JSON_CT, "nothing"),
    "empty_200": (200, "", _JSON_CT, AssetFetchError),
    "html_200": (200, "<html>Just a moment...</html>", "text/html", AssetFetchError),
    "scalar_200": (200, "42", _JSON_CT, AssetFetchError),
}
# Only the arguments a getter cannot run without; everything else is called as ``_get(url)``.
_URL = {
    "nba_stats_runtime": "https://stats.nba.com/stats/x",
    "wnba_stats_runtime": "https://stats.wnba.com/stats/x",
    "nbagl_stats_runtime": "https://stats.nba.com/stats/x",
    # Route-checked getters (main 10-17/10-18 families): each refuses a path its family does not wrap with
    # ValueError before any fetch, so it is called with one route (the endpoint YAML's path filled from its
    # ``example_args``) that reaches the transport.
    "aba_runtime": "https://www.aba-liga.com/match/6/2026/Overview",
    "acb_runtime": "https://api2.acb.com/api/matchdata/MatchHeader/match-header",
    "atrium_runtime": "https://embed-api.eui.connect.sportradar.com/v1/embed/14/fixtures",
    "bleague_runtime": "https://b-league.s3.amazonaws.com/web_json/contexts/504734",
    "bnxt_runtime": "https://bnxt.sportpress.info/api/v1/server-config",
    "cba_runtime": "https://data-server.cbaleague.com/api/com-code-tables/getSeason",
    "cebl_runtime": "https://api.data.cebl.ca/seasons/",
    "cibacopa_runtime": "https://cibacopa.mx/api/public/games",
    "plk_runtime": "https://plk.pl/api/webpage/game/200474",
    "hunbasket_runtime": "https://hunbasket.hu/menetrend/2026",
    "proa_runtime": "https://live.2basketballbundesliga.de/init/1",
    "lnp_runtime": "https://www.legapallacanestro.com/giocatore/wp/A53578",
    "laliganacional_runtime": "https://www.laliganacional.com.ar/laliga",
    "easl_runtime": "https://easl.joshricha.com/api/v1/health",
    "feb_runtime": "https://intrafeb.feb.es/LiveStats.API/api/v1/TeamStats/2535725",
    "fiba_runtime": "https://www.fiba.basketball/en/games/100720",
    "genius_runtime": "https://fibalivestats.dcd.shared.geniussports.com/data/2902690/data.json",
    "ha_runtime": "https://hockeyallsvenskan.se/pages/matcher",
    "ibba_runtime": "https://basket.co.il/ws/ws.asmx/Configuration",
    "ibba_segev_runtime": "https://stats.segevstats.com/realtimestat_heb/api/",
    # a Kalshi URL, so the matrix runs through the second-host failover (both hosts answer the same case)
    "kalshi_runtime": "https://api.elections.kalshi.com/trade-api/v2/exchange/status",
    "kbl_runtime": "https://api.kbl.or.kr/season/list",
    "kls_runtime": "https://kss-live.com/2026-2-10/box.php",
    "kzs_runtime": "https://api.kzs.si/api/v1/public/seasons/",
    "lkl_runtime": "https://lkl.lt/api/livestream/boxscore/11446",
    "nbl_rosetta_runtime": "https://prod.rosetta.nbl.com.au/get/nbl/seasons",
    "pll_runtime": "https://stats.premierlacrosseleague.com/api/v4/standings",
    "pleague_preciser_runtime": "https://api.preciser.io/v1/chart-data/id/e6f98675-3e5b-11ed-949e-5d17350689cf",
    "pleague_runtime": "https://pleagueofficial.com/schedule/2025",
    "tbf_runtime": "https://miniappapi.tbf.org.tr/webapi-service/api/Season/get-seasons",
    "tpbl_runtime": "https://api.tpbl.basketball/api/seasons",
    "vhl_runtime": "https://www.vhlru.ru/en/calendar/2026/0/",
    "vtb_infobasket_runtime": "https://org.infobasket.su/Comp/GetSeasonsForTag",
    "vtb_league_runtime": "https://api.vtb-league.com/v2/leagues",
    "wjbl_runtime": "https://api.wjbl.01core.app/api/leagues",
    # the leagues' own feeds
    "nascar_runtime": "https://cf.nascar.com/cacher/2026/race_list_basic.json",
    "indycar_runtime": "https://www.indycar.com/api/results/GetSessions",
    "motogp_runtime": "https://api.motogp.pulselive.com/motogp/v1/results/seasons",
    "ufc_runtime": "https://d29dxerjsp82wz.cloudfront.net/api/v3/event/live/1300.json",
    "boxerbook_runtime": "https://boxerbook.com/v1/schedule",
    "open_boxing_runtime": "https://openboxing.org/api/champions.json",
    "world_rugby_runtime": "https://api.wr-rims-prod.pulselive.com/rugby/v3/match",
    "nrl_runtime": "https://www.nrl.com/draw/data",
    "champion_data_runtime": "https://mc.championdata.com/data/competitions.json",
    "afl_runtime": "https://aflapi.afl.com.au/afl/v2/competitions",
    "squiggle_runtime": "https://api.squiggle.com.au/",
    "fivb_runtime": "https://www.fivb.org/vis2009/XmlRequest.asmx",
    "ncaa_gql_runtime": "https://sdataprod.ncaa.com/",
    "lpga_runtime": "https://www.lpga.com/-/tournaments/list",
    "dpworld_runtime": "https://www.europeantour.com/dpworld-tour/schedule",
    "wta_runtime": "https://api.wtatennis.com/tennis/players/ranked",
    "unrivaled_runtime": "https://www.unrivaled.basketball/schedule",
    "wpbl_runtime": "https://stats.womensprobaseballleague.com/v1/seasons",
    "nfl_ngs_trends_runtime": "https://api.nfl.com/ngs-trends/trends/coaches",
    "nll_runtime": "https://nllstatsapp.aordev.com/",
    "wagr_runtime": "https://worldgolfranking2021api.wagr.com/api/wagr/getCountries",
    "let_runtime": "https://api.euro.ocs-software.com/let/cache/let/2026/tmticx",
    "cricsheet_runtime": "https://cricsheet.org/register/people.csv",
    "openf1_runtime": "https://api.openf1.org/v1/sessions",
    "sumo_runtime": "https://www.sumo-api.com/api/rikishis",
    "ufa_runtime": "https://www.backend.ufastats.com/api/v1/teams",
    "mfl_runtime": "https://api.myfantasyleague.com/2026/export",
    "fleaflicker_runtime": "https://www.fleaflicker.com/api/FetchLeagueStandings",
    "lovb_runtime": "https://www.lovb.com/2027/schedule",
    "mlv_runtime": "https://mlvb.com/api/schedules",
    "ausl_runtime": "https://theausl.com/2026/standings",
    "world_aquatics_runtime": "https://api.worldaquatics.com/fina/athletes",
}
_KWARGS: Dict[str, Callable[[], Dict[str, Any]]] = {
    "kenpom_runtime": lambda: {"session": requests.Session()},  # a session skips the subscription login
    "nfl_api_runtime": lambda: {"headers": {}},  # no token mint
    "nfl_ngs_trends_runtime": lambda: {"headers": {}},
    "nflpro_runtime": lambda: {"headers": {}},
    "pff_runtime": lambda: {"cookies": {"_premium_key": "PK"}},
    "pff_api_runtime": lambda: {"api_key": "k"},
    "sports247_runtime": lambda: {"auth": False},  # no guest-JWT mint
    # the route's required query parameters (each getter refuses the call without them before any fetch)
    "acb_runtime": lambda: {"params": {"matchId": 105401}},
    "fiba_runtime": lambda: {"params": {"comp": 208182}},
    "ibba_runtime": lambda: {"params": {"cYear": 2026}},
    "ibba_segev_runtime": lambda: {"params": {"method": "getGameInfo", "game_id": 1}},
    # a GraphQL getter: the wrapper's flat body names its operation (pgatour_schedule's example)
    "pgatour_runtime": lambda: {"json": {"operation": "schedule", "tourCode": "R", "year": "2026"}},
    "ncaa_gql_runtime": lambda: {"params": {"operation": "game", "contest_id": 6645228}},
}
_HTML_IS_DATA = {"kenpom_runtime"}  # its pages are the payload
_KNOWN: Dict[Tuple[str, str], str] = {}  # task 4.1b closed nflpro (A-M4) and pff_api's 204 (A-L69)


# Main's families merged 10-17 (#826 European hockey, #859/#862 international basketball) diverged from the
# vocabulary here (EX-SYNC-a/b/d); task 4.1b closed them all. Kept, empty, for the next divergence:
# ``{(runtime, case): (what the case fails with, why)}``, strict, so a row fails the day it is fixed.
_SYNC_1018: Dict[Tuple[str, str], Tuple[Any, str]] = {}


def _seed_feb(mod: Any, monkeypatch: Any) -> None:
    monkeypatch.setitem(mod._tok, "value", "seeded.bearer.token")
    monkeypatch.setitem(mod._tok, "exp", time.time() + 3600)


def _seed_khl(mod: Any, monkeypatch: Any) -> None:
    monkeypatch.setitem(mod._sessions, "https://example.test", [mod._new_http(), "seeded-sessid"])


def _seed_scb(mod: Any, monkeypatch: Any) -> None:
    monkeypatch.setattr(mod, "_secrets", {"key": "seeded-key", "secret": "seeded-secret"})


def _seed_lkl(mod: Any, monkeypatch: Any) -> None:
    monkeypatch.setitem(mod._GAMES, 11446, {"game_status": "seeded"})  # the finished-game check is cached


def _seed_vhl(mod: Any, monkeypatch: Any) -> None:
    monkeypatch.setattr(mod, "vhl_tn", lambda season, stage="regular": 1374)  # the calendar-index lookup


class _Pointer:
    status_code, text, headers, url = 200, "1", {}, ""


def _seed_bleague(mod: Any, monkeypatch: Any) -> None:
    real = mod._fetch
    monkeypatch.setattr(
        mod, "_fetch", lambda url, params=None: _Pointer() if url.endswith("/latestid") else real(url, params)
    )


def _seed_pgatour(mod: Any, monkeypatch: Any) -> None:  # an env key skips reading the site's key
    monkeypatch.setenv(mod.KEY_ENV, "seeded-key")


def _seed_fiba(mod: Any, monkeypatch: Any) -> None:  # the game page URL is built from two GDAP lookups
    monkeypatch.setattr(
        mod, "_page_url", lambda game_id, comp: f"{mod.SITE_URL}/en/history/x/{comp}/games/{game_id}-A-B"
    )


# R4.1b-d-1: a runtime whose first request is a bootstrap or lookup (a token, session or key page, a snapshot
# pointer, a finished-game check, a calendar index) is seeded, so every case reaches its DATA request; on the 204
# row the bootstrap URL must then never be served. A bootstrap's or lookup's own 204 is an unknown answer
# (AssetFetchError), pinned in each family's tests.
_SEED: Dict[str, Tuple[Callable[[Any, Any], None], str]] = {
    "feb_runtime": (_seed_feb, "https://baloncestoenvivo.feb.es/"),
    "khl_runtime": (_seed_khl, "https://example.test/"),
    "scb_runtime": (_seed_scb, "https://www.easycredit-bbl.de/"),
    "lkl_runtime": (_seed_lkl, "https://lkl.lt/rungtynes/11446"),
    "vhl_runtime": (_seed_vhl, "https://www.vhlru.ru/en/calendar/"),
    "fiba_runtime": (_seed_fiba, "https://digital-api.fiba.basketball/hapi/getGdapCompetitionById"),
    "pgatour_runtime": (_seed_pgatour, "https://www.pgatour.com/"),
    "bleague_runtime": (_seed_bleague, "https://b-league.s3.amazonaws.com/web_json/v2_genius_contexts/504734/latestid"),
}


def _raises(stem: str, case: str) -> Any:
    """What an open case fails with today: a getter that returns where it should raise fails
    ``pytest.raises`` (DID NOT RAISE)."""
    return pytest.fail.Exception


def _matrix_params() -> List[Any]:
    out = []
    for mod in _RUNTIMES:
        stem = mod.rsplit(".", 1)[1]
        for case in _CASES:
            marks = (
                [pytest.mark.xfail(strict=True, raises=_raises(stem, case), reason=_KNOWN[stem, case])]
                if (stem, case) in _KNOWN
                else [
                    pytest.mark.xfail(strict=True, raises=_SYNC_1018[stem, case][0], reason=_SYNC_1018[stem, case][1])
                ]
                if (stem, case) in _SYNC_1018
                else []
            )
            out.append(pytest.param(mod, case, id=f"{stem}-{case}", marks=marks))
    return out


def _answer_every_transport(monkeypatch, status: int, body: str, ctype: str) -> Tuple[List[str], List[str]]:
    """Serve one answer to requests AND curl_cffi; refuse and record every other way out.

    Below the two patched entry points, DNS, Python sockets and libcurl's ``Curl.perform`` (curl_cffi
    bypasses Python sockets) all raise and are recorded, so a getter that finds another path to the
    network fails the case even when its ``OSError`` would have surfaced as the expected
    ``AssetFetchError``. Returns ``(urls served, attempts blocked)``.
    """
    import socket

    import sportsdataverse.cache as _cache

    calls: List[str] = []

    def request(self, method, url, *args, **kwargs):
        calls.append(url)
        resp = requests.Response()
        resp.status_code = status
        resp._content = body.encode("utf-8")
        resp.encoding = "utf-8"
        resp.headers["Content-Type"] = ctype
        resp.url = url
        return resp

    blocked: List[str] = []

    def no_network(*a, **k):
        blocked.append(repr(a[:2])[:120])
        raise OSError("network blocked in the vocabulary matrix")

    monkeypatch.setattr(requests.Session, "request", request)
    try:  # the stats.nba.com / 247Sports transports; absent, those getters raise ImportError loudly
        from curl_cffi import requests as curl

        from curl_cffi.curl import Curl

        monkeypatch.setattr(curl.Session, "request", request)
        monkeypatch.setattr(Curl, "perform", no_network)
    except ImportError:
        pass
    for name in ("getaddrinfo", "gethostbyname", "create_connection"):
        monkeypatch.setattr(socket, name, no_network)
    monkeypatch.setattr(socket.socket, "connect", no_network)
    monkeypatch.setattr(socket.socket, "connect_ex", no_network)
    monkeypatch.setattr(_cache, "get_cache_mode", lambda: "off")
    monkeypatch.setattr("time.sleep", lambda *a, **k: None)
    monkeypatch.setenv("SDV_PY_NBA_STATS_RETRIES", "0")
    return calls, blocked


def test_every_getter_module_is_a_discovered_runtime():
    """Every ``getter_module:`` an endpoint YAML names is enrolled in the matrix below."""
    import yaml

    named = set()
    for y in (_PKG.parent / "tools/codegen/endpoints").glob("*.yaml"):
        doc = yaml.safe_load(y.read_text(encoding="utf-8")) or {}
        if isinstance(doc, dict) and doc.get("getter_module"):
            named.add(doc["getter_module"])
    assert named and named <= set(_RUNTIMES), sorted(named - set(_RUNTIMES))


def test_non_getter_runtimes_have_no_getter():
    import importlib

    skipped = [m for m in _ALL_RUNTIMES if m.rsplit(".", 1)[1] in _NOT_GETTERS]
    assert len(skipped) == len(_NOT_GETTERS)
    assert [m for m in skipped if hasattr(importlib.import_module(m), "_get")] == []


@pytest.mark.parametrize(("mod", "case"), _matrix_params())
def test_discovered_runtime_speaks_the_vocabulary(monkeypatch, mod, case):
    import importlib
    import inspect
    import warnings

    from sportsdataverse.errors import EmptyResponseWarning

    stem = mod.rsplit(".", 1)[1]
    status, body, ctype, want = _CASES[case]
    calls, blocked = _answer_every_transport(monkeypatch, status, body, ctype)
    module = importlib.import_module(mod)
    if stem in _SEED:
        _SEED[stem][0](module, monkeypatch)
    get = module._get
    kwargs = _KWARGS.get(stem, dict)()
    sig = inspect.signature(get).parameters
    if "num_retries" in sig or any(p.kind is p.VAR_KEYWORD for p in sig.values()):
        kwargs["num_retries"] = 0
    url = _URL.get(stem, "https://example.test/x")

    def call() -> Any:
        try:
            return get(url, **kwargs)
        except TypeError as exc:
            # ``num_retries`` only speeds the matrix up; the contract is the vocabulary. A getter whose
            # ``**kwargs`` guard refuses every keyword (aba, acb, cba, ... vhl) raises TypeError naming it
            # before any fetch, so it is called without it.
            if "num_retries" not in kwargs or "num_retries" not in str(exc):
                raise
            return get(url, **{k: v for k, v in kwargs.items() if k != "num_retries"})

    with warnings.catch_warnings():
        # nba_stats warns on a 204; tests/nba/test_nba_stats_runtime.py asserts that warning.
        warnings.filterwarnings("ignore", category=EmptyResponseWarning)
        if stem in _HTML_IS_DATA and case in ("html_200", "scalar_200"):
            assert call() == body
        elif want == "nothing":
            assert call() in ({}, [], "")
        else:
            with pytest.raises(want):
                call()
    assert calls, f"{mod}._get never reached the transport"
    if stem in _SEED and case == "204":
        assert _SEED[stem][1] not in calls, f"{mod}: the seeded bootstrap was fetched: {calls}"
    assert blocked == [], f"{mod}._get tried the network below the patched transports: {blocked}"


def test_a_runtime_with_a_green_vocabulary_matrix_documents_its_raises():
    """A-L13: a getter whose every matrix row passes raises the vocabulary, so its generated
    wrappers must say so (``generate._VOCAB_GETTERS`` adds the ``Raises:`` lines)."""
    from tools.codegen import generate

    known = {stem for stem, _case in (*_KNOWN, *_SYNC_1018)}
    green = {mod for mod in _RUNTIMES if mod.rsplit(".", 1)[1] not in known}
    assert sorted(green - generate._VOCAB_GETTERS) == []


def test_the_stats_wrappers_name_the_missing_curl_cffi_import_error():
    """R901-7: the stats.nba.com / stats.wnba.com runtime raises ImportError without curl_cffi; every
    generated wrapper on it says so, once (drafthistory's YAML ``raises:`` already names it)."""
    import inspect

    from sportsdataverse.nba import nba_stats
    from sportsdataverse.nbagl import nbagl_stats
    from sportsdataverse.wnba import wnba_stats

    for mod, prefix in ((nba_stats, "nba_stats_"), (wnba_stats, "wnba_stats_"), (nbagl_stats, "nbagl_stats_")):
        fns = [f for n, f in inspect.getmembers(mod, inspect.isfunction) if n.startswith(prefix)]
        assert fns
        for fn in fns:
            raises = (fn.__doc__ or "").split("Raises:")[1].split("Example:")[0]
            assert raises.count("ImportError:") == 1, fn.__name__


def test_statcast_preserves_schedule_json_and_leaderboard_csv(monkeypatch):
    import json

    from sportsdataverse.mlb import mlb_statcast_runtime as rt

    folder = FIX.parent / "mlb_statcast"
    schedule = (folder / "schedule.json").read_text(encoding="utf-8")
    _serve(monkeypatch, 200, schedule)
    assert rt._get("https://baseballsavant.mlb.com/schedule") == json.loads(schedule)
    csv = (folder / "leaderboard_xstats.csv").read_text(encoding="utf-8")
    _serve(monkeypatch, 200, csv, "text/csv")
    assert rt._get("https://baseballsavant.mlb.com/leaderboard/expected_statistics") == csv

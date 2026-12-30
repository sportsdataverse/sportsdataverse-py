import sys
import warnings
from pathlib import Path

import numpy as np
import pytest

from sportsdataverse.errors import AssetFetchError, EmptyResponseWarning, NoDataError
from sportsdataverse.nba.nba_stats_runtime import _get, stats_headers
from sportsdataverse.wnba.wnba_stats_runtime import _get as wnba_get

# Real stats.nba.com error bodies; provenance in the README beside them.
FIX = Path(__file__).resolve().parents[1] / "fixtures" / "runtime_errors"
GETTERS = pytest.mark.parametrize("get", [_get, wnba_get], ids=["nba", "wnba"])


@pytest.fixture(autouse=True)
def _single_shot(monkeypatch):
    """One attempt unless a test opts in, and no real backoff sleeps."""
    monkeypatch.delenv("SDV_PY_NBA_STATS_RETRIES", raising=False)
    monkeypatch.setenv("SDV_PY_NBA_STATS_BACKOFF", "0")


def _answers(*responses):
    """Transport yielding *responses* in order (a (status, text) tuple or an exception), repeating the last."""
    calls = {"n": 0}

    def transport(url, params, headers, proxy_url):
        calls["n"] += 1
        item = responses[min(calls["n"], len(responses)) - 1]
        if isinstance(item, BaseException):
            raise item
        return item

    return transport, calls


def test_stats_headers_token_and_host():
    h = stats_headers("stats.nba.com")
    assert h["x-nba-stats-token"] == "true" and h["Host"] == "stats.nba.com"
    assert "nba.com" in h["Referer"]
    # curl_cffi's impersonation supplies a User-Agent that matches its client hints.
    assert "User-Agent" not in h


def test_get_builds_url_strips_none_and_pads_gameid():
    captured = {}

    def transport(url, params, headers, proxy_url):
        captured["url"] = url
        captured["params"] = params
        return 200, '{"resultSets": [{"name": "X", "headers": ["A"], "rowSet": [[1]]}]}'

    out = _get(
        "leaguedashplayerstats",
        {"LeagueID": "00", "Empty": None, "GameID": "61"},
        transport=transport,
    )
    assert captured["url"] == "https://stats.nba.com/stats/leaguedashplayerstats"
    assert "Empty" not in captured["params"]
    assert captured["params"]["GameID"] == "0000000061"
    assert out["resultSets"][0]["name"] == "X"


_GAME_IDS = [22400001.0, 22400001, "0022400001", "22400001", np.float64(22400001), np.int64(22400001)]


@GETTERS
@pytest.mark.parametrize("game_id", _GAME_IDS, ids=["float", "int", "text", "short", "np_float", "np_int"])
def test_float_game_id_is_sent_as_integer_text(get, game_id):
    """A-L68 / B-L92: ``str(22400001.0).zfill(10)`` sent "22400001.0", which stats.nba.com answers with HTTP 400."""
    sent = []

    def transport(url, params, headers, proxy_url):
        sent.append(params["GameID"])
        return 200, '{"resultSets": []}'

    get("playbyplayv3", {"GameID": game_id}, transport=transport)
    assert sent == ["0022400001"]


def test_malformed_timeout_names_the_variable(monkeypatch):
    """A-L68, the third variable: the timeout is parsed in the curl transport, before any request."""
    pytest.importorskip("curl_cffi")
    from sportsdataverse.nba.nba_stats_runtime import _curl_transport

    monkeypatch.setenv("SDV_PY_NBA_STATS_TIMEOUT", "three")
    with pytest.raises(ValueError, match="SDV_PY_NBA_STATS_TIMEOUT='three'"):
        _curl_transport("https://stats.nba.com/stats/x", {}, {}, None)


@pytest.mark.parametrize("name", ["SDV_PY_NBA_STATS_RETRIES", "SDV_PY_NBA_STATS_BACKOFF"])
def test_malformed_env_value_names_the_variable(name, monkeypatch):
    """A-L68: ``int("three")`` raised a bare ValueError that named neither the variable nor its value."""
    monkeypatch.setenv(name, "three")
    with pytest.raises(ValueError, match=f"{name}='three'"):
        _get("x", {}, transport=lambda *a: (200, '{"resultSets": []}'))


# --- the error vocabulary: every answer, both runtimes ---


@GETTERS
def test_200_json_is_returned_without_a_warning(get, recwarn):
    assert get("x", {}, transport=lambda *a: (200, '{"resultSets": []}')) == {"resultSets": []}
    assert not [w for w in recwarn if issubclass(w.category, EmptyResponseWarning)]


@GETTERS
@pytest.mark.parametrize("status", [204, 205])
def test_no_content_is_empty_and_warns(get, status):
    with pytest.warns(EmptyResponseWarning, match=f"HTTP {status} with an empty body"):
        assert get("x", {}, transport=lambda *a: (status, "")) == {}


@GETTERS
def test_a_bare_empty_object_is_empty_and_warns(get):
    with pytest.warns(EmptyResponseWarning, match="HTTP 200 with an empty object"):
        assert get("x", {}, transport=lambda *a: (200, "{}")) == {}


@GETTERS
def test_404_is_no_data(get):
    body = (FIX / "nba_stats_404_unknown_endpoint.html").read_text(encoding="utf-8")
    with pytest.raises(NoDataError, match=r"/stats/notarealendpoint answered HTTP 404"):
        get("notarealendpoint", {"LeagueID": "00"}, transport=lambda *a: (404, body))


@GETTERS
@pytest.mark.parametrize("status", [400, 422])
def test_400_and_422_are_value_errors(get, status):
    body = (FIX / "nba_stats_400_bad_measuretype.json").read_text(encoding="utf-8")
    with pytest.raises(ValueError, match=rf"rejected the request: HTTP {status}: .*Parameter must be valid") as ei:
        get("leaguedashplayerstats", {"MeasureType": "Bogus"}, transport=lambda *a: (status, body))
    assert not isinstance(ei.value, AssetFetchError)


@GETTERS
@pytest.mark.parametrize("status", [401, 403, 429, 500, 502, 503])
def test_a_failed_status_is_asset_fetch_error(get, status):
    with pytest.raises(AssetFetchError, match=rf"/stats/x answered HTTP {status}: <html>Access Denied") as ei:
        get("x", {"Season": "2024-25"}, transport=lambda *a: (status, "<html>Access Denied</html>"))
    assert "Season" not in str(ei.value)  # host + path only, never the query string


@GETTERS
def test_the_missing_season_empty_500_is_asset_fetch_error(get):
    # stats.nba.com answers a request without a required Season with an EMPTY 500
    # (captured: 0 bytes, see the README). A failed fetch, never {} plus a warning.
    host = "stats.wnba.com" if get is wnba_get else "stats.nba.com"
    with warnings.catch_warnings():
        warnings.simplefilter("error", EmptyResponseWarning)
        with pytest.raises(AssetFetchError, match=rf"{host}/stats/leaguedashplayerstats answered HTTP 500"):
            get("leaguedashplayerstats", {"LeagueID": "00"}, transport=lambda *a: (500, ""))


def test_a_wrapper_raises_instead_of_parsing_a_failed_fetch_to_an_empty_frame():
    from sportsdataverse.nba.nba_stats import nba_stats_leaguedashplayerstats

    with pytest.raises(AssetFetchError, match="leaguedashplayerstats answered HTTP 500"):
        nba_stats_leaguedashplayerstats(season="2024-25", transport=lambda *a: (500, ""))


@GETTERS
@pytest.mark.parametrize(
    ("body", "why"), [("   ", "with an empty body"), ("<html>blocked</html>", "with a non-JSON body")]
)
def test_an_unusable_200_is_asset_fetch_error(get, body, why):
    with pytest.raises(AssetFetchError, match=f"answered HTTP 200 {why}") as ei:
        get("x", {}, transport=lambda *a: (200, body))
    assert ei.value.__context__ is None  # the JSONDecodeError (whole body) is never chained


@GETTERS
def test_a_connection_error_is_asset_fetch_error(get):
    transport, _ = _answers(ConnectionResetError("reset by peer"))
    with pytest.raises(AssetFetchError, match="/stats/x: fetch failed after retries: ConnectionResetError") as ei:
        get("x", {}, transport=transport)
    assert isinstance(ei.value.__cause__, ConnectionResetError)


def test_a_curl_cffi_error_is_asset_fetch_error():
    curl_exc = pytest.importorskip("curl_cffi.requests.exceptions")
    transport, _ = _answers(curl_exc.Timeout("curl: (28) Operation timed out"))
    with pytest.raises(AssetFetchError, match="fetch failed after retries: Timeout"):
        _get("x", {}, transport=transport)


def test_a_missing_curl_cffi_is_neither_masked_nor_retried(monkeypatch):
    monkeypatch.setenv("SDV_PY_NBA_STATS_RETRIES", "3")
    transport, calls = _answers(ImportError("Live stats.nba.com calls require curl_cffi"))
    with pytest.raises(ImportError, match="curl_cffi"):
        _get("x", {}, transport=transport)
    assert calls["n"] == 1


# --- host and caller in the EmptyResponseWarning ---


def test_a_full_url_names_its_own_host():
    seen = {}

    def transport(url, params, headers, proxy_url):
        seen.update(headers)
        return 200, "{}"

    # the host= keyword keeps its stats.nba.com default; the URL is stats.wnba.com
    with pytest.warns(EmptyResponseWarning, match="stats.wnba.com answers this way"):
        _get("https://stats.wnba.com/stats/x", {}, transport=transport)
    assert seen["Host"] == "stats.wnba.com"


def test_wnba_warning_names_its_host_and_points_at_the_caller():
    def wrapper():  # stands in for a generated wnba_stats_* wrapper
        return wnba_get("x", {}, transport=lambda *a: (200, "{}"))

    with pytest.warns(EmptyResponseWarning, match="stats.wnba.com answers this way") as rec:
        line = sys._getframe().f_lineno + 1
        wrapper()
    # The warning points at the wrapper's caller, past the WNBA shim's extra frame.
    assert (rec[0].filename, rec[0].lineno) == (__file__, line)


def test_get_passes_full_url_through():
    captured = {}

    def transport(url, params, headers, proxy_url):
        captured["url"] = url
        return 200, '{"resultSets": []}'

    _get("https://stats.nba.com/stats/leaguedashplayerstats", {}, transport=transport)
    assert captured["url"] == "https://stats.nba.com/stats/leaguedashplayerstats"


def test_wnba_runtime_fixes_host():
    captured = {}

    def transport(url, params, headers, proxy_url):
        captured["url"] = url
        captured["host_header"] = headers.get("Host")
        return 200, '{"resultSets": []}'

    wnba_get("leaguedashplayerstats", {}, transport=transport)
    assert captured["url"] == "https://stats.wnba.com/stats/leaguedashplayerstats"
    assert captured["host_header"] == "stats.wnba.com"


# --- retry / timeout tunables (SDV_PY_NBA_STATS_RETRIES / _TIMEOUT / _BACKOFF) ---


def test_get_no_retry_by_default():
    transport, calls = _answers((500, ""))
    with pytest.raises(AssetFetchError):
        _get("gamerotation", {}, transport=transport)
    assert calls["n"] == 1  # single shot, no retry


def test_get_retries_on_empty_then_succeeds(monkeypatch):
    monkeypatch.setenv("SDV_PY_NBA_STATS_RETRIES", "3")
    transport, _ = _answers((200, "{}"), (200, "{}"), (200, '{"resultSets": [1]}'))
    assert _get("gamerotation", {}, transport=transport) == {"resultSets": [1]}  # the 3rd attempt


@pytest.mark.parametrize("failure", [(503, ""), (429, "slow down"), (200, ""), TimeoutError("curl 28")])
def test_get_retries_a_failed_fetch_then_succeeds(monkeypatch, failure):
    monkeypatch.setenv("SDV_PY_NBA_STATS_RETRIES", "2")
    transport, calls = _answers(failure, (200, '{"resultSets": [1]}'))
    assert _get("gamerotation", {}, transport=transport) == {"resultSets": [1]}
    assert calls["n"] == 2


@pytest.mark.parametrize(("status", "exc"), [(404, NoDataError), (400, ValueError), (422, ValueError)])
def test_an_answer_is_never_retried(monkeypatch, status, exc):
    monkeypatch.setenv("SDV_PY_NBA_STATS_RETRIES", "3")
    transport, calls = _answers((status, ""))
    with pytest.raises(exc):
        _get("gamerotation", {}, transport=transport)
    assert calls["n"] == 1


def test_get_exhausted_failure_raises_after_every_attempt(monkeypatch):
    monkeypatch.setenv("SDV_PY_NBA_STATS_RETRIES", "2")
    transport, calls = _answers((500, ""))
    with pytest.raises(AssetFetchError, match="answered HTTP 500"):
        _get("gamerotation", {}, transport=transport)
    assert calls["n"] == 3  # 1 + 2 retries, then gives up


def test_get_exhausted_exception_raises_asset_fetch_error(monkeypatch):
    monkeypatch.setenv("SDV_PY_NBA_STATS_RETRIES", "2")
    transport, calls = _answers(TimeoutError("always hangs"))
    with pytest.raises(AssetFetchError, match="TimeoutError") as ei:
        _get("gamerotation", {}, transport=transport)
    assert isinstance(ei.value.__cause__, TimeoutError)
    assert calls["n"] == 3


def test_get_exhausted_empty_returns_blank(monkeypatch):
    monkeypatch.setenv("SDV_PY_NBA_STATS_RETRIES", "2")
    transport, calls = _answers((200, "{}"))
    with pytest.warns(EmptyResponseWarning):
        assert _get("gamerotation", {}, transport=transport) == {}
    assert calls["n"] == 3  # 1 + 2 retries, then gives up


@GETTERS
def test_proxy_comes_from_the_env_unless_the_call_passes_one(get, monkeypatch):
    """SDV_PY_NBA_STATS_PROXY routes every call (tutorials-refresh sets it); an explicit proxy_url wins, "" opts out."""
    seen = []

    def transport(url, params, headers, proxy_url):
        seen.append(proxy_url)
        return 200, '{"resultSets": []}'

    monkeypatch.setenv("SDV_PY_NBA_STATS_PROXY", "http://u:p@10.0.0.1:8080")
    # Distinct params per call: identical requests are served from the response cache.
    get("leaguedashplayerstats", {"Season": "2023-24"}, transport=transport)
    get("leaguedashplayerstats", {"Season": "2022-23"}, transport=transport, proxy_url="http://u:p@10.0.0.2:8080")
    get("leaguedashplayerstats", {"Season": "2021-22"}, transport=transport, proxy_url="")
    monkeypatch.delenv("SDV_PY_NBA_STATS_PROXY")
    get("leaguedashplayerstats", {"Season": "2020-21"}, transport=transport)
    # "" reaches the transport as "", which _curl_transport treats as no proxy.
    assert seen == ["http://u:p@10.0.0.1:8080", "http://u:p@10.0.0.2:8080", "", None]


@pytest.mark.parametrize("value", [22400001.5, "22400001.5", float("nan"), True, -1, "12345678901", ".0", "   "])
def test_game_id_cannot_round_into_a_different_game(value):
    with pytest.raises(ValueError, match="GameID"):
        _get("playbyplayv3", {"GameID": value}, transport=lambda *args: pytest.fail("invalid ID was sent"))


@GETTERS
def test_blank_game_id_means_every_game(get):
    """NM-1032: the season endpoints default to a blank GameID, which the ID check refused."""
    sent = []

    def transport(url, params, headers, proxy_url):
        sent.append((url, params))
        return 200, '{"resultSets": []}'

    get("shotchartdetail", {"GameID": "", "PlayerID": "2544"}, transport=transport)
    get("https://stats.nba.com/stats/shotchartdetail?GameID=&PlayerID=2544", {}, transport=transport)
    assert sent[0][1]["GameID"] == ""
    assert sent[1][0].endswith("?GameID=&PlayerID=2544")


def test_box_summary_id_round_trip():
    import json

    f = FIX.parent / "crosswalk_basketball_archive/nba_stats/json/boxscoresummaryv2/2026/0022500026.json"
    captured = json.loads(f.read_bytes())
    endpoint = "https://stats.nba.com/stats/boxscoresummaryv2"

    def transport(url, params, headers, proxy_url):
        assert url == endpoint
        assert params == captured["parameters"]
        return 200, f.read_text()

    for game_id in (f.stem, int(f.stem), f"{int(f.stem)}.00"):
        assert _get(endpoint, {"GameID": game_id}, transport=transport) == captured


def test_embedded_game_id_preserves_other_wire_parameters():
    from sportsdataverse.nba.nba_stats_runtime import _stats_request

    url = "https://stats.nba.com/stats/boxscoresummaryv2?A=%2f&GameID=22500026.0&Z="
    assert _stats_request(url, "stats.nba.com", {})[0] == url.replace("22500026.0", "0022500026")
    with pytest.raises(ValueError, match="GameID"):
        _stats_request(url.replace(".0&", ".1&"), "stats.nba.com", {})
    with pytest.raises(ValueError, match="GameID"):
        _stats_request(url, "stats.nba.com", {"GameID": "0022500026"})


def test_empty_ticket_links_are_a_valid_response_not_a_failed_fetch():
    import json

    body = (Path(__file__).parent / "fixtures/cap_scoreboardv2_nba.json").read_text(encoding="utf-8")
    raw = json.loads(body)
    assert next(rs for rs in raw["resultSets"] if rs["name"] == "TicketLinks")["rowSet"] == []
    transport, calls = _answers((200, body))
    assert _get("scoreboardv2", {}, transport=transport) == raw
    assert calls["n"] == 1

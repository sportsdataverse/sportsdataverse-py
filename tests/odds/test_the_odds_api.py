"""Offline tests for the The Odds API wrappers + parsers.

All network is mocked (``the_odds_api.download`` is monkeypatched), so nothing
here hits ``api.the-odds-api.com``. Covers: API-key resolution (arg / env /
missing), the long-format odds flattening, ``return_parsed`` / ``return_as_pandas``
toggles, usage-header capture, historical snapshot unwrapping, and the empty /
malformed payload paths.
"""

from __future__ import annotations

import pandas as pd
import polars as pl
import pytest
import requests

from sportsdataverse.errors import AssetFetchError, NoDataError
from sportsdataverse.odds import the_odds_api as toa
from sportsdataverse.odds import the_odds_api_parsers as toap

_ODDS_EVENT = {
    "id": "e1",
    "sport_key": "americanfootball_nfl",
    "sport_title": "NFL",
    "commence_time": "2024-09-08T17:00:00Z",
    "home_team": "Houston Texans",
    "away_team": "Kansas City Chiefs",
    "bookmakers": [
        {
            "key": "draftkings",
            "title": "DraftKings",
            "last_update": "2024-09-08T16:00:00Z",
            "markets": [
                {
                    "key": "h2h",
                    "last_update": "2024-09-08T16:00:00Z",
                    "outcomes": [
                        {"name": "Houston Texans", "price": 2.23},
                        {"name": "Kansas City Chiefs", "price": 1.45},
                    ],
                },
            ],
        },
    ],
}


class _FakeResp:
    status_code = 200
    text = ""

    def __init__(self, payload, headers=None):
        self._payload = payload
        self.headers = headers or {"x-requests-remaining": "491", "x-requests-used": "9", "x-requests-last": "1"}

    def json(self):
        return self._payload


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    """Default to a known key; reset the usage cache between tests."""
    monkeypatch.setenv("ODDS_API_KEY", "test-key")
    toa._USAGE.update({"requests_remaining": None, "requests_used": None, "last_cost": None})
    yield


def _patch_download(monkeypatch, payload, headers=None, capture=None):
    def fake_download(url, params=None, **kwargs):
        if capture is not None:
            capture["url"] = url
            capture["params"] = params
        return _FakeResp(payload, headers)

    monkeypatch.setattr(toa, "download", fake_download)


def test_key_missing_raises(monkeypatch):
    monkeypatch.delenv("ODDS_API_KEY", raising=False)
    with pytest.raises(ValueError, match="Odds API key"):
        toa.toa_sports()


def test_key_from_arg_overrides_env(monkeypatch):
    cap = {}
    _patch_download(monkeypatch, [], capture=cap)
    toa.toa_sports(api_key="explicit-key", return_parsed=False)
    assert cap["params"]["apiKey"] == "explicit-key"


def test_key_from_env(monkeypatch):
    cap = {}
    _patch_download(monkeypatch, [], capture=cap)
    toa.toa_sports(return_parsed=False)
    assert cap["params"]["apiKey"] == "test-key"


def test_none_params_stripped(monkeypatch):
    cap = {}
    _patch_download(monkeypatch, [_ODDS_EVENT], capture=cap)
    toa.toa_sports_odds(sport="americanfootball_nfl", regions="us", return_parsed=False)
    # bookmakers/eventIds left None -> must not appear on the wire
    assert "bookmakers" not in cap["params"]
    assert "eventIds" not in cap["params"]
    assert cap["params"]["regions"] == "us"


def test_odds_long_format(monkeypatch):
    _patch_download(monkeypatch, [_ODDS_EVENT])
    df = toa.toa_sports_odds(sport="americanfootball_nfl", regions="us")
    assert isinstance(df, pl.DataFrame)
    assert df.height == 2  # one row per outcome
    for col in ("event_id", "bookmaker_key", "market_key", "outcome_name", "outcome_price"):
        assert col in df.columns
    assert sorted(df["outcome_price"].to_list()) == [1.45, 2.23]


def test_return_parsed_false_returns_raw(monkeypatch):
    _patch_download(monkeypatch, [_ODDS_EVENT])
    raw = toa.toa_sports_odds(return_parsed=False)
    assert isinstance(raw, list)
    assert raw[0]["id"] == "e1"


def test_return_as_pandas(monkeypatch):
    _patch_download(monkeypatch, [_ODDS_EVENT])
    df = toa.toa_sports_odds(return_as_pandas=True)
    assert isinstance(df, pd.DataFrame)


def test_usage_headers_captured(monkeypatch):
    _patch_download(monkeypatch, [_ODDS_EVENT])
    toa.toa_sports_odds()
    usage = toa.toa_usage()
    assert usage["requests_remaining"].to_list() == [491]
    assert usage["requests_used"].to_list() == [9]


def test_event_odds_single_object(monkeypatch):
    _patch_download(monkeypatch, _ODDS_EVENT)  # single event dict, not a list
    df = toa.toa_event_odds(sport="americanfootball_nfl", event_id="e1", regions="us")
    assert df.height == 2
    assert df["event_id"].unique().to_list() == ["e1"]


def test_event_markets_parsing(monkeypatch):
    _patch_download(monkeypatch, _ODDS_EVENT)
    df = toa.toa_event_markets(sport="americanfootball_nfl", event_id="e1", regions="us")
    assert df.height == 1  # one bookmaker x one market
    assert df["market_key"].to_list() == ["h2h"]


def test_historical_snapshot_unwrapped_and_stamped(monkeypatch):
    snapshot = {
        "timestamp": "2023-11-29T22:45:00Z",
        "previous_timestamp": "2023-11-29T22:40:00Z",
        "next_timestamp": "2023-11-29T22:50:00Z",
        "data": [_ODDS_EVENT],
    }
    _patch_download(monkeypatch, snapshot)
    df = toa.toa_sports_odds_history(sport="americanfootball_nfl", date="2023-11-29T22:45:00Z", regions="us")
    assert df.height == 2
    assert df["snapshot_timestamp"].unique().to_list() == ["2023-11-29T22:45:00Z"]
    event_id = _ODDS_EVENT["id"]
    sport = _ODDS_EVENT["sport_key"]
    with pytest.raises(AssetFetchError, match="event object"):
        toa.toa_event_odds_history(sport, event_id, return_parsed=False)
    event_snapshot = dict(snapshot, data=_ODDS_EVENT)
    _patch_download(monkeypatch, event_snapshot)
    assert toa.toa_event_odds_history(sport, event_id, return_parsed=False) is event_snapshot
    with pytest.raises(AssetFetchError, match="array of records"):
        toa.toa_sports_odds_history(sport)


def test_parse_empty_payloads():
    assert toap.parse_toa_odds([]).shape == (0, 0)
    assert toap.parse_toa_sports([]).shape == (0, 0)
    assert toap.parse_toa_odds(None).shape == (0, 0)


def test_flatten_odds_keeps_eventless_bookmakers():
    # An event with no bookmakers still yields one bare row (not dropped).
    rows = toap._flatten_odds([{"id": "x", "home_team": "A", "away_team": "B"}])
    assert len(rows) == 1
    assert rows[0]["event_id"] == "x"


def test_bool_str():
    assert toa._bool_str(True) == "true"
    assert toa._bool_str(False) == "false"
    assert toa._bool_str(None) is None


def _serve(monkeypatch, status, body):
    """Answer every request through the real ``download`` with ``status``."""
    import sportsdataverse.cache as _cache

    def get(self, url, params=None, **kwargs):
        resp = requests.Response()
        resp.status_code = status
        resp._content = body.encode()
        resp.url = requests.Request("GET", url, params=params).prepare().url
        resp.headers.update({"x-requests-remaining": "0", "x-requests-used": "500"})
        return resp

    monkeypatch.setattr(_cache, "get_cache_mode", lambda: "off")
    monkeypatch.setattr("sportsdataverse.dl_utils.time.sleep", lambda *a, **k: None)
    monkeypatch.setattr(requests.Session, "get", get)


@pytest.mark.parametrize("status", [401, 429, 503])
def test_non_2xx_is_a_failed_fetch_not_data(monkeypatch, status):
    # 429 and 503 outlive the retries; 401 is not retried. Before, each body came
    # back as if it were the payload.
    _serve(monkeypatch, status, '{"message": "Usage quota has been reached", "error_code": "OUT_OF_USAGE_CREDITS"}')
    with pytest.raises(AssetFetchError, match=f"HTTP {status}: .*OUT_OF_USAGE_CREDITS"):
        toa.toa_sports(return_parsed=False, num_retries=1)
    assert toa._USAGE["requests_remaining"] == 0  # the quota headers are still read


def test_non_json_200_is_a_failed_fetch(monkeypatch):
    _serve(monkeypatch, 200, "<html>down for maintenance</html>")
    with pytest.raises(AssetFetchError, match="non-JSON body: <html>down for maintenance") as ei:
        toa.toa_sports(return_parsed=False)
    # Not chained at all: a JSONDecodeError's ``.doc`` is the whole body.
    assert ei.value.__cause__ is None and ei.value.__context__ is None


def test_404_is_no_data(monkeypatch):
    _serve(monkeypatch, 404, '{"message": "Unknown sport"}')
    with pytest.raises(NoDataError):
        toa.toa_sports_odds(sport="not_a_sport", return_parsed=False)


def test_422_bad_params_is_a_value_error(monkeypatch):
    # The Odds API rejects bad parameters with 422: the request is wrong, not the fetch.
    _serve(monkeypatch, 422, '{"message": "Invalid markets: notamarket", "error_code": "INVALID_MARKET"}')
    key = "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6"
    with pytest.raises(
        ValueError,
        match=r"The Odds API /v4/sports/americanfootball_nfl/odds rejected the request: HTTP 422: .*INVALID_MARKET",
    ) as ei:
        toa.toa_sports_odds(markets="notamarket", api_key=key, return_parsed=False)
    assert not isinstance(ei.value, AssetFetchError)
    assert key not in str(ei.value) and len(str(ei.value)) < 400


def test_quoted_event_shape_checked_before_raw_or_parsed_output(monkeypatch):
    import json
    from pathlib import Path

    fixture = Path(__file__).parents[1] / "fixtures/the_odds_api/event_odds_alternate_spreads_spec_example.json"
    event = json.loads(fixture.read_text(encoding="utf-8"))
    sport, event_id = event["sport_key"], event["id"]
    _serve(monkeypatch, 200, json.dumps(event))
    assert toa.toa_event_odds(sport, event_id, return_parsed=False) == event
    assert toa.toa_event_odds(sport, event_id).height == 6
    assert toa.toa_event_markets(sport, event_id).height == 1
    for parse in (True, False):
        with pytest.raises(AssetFetchError, match="array of records"):
            toa.toa_sports_odds(sport, return_parsed=parse)
        with pytest.raises(AssetFetchError, match="historical snapshot"):
            toa.toa_sports_events_history(sport, return_parsed=parse)
    _serve(monkeypatch, 200, json.dumps([event]))
    assert toa.toa_sports_odds(sport).height == 6
    with pytest.raises(AssetFetchError, match="event object"):
        toa.toa_event_odds(sport, event_id)
    _serve(monkeypatch, 200, "[]")
    assert toa.toa_sports_odds(sport).is_empty()
    # Exercise an unlabelled credential echo using the provider's own example identifier.
    for status in (401, 200):
        _serve(monkeypatch, status, event_id)
        with pytest.raises(AssetFetchError, match=f"HTTP {status}") as exc:
            toa.toa_sports(api_key=event_id)
        assert event_id not in str(exc.value)
        assert exc.value.__context__ is None


def test_outcome_point_dtype_is_float64_on_every_market():
    """B-L90: the line is Float64 whether the frame holds only h2h (all null), the spec's alternate spreads, or only
    its whole-number line (-22, which alone read Int64).

    The spread event is the provider's own published example (tests/fixtures/the_odds_api/README.md)."""
    import copy
    import json
    from pathlib import Path

    spec = json.loads(
        (
            Path(__file__).parents[1] / "fixtures" / "the_odds_api" / "event_odds_alternate_spreads_spec_example.json"
        ).read_text(encoding="utf-8")
    )
    whole = copy.deepcopy(spec)
    market = whole["bookmakers"][0]["markets"][0]
    market["outcomes"] = [o for o in market["outcomes"] if o["point"] == -22]
    for events in ([_ODDS_EVENT], [spec], [whole], [_ODDS_EVENT, spec]):
        df = toap.parse_toa_odds(events)
        assert df.schema["outcome_point"] == pl.Float64
        assert toap.parse_toa_odds(events, return_as_pandas=True)["outcome_point"].dtype == "float64"
    assert toap.parse_toa_odds([spec])["outcome_point"].to_list() == [-23.0, -22.5, -22.0, 23.0, 22.5, 22.0]
    assert toap.parse_toa_odds([whole])["outcome_point"].to_list() == [-22.0]


@pytest.mark.parametrize("bad", [42, "invalid", {"message": "not a list"}, [None, 1]])
def test_nested_shape_errors_preserve_valid_parents_and_siblings(bad):
    book = _ODDS_EVENT["bookmakers"][0]
    event = dict(_ODDS_EVENT, bookmakers=bad)
    assert toap.parse_toa_odds([event])["event_id"].to_list() == [_ODDS_EVENT["id"]]
    assert toap.parse_toa_event_markets(event).is_empty()
    event = dict(_ODDS_EVENT, bookmakers=[None, dict(book, markets=bad), book])
    assert toap.parse_toa_event_markets(event)["market_key"].to_list() == ["h2h"]
    assert toap.parse_toa_odds([event])["market_key"].to_list() == [None, "h2h", "h2h"]
    market = dict(book["markets"][0], outcomes=bad)
    assert toap.parse_toa_odds([dict(event, bookmakers=[dict(book, markets=[market])])])["market_key"].to_list() == [
        "h2h"
    ]


def test_market_catalog_and_prices_agree_on_keys_with_partial_outcomes():
    """The provider's published alternate-spread example supplies the event and prices."""
    import json
    from pathlib import Path

    fixture = Path(__file__).parents[1] / "fixtures/the_odds_api/event_odds_alternate_spreads_spec_example.json"
    event = json.loads(fixture.read_bytes())
    book = event["bookmakers"][0]
    market = book["markets"][0]
    outcomes = market["outcomes"]
    outcomes[0].pop("price")
    keys = ("event_id", "bookmaker_key", "market_key")
    expected = (event["id"], book["key"], market["key"])
    catalog = toap.parse_toa_event_markets(event)
    assert catalog.select(keys).rows() == [expected]
    odds = toap.parse_toa_event_odds(event)
    assert odds.select(keys).rows() == [expected] * len(outcomes)
    assert odds["outcome_price"].to_list() == [row.get("price") for row in outcomes]
    market.pop("outcomes")
    assert toap.parse_toa_event_markets(event).equals(catalog)
    assert toap.parse_toa_event_odds(event).select(keys).rows() == [expected]


def test_quota_headers_are_case_insensitive_and_independent():
    toa._record_usage({"X-Requests-Used": "9", "x-requests-Remaining": "491", "X-REQUESTS-LAST": "1"})
    toa._record_usage({"X-Requests-Used": "unknown", "X-Requests-Remaining": "0", "x-requests-last": "2"})
    assert toa.toa_usage().row(0, named=True) == {"requests_used": 9, "requests_remaining": 0, "last_cost": 2}

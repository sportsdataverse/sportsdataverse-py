"""NBA.com Inside the Game blueprint reports: parser contract on real captures, fetch classification, live smoke."""

import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.errors import AssetFetchError, NoDataError
from sportsdataverse.nba import nba_inside_the_game as mod
from sportsdataverse.nba.nba_inside_the_game import (
    nba_game_report,
    nba_game_report_game_ids,
    nba_game_reports,
    parse_nba_game_report,
)
from tests.conftest import skip_if_no_live

FIX = Path(__file__).parent / "fixtures" / "nba_inside_the_game"
POST = json.loads((FIX / "blueprint_0022601211.json").read_text(encoding="utf-8"))
PRE = json.loads((FIX / "blueprint_0022601212_pregame.json").read_text(encoding="utf-8"))
NONE = json.loads((FIX / "blueprint_0022500001_no_report.json").read_text(encoding="utf-8"))

POST_KEYS = ["header", "shots", "moments", "top_performers", "spotlights", "top_sets"]
PRE_KEYS = [
    "header",
    "starters",
    "injuries",
    "players_to_watch",
    "team_matchup",
    "team_leaders",
    "keys_to_game",
    "top_sets",
]


def _html(doc) -> str:
    return f'<html><script id="__NEXT_DATA__" type="application/json">{json.dumps(doc)}</script></html>'


def _transport(*responses):
    calls = []

    def transport(url, params, headers, proxy_url):
        calls.append((url, proxy_url))
        r = responses[min(len(calls), len(responses)) - 1]
        if isinstance(r, Exception):
            raise r
        return r

    return transport, calls


@pytest.fixture(autouse=True)
def _no_sleep(monkeypatch):
    monkeypatch.setattr(mod, "_sleep", lambda *_: None)


def test_postgame_frames_from_real_capture():
    f = parse_nba_game_report(POST)
    assert list(f) == POST_KEYS
    assert {k: v.height for k, v in f.items()} == {
        "header": 1,
        "shots": 6,
        "moments": 2,
        "top_performers": 4,
        "spotlights": 6,
        "top_sets": 2,
    }
    shot = f["shots"].row(0, named=True)
    assert (shot["game_id"], shot["shooter_last_name"], shot["defender_last_name"]) == (
        "0022601211",
        "Gordon",
        "Murray",
    )
    assert (shot["exp_fg_pct"], shot["ngss_event_id"], shot["shot_made"], shot["contest_distance"]) == (
        0.364,
        15,
        False,
        20.0,
    )
    head = f["header"].row(0, named=True)
    assert (head["home_team_tricode"], head["away_team_tricode"], head["home_score"], head["away_score"]) == (
        "DEN",
        "SAC",
        115,
        102,
    )
    assert head["missing_modules"] is None and "shot_difficulty" in head["report_modules"]
    spot = f["spotlights"]
    assert spot.select("module", "side").rows() == [
        ("gravity", "home"),
        ("gravity", "away"),
        ("leverage", "home"),
        ("leverage", "away"),
        ("defensive", "home"),
        ("defensive", "away"),
    ]
    gravity = spot.row(0, named=True)
    assert (gravity["player_last_name"], gravity["gravity_overall"], gravity["team_id"]) == (
        "Murray",
        9.357,
        1610612743,
    )
    assert json.loads(gravity["gravity_heat_maps"]).keys() == {"overall", "onBall", "offBall"}
    assert spot.filter(pl.col("module") == "leverage")["leverage_overall"].to_list() == [0.23958, 0.10628]
    assert spot.filter(pl.col("module") == "defensive")["matchup_fga"].to_list() == [5, 13]
    sets = f["top_sets"]
    assert sets.select("side", "team_abbreviation", "team_cluster_id", "overall_cluster_size", "n_plays").rows() == [
        ("home", "DEN", 62, 40, 1),
        ("away", "SAC", 526, 10, 1),
    ]
    assert len(json.loads(sets["plays"][0])) == 1


def test_ids_and_dtypes():
    f = parse_nba_game_report(POST)
    shots = f["shots"].schema
    assert shots["game_id"] == pl.Utf8
    assert shots["shooter_player_id"] == shots["defender_team_id"] == shots["ngss_event_id"] == pl.Int64
    # the feed mixes ints and floats in one field; the frame does not
    assert shots["shot_clock"] == shots["shot_vertical"] == shots["x"] == pl.Float64
    assert f["spotlights"].schema["player_id"] == f["top_performers"].schema["team_id"] == pl.Int64


def test_pregame_frames_from_real_capture():
    f = parse_nba_game_report(PRE, pregame=True)
    assert list(f) == PRE_KEYS
    assert {k: v.height for k, v in f.items()} == {
        "header": 1,
        "starters": 10,
        "injuries": 5,
        "players_to_watch": 2,
        "team_matchup": 22,
        "team_leaders": 20,
        "keys_to_game": 6,
        "top_sets": 2,
    }
    head = f["header"].row(0, named=True)
    assert (head["game_status"], head["data_as_of"], head["arena_name"]) == (
        1,
        "2026-12-07T13:56:04Z",
        "Gainbridge Fieldhouse",
    )
    ortg = f["team_matchup"].filter(pl.col("stat_id") == "offensiveRating")
    assert ortg.select("side", "team_abbreviation", "value", "rank").rows() == [
        ("home", "IND", 111.3, 24),
        ("away", "MIA", 116.5, 5),
    ]
    assert f["starters"].select("side", "last_name", "status", "points_per_game").row(0) == (
        "home",
        "Siakam",
        "Expected",
        22.7,
    )
    assert f["keys_to_game"]["key_number"].to_list()[:3] == [1, 2, 3]
    assert f["team_leaders"].select("stat_id", "team_value", "rank", "last_name", "value").row(0) == (
        "pointsPerGame",
        112.2,
        1,
        "Siakam",
        22.7,
    )


@pytest.mark.parametrize(("payload", "pregame"), [(NONE, False), (NONE, True), ({}, False), (None, True), ("x", False)])
def test_no_report_is_empty_frames_at_schema(payload, pregame):
    full = parse_nba_game_report(PRE if pregame else POST, pregame=pregame)
    empty = parse_nba_game_report(payload, pregame=pregame)
    assert list(empty) == list(full)
    for name, frame in empty.items():
        assert frame.height == 0
        assert frame.schema == full[name].schema


def test_postgame_parser_on_pregame_page_is_header_only():
    f = parse_nba_game_report(PRE)
    assert f["header"].height == 1 and f["shots"].height == 0


def test_bare_report_equals_page():
    report = POST["props"]["pageProps"]["report"]
    for name, frame in parse_nba_game_report(report).items():
        assert frame.equals(parse_nba_game_report(POST)[name])


def test_pandas_keeps_int_ids():
    f = parse_nba_game_report(POST, return_as_pandas=True)
    assert str(f["shots"]["shooter_player_id"].dtype) in ("Int64", "int64")


def test_fetch_parses_the_page(monkeypatch):
    transport, calls = _transport((200, _html(POST)))
    monkeypatch.setattr(mod, "_curl_transport", transport)
    f = nba_game_report(22601211, proxy={"https": "http://proxy:1"})
    assert calls == [("https://www.nba.com/inside-the-game/blueprint/0022601211", "http://proxy:1")]
    assert f["shots"].height == 6


def test_fetch_pregame_url_and_raw(monkeypatch):
    transport, calls = _transport((200, _html(PRE)))
    monkeypatch.setattr(mod, "_curl_transport", transport)
    report = nba_game_report("0022601212", pregame=True, raw=True)
    assert calls[0][0].endswith("/blueprint/0022601212/pregame")
    assert report == PRE["props"]["pageProps"]["report"]


def test_fetch_no_report_is_empty(monkeypatch):
    transport, _ = _transport((200, _html(NONE)))
    monkeypatch.setattr(mod, "_curl_transport", transport)
    assert nba_game_report("0022500001", raw=True) == {}
    assert all(v.height == 0 for v in nba_game_report("0022500001").values())


def test_bad_game_id_is_checked_before_any_request(monkeypatch):
    transport, calls = _transport((200, _html(POST)))
    monkeypatch.setattr(mod, "_curl_transport", transport)
    with pytest.raises(ValueError, match="game_id"):
        nba_game_report("00226-1211")
    assert calls == []


@pytest.mark.parametrize(
    ("status", "body", "exc"),
    [
        (403, "<html>Access Denied</html>", AssetFetchError),
        (404, "nope", NoDataError),
        (200, "<html>challenge</html>", AssetFetchError),
    ],
)
def test_fetch_failures_are_classified(monkeypatch, status, body, exc):
    transport, calls = _transport((status, body))
    monkeypatch.setattr(mod, "_curl_transport", transport)
    with pytest.raises(exc, match="fetch failed"):
        nba_game_report("0022601211")
    assert len(calls) == 1


def test_retries_recover_a_challenge_page_and_a_dropped_connection(monkeypatch):
    monkeypatch.setenv("SDV_PY_NBA_STATS_RETRIES", "2")
    transport, calls = _transport(OSError("reset"), (503, ""), (200, _html(POST)))
    monkeypatch.setattr(mod, "_curl_transport", transport)
    assert nba_game_report("0022601211")["shots"].height == 6
    assert len(calls) == 3


def test_403_is_never_retried(monkeypatch):
    monkeypatch.setenv("SDV_PY_NBA_STATS_RETRIES", "2")
    transport, calls = _transport((403, "denied"))
    monkeypatch.setattr(mod, "_curl_transport", transport)
    with pytest.raises(AssetFetchError):
        nba_game_report("0022601211")
    assert len(calls) == 1


def test_reports_stack_games(monkeypatch):
    transport, calls = _transport((200, _html(POST)), (200, _html(NONE)))
    monkeypatch.setattr(mod, "_curl_transport", transport)
    f = nba_game_reports(game_ids=["0022601211", "0022500001"])
    assert len(calls) == 2
    assert list(f) == POST_KEYS
    assert f["shots"].height == 6 and f["header"].height == 1


def test_report_game_id_aliases_do_not_repeat_players(monkeypatch):
    transport, calls = _transport((200, _html(POST)))
    monkeypatch.setattr(mod, "_curl_transport", transport)
    reports = nba_game_reports(game_ids=["0022601211", 22601211])
    assert len(calls) == 1
    assert reports["top_performers"].equals(parse_nba_game_report(POST)["top_performers"])


def test_reports_without_games_keep_the_schema():
    f = nba_game_reports(game_ids=[], pregame=True)
    assert list(f) == PRE_KEYS and all(v.height == 0 for v in f.values())


def test_reports_need_a_season_or_ids():
    with pytest.raises(ValueError, match="season"):
        nba_game_reports()


def test_game_ids_from_the_schedule(monkeypatch):
    import sportsdataverse.nba.nba_stats as stats

    seen = {}

    def schedule(league_id, season):
        seen.update(league_id=league_id, season=season)
        return pl.DataFrame({"game_id": ["0012600001", "0022600002", "0022600003"], "game_status": [3, 3, 1]})

    monkeypatch.setattr(stats, "nba_stats_scheduleleaguev2", schedule)
    assert nba_game_report_game_ids(2027) == ["0012600001", "0022600002"]
    assert nba_game_report_game_ids(2027, pregame=True) == ["0022600003"]
    assert seen == {"league_id": "00", "season": "2026-27"}


def test_repeated_schedule_pages_preserve_cup_game_order(monkeypatch):
    import sportsdataverse.nba.nba_stats as stats

    games = pl.read_parquet(Path(__file__).parents[1] / "fixtures" / "bb_nba_cup" / "nba_cup_schedule_2027.parquet")
    repeated = pl.concat([games, games])
    monkeypatch.setattr(stats, "nba_stats_scheduleleaguev2", lambda **kwargs: repeated)
    for pregame, status in [(False, 3), (True, 1)]:
        ids = games.filter(pl.col("game_status") == status)["game_id"].to_list()
        assert ids and all(isinstance(game, str) for game in ids)
        assert nba_game_report_game_ids(2027, pregame=pregame) == ids


def test_game_ids_before_2026_27_raise():
    with pytest.raises(ValueError, match="2026-27"):
        nba_game_report_game_ids(2026)


@skip_if_no_live
def test_live_postgame_report():
    """A finished 2026-27 game has every shot; skip when Akamai blocks this IP."""
    try:
        f = nba_game_report("0022600300")
    except AssetFetchError as exc:
        if "fetch failed" not in str(exc):
            raise
        pytest.skip(f"www.nba.com blocked from this IP: {exc}")
    assert f["shots"].height > 100
    assert f["spotlights"]["module"].unique().sort().to_list() == ["defensive", "gravity", "leverage"]


def test_uncastable_value_is_null_not_an_error():
    from sportsdataverse.nba.nba_inside_the_game import _frame

    spec = {"n": (pl.Float64, None), "k": (pl.Int64, None), "s": (pl.Utf8, None)}
    df = _frame([{"n": "-", "k": [1, 2], "s": "a"}, {"n": 1.5, "k": 3}, {"s": {"a": 1}}, {"s": 23.0}], spec)
    assert df.schema == pl.Schema({"n": pl.Float64, "k": pl.Int64, "s": pl.Utf8})
    assert df["n"].to_list() == [None, 1.5, None, None] and df["k"].to_list() == [None, 3, None, None]
    assert df["s"].to_list() == ["a", None, None, "23"]


def test_pregame_reports_need_game_ids():
    with pytest.raises(ValueError, match="game_ids"):
        nba_game_reports(2027, pregame=True)


def test_script_order_and_quoting_do_not_change_report(monkeypatch):
    decoy = _html(PRE).replace(" id=", " data-id=")
    post = f"<script type='application/json'\n id = '__NEXT_DATA__'>\n{json.dumps(POST)}\n</script>"
    transport, calls = _transport((200, decoy + post))
    monkeypatch.setattr(mod, "_curl_transport", transport)
    actual = nba_game_report("0022601211")
    for key, frame in parse_nba_game_report(POST).items():
        assert actual[key].equals(frame)
    assert len(calls) == 1

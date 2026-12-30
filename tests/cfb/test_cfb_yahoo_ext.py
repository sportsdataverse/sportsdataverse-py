import json
from pathlib import Path

import numpy as np
import polars as pl
import pytest

from sportsdataverse.cfb import cfb_yahoo_ext as y
from tests.conftest import skip_if_no_live

MODERN = {
    "data": {
        "leagues": [
            {
                "footballStats": [
                    {
                        "player": {
                            "playerId": "ncaaf.p.1",
                            "displayName": "QB One",
                            "team": {"displayName": "Team A", "abbreviation": "TA"},
                        },
                        "stats": [
                            {"statId": "PASSING_YARDS", "value": "4000"},
                            {"statId": "PASSING_TOUCHDOWNS", "value": "40"},
                        ],
                    },
                    {
                        "player": {
                            "playerId": "ncaaf.p.2",
                            "displayName": "QB Two",
                            "team": {"displayName": "Team B", "abbreviation": "TB"},
                        },
                        "stats": [{"statId": "PASSING_YARDS", "value": "3500"}],
                    },
                ]
            }
        ]
    },
    "extensions": {},
}


def test_flatten_modern_pivots_wide():
    rows = y._flatten_modern(MODERN, "footballStats")
    assert len(rows) == 2
    r0 = rows[0]
    assert r0["player_id"] == "ncaaf.p.1"
    assert r0["display_name"] == "QB One"
    assert r0["team"] == "Team A"
    assert r0["team_abbreviation"] == "TA"
    assert r0["passing_yards"] == "4000"
    assert r0["passing_touchdowns"] == "40"
    # missing stat is absent (or None) on row 2, but pivot keys exist on row 1
    assert "passing_yards" in rows[1]
    # polars path
    assert isinstance(y._frame([{"a": 1}], False), pl.DataFrame)


def test_player_season_stats_uses_modern_query(monkeypatch):
    captured = {}

    def fake_get(url, params=None, headers=None, **kw):
        captured["url"] = url
        captured["params"] = params
        return MODERN

    monkeypatch.setattr(y, "_get", fake_get)
    df = y.yahoo_cfb_player_season_stats(season=2024, return_as_pandas=True)
    assert captured["url"].endswith("/leagueStatsIndividual")
    assert captured["params"]["leagues"] == "ncaaf"
    assert captured["params"]["season"] == 2024
    assert "passing_yards" in df.columns
    assert len(df) == 2
    # raw passthrough
    raw = y.yahoo_cfb_player_season_stats(season=2024, return_parsed=False)
    assert "data" in raw


LEGACY = {
    "data": {
        "leagues": [
            {
                "leaders": [
                    {
                        "player": {
                            "playerId": "ncaaf.p.9",
                            "displayName": "RB Nine",
                            "team": {"displayName": "Team C", "abbreviation": "TC"},
                        },
                        "stats": [{"statId": "RUSHING_YARDS", "value": "1500"}],
                    }
                ]
            }
        ]
    },
    "extensions": {},
}


def test_team_and_legacy(monkeypatch):
    monkeypatch.setattr(
        y,
        "_get",
        lambda url, params=None, headers=None, **k: MODERN if "leagueStatsByTeam" in url else LEGACY,
    )
    tdf = y.yahoo_cfb_team_season_stats(season=2024, return_as_pandas=True)
    assert len(tdf) == 2
    pdf = y.yahoo_cfb_player_season_stats_legacy(
        season=2024, category="Rushing", sort_stat="RUSHING_YARDS", return_as_pandas=True
    )
    assert pdf.iloc[0]["rushing_yards"] == "1500"
    assert pdf.iloc[0]["season"] == 2024
    assert pdf.iloc[0]["category"] == "Rushing"


def test_legacy_rejects_bad_category():
    with pytest.raises(ValueError):
        y.yahoo_cfb_player_season_stats_legacy(season=2024, category="Bogus", sort_stat="X")


def test_team_legacy_and_extended_category(monkeypatch):
    monkeypatch.setattr(y, "_get", lambda url, params=None, headers=None, **k: LEGACY)
    df = y.yahoo_cfb_team_season_stats_legacy(
        season=2024, category="Offense", sort_stat="GAMES_OFFENSE", return_as_pandas=True
    )
    assert df.iloc[0]["category"] == "Offense"
    assert df.iloc[0]["season"] == 2024
    with pytest.raises(ValueError):
        y.yahoo_cfb_team_season_stats_legacy(season=2024, category="Bogus", sort_stat="X")


# Yahoo retired the editorial feed on 2026-11-20 (every league answers 404); the
# scoreboard, team directory and box score read shangrila. The fixtures are real
# captures from 2026-11-20 (tests/fixtures/yahoo/README.md).
_FIX = Path(__file__).resolve().parents[1] / "fixtures" / "yahoo"


def _fixture(name):
    return json.loads((_FIX / name).read_text(encoding="utf-8"))


def _route(monkeypatch, **by_query):
    """Answer each shangrila query name from its recorded payload; log every call."""
    calls = []

    def fake_get(url, params=None, headers=None, **k):
        query = url.rsplit("/", 1)[-1]
        calls.append((query, dict(params or {})))
        assert url == f"{y.SHANGRILA_BASE}/{query}" and headers == y._HEADERS
        return by_query[query]

    monkeypatch.setattr(y, "_get", fake_get)
    return calls


def test_scoreboard_keeps_partial_week_team_ids_in_order(monkeypatch):
    listing = _fixture("shangrila_league_game_ids_by_date_ncaaf_2025_w5.json")
    payload = _fixture("shangrila_scoreboard_game_ncaaf_2025_w5.json")
    games = payload["data"]["games"]
    games.pop()
    _route(monkeypatch, leagueGameIdsByDate=listing, scoreboardGame=payload)
    with pytest.warns(UserWarning, match="returned 2 of 3"):
        frame = y.yahoo_cfb_scoreboard(season=2025, week=5)
    assert frame.select("game_id", "home_team_id", "away_team_id").rows() == [
        ("ncaaf.g.202509250099", "ncaaf.t.99", "ncaaf.t.97"),
        ("ncaaf.g.202509260008", "ncaaf.t.8", "ncaaf.t.3"),
    ]


@pytest.mark.parametrize("missing", ["envelope", "games_key"])
def test_query_rejects_bare_list_instead_of_a_game_envelope(monkeypatch, missing):
    games = _fixture("shangrila_scoreboard_game_ncaaf_2025_w5.json")["data"]["games"]
    _route(monkeypatch, leagueGameIdsByDate=games if missing == "envelope" else {"data": games})
    with pytest.raises(y.AssetFetchError, match="leagueGameIdsByDate expected a .* object"):
        y.yahoo_cfb_scoreboard(season=2025, week=5)


def test_scoreboard_on_a_real_capture(monkeypatch):
    """2025 week 5: leagueGameIdsByDate lists the ids, ONE scoreboardGame call fetches them."""
    calls = _route(
        monkeypatch,
        leagueGameIdsByDate=_fixture("shangrila_league_game_ids_by_date_ncaaf_2025_w5.json"),
        scoreboardGame=_fixture("shangrila_scoreboard_game_ncaaf_2025_w5.json"),
    )
    df = y.yahoo_cfb_scoreboard(season=2025, week=5)
    assert [q for q, _ in calls] == ["leagueGameIdsByDate", "scoreboardGame"]
    assert calls[0][1]["leagues"] == "ncaaf" and calls[0][1]["season"] == 2025 and calls[0][1]["week"] == 5
    assert calls[1][1]["gameId"] == "ncaaf.g.202509250099,ncaaf.g.202509260008,ncaaf.g.202509260058"
    assert df.schema == pl.Schema(y._SCOREBOARD_SCHEMA)
    row = df.filter(pl.col("game_id") == "ncaaf.g.202509260058").row(0, named=True)
    assert (
        row["home_team_id"],
        row["home_team"],
        row["away_team_id"],
        row["away_team"],
    ) == (
        "ncaaf.t.58",
        "Arizona State Sun Devils",
        "ncaaf.t.85",
        "TCU Horned Frogs",
    )
    assert (row["start_time"], row["season"], row["week"], row["season_phase"]) == (
        "2025-09-26T20:00:00-05:00",
        2025,
        5,
        "REGULAR_SEASON",
    )
    raw = y.yahoo_cfb_scoreboard(season=2025, week=5, return_parsed=False)
    assert [g["gameId"] for g in raw["data"]["games"]] == df["game_id"].to_list()


def test_scoreboard_chunks_a_big_week_and_keeps_schema_on_an_empty_one(monkeypatch):
    ids = {"data": {"leagues": [{"games": [{"gameId": f"ncaaf.g.{i}"} for i in range(y._SCOREBOARD_CHUNK + 2)]}]}}
    calls = []

    def fake_get(url, params=None, headers=None, **k):  # scoreboardGame answers every requested id
        query = url.rsplit("/", 1)[-1]
        calls.append((query, dict(params or {})))
        if query == "leagueGameIdsByDate":
            return ids
        return {"data": {"games": [{"gameId": gid} for gid in params["gameId"].split(",")]}}

    monkeypatch.setattr(y, "_get", fake_get)
    assert y.yahoo_cfb_scoreboard(season=2025, week=1).height == y._SCOREBOARD_CHUNK + 2
    assert [len(p["gameId"].split(",")) for q, p in calls if q == "scoreboardGame"] == [
        y._SCOREBOARD_CHUNK,
        2,
    ]

    calls = _route(monkeypatch, leagueGameIdsByDate={"data": {"leagues": [{"games": []}]}})
    df = y.yahoo_cfb_scoreboard(season=2025, week=22, return_as_pandas=True)
    assert len(df) == 0 and list(df.columns) == list(y._SCOREBOARD_SCHEMA)
    assert [q for q, _ in calls] == ["leagueGameIdsByDate"]  # no empty scoreboardGame call


def test_scoreboard_404_on_listed_ids_is_a_failed_fetch(monkeypatch):
    # NoDataError here would let the crosswalk count the week as empty and drop its ids
    from sportsdataverse.errors import AssetFetchError, NoDataError

    ids = {"data": {"leagues": [{"games": [{"gameId": "ncaaf.g.1"}]}]}}

    def fake_get(url, params=None, headers=None, **k):
        if url.endswith("/scoreboardGame"):
            raise NoDataError("404")
        return ids

    monkeypatch.setattr(y, "_get", fake_get)
    with pytest.raises(AssetFetchError, match=r"404 for the 1 listed games \(ncaaf\.g\.1\)"):
        y.yahoo_cfb_scoreboard(season=2025, week=1)


class _HttpResp:
    """A dl_utils.download response: status plus raw body text."""

    def __init__(self, status_code, text):
        self.status_code, self.text = status_code, text

    def json(self):
        return json.loads(self.text)


@pytest.mark.parametrize(
    ("status", "body", "match"),
    [
        (200, '{"data": {"games": []}}', "returned none of the 3 listed games"),
        (204, "", "returned none of the 3 listed games"),
        # regression pin for _get: its decoder already rejects an empty 200 body, before
        # the scoreboard's own no-games check runs
        (200, "", "empty body"),
    ],
    ids=["empty-games", "http-204", "empty-body-get-pin"],
)
def test_scoreboard_listed_ids_with_no_games_is_a_failed_fetch(monkeypatch, status, body, match):
    """Ids leagueGameIdsByDate listed must come back; "nothing" from scoreboardGame raises.

    Driven through the real _get decoder so a 204 (decoded to ``{}``) and an empty 200
    body take the production path.
    """
    import sportsdataverse._codegen_runtime as rt
    from sportsdataverse.errors import AssetFetchError

    ids = json.dumps(_fixture("shangrila_league_game_ids_by_date_ncaaf_2025_w5.json"))

    def download(url, params=None, **k):
        return _HttpResp(200, ids) if url.endswith("/leagueGameIdsByDate") else _HttpResp(status, body)

    monkeypatch.setattr(rt, "download", download)
    with pytest.raises(AssetFetchError, match=match):
        y.yahoo_cfb_scoreboard(season=2025, week=5)


def test_scoreboard_errors_name_a_count_and_three_ids_not_the_whole_chunk(monkeypatch):
    from sportsdataverse.errors import AssetFetchError

    ids = {"data": {"leagues": [{"games": [{"gameId": f"ncaaf.g.{i}"} for i in range(y._SCOREBOARD_CHUNK)]}]}}
    _route(monkeypatch, leagueGameIdsByDate=ids, scoreboardGame={"data": {"games": []}})
    with pytest.raises(AssetFetchError) as err:
        y.yahoo_cfb_scoreboard(season=2025, week=1)
    msg = str(err.value)
    assert msg == "scoreboardGame returned none of the 150 listed games (ncaaf.g.0, ncaaf.g.1, ncaaf.g.2, +147 more)"
    assert "ncaaf.g.3" not in msg and len(msg) < 200


def test_scoreboard_partial_return_warns_and_keeps_the_games(monkeypatch):
    """Some but not all listed games back: a warning naming the count and missing ids, not an error."""
    listed = _fixture("shangrila_league_game_ids_by_date_ncaaf_2025_w5.json")
    games = _fixture("shangrila_scoreboard_game_ncaaf_2025_w5.json")
    games = {"data": {"games": games["data"]["games"][:1]}}
    _route(monkeypatch, leagueGameIdsByDate=listed, scoreboardGame=games)
    with pytest.warns(UserWarning) as rec:
        df = y.yahoo_cfb_scoreboard(season=2025, week=5)
    assert [str(w.message) for w in rec] == [
        "scoreboardGame returned 1 of 3 listed games; missing: ncaaf.g.202509260008, ncaaf.g.202509260058"
    ]
    assert df["game_id"].to_list() == ["ncaaf.g.202509250099"]


def _listing(*ids):
    return {"data": {"leagues": [{"games": [{"gameId": gid} for gid in ids]}]}}


def test_scoreboard_partial_warning_names_three_missing_ids_and_how_many_more(monkeypatch):
    _route(monkeypatch, leagueGameIdsByDate=_listing(*"abcdef"), scoreboardGame={"data": {"games": [{"gameId": "a"}]}})
    with pytest.warns(UserWarning) as rec:
        y.yahoo_cfb_scoreboard(season=2025, week=1)
    assert [str(w.message) for w in rec] == ["scoreboardGame returned 1 of 6 listed games; missing: b, c, d (+2 more)"]


def test_scoreboard_keeps_only_requested_ids_once(monkeypatch):
    """Duplicates, a null id and an unrequested id are dropped; the count is of requested ids."""
    junk = {
        "data": {
            "games": [
                {"gameId": "a", "displayName": "first"},
                {"gameId": "a", "displayName": "second"},
                {"gameId": None},
                {"gameId": "zzz"},
            ]
        }
    }
    calls = _route(monkeypatch, leagueGameIdsByDate=_listing("a", "b", "c"), scoreboardGame=junk)
    with pytest.warns(UserWarning) as rec:
        df = y.yahoo_cfb_scoreboard(season=2025, week=1)
    assert df.select("game_id", "display_name").rows() == [("a", "first")]  # first occurrence kept
    assert [str(w.message) for w in rec] == ["scoreboardGame returned 1 of 3 listed games; missing: b, c"]
    assert calls[1][1]["gameId"] == "a,b,c"


def test_scoreboard_all_junk_response_is_no_games(monkeypatch):
    from sportsdataverse.errors import AssetFetchError

    junk = {"data": {"games": [{"gameId": None}, {"gameId": "zzz"}, {}]}}
    _route(monkeypatch, leagueGameIdsByDate=_listing("a", "b"), scoreboardGame=junk)
    with pytest.raises(AssetFetchError, match=r"^scoreboardGame returned none of the 2 listed games \(a, b\)$"):
        y.yahoo_cfb_scoreboard(season=2025, week=1)


def test_scoreboard_dedupes_a_repeated_listed_id(monkeypatch):
    calls = _route(
        monkeypatch,
        leagueGameIdsByDate=_listing("a", "b", "a", "c"),
        scoreboardGame={"data": {"games": [{"gameId": "a"}, {"gameId": "b"}]}},
    )
    with pytest.warns(UserWarning) as rec:
        df = y.yahoo_cfb_scoreboard(season=2025, week=1)
    assert calls[1][1]["gameId"] == "a,b,c"
    assert [str(w.message) for w in rec] == ["scoreboardGame returned 2 of 3 listed games; missing: c"]
    assert df["game_id"].to_list() == ["a", "b"]


def test_scoreboard_full_return_does_not_warn(monkeypatch):
    import warnings

    _route(
        monkeypatch,
        leagueGameIdsByDate=_fixture("shangrila_league_game_ids_by_date_ncaaf_2025_w5.json"),
        scoreboardGame=_fixture("shangrila_scoreboard_game_ncaaf_2025_w5.json"),
    )
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        assert y.yahoo_cfb_scoreboard(season=2025, week=5).height == 3


def _second_chunk(monkeypatch, chunk2_answer):
    """152 listed ids: chunk 1 (150) comes back whole, chunk 2 (2 ids) answers ``chunk2_answer(ids)``."""
    listed = [f"ncaaf.g.{i}" for i in range(y._SCOREBOARD_CHUNK + 2)]

    def fake_get(url, params=None, headers=None, **k):
        if url.endswith("/leagueGameIdsByDate"):
            return _listing(*listed)
        requested = params["gameId"].split(",")
        first_chunk = requested[0] == listed[0]
        return {"data": {"games": [{"gameId": g} for g in (requested if first_chunk else chunk2_answer(requested))]}}

    monkeypatch.setattr(y, "_get", fake_get)


def test_scoreboard_second_chunk_with_no_games_raises(monkeypatch):
    from sportsdataverse.errors import AssetFetchError

    _second_chunk(monkeypatch, lambda ids: [])
    with pytest.raises(AssetFetchError, match=r"none of the 2 listed games \(ncaaf\.g\.150, ncaaf\.g\.151\)"):
        y.yahoo_cfb_scoreboard(season=2025, week=1)


def test_scoreboard_second_chunk_partial_warns(monkeypatch):
    _second_chunk(monkeypatch, lambda ids: ids[:1])
    with pytest.warns(UserWarning) as rec:
        df = y.yahoo_cfb_scoreboard(season=2025, week=1)
    assert [str(w.message) for w in rec] == ["scoreboardGame returned 1 of 2 listed games; missing: ncaaf.g.151"]
    assert df.height == y._SCOREBOARD_CHUNK + 1


def test_scoreboard_partial_warning_points_at_the_caller(monkeypatch):
    """The warning is reported at the yahoo_cfb_scoreboard call site, this file (not inside the module)."""
    _route(monkeypatch, leagueGameIdsByDate=_listing("a", "b"), scoreboardGame={"data": {"games": [{"gameId": "a"}]}})
    with pytest.warns(UserWarning) as rec:
        y.yahoo_cfb_scoreboard(season=2025, week=1)
    assert Path(rec[0].filename).resolve() == Path(__file__).resolve()


@pytest.mark.parametrize(
    "listing",
    [
        {},
        {"data": None},
        {"data": {}},
        {"data": {"leagues": None}},
        {"data": {"leagues": []}},
        {"data": {"leagues": [None]}},
    ],
    ids=["204-empty-object", "null-data", "no-leagues", "null-leagues", "empty-leagues", "null-league"],
)
def test_scoreboard_malformed_listing_is_a_failed_fetch(monkeypatch, listing):
    """A real empty week is a 200 with data.leagues[0].games == []; anything without data.leagues is unknown."""
    from sportsdataverse.errors import AssetFetchError

    calls = _route(monkeypatch, leagueGameIdsByDate=listing)
    with pytest.raises(AssetFetchError, match="leagueGameIdsByDate sent no league listing for 2025 week 3"):
        y.yahoo_cfb_scoreboard(season=2025, week=3)
    assert [q for q, _ in calls] == ["leagueGameIdsByDate"]


def test_scoreboard_listing_204_over_http_is_a_failed_fetch(monkeypatch):
    """Through the real _get decoder: a 204 on the listing decodes to {} and raises, not an empty week."""
    import sportsdataverse._codegen_runtime as rt
    from sportsdataverse.errors import AssetFetchError

    monkeypatch.setattr(rt, "download", lambda url=None, **k: _HttpResp(204, ""))
    with pytest.raises(AssetFetchError, match="no league listing"):
        y.yahoo_cfb_scoreboard(season=2025, week=1)


def test_scoreboard_empty_listing_is_an_empty_typed_frame(monkeypatch):
    """No ids for the week is a real empty week: 0 rows, the full 20-column schema, no raise."""
    calls = _route(monkeypatch, leagueGameIdsByDate={"data": {"leagues": [{"games": []}]}})
    df = y.yahoo_cfb_scoreboard(season=2025, week=22)
    assert df.shape == (0, 20) and df.schema == pl.Schema(y._SCOREBOARD_SCHEMA)
    assert [q for q, _ in calls] == ["leagueGameIdsByDate"]


@pytest.mark.parametrize("qualified", [True, None, "true", 1, 0, np.False_], ids=repr)
def test_player_season_stats_qualified_raises_before_any_request(monkeypatch, qualified):
    """Yahoo answers qualified=true with HTTP 400 whatever sortStat is sent; anything but False fails fast."""
    calls = []
    monkeypatch.setattr(y, "_get", lambda *a, **k: calls.append(k.get("params")) or MODERN)
    with pytest.raises(ValueError, match="qualified must be False"):
        y.yahoo_cfb_player_season_stats(season=2024, qualified=qualified)
    assert calls == []
    y.yahoo_cfb_player_season_stats(season=2024, qualified=False)
    assert len(calls) == 1 and calls[0]["qualified"] == "false"


def test_teams_on_a_real_capture(monkeypatch):
    calls = _route(monkeypatch, leagueTeams=_fixture("shangrila_league_teams_ncaaf.json"))
    df = y.yahoo_cfb_teams(season=2025)
    assert calls == [("leagueTeams", {**calls[0][1], "league": "ncaaf", "season": 2025})]
    assert df.schema == pl.Schema(y._TEAMS_SCHEMA)  # every column Utf8, editorial column set kept
    assert df["team_id"].to_list() == ["ncaaf.t.1", "ncaaf.t.116", "ncaaf.t.226"]
    clemson = df.row(0, named=True)
    assert clemson == {
        "team_id": "ncaaf.t.1",
        "abbreviation": "CLEM",
        "display_name": "Clemson",
        "full_name": "Clemson Tigers",
        "location": "Clemson",
        "nickname": "Tigers",
        "conference": "Atlantic Coast",
        "conference_abbreviation": None,
        "conference_id": "1",
        "division": "FBS",
        "division_id": "1",
        "seatgeek_id": None,
    }
    assert df["division"].to_list() == ["FBS", "FCS", "D2"]
    assert df["seatgeek_id"].null_count() == df.height == df["conference_abbreviation"].null_count()


def test_teams_empty_payload_keeps_schema(monkeypatch):
    _route(monkeypatch, leagueTeams={"data": {"leagues": []}})
    df = y.yahoo_cfb_teams(season=2025)
    assert df.height == 0 and df.columns == list(y._TEAMS_SCHEMA)


def test_boxscore_default_is_parsed_like_its_siblings(monkeypatch):
    """The module contract is polars-by-default; pin both directions so it cannot drift back."""
    _route(monkeypatch, playbookBoxscore={"data": {"games": []}})
    df = y.yahoo_cfb_boxscore("ncaaf.g.202509270116")
    assert isinstance(df, pl.DataFrame) and df.columns == list(y._BOXSCORE_SCHEMA)
    out = y.yahoo_cfb_boxscore("ncaaf.g.202509270116", return_parsed=False)
    assert "data" in out  # return_parsed=False -> raw passthrough


def test_boxscore_on_a_real_capture(monkeypatch):
    """playbookBoxscore, ncaaf.t.114 at Montana (ncaaf.t.116), 2025-09-27: two players
    with stats and one without per side; null stats are dropped."""
    calls = _route(monkeypatch, playbookBoxscore=_fixture("shangrila_playbook_boxscore_ncaaf.json"))
    df = y.yahoo_cfb_boxscore("ncaaf.g.202509270116")
    assert calls[0][1]["gameId"] == "ncaaf.g.202509270116" and calls[0][1]["isFootball"] == "true"
    assert df.columns == list(y._BOXSCORE_SCHEMA)
    assert all(dtype == pl.Utf8 for dtype in df.schema.values())
    assert df.height == 14  # home 3 + 2 stats, away 5 + 4; stat-less players add no rows
    assert df["game_id"].unique().to_list() == ["ncaaf.g.202509270116"]
    assert df["player_id"].null_count() == 0 and set(df["stat_variation"]) == {"Game"}
    qb = df.filter((pl.col("player_id") == "ncaaf.p.336870") & (pl.col("stat_type_id") == "PASSING_YARDS"))
    assert qb.select("team_id", "home_away", "stat_category", "stat_name", "value").row(0) == (
        "ncaaf.t.114",
        "away",
        "Passing",
        "Passing Yards",
        "262",
    )
    receiver = df.filter(pl.col("player_id") == "ncaaf.p.312809")
    assert set(receiver["stat_category"]) == {"Receiving"} and set(receiver["home_away"]) == {"home"}
    assert df["stat_category"].null_count() == 0


@pytest.mark.parametrize("payload", [None, {}, {"data": {}}, {"data": {"games": []}}, "junk"])
def test_boxscore_parsed_empty_payload_keeps_schema(monkeypatch, payload):
    _route(monkeypatch, playbookBoxscore=payload)
    df = y.yahoo_cfb_boxscore("ncaaf.g.1", return_parsed=True)
    assert df.height == 0 and df.columns == list(y._BOXSCORE_SCHEMA)


def test_boxscore_parsed_pandas(monkeypatch):
    _route(monkeypatch, playbookBoxscore=_fixture("shangrila_playbook_boxscore_ncaaf.json"))
    df = y.yahoo_cfb_boxscore("ncaaf.g.202509270116", return_as_pandas=True)
    assert len(df) == 14 and "stat_name" in df.columns


@skip_if_no_live
def test_live_player_season_stats():
    df = y.yahoo_cfb_player_season_stats(season=2024, return_as_pandas=True)
    # subset-direction: Yahoo may add columns over time
    for col in ("player_id", "display_name", "team", "passing_yards", "season"):
        assert col in df.columns
    assert len(df) > 0


# --------------------------------------------------------------------------------------
# B-L50: the season-stat tables on real Yahoo captures (tests/fixtures/yahoo/README.md):
# the modern team table (leagueStatsByTeam, 2024 FBS, trimmed to its first 3 teams) and the
# legacy player table (season-stats passing leaders). Every expected value is read from the
# payload: one row per entity, one column per statId holding that stat's value.
# --------------------------------------------------------------------------------------

_YAHOO = Path(__file__).resolve().parents[1] / "fixtures" / "yahoo"


def _yahoo(name):
    return json.loads((_YAHOO / f"{name}.json").read_text(encoding="utf-8"))


def test_team_season_stats_on_a_real_capture(monkeypatch):
    raw = _yahoo("shangrila_team_season_stats_ncaaf_2024")
    monkeypatch.setattr(y, "_get", lambda url, params=None, headers=None, **k: raw)
    df = y.yahoo_cfb_team_season_stats(season=2024)
    teams = raw["data"]["leagues"][0]["footballStats"]
    assert df["team"].to_list() == ["Clemson", "Duke", "Florida St."] == [t["team"]["displayName"] for t in teams]
    assert df["team_abbreviation"].to_list() == [t["team"]["abbreviation"] for t in teams]
    assert df["season"].unique().to_list() == [2024]
    for i, team in enumerate(teams):
        for stat in team["stats"]:
            assert df[y._clean(stat["statId"])][i] == stat["value"], (team["team"]["displayName"], stat["statId"])


def test_player_season_stats_legacy_on_a_real_capture(monkeypatch):
    raw = _yahoo("shangrila_season_stats_football_passing_ncaaf")
    monkeypatch.setattr(y, "_get", lambda url, params=None, headers=None, **k: raw)
    df = y.yahoo_cfb_player_season_stats_legacy(season=2024, category="Passing", sort_stat="PASSING_YARDS")
    leaders = raw["data"]["leagues"][0]["leaders"]
    assert df.height == len(leaders) == 3
    assert df["player_id"].to_list() == [r["player"]["playerId"] for r in leaders]
    assert df["display_name"].to_list() == [r["player"]["displayName"] for r in leaders]
    for i, row in enumerate(leaders):
        for stat in row["stats"]:
            assert df[y._clean(stat["statId"])][i] == stat["value"], (row["player"]["displayName"], stat["statId"])


@pytest.mark.parametrize("season, wrong", [(2013, "are 0"), (2016, "are 0"), (2018, "too high"), (2021, "too high")])
def test_team_stats_warn_for_the_seasons_yahoo_gets_wrong(monkeypatch, season, wrong):
    """Checked against ESPN on 2026-12-22 (NM-0587); 2017 and 2022 on agree, so they stay silent."""
    monkeypatch.setattr(y, "_get", lambda url, params=None, headers=None, **k: MODERN if "ByTeam" in url else LEGACY)
    match = rf"{season} college football sack and interception totals .*{wrong}"
    with pytest.warns(UserWarning, match=match):
        y.yahoo_cfb_team_season_stats(season=season)
    with pytest.warns(UserWarning, match=match):
        y.yahoo_cfb_team_season_stats_legacy(season=season, category="Defense")
    y.yahoo_cfb_team_season_stats_legacy(season=season, category="Rushing")  # not a column it gets wrong
    for fine in (2017, 2022, 2024):
        y.yahoo_cfb_team_season_stats(season=fine)


def test_team_stats_before_2013_are_an_empty_frame(monkeypatch):
    """The captured 2012 answer has no teams: a zero-row frame, and nothing to warn about."""
    body = {
        "data": {
            "leagues": [
                {
                    "sport": {"sportId": 1, "name": "Football"},
                    "shortName": "NCAAF",
                    "fullName": "ncaaf",
                    "name": "College Football",
                    "footballStats": [],
                }
            ]
        },
        "extensions": {},
    }
    monkeypatch.setattr(y, "_get", lambda *a, **k: body)
    assert y.yahoo_cfb_team_season_stats(season=2012).height == 0

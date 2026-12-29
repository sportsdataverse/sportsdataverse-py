"""Public route and source identity checks for the nonstandard reader captures."""

from __future__ import annotations

import csv
import gzip
import json
from collections import Counter, defaultdict
from pathlib import Path
from unittest.mock import patch

import pandas as pd
import polars as pl
import pytest
import yaml
from polars.testing import assert_frame_equal

from sportsdataverse import wbb
from sportsdataverse.cfb import on3
from sportsdataverse.errors import AssetFetchError
from sportsdataverse.hockey.del_ import del_esports
from sportsdataverse.hockey.eihl import eihl_esports
from sportsdataverse.hockey.esports_parsers import parse_esports_pbp
from sportsdataverse.hockey.icehl import icehl_esports
from sportsdataverse.nhl import nhl_api_web
from sportsdataverse.hockey.ha import ha_parsers
from sportsdataverse.hockey.shl import shl_parsers
from sportsdataverse.providers.cbs import cbs_napi
from sportsdataverse.soccer.nwsl import nwsl_api
from sportsdataverse.wbb import bart_wbb
from tests.codegen.test_runtime_errors import _serve
from tools import _feed_replay

ROOT = Path(__file__).resolve().parents[2]
FIX = ROOT / "tests/fixtures"
SEASON = "nwsl::Football_Season::0b6761e4701749f593690c0f338da74c"


def _load(filename):
    return json.loads((FIX / filename).read_bytes())


def _replay(reader, payload, url, *args, null_columns=(), boolean_nulls=(), query=None, **kwargs):
    """Verify the exact route and equivalent public returns, including nulls and row order."""
    frames = []
    for pandas in (False, True):
        with patch(f"{reader.__module__}._get", return_value=payload) as get:
            result = reader(*args, return_as_pandas=pandas, **kwargs)
        get.assert_called_once()
        assert get.call_args.args == (url,)
        params = get.call_args.kwargs.get("params", {})
        assert {k: v for k, v in params.items() if v is not None} == (
            {"locale": "en-US"} if "nwslsoccer" in url else query or {}
        )
        assert isinstance(result, pd.DataFrame if pandas else pl.DataFrame)
        if pandas and boolean_nulls:
            # EIHL has no penalties. Pandas stores the all-null Boolean columns as object.
            for name in boolean_nulls:
                assert frames[0][name].dtype == pl.Boolean and frames[0][name].null_count() == frames[0].height
                assert str(result[name].dtype) == "object" and result[name].isna().all()
            frames.append(pl.from_pandas(result, schema_overrides=dict.fromkeys(boolean_nulls, pl.Boolean)))
        elif pandas and null_columns:
            assert all(str(result[name].dtype) == "object" and result[name].isna().all() for name in null_columns)
            frames.append(pl.from_pandas(result, schema_overrides=dict.fromkeys(null_columns, pl.Null)))
        else:
            frames.append(pl.from_pandas(result) if pandas else result)
    if null_columns:
        assert set(frames[0].select(pl.col(pl.Null)).columns) == set(null_columns)
    assert_frame_equal(*frames, check_exact=True)
    return frames[0]


def test_cbs_ncaaf_event_order_and_keys():
    root = "https://api.cbssports.com/napi/resource/"
    payload = _load("cbs/game_scoring_plays_ncaaf.json")
    plays = _replay(cbs_napi.cbs_game_scoring_plays, payload, root + "game/scoring/plays/50027666", 50027666)
    assert plays["id"].to_list() == [int(play["id"]) for play in payload["plays"]]
    assert plays["game_id"].to_list() == [50027666] * 10
    registry = _replay(cbs_napi.cbs_endpoint_registry, _load("cbs/endpoint_registry.json"), root + "endpoint/registry")
    assert registry.filter(pl.col("key") == "BoxscoreResource")["path"].item() == "/resource/game/boxscore/{gameId}"


@pytest.mark.parametrize(
    ("reader", "path"),
    [
        (cbs_napi.cbs_event, "event"),
        (cbs_napi.cbs_event_entrants, "event/entrants"),
        (cbs_napi.cbs_event_venues, "event/venues"),
        (cbs_napi.cbs_venue, "venue"),
    ],
)
def test_cbs_refusal_is_never_event_coverage(monkeypatch, reader, path):
    # The shared app-only refusal tests error handling, not successful records.
    body = (FIX / "cbs_napi/auth_401.json").read_text(encoding="utf-8")
    _serve(monkeypatch, 401, body)
    with pytest.raises(AssetFetchError, match=rf"resource/{path}/1.*HTTP 401"):
        reader(1)


def test_cbs_failures_are_not_successful_replays():
    rejected = {"tests/fixtures/cbs_napi/auth_401.json", "tests/fixtures/cbs_napi/warnings_404.json"}
    assert rejected.isdisjoint(path for _, path in _feed_replay.native_inputs())


def test_cbs_game_and_scoreboard_keep_the_original_venue_and_team_keys():
    with gzip.open(FIX.parent / "cfb/fixtures/cbs_cfb/cbs_cfb_401856682.json.gz", "rt", encoding="utf-8") as source:
        bundle = json.load(source)
    for key in ("game", "scoreboard"):
        assert _load(f"reader_replay/cbs_{key}_50027666.json") == bundle[key]
    root = "https://api.cbssports.com/napi/resource/game/"
    game = _replay(
        cbs_napi.cbs_game,
        bundle["game"],
        root + "50027666",
        50027666,
        null_columns=(
            "home_team away_team venue league home_team_shootout_outcome away_team_shootout_outcome "
            "lineup odds game_odds game_outcomes boxscore probable_players scoring season_league"
        ).split(),
    )
    assert game.select("game_id", "home_team_id", "away_team_id", "venue_id").row(0) == (50027666, 853, 758, 26457322)
    board = _replay(
        cbs_napi.cbs_game_scoring_scoreboard,
        bundle["scoreboard"],
        root + "scoring/scoreboard/50027666",
        50027666,
        null_columns=["game_status_last_play_score_type"],
    )
    assert board.select("_id", "game_status_homescore_total", "game_status_awayscore_total").row(0) == (
        50027666,
        "24",
        "23",
    )


def _on3(reader, short, key):
    payload = _load("reader_replay/" + short.replace("/", "_") + ".json")
    return _replay(reader, payload, "https://api.on3.com/public/rdb/v1/" + short, key)


def test_on3_person_and_org_keys_are_not_interchangeable():
    coach = _on3(on3.on3_coaches_profile, "coaches/134971/profile", 134971)
    assert coach.select("key", "organization_key", "full_name").row(0) == (134971, 17954, "Kirby Smart")
    org = _on3(on3.on3_player_organizations, "player/89617/organizations", 89617)
    assert json.loads(org["organizations"].item())[0]["organization"]["key"] == 869
    targets = _on3(on3.on3_player_team_targets, "player/89617/team-targets", 89617)
    assert targets.height == targets["team_key"].n_unique() == 16
    assert targets.filter(pl.col("committed_date").is_not_null()).select(
        "team_key", "year", "committed_date"
    ).rows() == [(8288, 2023, "2022-07-16T00:00:00")]
    visits = _on3(on3.on3_player_visit_center, "player/89617/visit-center", 89617)
    groups = json.loads(visits["visits"].item())
    assert [v["organization"]["key"] for v in groups] == targets["team_key"].head(5).to_list()
    assert [v["count"] for v in groups] == [2, 1, 1, 1, 1]
    assert groups[0]["officialVisits"][0]["key"] == 51523
    assert groups[0]["unofficialVisits"][0]["key"] == 51526


@pytest.mark.parametrize(
    ("reader", "suffix", "column"),
    [
        (on3.on3_commits_organizations_org_key, "", "commits"),
        (on3.on3_commits_organizations_latest_commits, "/latest-commits", "commits_list"),
    ],
)
def test_on3_commit_status_groups_keep_dated_recruitments(reader, suffix, column):
    path = "commits/organizations/1867" + suffix
    result = _on3(reader, path, 1867)
    groups = json.loads(result[column].item())
    source = _load("reader_replay/" + path.replace("/", "_") + ".json")["commits"]
    assert groups == (source["list"] if suffix else source)
    keys = [(p["key"], p["recruitmentKey"], p["commitStatus"]["date"]) for g in groups for p in g["players"]]
    assert len(set(keys)) == len(keys) == (5 if suffix else 4)
    assert keys[0] == ((249064, 221531, "2026-07-10T13:15:00") if suffix else (238147, 198854, "2025-06-26T19:24:00"))


def test_nwsl_null_stages_and_standings_are_separate():
    base = f"https://api-sdp.nwslsoccer.com/v1/nwsl/football/seasons/{SEASON}/"
    stages = _load("reader_replay/stages.json")
    assert stages["stages"] is None
    assert _replay(nwsl_api.nwsl_stages, stages, base + "stages", SEASON).is_empty()
    matchdays = _load("reader_replay/matchdays.json")
    days = _replay(nwsl_api.nwsl_matchdays, matchdays, base + "matchdays", SEASON)
    assert days["season_id"].to_list() == [SEASON] * 30
    assert days["stage_id"].to_list() == [day["stageId"] for day in matchdays["matchdays"]]
    assert days["stage_id"].n_unique() == 4
    assert days["name"].tail(3).to_list() == [
        "Play-offs - Quarter-finals",
        "Play-offs - Semi-finals",
        "Championship - Final",
    ]
    payload = _load("reader_replay/standings_overall.json")
    table = _replay(nwsl_api.nwsl_standings, payload, base + "standings/overall", SEASON)
    assert table.height == 48
    for split in payload["standings"]:
        assert split["competition"]["seasonId"] == SEASON
        rows = table.filter(pl.col("split_type") == split["type"])
        assert rows["team_id"].to_list() == [team["teamId"] for team in split["teams"]]
        assert rows["rank"].to_list() == list(range(1, 17))
    assert table.filter((pl.col("split_type") == "table") & (pl.col("points") == 47))["rank"].to_list() == [7, 8]


def test_swedish_hockey_plays_only_completed_games_and_keeps_ranks():
    games = shl_parsers.parse_shl_schedule(_load("shl/sports-v2__next-game-day.json"))
    assert (
        games.select("ssgt_uuid", "start_date_time", "state").rows()
        == [("qa98unlbd6", "2026-10-15T17:00:00.000Z", "pre-game")] * 3
    )
    stats = "shl/full/statistics-v2__stats-info__"
    teams = shl_parsers.parse_shl_stats_info(_load(stats + "teams_result__iuzqg7dqk9.json"))
    assert teams["rank"].to_list() == [1, 2, 3, 4, 5, 5, 5, 8, 9, 10, 10, 10, 13, 14]
    goalies = shl_parsers.parse_shl_stats_info(_load(stats + "goalkeepers_summary__iuzqg7dqk9.json"))
    assert goalies.height == 36 and goalies["rank"].null_count() == 21
    played = ha_parsers.parse_ha_games(_load("ha/full/all-time-games-stats__2026__played.json"))
    future = ha_parsers.parse_ha_games(_load("ha/api__all-time-games-stats@2026-unplayed.json"))
    assert played.height == 68 and played["is_played"].all()
    assert future.select("home_score", "away_score", "is_played").rows() == [(0, 0, False)] * 3
    table = ha_parsers.parse_ha_standings(_load("ha/api__league-standings-all-time.json"))
    assert table.filter(pl.col("total_points") == 72).select("rank", "team_code").rows() == [(8, "IKO"), (9, "AIS")]
    old = ha_parsers.parse_ha_standings(_load("ha/api__league-standings-all-time@2005.json"))
    assert old.height == 15 and old["team_code"][0] == "MIF"


def test_wbb_public_ratings_match_the_womens_csv_and_schema():
    body = (FIX / "torvik/ncaaw_2025_team_results_head.csv").read_text(encoding="utf-8")
    url = "https://barttorvik.com/ncaaw/2025_team_results.csv"
    direct = _replay(bart_wbb.bart_wbb_ratings, body, url, 2025)
    assert_frame_equal(direct, _replay(wbb.bart_wbb_ratings, body, url, 2025), check_exact=True)
    schema = yaml.safe_load((ROOT / "tools/codegen/schemas/native/bart_wbb/ratings.yaml").read_bytes())
    types = {"integer": pl.Int64, "character": pl.String, "numeric": pl.Float64}
    assert list(direct.schema.items()) == [(c["name"], types[c["type"]]) for c in schema["columns"]]
    source = list(csv.DictReader(body.splitlines()))
    assert direct.select("rank", "team", "conf").rows() == [(int(r["rank"]), r["team"], r["conf"]) for r in source]
    assert direct["rank"].to_list() == list(range(1, 16))
    assert sum(direct.null_count().row(0)) == 0


@pytest.mark.parametrize(
    ("reader", "bucket", "directory", "game", "count", "penalties"),
    [
        (del_esports.del_pbp, "de", "del_esports/full", 4444, 27, 8),
        (icehl_esports.icehl_pbp, "icehl", "icehl_esports", 8161, 9, 3),
        (eihl_esports.eihl_pbp, "eihl", "eihl_esports", 4440, 8, 0),
    ],
)
def test_hockey_period_records_keep_clock_order_and_player_keys(reader, bucket, directory, game, count, penalties):
    payload = _load(directory + "/matches__match_id__period-events.json")
    url = f"https://s3.eu-west-1.amazonaws.com/{bucket}.hokejovyzapis.cz/matches/{game}/period-events.json"
    boolean_nulls = ("disciplined_functionary", "disciplined_bm") if reader is eihl_esports.eihl_pbp else ()
    table = _replay(reader, payload, url, game, boolean_nulls=boolean_nulls)
    # The public reader supplies its league-specific schema to the shared decoder.
    schema = {
        del_esports.del_pbp: del_esports,
        eihl_esports.eihl_pbp: eihl_esports,
        icehl_esports.icehl_pbp: icehl_esports,
    }[reader]._PARSER_COLUMNS["pbp"]
    assert_frame_equal(table, parse_esports_pbp(payload, columns=schema), check_exact=True)
    assert payload["overtime"] == payload["shootout"] == []
    ordered = [(period, ev) for period in ("1", "2", "3") for ev in payload[period]]
    assert table.height == len(ordered) == count
    assert table.select("event_index", "period", "time", "event_type").rows() == [
        (i, period, ev["time"], ev["type"]) for i, (period, ev) in enumerate(ordered)
    ]
    for kind, field, column in [
        ("goal", "scorer", "scorer_player_id"),
        ("penalty", "disciplinedPlayer", "penalized_player_id"),
    ]:
        rows = table.filter(pl.col("event_type") == kind)
        expected = [(ev["data"].get(field) or {}).get("playerId") for _, ev in ordered if ev["type"] == kind]
        if kind == "penalty":
            assert rows.height == penalties
        if expected:
            assert rows[column].to_list() == expected
        else:
            assert rows.is_empty()
            assert table[column].null_count() == count


def test_smartlinks_empty_array_does_not_certify_fields():
    payload = _load("reader_replay/smartlinks_empty.json")
    assert payload == []
    table = _replay(nhl_api_web.nhl_smartlinks, payload, "https://api-web.nhle.com/v1/smartlinks")
    assert table.is_empty()
    assert "nhl_api_web.smartlinks" not in dict(_feed_replay.native_inputs())


@pytest.mark.parametrize(
    ("reader", "path"),
    [
        (cbs_napi.cbs_game_boxscore, "boxscore"),
        (cbs_napi.cbs_game_lineup, "lineup"),
        (cbs_napi.cbs_game_outcomes, "outcomes"),
    ],
)
def test_cbs_unavailable_game_details_are_not_rosters(monkeypatch, reader, path):
    game = _load("reader_replay/cbs_game_50027666.json")
    assert game["gameId"] == 50027666 and game["gameAbbr"] == "NCAAF_20260912_OHIOST@TEXAS"
    assert (game["homeTeamId"], game["awayTeamId"], game["winningTeamId"]) == (853, 758, 853)
    assert (game["gameStatus"], game["homeTeamScore"], game["awayTeamScore"]) == ("F", 24, 23)
    assert game[{"outcomes": "gameOutcomes"}.get(path, path)] is None
    name = "boxscore_auth_401.json" if path == "boxscore" else "auth_401.json"
    body = (FIX / "cbs_napi" / name).read_text(encoding="utf-8")
    assert json.loads(body)["meta"]["authSettings"]["requireAuth"]
    _serve(monkeypatch, 401, body)
    for pandas in (False, True):
        with pytest.raises(AssetFetchError, match=rf"resource/game/{path}/50027666.*HTTP 401"):
            reader(game["gameId"], return_as_pandas=pandas)
    assert "cbs_napi.game_" + path not in dict(_feed_replay.native_inputs())


@pytest.mark.parametrize(
    ("reader", "name", "count"),
    [
        (on3.on3_filters_conferences, "conferences", 19),
        (on3.on3_filters_positions, "positions", 115),
        (on3.on3_filters_sports, "sports", 22),
        (on3.on3_filters_teams, "teams", 136),
        (on3.on3_filters_years, "years", 32),
    ],
)
def test_on3_filter_order_and_identity(reader, name, count):
    payload = _load(f"reader_replay/filters_{name}.json")
    request = {}
    if name in ("conferences", "positions", "teams"):
        request["sport_key"] = 1
    if name in ("conferences", "teams"):
        request["year"] = 2025
    query = {("sportKey" if key == "sport_key" else key): v for key, v in request.items()}
    rows = _replay(reader, payload, "https://api.on3.com/public/rdb/v1/filters/" + name, query=query, **request)
    assert rows.height == len(payload) == count
    if name == "years":
        assert rows["value"].to_list() == [str(y) for y in payload]
    elif name == "teams":
        assert rows.select("org_key", "org_name", "site_slug").rows() == [
            (r["orgKey"], r["orgName"], r["siteSlug"]) for r in payload
        ]
        assert rows.filter(pl.col("site_slug").is_null())["org_key"].to_list() == [3376, 14710]
    else:
        assert rows.select("key", "name", "abbreviation").rows() == [
            (r["key"], r["name"], r["abbreviation"]) for r in payload
        ]
        if name == "positions":
            assert rows.filter(pl.col("name") == "Player Personnel Analyst")["key"].to_list() == [85, 86]


def _draft(reader, route):
    payload = _load(f"reader_replay/org_1867_{route}_2025.json")
    url = "https://api.on3.com/public/rdb/v1/organizations/1867/" + route
    query = {"year": 2025, "sportKey": 1}
    request = dict(query)
    if route != "draft-count-by-stars":
        query.update(page=1, pageSize=25)
        request.update(page=1, page_size=25)
    rows = _replay(reader, payload, url, 1867, query=query, **request)
    if isinstance(payload, dict) and "pagination" in payload:
        page = payload["pagination"]
        assert page["currentPage"] == page["pageCount"] == 1
        assert page["count"] == len(payload["list"]) == rows.height
    return rows


def test_on3_draft_cohorts_and_picks():
    counts = _draft(on3.on3_organizations_draft_count_by_year, "draft-count-by-year")
    classes = _draft(on3.on3_organizations_draft_class_by_year, "draft-class-by-year")
    stars = _draft(on3.on3_organizations_draft_count_by_stars, "draft-count-by-stars")
    grouped = _draft(on3.on3_organizations_drafted_players, "drafted-players")
    selected = classes.filter(pl.col("year") == 2025)
    players = [player for group in grouped["players"] for player in json.loads(group)]
    assert len(players) == selected["total"].item() == counts.filter(pl.col("year") == 2025)["count"].item() == 7
    # On3 echoes sportKey 0 on the records despite sportKey=1 in the request.
    assert {(r["year"], r["sportKey"], r["collegeOrganization"]["key"]) for r in players} == {(2025, 0, 1867)}
    assert [(r["player"]["key"], r["overallPick"]) for r in players] == [
        (117370, 12),
        (61554, 31),
        (112976, 190),
        (81442, 130),
        (97105, 134),
        (54407, 92),
        (100840, 175),
    ]
    assert len({r["overallPick"] for r in players}) == len({r["player"]["key"] for r in players}) == 7
    labels = ["five_stars", "four_stars", "three_stars", "zero_stars"]
    assert selected.select(labels).row(0) == tuple(
        sum(p["rating"]["consensusStars"] == s for p in players) for s in (5, 4, 3, 0)
    )
    # The star summary counts rated picks across classes. It cannot stand in for the annual total.
    assert counts["count"].sum() == classes["total"].sum() == 176
    # The star summary omits the 43 zero-star picks present in annual classes.
    assert stars.select(labels).row(0) == (43, 72, 18, 0)
    assert classes.select(labels).sum().row(0) == (43, 72, 18, 43)
    assert stars["total"].item() == 133
    assert counts.filter(pl.col("count") == 0)["year"].to_list() == [2008]
    assert sorted(set(counts["year"]) - set(classes["year"])) == [2008]


_ON3_URL = "https://api.on3.com/public/rdb/v1/"
_FOOTBALL_2025 = {"sportKey": 1, "year": 2025}


@pytest.fixture(scope="module")
def on3_picks():
    """Keep all selection keys. On3 reports repeated overall picks even within a round."""
    players = []
    for number, size in enumerate((32, 32, 38, 36, 38, 40, 41), 1):
        raw = _load(f"reader_replay/drafts_round_{number}_2025.json")
        rows = _replay(
            on3.on3_drafts,
            raw,
            _ON3_URL + "drafts",
            sport_key=1,
            year=2025,
            round=number,
            query={**_FOOTBALL_2025, "round": number},
        )
        assert rows.height == size
        assert set(rows.select("year", "round", "sport_key").rows()) == {(2025, number, 1)}
        assert rows.select(
            "key",
            "player_key",
            "player_position_key",
            "player_state_key",
            "college_organization_key",
            "pick",
            "overall_pick",
            "rating_consensus_stars",
        ).rows() == [
            (
                p["key"],
                p["player"]["key"],
                p["player"]["position"]["key"],
                p["player"]["state"]["key"],
                p["collegeOrganization"]["key"],
                p["pick"],
                p["overallPick"],
                p["rating"]["consensusStars"] if p["rating"] is not None else None,
            )
            for p in raw
        ]
        players.extend(rows.to_dicts())
    assert len(players) == len({p["player_key"] for p in players}) == len({p["key"] for p in players}) == 257
    counts = Counter(p["overall_pick"] for p in players)
    assert {k: n for k, n in counts.items() if n > 1} == {108: 2, 154: 2, 192: 2}
    return players


def _rankings(reader, route, count):
    rows = []
    for page in range(1, (count + 19) // 20 + 1):
        raw = _load(f"reader_replay/{route}_{page}_2025.json")
        pagination = raw["pagination"]
        assert (pagination["count"], pagination["offset"], pagination["limit"]) == (count, len(rows), 20)
        assert pagination["currentPage"] == page
        table = _replay(
            reader,
            raw,
            _ON3_URL + route,
            sport_key=1,
            year=2025,
            page=page,
            page_size=150,
            query={**_FOOTBALL_2025, "page": page, "pageSize": 150},
        )
        assert table["organization_key"].to_list() == [r["organization"]["key"] for r in raw["list"]]
        rows.extend(table.to_dicts())
    assert [r["rank"] for r in rows] == list(range(1, count + 1))
    assert len({r["organization_key"] for r in rows}) == count
    return rows


def _grades(players):
    return Counter(p["rating_consensus_stars"] for p in players)


def test_on3_pick_rank_and_recruiting_rank_have_different_order(on3_picks):
    colleges = defaultdict(list)
    for player in on3_picks:
        colleges[player["college_organization_key"]].append(player)

    pick_ranks = _rankings(on3.on3_draft_pick_organization_rank, "draft-pick-organization-rank", 94)
    assert sum(r["total"] for r in pick_ranks) == len(on3_picks)
    assert sum(r["total"] == 0 for r in pick_ranks) == 8
    for row in pick_ranks:
        picks = colleges[row["organization_key"]]
        assert row["total"] == len(picks)
        rounds = Counter(min(p["round"], 4) for p in picks)
        for n, field in enumerate(("first_round", "second_round", "third_round", "fourth_through_seventh_round"), 1):
            assert row[field] == rounds[n]

    org_ranks = _rankings(on3.on3_draft_organization_rank, "draft-organization-rank", 20)
    assert pick_ranks[6]["organization_key"] == org_ranks[9]["organization_key"] == 1867
    for row in org_ranks:
        picks = colleges[row["organization_key"]]
        assert row["total"] == len(picks)
        grades = _grades(picks)
        assert (row["five_stars"], row["four_stars"], row["three_stars"]) == (grades[5], grades[4], grades[3])


def test_on3_national_and_state_star_populations(on3_picks):
    national = _replay(
        on3.on3_drafts_by_stars_summary,
        _load("reader_replay/drafts-by-stars-summary_2025.json"),
        _ON3_URL + "drafts-by-stars-summary",
        year=2025,
        sport_key=1,
        query=_FOOTBALL_2025,
    ).row(0, named=True)
    grades = _grades(on3_picks)
    assert grades == {5: 22, 4: 97, 3: 110, 0: 8, None: 20}
    assert national["total_drafted"] == len(on3_picks)
    for label, stars in (("five", 5), ("four", 4), ("three", 3)):
        assert national[label + "_stars_drafted"] == grades[stars]
    # The aggregate rolls missing ratings into zero stars. Individual selections retain null.
    assert national["zero_stars_drafted"] == grades[0] + grades[None]

    states = _replay(
        on3.on3_drafts_by_stars,
        _load("reader_replay/drafts-by-stars_2025.json"),
        _ON3_URL + "drafts-by-stars",
        year=2025,
        sport_key=1,
        year_span=1,
        query={**_FOOTBALL_2025, "yearSpan": 1},
    )
    assert states["state_key"].n_unique() == states.height == 51
    by_state = defaultdict(list)
    for p in on3_picks:
        by_state[p["player_state_key"]].append(p)
    for row in states.iter_rows(named=True):
        picks = by_state.pop(row["state_key"], [])
        grades = _grades(picks)
        assert row["total"] == len(picks)
        assert (row["five_stars"], row["four_stars"], row["three_stars"]) == (grades[5], grades[4], grades[3])
        assert row["zero_stars"] == grades[0] + grades[None]
    assert states["total"].sum() == 254
    assert {k: _grades(v) for k, v in by_state.items()} == {80: {3: 1}, 68: {3: 1}, 59: {3: 1}}


def test_on3_organization_grades_against_rounds_and_drafted_players(on3_picks):
    grouped = _replay(
        on3.on3_drafts_players,
        _load("reader_replay/drafts_1867_players_2025.json"),
        _ON3_URL + "drafts/1867/players",
        1867,
        year=2025,
        sportKey=1,
        query=_FOOTBALL_2025,
    )
    players = [p for group in grouped["players"] for p in json.loads(group)]
    prior = _draft(on3.on3_organizations_drafted_players, "drafted-players")
    assert [(p["year"], p["sportKey"], p["collegeOrganization"]["key"]) for p in players] == [(2025, 0, 1867)] * 7
    assert grouped["group"].to_list() == prior["group"].to_list()
    assert [p["key"] for p in players] == [p["key"] for group in prior["players"] for p in json.loads(group)]
    picks = [p for p in on3_picks if p["college_organization_key"] == 1867]
    assert sorted(
        (p["key"], p["player"]["key"], p["player"]["position"]["key"], p["overallPick"], p["rating"]["consensusStars"])
        for p in players
    ) == sorted(
        (p["key"], p["player_key"], p["player_position_key"], p["overall_pick"], p["rating_consensus_stars"])
        for p in picks
    )
    summary = _replay(
        on3.on3_organizations_drafts_by_stars_summary,
        _load("reader_replay/org_1867_drafts-by-stars-summary_2025.json"),
        _ON3_URL + "organizations/1867/drafts-by-stars-summary",
        1867,
        year=2025,
        query={"year": 2025},
    ).row(0, named=True)
    assert (summary["organization_key"], summary["draft_rank"]) == (1867, 10)
    assert summary["nat_total_drafted"] == len(on3_picks)
    assert summary["total_drafted"] == summary["overall_star_summary_drafted"] == len(picks) == 7
    grades = _grades(picks)
    for label, stars in (("five", 5), ("four", 4), ("three", 3)):
        assert summary[label + "_star_summary_drafted"] == grades[stars]


def _team_rank_pages(reader, slug, variant, sizes):
    """The blue-chip feed advertises all schools but only returns ranked ones."""
    route = "team-rankings" if variant == "team" else f"{variant}-team-rankings"
    rows = []
    for page, size in enumerate(sizes, 1):
        raw = _load(f"reader_replay/team-ranking_{variant}_{page}_2025.json")
        assert raw["relatedModel"] == {"key": 250, "sportKey": 1, "year": 2025, "averageCommits": 20}
        assert raw["pagination"]["currentPage"] == page
        assert raw["pagination"]["pageCount"] == len(sizes)
        assert raw["pagination"]["count"] == 238
        query = {} if page == 1 else {"page": page}
        table = _replay(
            reader,
            raw,
            f"{_ON3_URL}team-ranking/{slug}-2025/{route}",
            slug,
            2025,
            query=query,
            **query,
        )
        assert table.height == len(raw["list"]) == size
        if size:
            assert table["organization_key"].to_list() == [r["organization"]["key"] for r in raw["list"]]
        rows.extend(table.to_dicts())
    by_school = {r["organization_key"]: r for r in rows}
    assert len(by_school) == len(rows)
    return by_school


@pytest.fixture(scope="module")
def on3_team_ranks():
    # The blue-chip route rejects the word football. The sport identifier is a path component.
    consensus = _team_rank_pages(
        on3.on3_team_ranking_consensus_team_rankings, "football", "consensus", (50, 50, 50, 50, 38)
    )
    bluechips = _team_rank_pages(on3.on3_team_ranking_bluechips_team_rankings, "1", "bluechips", (50, 50, 50, 27, 0))
    return consensus, bluechips


def test_on3_blue_chips_follow_consensus_not_provider_rank(on3_team_ranks):
    consensus, bluechips = on3_team_ranks
    assert len(consensus) == 238
    assert {r["year"] for r in consensus.values()} == {2025}
    ranked = [key for key, row in consensus.items() if row["overall_consensus_rank"] is not None]
    assert list(bluechips) == ranked
    assert len(consensus.keys() - bluechips.keys()) == 61
    assert sum(r["deductions"] > 0 for key, r in consensus.items() if key in bluechips) == 87
    for rank, key in enumerate(ranked, 1):
        team, row = consensus[key], bluechips[key]
        assert team["overall_consensus_rank"] == row["overall_rank"] == rank
        assert team["conference_consensus_rank"] == row["conference_rank"]
        assert team["dispay_consensus_score"] == row["score"]
        assert row["score"] == pytest.approx(team["applied_average_consensus_rating"] - team["deductions"], abs=1e-10)
        count = team["consensus_five_stars"] + team["consensus_four_stars"]
        assert row["blue_chips"] == pytest.approx(100 * count / team["commits"], abs=1e-10)


def test_on3_recruiting_summary_is_the_full_class(on3_team_ranks):
    consensus, bluechips = on3_team_ranks
    team, row = consensus[1867], bluechips[1867]
    summary = _replay(
        on3.on3_team_ranking_organizations_summary,
        _load("reader_replay/team-ranking_org_1867_summary_2025.json"),
        _ON3_URL + "team-ranking/organizations/1867/summary",
        1867,
        query=_FOOTBALL_2025,
        **_FOOTBALL_2025,
    ).row(0, named=True)
    assert (summary["year"], summary["conference"]) == (2025, "SEC")
    assert summary["total_commits"] == team["commits"] == 21
    assert team["applied_commits"] == 20
    assert team["overall_rank"] == 4
    assert summary["national_rank_current"] == team["overall_consensus_rank"] == 3
    assert summary["conference_consensus_rank_current"] == team["conference_consensus_rank"]
    assert summary["class_rating_current"] == row["score"]
    assert summary["avg_distance"] == row["average_distance"]
    assert summary["in_state"] == row["in_state_count"]
    # Summary percentages have seven decimals of precision.
    assert summary["blue_chips"] == pytest.approx(row["blue_chips"], abs=1e-7)


def test_on3_draft_ranking_summary_tracks_selected_year(on3_picks):
    summary = _replay(
        on3.on3_organizations_draft_ranking_summary,
        _load("reader_replay/org_1867_draft-ranking-summary_2025.json"),
        _ON3_URL + "organizations/1867/draft-ranking-summary",
        1867,
        query=_FOOTBALL_2025,
        **_FOOTBALL_2025,
    ).row(0, named=True)
    assert summary["year_summary_name"] == "2025"
    assert summary["conference_abbreviation"] == "SEC"
    assert summary["span_summary"] is None
    picks = [r for r in on3_picks if r["college_organization_key"] == 1867]
    assert summary["year_summary_total_picks"] == len(picks) == 7
    assert summary["year_summary_first_round_picks"] == sum(r["round"] == 1 for r in picks) == 2
    assert summary["year_summary_first_three_round_picks"] == sum(r["round"] <= 3 for r in picks) == 3
    ranked = _rankings(on3.on3_draft_organization_rank, "draft-organization-rank", 20)
    school = next(r for r in ranked if r["organization_key"] == 1867)
    assert summary["year_summary_total_picks_rank"] == school["rank"] == 10


def test_on3_draft_state_counts_span_all_classes():
    states = _draft(on3.on3_organizations_draft_class_by_state, "draft-class-by-state")
    classes = _draft(on3.on3_organizations_draft_class_by_year, "draft-class-by-year")
    assert states.height == states["state_key"].n_unique() == 28
    assert states.select("state_key", "state_abbreviation", "count").head(3).rows() == [
        (1, "AL", 62),
        (10, "FL", 28),
        (11, "GA", 14),
    ]
    assert states["count"].sum() == classes["total"].sum() == 176
    assert classes.filter(pl.col("year") == 2025)["total"].item() == 7


@pytest.mark.parametrize(
    ("short", "route", "fixture", "query", "rows"),
    [
        (
            "team_ranking_bluechips_team_rankings",
            "team-ranking/1-2025/bluechips-team-rankings",
            "team-ranking_bluechips_1",
            {},
            50,
        ),
        (
            "organizations_draft_class_by_state",
            "organizations/1867/draft-class-by-state",
            "org_1867_draft-class-by-state",
            _FOOTBALL_2025,
            28,
        ),
        (
            "organizations_draft_ranking_summary",
            "organizations/1867/draft-ranking-summary",
            "org_1867_draft-ranking-summary",
            _FOOTBALL_2025,
            1,
        ),
    ],
)
def test_on3_documented_example_requests_match_public_captures(short, route, fixture, query, rows):
    api = yaml.safe_load((ROOT / "tools/codegen/endpoints/on3.yaml").read_bytes())
    example = next(ep["example_args"] for ep in api["endpoints"] if ep["short"] == short)
    payload = _load(f"reader_replay/{fixture}_2025.json")
    result = _replay(getattr(on3, f"on3_{short}"), payload, _ON3_URL + route, query=query, **example)
    assert result.height == rows


def test_on3_team_rank_pages_agree_by_school_across_ranking_orders(on3_team_ranks):
    consensus, bluechips = on3_team_ranks
    teams = _team_rank_pages(on3.on3_team_ranking_team_rankings, "football", "team", (50, 50, 50, 50, 38))
    # The same seasons, IDs, ratings and ranks appear in different orders.
    assert teams == consensus
    assert list(teams) != list(consensus)
    assert [row["overall_rank"] for row in teams.values()] == list(range(1, 178)) + [None] * 61
    assert {key for key, row in teams.items() if row["overall_consensus_rank"] is not None} == set(bluechips)


def test_on3_nil_100_distinguishes_global_and_group_rank():
    raw = _load("reader_replay/nil_100_2025.json")
    table = _replay(on3.on3_nil_100, raw, _ON3_URL + "nil-100", year=2025, query={"year": 2025})
    assert table.height == table["person_key"].n_unique() == 100
    assert table["valuation_rank"].to_list() == list(range(1, 101))
    assert table.select("person_key", "valuation_group_rank").rows() == [
        (record["person"]["key"], record["valuation"]["groupRank"]) for record in raw
    ]
    assert table.filter(pl.col("valuation_group_rank") == 1).height == 6


@pytest.mark.parametrize(("abbr", "key", "allowed"), [("AL", 1, None), ("FL", 10, True), ("TX", 44, True)])
def test_on3_state_abbreviation_overrides_and_nullable_flag(abbr, key, allowed):
    raw = _load(f"reader_replay/nil_compliances_{abbr}.json")
    # The public route requires abr. Verify a caller override takes precedence over the typed value.
    table = _replay(
        on3.on3_nil_compliances_state,
        raw,
        _ON3_URL + "nil-compliances/state",
        abr="AL",
        params={"abr": abbr} if abbr != "AL" else {},
        query={"abr": abbr},
    )
    assert table.select("state_key", "state_key_2", "state_abbreviation").rows() == [(key, key, abbr)]
    assert table["monetization_allowed"].item() is allowed


def test_on3_collective_detail_matches_recorded_list():
    listing = _load("on3/collective_groups.json")["list"]
    source = next(row for row in listing if row["key"] == 221)
    raw = _load("reader_replay/collective_group_221.json")
    table = _replay(on3.on3_collective_groups_key, raw, _ON3_URL + "collective-groups/221", 221)
    assert table.select(
        "key", "name", "organization_key", "organization_type", "slug", "merged_into_group_key"
    ).rows() == [
        tuple(
            source[key] for key in ("key", "name", "organizationKey", "organizationType", "slug", "mergedIntoGroupKey")
        )
    ]


@pytest.mark.parametrize("person, keys", [(89617, [741]), (15949, [1753, 1774])])
def test_on3_person_primary_matches_the_ordered_evaluation_history(person, keys):
    if person == 89617:
        identity = _load("on3/player_profile.json")
    else:
        identity = _load("reader_replay/person_sport_rankings_1_2025.json")["list"][0]["person"]
    assert identity["key"] == person
    prefix = f"reader_replay/person_{person}"
    url = f"{_ON3_URL}person/{person}/"
    primary = _replay(
        on3.on3_person_primary_recruitment_evaluation,
        _load(f"{prefix}_primary.json"),
        url + "primary-recruitment-evaluation",
        person,
    )
    raw = _load(f"{prefix}_evaluations.json")
    history = _replay(on3.on3_person_recruitment_evaluations, raw, url + "recruitment-evaluations", person)
    assert history.height == raw["pagination"]["count"] == len(keys)
    assert history["key"].to_list() == keys
    assert set(history["recruitment_key"]) == {identity["recruitmentKey"]}
    assert history.select(
        "author_key", "category", "primary", "date_added", "date_updated", "date_updated_unix"
    ).rows() == [
        (r["authorKey"], r["category"], r["primary"], r["dateAdded"], r["dateUpdated"], r["dateUpdatedUnix"])
        for r in raw["list"]
    ]
    assert primary.height == 1
    assert_frame_equal(primary, history.filter(pl.col("primary")), check_exact=True)


def test_on3_sport_rankings_join_on_person_not_current_recruitment():
    pages = []
    for page in (1, 2):
        raw = _load(f"reader_replay/person_sport_rankings_{page}_2025.json")
        extra = {} if page == 1 else {"page": page}
        result = _replay(
            on3.on3_person_sport_rankings,
            raw,
            _ON3_URL + "person-sport-rankings",
            sport_key=1,
            year=2025,
            query={"sportKey": 1, "year": 2025, **extra},
            **extra,
        )
        assert raw["pagination"]["currentPage"] == page
        assert result.height == 50
        assert result.select(
            "key",
            "person_key",
            "person_recruitment_key",
            "recruitment_key",
            "ranking_key",
            "position_key",
            "position_abbreviation",
            "overall_rank",
            "position_rank",
            "consensus_position_rank",
        ).rows() == [
            (
                row["key"],
                row["person"]["key"],
                row["person"]["recruitmentKey"],
                row["recruitmentKey"],
                row["rankingKey"],
                row["positionKey"],
                row["positionAbbreviation"],
                row["overallRank"],
                row["positionRank"],
                row["consensusPositionRank"],
            )
            for row in raw["list"]
        ]
        pages.append(result)
    table = pl.concat(pages)
    assert table["person_key"].n_unique() == table["key"].n_unique() == 100
    assert table["consensus_overall_rank"].to_list() == list(range(1, 101))
    changed = table.filter(pl.col("person_recruitment_key") != pl.col("recruitment_key"))
    assert changed.select("person_key", "person_recruitment_key", "recruitment_key").rows() == [
        (158482, 219938, 177588)
    ]


def test_on3_industry_comparision_preserves_all_services_and_missing_ratings():
    raw = _load("reader_replay/players_industry_comparision_list.json")
    result = _replay(on3.on3_players_industry_comparision_list, raw, _ON3_URL + "players/industry-comparision-list")
    assert result.height == result["person_key"].n_unique() == 50
    assert result.select("person_key", "person_recruitment_key").rows() == [
        (row["person"]["key"], row["person"]["recruitmentKey"]) for row in raw["list"]
    ]
    for rank, (encoded, source) in enumerate(zip(result["ratings"], raw["list"], strict=True), 1):
        ratings = json.loads(encoded)
        assert ratings == source["ratings"]
        assert [service["type"] for service in ratings] == ["Industry", "Consensus", "On3", "247", "Espn", "Rivals"]
        assert ratings[0]["overallRank"] == rank
        assert all(service["rankingYear"] == 2026 for service in ratings)
        assert all(ratings[-1][field] is None for field in ("rating", "overallRank", "positionRank", "stars"))


def test_on3_quote_detail_matches_list_identity_without_quote_text():
    source = next(row for row in _load("on3/quotes.json")["list"] if row["key"] == 26)
    raw = _load("reader_replay/quote_26.json")
    assert "body" not in raw
    detail = _replay(on3.on3_quotes_key, raw, _ON3_URL + "quotes/26", 26)
    assert detail.select("key", "person_key", "person_key_2", "category", "date_added", "date_updated").rows() == [
        (
            26,
            source["personKey"],
            source["person"]["key"],
            source["category"],
            source["dateAdded"],
            source["dateUpdated"],
        )
    ]


def test_on3_video_detail_preserves_category_and_missing_person():
    source = next(row for row in _load("on3/player_videos.json")["list"] if row["key"] == 159962)
    raw = _load("reader_replay/video_159962.json")
    assert not {"sourceUrl", "thumbnail", "title", "description"}.intersection(raw)
    detail = _replay(on3.on3_videos_video_key, raw, _ON3_URL + "videos/159962", 159962)
    assert detail.select("key", "category_key", "category_value", "date", "is_featured").rows() == [
        (159962, source["category"]["key"], source["category"]["value"], source["date"], source["isFeatured"])
    ]
    assert source["personKey"] == 89617
    assert detail.select("person_key", "person_sport", "featured_order").rows() == [(None, None, None)]

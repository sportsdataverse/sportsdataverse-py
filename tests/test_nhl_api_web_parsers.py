"""Offline parser tests for the NHL api-web parser layer in
``sportsdataverse.nhl.nhl_api_web_parsers``.

Captured fixtures live in ``tests/fixtures/nhl_api_web/``. See that
directory's README.md for provenance.

The 16 parsers + 2 dispatchers cover all 26 ``nhl_web_*`` wrappers
in :mod:`sportsdataverse.nhl.nhl_api_web` (game-center, schedule /
score, standings, team / player, leaders, draft).
"""

from __future__ import annotations

import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from tests.conftest import load_fixture


def _load(stem: str) -> dict:
    """Local alias for :func:`tests.conftest.load_fixture` bound to
    this module's fixture category ("nhl_api_web")."""
    return load_fixture("nhl_api_web", stem)


# ===========================================================================
# Game-center
# ===========================================================================


def test_parse_nhl_web_pbp_returns_one_row_per_play():
    from sportsdataverse.nhl import parse_nhl_web_pbp

    df = parse_nhl_web_pbp(_load("pbp_2024_scf_g7"))
    assert isinstance(df, pl.DataFrame)
    # 2024 SCF G7 has 331 plays in the capture
    assert df.height >= 100, f"expected >=100 plays, got {df.height}"
    for col in ("event_id", "type_code", "type_desc_key", "time_in_period", "sort_order"):
        assert col in df.columns, f"missing column {col!r}"


def test_parse_nhl_web_boxscore_unrolls_team_x_position_groups():
    """playerByGameStats ships 6 buckets (away/home × forwards/defense/
    goalies). The parser must merge all 6 into one frame and tag each
    row with home_away + position_group."""
    from sportsdataverse.nhl import parse_nhl_web_boxscore

    df = parse_nhl_web_boxscore(_load("boxscore_2024_scf_g7"))
    assert df.height >= 30, f"expected >=30 players, got {df.height}"
    assert "home_away" in df.columns
    assert "position_group" in df.columns
    assert "player_id" in df.columns
    # Verify both teams are present
    home_aways = set(df["home_away"].to_list())
    assert home_aways == {"home", "away"}, f"expected both home and away rows, got {home_aways}"
    # Verify all 3 position groups present
    pos_groups = set(df["position_group"].to_list())
    assert pos_groups == {"forwards", "defense", "goalies"}, f"expected all 3 position groups, got {pos_groups}"


def test_parse_nhl_web_landing_returns_single_row():
    from sportsdataverse.nhl import parse_nhl_web_landing

    df = parse_nhl_web_landing(_load("landing_2024_scf_g7"))
    assert df.height == 1
    assert "id" in df.columns
    assert "game_date" in df.columns


# ===========================================================================
# right_rail dispatcher
# ===========================================================================


def test_parse_nhl_web_right_rail_returns_six_section_dict():
    from sportsdataverse.nhl import parse_nhl_web_right_rail

    payload = _load("right_rail_2024_scf_g7")
    out = parse_nhl_web_right_rail(payload)
    assert isinstance(out, dict)
    assert set(out) == {
        "season_series",
        "shots_by_period",
        "team_game_stats",
        "game_info",
        "linescore_by_period",
        "season_series_wins",
    }
    # Each sub-frame should be a polars DataFrame, several should have rows
    for name, frame in out.items():
        assert isinstance(frame, pl.DataFrame), f"{name}: returned {type(frame)}"
    # Specific row-count checks for sections that should always have data
    assert out["shots_by_period"].height == 3, "expected 3 periods"
    assert out["linescore_by_period"].height >= 3
    assert out["season_series"].height >= 1


def test_parsers_read_a_python_era_raw_capture_whole():
    """fastRhockey-nhl-raw's 2026-27 captures are the API payload as served (the R scraper padded ``details``
    onto every play and stringified the team stats): no play may be dropped and no stat nulled."""
    from sportsdataverse.nhl import (
        parse_nhl_web_boxscore,
        parse_nhl_web_landing,
        parse_nhl_web_pbp,
        parse_nhl_web_right_rail,
    )

    path = Path(__file__).parent / "contracts/fixtures/raw_captures/single/nhl_raw_2026020532.json.gz"
    raw = json.loads(gzip.decompress(path.read_bytes()))

    plays = raw["pbp_raw"]["plays"]
    bare = [p["typeDescKey"] for p in plays if "details" not in p]
    assert set(bare) == {"period-start", "period-end", "shootout-complete", "game-end"}
    pbp = parse_nhl_web_pbp(raw["pbp_raw"])
    assert pbp["event_id"].to_list() == [p["eventId"] for p in plays]
    assert pbp["details_x_coord"].to_list() == [p.get("details", {}).get("xCoord") for p in plays]

    stats = raw["right_rail_raw"]["teamGameStats"]
    assert {type(s["awayValue"]) for s in stats} == {int, float, str}
    out = parse_nhl_web_right_rail(raw["right_rail_raw"], section="team_game_stats")
    assert out["away_value"].to_list() == [str(s["awayValue"]) for s in stats]
    assert out["home_value"].to_list() == [str(s["homeValue"]) for s in stats]

    box = raw["boxscore_raw"]["playerByGameStats"]
    ids = [p["playerId"] for side in box.values() for group in side.values() for p in group]
    assert sorted(parse_nhl_web_boxscore(raw["boxscore_raw"])["player_id"].to_list()) == sorted(ids)
    assert parse_nhl_web_landing(raw["landing_raw"])["id"].to_list() == [2026020532]


@pytest.mark.parametrize(
    ("fixture", "played"),
    [
        ("right_rail_2025020001_played", [True, True]),
        ("right_rail_2026020001_unplayed", [True, False, False]),
    ],
)
def test_season_series_scores_are_integers_before_and_after_the_games(fixture, played):
    """Two real series, one with two games still to play: the scores used to come back Float64 for that one."""
    from sportsdataverse.nhl import parse_nhl_web_right_rail

    payload = _load(fixture)
    series = parse_nhl_web_right_rail(payload, section="season_series")
    pandas = parse_nhl_web_right_rail(payload, section="season_series", return_as_pandas=True)
    for side in ("away", "home"):
        col = f"{side}_team_score"
        want = [game[f"{side}Team"].get("score") for game in payload["seasonSeries"]]
        assert [v is not None for v in want] == played
        # pandas: numpy int64 with every game played, nullable Int64 (not float64) with a game to play
        assert (series.schema[col], str(pandas[col].dtype)) == (pl.Int64, "int64" if all(played) else "Int64")
        assert series[col].to_list() == want


def test_scoreboard_scores_are_integers_while_games_are_unplayed():
    from sportsdataverse.nhl import parse_nhl_web_scoreboard

    board = parse_nhl_web_scoreboard(_load("scoreboard_now"))
    assert 0 < board["home_team_score"].null_count() < board.height
    assert board.schema["home_team_score"] == board.schema["away_team_score"] == pl.Int64


def test_parse_nhl_web_right_rail_with_section_returns_single_frame():
    from sportsdataverse.nhl import parse_nhl_web_right_rail

    payload = _load("right_rail_2024_scf_g7")
    df = parse_nhl_web_right_rail(payload, section="team_game_stats")
    assert isinstance(df, pl.DataFrame)
    assert df.height >= 5, f"expected >=5 stat categories, got {df.height}"


def test_parse_nhl_web_right_rail_raises_on_unknown_section():
    from sportsdataverse.nhl import parse_nhl_web_right_rail

    with pytest.raises(ValueError, match="Unknown right_rail section"):
        parse_nhl_web_right_rail({}, section="nope")


# ===========================================================================
# Schedule / score / scoreboard
# ===========================================================================


def test_parse_nhl_web_schedule_prefixes_date_per_game():
    from sportsdataverse.nhl import parse_nhl_web_schedule

    df = parse_nhl_web_schedule(_load("schedule_2024_06_24"))
    assert df.height >= 1
    assert "schedule_date" in df.columns


def test_parse_nhl_web_score_returns_games_for_date():
    from sportsdataverse.nhl import parse_nhl_web_score

    df = parse_nhl_web_score(_load("score_2024_06_24"))
    assert df.height >= 1
    assert "id" in df.columns


def test_parse_nhl_web_scoreboard_unrolls_games_by_date():
    from sportsdataverse.nhl import parse_nhl_web_scoreboard

    df = parse_nhl_web_scoreboard(_load("scoreboard_now"))
    assert df.height >= 1
    assert "scoreboard_date" in df.columns


def test_parse_nhl_web_club_schedule_includes_club_context_columns():
    """club_schedule prefixes context columns (club_timezone,
    club_current_season, etc.) onto each game row."""
    from sportsdataverse.nhl import parse_nhl_web_club_schedule

    df = parse_nhl_web_club_schedule(_load("club_schedule_edm_2024"))
    # EDM 2023-24: 82 regular + 25 playoff = 115 games
    assert df.height >= 80, f"expected full club schedule, got {df.height}"
    for col in ("club_timezone", "club_current_season", "id", "game_date"):
        assert col in df.columns


# ===========================================================================
# Standings
# ===========================================================================


def test_parse_nhl_web_standings_returns_32_teams():
    from sportsdataverse.nhl import parse_nhl_web_standings

    df = parse_nhl_web_standings(_load("standings_now"))
    assert df.height == 32, f"expected 32 NHL teams, got {df.height}"


def test_parse_nhl_web_standings_season_returns_one_row_per_season():
    from sportsdataverse.nhl import parse_nhl_web_standings_season

    df = parse_nhl_web_standings_season(_load("standings_season"))
    # 108 NHL seasons since 1917-18 — historic depth check
    assert df.height >= 100, f"expected ~108 seasons, got {df.height}"


# ===========================================================================
# Team / player
# ===========================================================================


def test_parse_nhl_web_club_stats_dispatcher_returns_skaters_and_goalies():
    from sportsdataverse.nhl import parse_nhl_web_club_stats

    out = parse_nhl_web_club_stats(_load("club_stats_edm_2024"))
    assert isinstance(out, dict)
    assert set(out) == {"skaters", "goalies"}
    assert out["skaters"].height >= 20, "expected full skater roster"
    assert out["goalies"].height >= 2, "expected at least 2 goalies"


def test_parse_nhl_web_club_stats_with_section_returns_single_frame():
    from sportsdataverse.nhl import parse_nhl_web_club_stats

    df = parse_nhl_web_club_stats(_load("club_stats_edm_2024"), section="skaters")
    assert isinstance(df, pl.DataFrame)
    assert df.height >= 20


def test_parse_nhl_web_club_stats_raises_on_unknown_section():
    from sportsdataverse.nhl import parse_nhl_web_club_stats

    with pytest.raises(ValueError, match="Unknown club_stats section"):
        parse_nhl_web_club_stats({}, section="nope")


def test_parse_nhl_web_roster_merges_three_position_groups():
    from sportsdataverse.nhl import parse_nhl_web_roster

    df = parse_nhl_web_roster(_load("roster_edm_2024"))
    # 11 forwards + 9 defensemen + 4 goalies = 24 in the EDM capture
    assert df.height >= 20
    assert "position_group" in df.columns
    pg = set(df["position_group"].to_list())
    assert pg == {"forwards", "defensemen", "goalies"}, f"expected all 3 position groups, got {pg}"


def test_parse_nhl_web_player_landing_returns_rich_profile():
    from sportsdataverse.nhl import parse_nhl_web_player_landing

    df = parse_nhl_web_player_landing(_load("player_mcdavid_landing"))
    assert df.height == 1
    assert "player_id" in df.columns
    assert "is_active" in df.columns


def test_parse_nhl_web_player_game_log_returns_one_row_per_game():
    from sportsdataverse.nhl import parse_nhl_web_player_game_log

    df = parse_nhl_web_player_game_log(_load("player_mcdavid_gamelog"))
    # McDavid played 76 games in 2023-24 regular season
    assert df.height >= 70
    for col in ("game_id", "game_date", "goals", "assists", "points"):
        assert col in df.columns


# ===========================================================================
# Leaders + draft
# ===========================================================================


def test_parse_nhl_web_leaders_unrolls_category_keyed_payload():
    """Leaders payloads are keyed by stat category at the top level —
    each value is a list of player rows. The parser walks all list-
    valued keys and tags each row with the category it came from."""
    from sportsdataverse.nhl import parse_nhl_web_leaders

    df_skaters = parse_nhl_web_leaders(_load("skater_leaders_now"))
    assert df_skaters.height >= 10
    assert "category" in df_skaters.columns
    assert "id" in df_skaters.columns

    df_goalies = parse_nhl_web_leaders(_load("goalie_leaders_now"))
    assert df_goalies.height >= 10
    assert "category" in df_goalies.columns


def test_parse_nhl_web_draft_picks_returns_one_row_per_pick():
    from sportsdataverse.nhl import parse_nhl_web_draft_picks

    df = parse_nhl_web_draft_picks(_load("draft_picks_2024_r1"))
    assert df.height == 32, f"expected 32 first-round picks, got {df.height}"
    for col in ("round", "pick_in_round", "overall_pick", "team_id"):
        assert col in df.columns


# ===========================================================================
# Empty payload + pandas opt-in + registry
# ===========================================================================


@pytest.mark.parametrize(
    "parser_name",
    [
        "parse_nhl_web_pbp",
        "parse_nhl_web_boxscore",
        "parse_nhl_web_landing",
        "parse_nhl_web_schedule",
        "parse_nhl_web_score",
        "parse_nhl_web_scoreboard",
        "parse_nhl_web_club_schedule",
        "parse_nhl_web_standings",
        "parse_nhl_web_standings_season",
        "parse_nhl_web_roster",
        "parse_nhl_web_player_landing",
        "parse_nhl_web_player_game_log",
        "parse_nhl_web_leaders",
        "parse_nhl_web_draft_picks",
    ],
)
def test_parser_handles_empty_payload(parser_name):
    from sportsdataverse import nhl

    parser = getattr(nhl, parser_name)
    df = parser({})
    assert isinstance(df, pl.DataFrame)
    assert df.height == 0


def test_parse_nhl_web_pbp_returns_pandas_when_requested():
    import pandas as pd

    from sportsdataverse.nhl import parse_nhl_web_pbp

    df = parse_nhl_web_pbp(_load("pbp_2024_scf_g7"), return_as_pandas=True)
    assert isinstance(df, pd.DataFrame)
    assert len(df) >= 100


def test_nhl_api_web_endpoint_parsers_registry_references_real_wrappers():
    # Check the nhl PACKAGE namespace: post-cutover the api-web wrappers are
    # generated (clean names) in nhl_api_web, while the irregular nhl_scoreboard
    # lives in nhl_api_web_extra -- both are imported into sportsdataverse.nhl.
    import sportsdataverse.nhl as nhl

    from sportsdataverse.nhl import NHL_API_WEB_ENDPOINT_PARSERS

    for fn_name in NHL_API_WEB_ENDPOINT_PARSERS:
        assert hasattr(nhl, fn_name), f"NHL_API_WEB_ENDPOINT_PARSERS references missing wrapper {fn_name!r}"


def test_parser_for_nhl_api_web_returns_callable_or_none():
    from sportsdataverse.nhl import parse_nhl_web_pbp, parser_for_nhl_api_web

    assert parser_for_nhl_api_web("nhl_web_pbp") is parse_nhl_web_pbp
    # Unregistered endpoint (e.g. playoff_series, player_spotlight,
    # draft_rankings) — returns None, caller null-checks
    assert parser_for_nhl_api_web("nhl_web_unregistered_endpoint") is None


@pytest.mark.parametrize(
    ("parser", "fixture", "key"),
    [
        ("parse_nhl_web_pbp", "pbp_2024_scf_g7", "plays"),
        ("parse_nhl_web_standings", "standings_now", "standings"),
        ("parse_nhl_web_player_game_log", "player_mcdavid_gamelog", "gameLog"),
    ],
)
def test_schema_drift_warns_instead_of_reading_as_no_data(parser, fixture, key, json_normalize_flavour):
    """A row list that stops holding objects gives zero rows AND a SchemaDriftWarning naming the path (A-L60)."""
    import sportsdataverse.nhl.nhl_api_web_parsers as mod
    from sportsdataverse.errors import SchemaDriftWarning

    parse, raw = getattr(mod, parser), _load(fixture)
    assert parse(raw).height > 0
    # 4.13: a null row is no data, dropped without a warning; a list of nulls is zero rows, never N x 0.
    assert parse({**raw, key: [None, *raw[key], None]}).equals(parse(raw))  # order kept (R953-3)
    assert parse({**raw, key: [None] * len(raw[key])}).height == 0
    with pytest.warns(SchemaDriftWarning, match=f"{parser}: {key}"):
        assert parse({**raw, key: [str(row) for row in raw[key]]}).height == 0


# ===========================================================================
# fastRhockey api-web parity: playoffs, odds, replay, prospects, broadcast lookups
# ===========================================================================


def _mod():
    import sportsdataverse.nhl.nhl_api_web_parsers as mod

    return mod


def test_parse_nhl_web_playoff_bracket_one_row_per_series():
    raw = _load("playoff_bracket")
    df = _mod().parse_nhl_web_playoff_bracket(raw)
    assert df.height == len(raw["series"]) == 15
    for col in ("series_letter", "playoff_round", "top_seed_team_abbrev", "bottom_seed_team_name_default"):
        assert col in df.columns, col
    for col in ("top_seed_team_id", "bottom_seed_team_id", "winning_team_id", "losing_team_id"):
        assert df.schema[col] == pl.Int64, col
    assert df["series_letter"].to_list() == [s["seriesLetter"] for s in raw["series"]]


def test_parse_nhl_web_playoff_carousel_one_row_per_series_across_rounds():
    raw = _load("playoff_carousel")
    df = _mod().parse_nhl_web_playoff_carousel(raw)
    assert df.height == sum(len(r["series"]) for r in raw["rounds"])
    assert df.schema["season_id"] == pl.Int64
    assert df["season_id"].unique().to_list() == [raw["seasonId"]]
    for col in ("top_seed_id", "bottom_seed_id", "winning_team_id", "losing_team_id"):
        assert df.schema[col] == pl.Int64, col
    assert set(df["round_abbrev"].to_list()) == {r["roundAbbrev"] for r in raw["rounds"]}
    # each series keeps its round's label
    first = df.row(0, named=True)
    assert (first["round_number"], first["round_label"]) == (1, raw["rounds"][0]["roundLabel"])


def test_parse_nhl_web_partner_game_odds_one_row_per_game_team_line():
    raw = _load("partner_game_odds")
    df = _mod().parse_nhl_web_partner_game_odds(raw)
    expected = sum(max(1, len(g[side].get("odds") or [])) for g in raw["games"] for side in ("homeTeam", "awayTeam"))
    assert df.height == expected
    for col in ("game_id", "team_id", "betting_partner_partner_id"):
        assert df.schema[col] == pl.Int64, col
    assert df.schema["odds_value"] == pl.Float64
    assert set(df["home_away"].to_list()) == {"home", "away"}
    assert df["game_id"].n_unique() == len(raw["games"])
    assert df["betting_partner_name"].unique().to_list() == [raw["bettingPartner"]["name"]]


def test_parse_nhl_web_partner_game_odds_keeps_a_team_with_no_lines():
    raw = _load("partner_game_odds")
    game = {**raw["games"][0], "homeTeam": {k: v for k, v in raw["games"][0]["homeTeam"].items() if k != "odds"}}
    df = _mod().parse_nhl_web_partner_game_odds({**raw, "games": [game]})
    home = df.filter(pl.col("home_away") == "home")
    assert home.height == 1
    assert home["odds_value"].to_list() == [None]


@pytest.mark.parametrize("stem", ["ppt_replay", "ppt_replay_goal"])
def test_parse_nhl_web_ppt_replay_single_row_with_goal(stem):
    raw = _load(stem)
    df = _mod().parse_nhl_web_ppt_replay(raw)
    assert df.height == 1
    assert "id" not in df.columns
    for col in ("game_id", "away_team_id", "home_team_id", "goal_player_id", "goal_event_id"):
        assert df.schema[col] == pl.Int64, col
    row = df.row(0, named=True)
    assert row["game_id"] == raw["id"]
    assert row["goal_event_id"] == raw["goal"]["eventId"]
    assert row["goal_player_id"] == raw["goal"]["playerId"]
    assert df.schema["goal_assists"] == pl.String  # the list is stringified


def test_parse_nhl_web_ppt_replay_non_goal_event_carries_header_only():
    raw = {k: v for k, v in _load("ppt_replay").items() if k != "goal"}
    df = _mod().parse_nhl_web_ppt_replay(raw)
    assert df.height == 1
    assert df["game_id"].to_list() == [raw["id"]]
    assert not [c for c in df.columns if c.startswith("goal_")]


def test_parse_nhl_web_team_prospects_merges_groups():
    raw = _load("team_prospects")
    df = _mod().parse_nhl_web_team_prospects(raw)
    assert df.height == sum(len(raw[g]) for g in ("forwards", "defensemen", "goalies"))
    assert df.schema["id"] == pl.Int64
    assert set(df["prospect_group"].to_list()) == {g for g in ("forwards", "defensemen", "goalies") if raw[g]}
    for col in ("first_name_default", "last_name_default", "position_code", "birth_date"):
        assert col in df.columns, col


def test_parse_nhl_web_tv_schedule_one_row_per_broadcast():
    raw = _load("tv_schedule")
    df = _mod().parse_nhl_web_tv_schedule(raw)
    assert df.height == len(raw["broadcasts"])
    assert df["schedule_date"].unique().to_list() == [raw["date"]]
    assert df.schema["duration_seconds"] == pl.Int64
    for col in ("start_time", "end_time", "title", "house_number", "broadcast_status"):
        assert col in df.columns, col


def test_parse_nhl_web_flat_postal_lookup_and_location():
    raw = _load("postal_lookup")  # a bare array: one entry per team with local rights to the code
    postal = _mod().parse_nhl_web_flat(raw)
    assert postal.height == len(raw) == 3
    assert postal["postal_code"].unique().to_list() == ["10001"]
    assert postal["team_name_default"].to_list() == [r["teamName"]["default"] for r in raw]
    for col in ("state_province", "network_type", "team_name_default", "city", "country"):
        assert col in postal.columns, col
    loc = _mod().parse_nhl_web_flat(_load("location"))
    assert loc.columns == ["country"]
    assert loc.height == 1


def test_parse_nhl_web_flat_array_payload_gives_one_row_per_element():
    # /v1/smartlinks answers a bare JSON array (empty as of 2026-11-30)
    flat = _mod().parse_nhl_web_flat
    assert flat([]).height == 0
    rows = _load("playoff_bracket")["series"]
    assert flat(rows).height == len(rows)


@pytest.mark.parametrize(
    "parser_name",
    [
        "parse_nhl_web_playoff_bracket",
        "parse_nhl_web_playoff_carousel",
        "parse_nhl_web_partner_game_odds",
        "parse_nhl_web_ppt_replay",
        "parse_nhl_web_team_prospects",
        "parse_nhl_web_tv_schedule",
        "parse_nhl_web_flat",
    ],
)
@pytest.mark.parametrize("payload", [{}, None, []])
def test_new_parsers_handle_empty_payload(parser_name, payload):
    df = getattr(_mod(), parser_name)(payload)
    assert isinstance(df, pl.DataFrame)
    assert df.height == 0


def test_new_parsers_keep_int64_ids_in_pandas():
    import pandas as pd

    df = _mod().parse_nhl_web_partner_game_odds(_load("partner_game_odds"), return_as_pandas=True)
    assert isinstance(df, pd.DataFrame)
    assert str(df["game_id"].dtype) == "Int64"
    assert str(df["team_id"].dtype) == "Int64"


def test_fastrhockey_parity_wrappers_registered():
    from sportsdataverse import nhl
    from sportsdataverse.nhl import parser_for_nhl_api_web

    expected = {
        "nhl_partner_game_odds": "parse_nhl_web_partner_game_odds",
        "nhl_playoff_bracket": "parse_nhl_web_playoff_bracket",
        "nhl_playoff_carousel": "parse_nhl_web_playoff_carousel",
        "nhl_ppt_replay": "parse_nhl_web_ppt_replay",
        "nhl_ppt_replay_goal": "parse_nhl_web_ppt_replay",
        "nhl_team_prospects": "parse_nhl_web_team_prospects",
        "nhl_tv_schedule": "parse_nhl_web_tv_schedule",
        "nhl_where_to_watch": "parse_nhl_web_flat",
        "nhl_postal_lookup": "parse_nhl_web_flat",
        "nhl_location": "parse_nhl_web_flat",
        "nhl_smartlinks": "parse_nhl_web_flat",
    }
    for fn_name, parser_name in expected.items():
        assert callable(getattr(nhl, fn_name)), fn_name
        assert parser_for_nhl_api_web(fn_name).__name__ == parser_name, fn_name


@pytest.mark.parametrize(
    ("parser", "payload"),
    [
        ("parse_nhl_web_team_prospects", {"forwards": 1, "defensemen": [1, None], "goalies": "x"}),
        ("parse_nhl_web_playoff_carousel", {"rounds": [{"series": [1, None]}, {"series": 7}, 3]}),
        ("parse_nhl_web_playoff_carousel", {"rounds": 5}),
        ("parse_nhl_web_partner_game_odds", {"games": 1}),
        ("parse_nhl_web_tv_schedule", {"broadcasts": 1}),
    ],
)
def test_malformed_collections_give_an_empty_frame(parser, payload):
    df = getattr(_mod(), parser)(payload)
    assert df.height == 0


def test_partner_game_odds_non_list_odds_keeps_one_null_odds_row():
    payload = {"games": [{"gameId": 1, "homeTeam": {"id": 2, "odds": 1}, "awayTeam": {"id": 3, "odds": []}}]}
    df = _mod().parse_nhl_web_partner_game_odds(payload)
    assert df.height == 2
    assert df["odds_value"].is_null().all()

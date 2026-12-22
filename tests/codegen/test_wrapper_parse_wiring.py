"""Every generated ESPN wrapper hands the payload to its declared parser and returns that parser's answer.

Offline: each wrapper is called with its documented example arguments against a stub ``_get`` that
returns a recorded ESPN capture (``tests/fixtures/espn``) for the wrapper's parser. The wrapper's
parsed answer must equal the parser (imported from its own module, not through the wrapper's)
applied to the same capture with the ``documented_table`` the generator assigns, and must not be
empty. Where the generator assigns a ``documented_table`` (it shapes only empty sections), the
wrapper is also served an empty payload and must return the parser's empty answer for that table.
So a wrapper that returns the raw payload, routes to the wrong parser, or drops
``return_as_pandas`` or ``documented_table`` fails here (dropping ``documented_table`` is caught
wherever it changes the answer; where the table is the parser's default it cannot). The pandas leg
checks the type and shape of the hand-off, not the values. ``test_valid_url_matches_call.py`` checks
the request half of the same wrappers (URL and query).

Captures are per league where one was recorded (``scoreboard_nhl.json`` for the NHL scoreboard
wrapper) and otherwise the one recording listed in ``_DEFAULT`` for that parser: real ESPN data the
parser reads, for another league. Where an endpoint has no capture of its own, the recording is the
parser's shape rather than that endpoint's payload, so this test checks the wiring, not the payload
(``test_core_v2_wiring.py`` checks the Core v2 teams, standings and injuries payloads).
"""

from __future__ import annotations

import importlib
import json
import warnings
from functools import lru_cache
from pathlib import Path

import pandas as pd
import polars as pl
import pytest
from polars.testing import assert_frame_equal

from tools.codegen import generate, spec

_FX = Path(__file__).resolve().parents[1] / "fixtures" / "espn"
_PARAMS = spec.load_parameters(generate.ENDPOINTS / "parameters.yaml")
_CFG = spec.load_leagues(generate.ENDPOINTS / "leagues.yaml")
_LEAGUES = {lg.prefix: lg for lg in _CFG.leagues}

# Site v2 parsers recorded per league: ``{stem}_{prefix}.json`` is used when it exists.
_PER_LEAGUE = {
    "parse_scoreboard": "scoreboard",
    "parse_standings": "standings",
    "parse_summary": "summary",
    "parse_team_roster": "team_roster",
    "parse_team_schedule": "team_schedule",
    "parse_teams": "teams",
    "parse_news": "news",
    "parse_injuries": "injuries",
    "parse_leaders": "leaders",
    "parse_rankings": "rankings",
    "parse_athlete_stats": "athlete_stats",
}
# Endpoints served their OWN capture whatever parser they declare (ACC-0336): ``parse_items`` reads these payloads
# to no rows, so routing one back to it fails the rows > 0 check below instead of matching the parser it names.
_ENDPOINT = {
    "statistics_league": "statistics_league_nfl",
    "draft": "draft_nba",
    "team_depthcharts": "team_depthcharts_nfl",
    "leaders_core": "leaders_core_nba",
    "event_competitor_leaders": "event_competitor_leaders_nba",
    "event_play_personnel": "event_play_personnel_nhl",
    # the dead-route re-probe (2026-12-15): each fixed route replays its own capture
    "event_competitor_record": "event_competitor_record_nba",
    "event_propbets": "event_propbets_nfl",
    "event_leaders": "event_leaders_nfl",
    "athlete_awards": "athlete_awards_nba",
    "coach_season": "coach_season_nba",
}
# One recorded capture per parser, for every league without its own recording.
_DEFAULT = {
    "parse_athlete_bio": "athlete_bio_nba",
    "parse_athlete_career_stats": "athlete_career_stats_nba",
    "parse_athlete_eventlog": "athlete_eventlog_nba",
    "parse_athlete_gamelog": "athlete_gamelog_nba",
    "parse_athlete_overview": "athlete_overview_nba",
    "parse_athlete_splits": "athlete_splits_nba",
    "parse_athlete_stats": "athlete_stats_nba",
    "parse_athlete_vs_athlete": "athlete_vs_athlete_mlb",
    "parse_coaches": "season_coaches_nba",
    "parse_core_leaders": "season_type_leaders_nba",
    "parse_draft": "season_draft_nba",
    "parse_draft_rounds": "season_draft_rounds_nba",
    "parse_event_competitor_linescores": "event_competitor_linescores_nba",
    "parse_event_competitor_roster": "event_competitor_roster_nba",
    "parse_event_competitor_statistics": "event_competitor_statistics_nba",
    "parse_event_plays": "event_plays_nba",
    "parse_event_play_personnel": "event_play_personnel_nhl",
    "parse_site_draft": "draft_nba",
    "parse_statistics_league": "statistics_league_nfl",
    "parse_team_depthcharts": "team_depthcharts_nfl",
    "parse_fpi": "fpi_nba",
    "parse_groups": "conferences_nba",
    "parse_items": "seasons_nba",
    "parse_league_calendar": "league_calendar_nba",
    "parse_single_entity": "team_core_nba",
    "parse_transactions": "transactions_nba",
    "parse_weekly_powerindex": "season_week_powerindex_nfl",
    "parse_injuries": "injuries_nba",
    "parse_leaders": "leaders_nba",
    "parse_news": "news_nba",
    "parse_rankings": "rankings_cfb",
    "parse_season_qbr": "season_qbr_nfl",
    "parse_scoreboard": "scoreboard_nba",
    "parse_standings": "standings_nba",
    "parse_summary": "summary_nba",
    "parse_team_roster": "team_roster_nba",
    "parse_team_schedule": "team_schedule_nba",
    "parse_teams": "teams_nba",
    "parse_soccer_scoreboard": "soccer/eng.1/site-v2/scoreboard",
    "parse_soccer_standings": "soccer/eng.1/site-v2/standings",
    "parse_soccer_summary": "soccer/eng.1/site-v2/summary",
    "parse_soccer_team_roster": "soccer/eng.1/site-v2/team_roster",
    "parse_soccer_teams": "soccer/eng.1/site-v2/teams",
    "parse_cdn_game": "cdn/playbyplay_nba",
    "parse_cdn_scoreboard": "cdn/scoreboard_nba",
    "parse_cdn_schedule": "cdn/schedule_nba",
    "parse_cdn_rankings": "cdn/rankings_cfb",
    "parse_golf_scoreboard": "golf/pga/site-v2/scoreboard",
    "parse_golf_leaderboard": "golf/pga/site-v2/leaderboard",
    "parse_tennis_scoreboard": "tennis/atp/site-v2/scoreboard",
    "parse_tennis_rankings": "tennis/atp/site-v2/rankings",
    "parse_tennis_tourschedule": "tennis/atp/site-v2/tourschedule",
    "parse_tennis_event": "tennis/atp/core-v2/event",
    "parse_tennis_matches": "tennis/atp/core-v2/event_competitions",
    "parse_tennis_competitors": "tennis/atp/core-v2/event_competitors",
    "parse_tennis_roster": "tennis/atp/core-v2/event_doubles_roster",
    "parse_tennis_eventlog": "tennis/atp/core-v2/athlete_eventlog",
    "parse_tennis_week_ranking": "tennis/atp/core-v2/season_week_ranking",
    "parse_tennis_tournament_season": "tennis/atp/core-v2/tournament_season",
    "parse_racing_scoreboard": "racing/f1/site-v2/scoreboard",
    "parse_racing_standings": "racing/f1/site-v2/standings",
    "parse_racing_results": "racing/f1/core-v2/event",
    "parse_racing_standings_table": "racing/f1/core-v2/season_type_standing",
    "parse_mma_scoreboard": "mma/ufc/site-v2/scoreboard",
    "parse_mma_bouts": "mma/ufc/core-v2/event_competitions",
    "parse_mma_scorecard": "mma/ufc/core-v2/event_competitor_linescores",
    "parse_mma_fights": "mma/ufc/web-v3/athlete",
    "parse_mma_record": "mma/ufc/core-v2/athlete_record",
    "parse_cricket_scoreboard": "cricket/8048/site-v2/scoreboard",
    "parse_cricket_standings": "cricket/8048/site-v2/standings",
    "parse_cricket_summary": "cricket/8048/site-v2/summary",
}


@lru_cache(maxsize=None)
def _apis():
    return [spec.load_espn_api(generate.ENDPOINTS / f"{a}.yaml", _PARAMS) for a in generate.ESPN_APIS]


@lru_cache(maxsize=None)
def _capture(stem: str) -> str:
    return (_FX / f"{stem}.json").read_text(encoding="utf-8")


def _stems(parser: str, prefix: str) -> list:
    """The league's own recording first (when there is one), then the parser's default recording."""
    own = _PER_LEAGUE.get(parser)
    if own and (_FX / f"{own}_{prefix}.json").exists():
        return [f"{own}_{prefix}", _DEFAULT[parser]]
    return [_DEFAULT[parser]]


def _parser_home(parser: str, sport: str):
    """The module the parser is defined in, imported directly (not the wrapper module's binding)."""
    sport_parsers = set((generate._SPORT_PARSER_OVERRIDES.get(sport) or {}).values())
    home = generate._SPORT_PARSER_MODULE[sport] if parser in sport_parsers else "sportsdataverse._common_espn_parsers"
    return getattr(importlib.import_module(home), parser)


def _rows(answer) -> int:
    if isinstance(answer, dict):
        return sum(frame.height for frame in answer.values())
    return answer.height


def _assert_same(got, want, name: str) -> None:
    if isinstance(want, dict):
        assert isinstance(got, dict) and list(got) == list(want), name
        for key, frame in want.items():
            assert_frame_equal(got[key], frame)
    else:
        assert isinstance(got, pl.DataFrame), name
        assert_frame_equal(got, want)


def _assert_pandas(got, want, name: str) -> None:
    if isinstance(want, dict):
        assert isinstance(got, dict) and list(got) == list(want), name
        for key, frame in want.items():
            assert isinstance(got[key], pd.DataFrame) and got[key].shape == frame.shape, (name, key)
    else:
        assert isinstance(got, pd.DataFrame) and got.shape == want.shape, name


# The tennis event log capture is page 1 of 4; test_espn_tennis_parsers.py asserts the warning.
@pytest.mark.filterwarnings("ignore:ESPN returned page 1 of 4 .4 of 91 matches:UserWarning")
@pytest.mark.parametrize("prefix", sorted(_LEAGUES))
def test_espn_wrapper_returns_its_parsers_answer(monkeypatch, prefix):
    lg = _LEAGUES[prefix]
    pkg = f"sportsdataverse.{lg.group}.{prefix}" if lg.group else f"sportsdataverse.{prefix}"
    mod = importlib.import_module(f"{pkg}.{prefix}_espn_ext")
    league = lg.league if lg.league_param else ""
    served: dict = {}

    def fake_get(url, params=None, **_kw):
        return json.loads(served["payload"])

    monkeypatch.setattr(mod, "_get", fake_get)
    expected: dict = {}
    checked = 0
    for v in generate._espn_league_views(lg, _apis(), _CFG.hosts):
        if not v.parser:
            continue
        assert v.valid_url, f"{v.fn_name}: no complete example call to check"
        fn = getattr(mod, v.fn_name)
        parser = _parser_home(v.parser, lg.sport)
        # the generator's value, not the wrapper's: checked on an empty payload below
        documented = {"documented_table": v.documented_table} if v.documented_table else {}
        stems = [_ENDPOINT[v.short]] if v.short in _ENDPOINT else _stems(v.parser, prefix)
        for stem in stems:  # a league's recording can hold no rows (NCAA injuries)
            key = (v.parser, stem, documented.get("documented_table"))
            if key not in expected:
                expected[key] = parser(json.loads(_capture(stem)), **documented)
            if _rows(expected[key]) > 0:
                break
        assert _rows(expected[key]) > 0, f"{v.parser} parses {stem}.json to no rows; pick a capture with data"
        served["payload"] = _capture(stem)
        want = expected[key]
        kwargs = {"league": league} if league else {}
        kwargs.update(v.example_args)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)
            _assert_same(fn(**kwargs), want, v.fn_name)
            _assert_pandas(fn(**kwargs, return_as_pandas=True), want, v.fn_name)
            if documented:  # documented_table shapes only the empty sections
                empty_key = (v.parser, "{}", v.documented_table)
                if empty_key not in expected:
                    expected[empty_key] = parser({}, **documented)
                served["payload"] = "{}"
                _assert_same(fn(**kwargs), expected[empty_key], f"{v.fn_name} (empty payload)")
        checked += 1
    assert checked > 0


def test_every_wrapper_parser_has_a_recorded_capture():
    used = {v.parser for lg in _CFG.leagues for v in generate._espn_league_views(lg, _apis(), _CFG.hosts) if v.parser}
    assert used <= set(_DEFAULT), f"add a recorded capture to _DEFAULT for {sorted(used - set(_DEFAULT))}"
    missing = [stem for stem in [*_DEFAULT.values(), *_ENDPOINT.values()] if not (_FX / f"{stem}.json").exists()]
    assert not missing, missing

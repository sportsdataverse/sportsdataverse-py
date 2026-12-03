"""Every generated ESPN wrapper hands the payload to its declared parser and returns that parser's answer.

Offline: each wrapper is called with its documented example arguments against a stub ``_get`` that
returns a recorded ESPN capture (``tests/fixtures/espn``) for the wrapper's parser. The wrapper's
parsed answer must equal the parser applied to the same capture and must not be empty, so a wrapper
that returns the raw payload, drops ``return_as_pandas`` or routes to the wrong parser fails here.
``test_valid_url_matches_call.py`` checks the request half of the same wrappers (URL and query).

Captures are per league where one was recorded (``scoreboard_nhl.json`` for the NHL scoreboard
wrapper) and otherwise the one recording listed in ``_DEFAULT`` for that parser, which is real ESPN
data for another league with the same payload shape.
"""

from __future__ import annotations

import importlib
import inspect
import json
import re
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
# One recorded capture per parser, for every league without its own recording.
_DEFAULT = {
    "parse_athlete_gamelog": "athlete_gamelog_nba",
    "parse_athlete_overview": "athlete_overview_nba",
    "parse_athlete_splits": "athlete_splits_nba",
    "parse_athlete_stats": "athlete_stats_nba",
    "parse_coaches": "season_coaches_nba",
    "parse_draft": "season_draft_nba",
    "parse_event_competitor_linescores": "event_competitor_linescores_nba",
    "parse_event_competitor_roster": "event_competitor_roster_nba",
    "parse_event_competitor_statistics": "event_competitor_statistics_nba",
    "parse_event_plays": "event_plays_nba",
    "parse_fpi": "fpi_nba",
    "parse_groups": "conferences_nba",
    "parse_items": "seasons_nba",
    "parse_single_entity": "team_core_nba",
    "parse_transactions": "transactions_nba",
    "parse_weekly_powerindex": "season_week_powerindex_nfl",
    "parse_injuries": "injuries_nba",
    "parse_leaders": "leaders_nba",
    "parse_news": "news_nba",
    "parse_rankings": "rankings_cfb",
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


def _documented_table(fn) -> dict:
    """The ``documented_table=`` the wrapper passes its parser (it shapes only the empty sections)."""
    found = re.search(r'documented_table="([^"]+)"', inspect.getsource(fn))
    return {"documented_table": found.group(1)} if found else {}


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
    pandas_checked: set = set()
    checked = 0
    for v in generate._espn_league_views(lg, _apis(), _CFG.hosts):
        if not v.parser or not v.valid_url:  # no parser, or an example without a required argument
            continue
        fn = getattr(mod, v.fn_name)
        parser = getattr(mod, v.parser)
        documented = _documented_table(fn)
        for stem in _stems(v.parser, prefix):  # a league's recording can hold no rows (NCAA injuries)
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
            if v.parser not in pandas_checked:  # once per parser and league: the pandas hand-off
                pandas_checked.add(v.parser)
                _assert_pandas(fn(**kwargs, return_as_pandas=True), want, v.fn_name)
        checked += 1
    parsed_views = [v for v in generate._espn_league_views(lg, _apis(), _CFG.hosts) if v.parser]
    assert checked == sum(1 for v in parsed_views if v.valid_url)
    assert checked > 0


def test_every_wrapper_parser_has_a_recorded_capture():
    used = {v.parser for lg in _CFG.leagues for v in generate._espn_league_views(lg, _apis(), _CFG.hosts) if v.parser}
    assert used <= set(_DEFAULT), f"add a recorded capture to _DEFAULT for {sorted(used - set(_DEFAULT))}"
    missing = [stem for stem in _DEFAULT.values() if not (_FX / f"{stem}.json").exists()]
    assert not missing, missing

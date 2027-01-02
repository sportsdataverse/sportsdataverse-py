"""Contract tests for the loaders over the 187 release tags that had none (ACC-2026-0286, ACC-2026-0365,
ACC-2026-0258, ACC-2026-0262).

Covers the per-game ESPN advanced box (``load_cfb_adv_*`` / ``load_nfl_adv_*``), the NFL ESPN drives, player box
and depth charts, the CFB / NFL reference tables, the nba.com Inside the Game tables, the NBA / WNBA team strength ratings, the college rolling windows and
shot curves, the basketball percentiles, officials by season, game splits and shot lineups, the MLB depth charts, the
college hockey group tables, the college softball ESPN crosswalk and conference tables, the CFB matchup features and line,
the CFB / NFL Paper Index, the NFL team boxes, the NBA / WNBA gravity and leverage boards, the daily ESPN futures and
coaches, the college adjusted breakdowns and head and assistant coaches, the daily Yahoo odds, injuries and transactions, the NCAA tournament games, the NBA best stretches and
college-to-pro tables, the NHL EDGE season tables, the daily ESPN betting lines, injuries and transactions, the NHL
rating and pregame tables, the NBA rotations, hustle and timeout habits, the NBA and WNBA stints, lineup units and on/off, the
college baseball crosswalk, and the NFL season tables (wins above replacement, summaries, passing, play participants).

Offline: ``tests/fixtures/tag_release_loaders/<tag>/<asset>`` holds the first three rows of each loader's real
season-2026 asset (or its first season's, when that is later: the season its declared schema was captured from), so the declared returns schema is checked
against what the producer publishes, and every loader is driven end to end with only the release read stubbed.
The generated loaders skip a season with no asset; the hand-written NFL ones raise ``NoDataError``. The live tests
(``SDV_PY_LIVE_TESTS=1``) read the real first and newest assets and fail on any column or dtype drift.
"""

from __future__ import annotations

import importlib
import sys
from pathlib import Path

import pandas as pd
import polars as pl
import pytest
import yaml

from sportsdataverse.errors import NoDataError, SeasonNotFoundError
from tests.conftest import skip_if_no_live

_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(_ROOT))
from tools.codegen import spec  # noqa: E402

_CODEGEN = _ROOT / "tools" / "codegen"
_FIXTURES = _ROOT / "tests" / "fixtures" / "tag_release_loaders"
_BASE = "https://github.com/sportsdataverse/sportsdataverse-data/releases/download/"
_FIXTURE_SEASON = 2026

_ENTRIES = yaml.safe_load((_CODEGEN / "endpoints" / "releases.yaml").read_text(encoding="utf-8"))["loaders"]
_SCHEMAS = yaml.safe_load((_CODEGEN / "schemas" / "loader_schemas.yaml").read_text(encoding="utf-8"))
_DESCRIBED = yaml.safe_load((_CODEGEN / "manual_column_descriptions.yaml").read_text(encoding="utf-8"))

# Every loader under test: 199 tags (one or more loaders per tag).
_TAGS = {
    "pwhl": [
        "pwhl_injured_reserve",
        "pwhl_transactions",
    ],
    "nbagl": [
        "nbagl_stats_referee_assignments",
        "nbagl_stats_transactions",
    ],
    "cfb": [
        "cfb_defense_vs_position",
        "cfb_league_averages",
        "cfb_matchup_features",
        "cfb_matchup_line",
        "cfb_metric_curves",
        "cfb_paper_index_games",
        "cfb_poll_analytics",
        "cfb_poll_week_summary",
        "cfb_rolling_windows",
        "cfb_team_opponent_splits",
        *(
            f"espn_cfb_adv_{s}"
            for s in (
                "drive_scripting",
                "player_usage",
                "position_group_tackles",
                "position_group_usage",
                "st_blocks",
                "st_kickers",
                "st_punters",
                "st_returners",
                "st_team",
                "tackles",
                "team_usage",
            )
        ),
        "ncaa_mfb_player_defense",
        *(f"espn_cfb_{s}" for s in ("coaches", "event_odds", "futures")),
    ],
    "nfl": [
        "nfl_injuries",
        "nfl_officials",
        *(
            f"espn_nfl_adv_{s}"
            for s in (
                "defensive",
                "defensive_players",
                "drive_scripting",
                "drives",
                "passing",
                "player_usage",
                "position_group_tackles",
                "position_group_usage",
                "receiving",
                "rushing",
                "situational",
                "specialists",
                "st_blocks",
                "st_kickers",
                "st_punters",
                "st_returners",
                "st_team",
                "tackles",
                "team",
                "team_usage",
                "turnover",
            )
        ),
        "espn_nfl_drives",
        "espn_nfl_pbp",
        "espn_nfl_player_box",
        "espn_nfl_depthcharts",
        "espn_nfl_coaches",
        "espn_nfl_futures",
        "espn_nfl_team_box",
        "espn_nfl_team_power_index",
        "yahoo_nfl_injuries",
        "yahoo_nfl_odds",
        "yahoo_nfl_transactions",
        *(f"espn_nfl_{s}" for s in ("event_odds", "injuries", "play_participants", "transactions")),
        *(
            f"nfl_{s}"
            for s in (
                "defense_vs_position",
                "league_averages",
                "metric_curves",
                "paper_index_games",
                "player_percentiles",
                "receiving",
                "rushing",
                "rolling_windows",
                "team_adjustment_ledger",
                "team_opponent_splits",
                "adjusted_breakdowns",
                "passing",
                "player_war",
                "special_teams_phase",
                "team_summaries",
                "team_week_profile",
            )
        ),
    ],
    "nba": [
        "nba_stats_transactions",
        *(
            f"nba_stats_{s}"
            for s in (
                "dunk_scores",
                "game_report_moments",
                "game_report_shots",
                "game_report_spotlights",
                "gravity",
                "handle_scores",
                "leverage",
                "shot_quality",
                "team_strength",
                "zone_defense",
            )
        ),
        "espn_nba_team_power_index",
        "espn_nba_percentiles",
        "espn_nba_official_seasons",
        "espn_nba_game_team_splits",
        "espn_nba_game_player_splits",
        "nba_shot_lineups",
        "nba_best_stretches",
        "nba_college_to_pro",
        "yahoo_nba_odds",
        *(f"espn_nba_{s}" for s in ("coaches", "event_odds", "futures", "injuries", "transactions")),
        "nba_stats_game_hustle",
        "nba_stats_game_rotations",
        "nba_timeout_habits",
        *(f"nba_game_{s}" for s in ("on_off", "stints", "units")),
    ],
    "wnba": [
        "wnba_stats_injury_report",
        "wnba_stats_referee_assignments",
        "wnba_stats_transactions",
        "wnba_stats_gravity",
        "wnba_stats_shot_quality",
        "wnba_stats_team_strength",
        "espn_wnba_team_power_index",
        "espn_wnba_percentiles",
        "espn_wnba_official_seasons",
        "espn_wnba_game_team_splits",
        "espn_wnba_game_player_splits",
        "wnba_shot_lineups",
        *(f"espn_wnba_{s}" for s in ("coaches", "futures", "injuries", "transactions")),
        *(f"wnba_game_{s}" for s in ("on_off", "stints", "units")),
    ],
    "mbb": [
        "espn_mbb_team_power_index",
        "mbb_team_adjustment_ledger",
        *(f"mbb_{s}" for s in ("adjusted_breakdowns", "assistant_coaches", "head_coaches")),
        "espn_mens_college_basketball_rolling_windows",
        "espn_mens_college_basketball_percentiles",
        "espn_mens_college_basketball_official_seasons",
        "espn_mens_college_basketball_game_team_splits",
        "espn_mens_college_basketball_game_player_splits",
        "ncaa_mbb_blended_rating",
        "ncaa_mbb_metric_curves",
        *(f"ncaa_mbb_{s}" for s in ("linescore", "officials", "team_stats")),
        "ncaa_tournament_games",
        *(f"espn_mbb_{s}" for s in ("coaches", "event_odds", "futures")),
    ],
    "wbb": [
        "wbb_team_adjustment_ledger",
        *(f"wbb_{s}" for s in ("adjusted_breakdowns", "assistant_coaches", "head_coaches")),
        "espn_womens_college_basketball_rolling_windows",
        "espn_womens_college_basketball_percentiles",
        "espn_womens_college_basketball_official_seasons",
        "espn_womens_college_basketball_game_team_splits",
        "espn_womens_college_basketball_game_player_splits",
        "ncaa_wbb_blended_rating",
        "ncaa_wbb_metric_curves",
        *(f"ncaa_wbb_{s}" for s in ("linescore", "officials", "team_stats")),
        "ncaa_tournament_games",
        *(f"espn_wbb_{s}" for s in ("coaches", "event_odds")),
    ],
    "mlb": [
        "mlb_transactions",
        "espn_mlb_depthcharts",
        "ncaa_softball_crosswalk",
        "ncaa_softball_groups",
        "ncaa_baseball_crosswalk",
        *(f"espn_mlb_{s}" for s in ("coaches", "futures", "injuries", "transactions")),
    ],
    "nhl": [
        "minor_hockey_transactions",
        "espn_nhl_futures",
        "ncaa_mhockey_groups",
        "ncaa_whockey_groups",
        *(f"nhl_edge_{t}" for t in ("skater_season", "goalie_season", "team_season", "skating_value")),
        *(f"espn_nhl_{s}" for s in ("coaches", "event_odds", "injuries", "transactions")),
        *(
            f"nhl_{s}"
            for s in (
                "game_predictions",
                "goalie_gsax",
                "player_props",
                "score_distribution",
                "skater_rapm",
                "skater_war",
                "special_teams_value",
                "team_ratings",
                "total_goals_distribution",
                "unit_ratings",
            )
        ),
    ],
}
# Columns only older files carry, which the declared (newest) schema leaves out. ESPN stopped sending the ``downed_by``
# participant role after 2024, and the loader's notes say so.
_RETIRED = {
    "load_nfl_play_participants": {
        f"downed_by_{c}" for c in ("player_id", "player_ids", "player_name", "player_names", "position_id")
    },
}
# The id columns a loader casts from text, by the releases.yaml key that names them.
_ID_CASTS = {"id_int64": pl.Int64, "id_int32": pl.Int32}
_DTYPES = {
    "Datetime(time_unit='us', time_zone='UTC')": pl.Datetime("us", "UTC"),
    "Datetime(time_unit='us', time_zone=None)": pl.Datetime("us"),
}
# ``ncaa_tournament_games`` holds a men's and a women's file, so it serves two leagues.
_TAG_LEAGUES = {tag: {lg for lg, ts in _TAGS.items() if tag in ts} for tags in _TAGS.values() for tag in tags}
_NEW = {e["fn"]: e for e in _ENTRIES if e["tag"] in _TAG_LEAGUES}
_FNS = sorted(_NEW)
_SEASONAL = [fn for fn in _FNS if "{season" in _NEW[fn]["url"]]
_GENERATED = [fn for fn in _FNS if _NEW[fn]["league"] != "nfl"]
_NFL = [fn for fn in _FNS if _NEW[fn]["league"] == "nfl"]


def _season(fn: str) -> int:
    """The season the fixture was cut from: 2026, or the first one when it is later (``load_nhl_futures``, END year)."""
    return max(_FIXTURE_SEASON, _NEW[fn].get("min_season", _FIXTURE_SEASON))


def _asset(fn: str, season: int | None = None) -> str:
    return spec.fill_season(_NEW[fn]["url"], _season(fn) if season is None else season)


def _fixture(fn: str) -> pl.DataFrame:
    """The real rows, as published (before the loader's id casts)."""
    return pl.read_parquet(_FIXTURES / _asset(fn))


def _declared(fn: str) -> dict[str, pl.DataType]:
    return {c["name"]: _DTYPES.get(c["type"]) or getattr(pl, c["type"]) for c in _SCHEMAS[fn]}


def _module(fn: str):
    league = _NEW[fn]["league"]
    return importlib.import_module(f"sportsdataverse.{league}.{league}_loaders")


def _loader(fn: str):
    """The public loader, from the league package (the NFL ones live outside ``nfl_loaders``)."""
    return getattr(importlib.import_module(f"sportsdataverse.{_NEW[fn]['league']}"), fn)


def _stub(monkeypatch: pytest.MonkeyPatch, fn: str, read) -> None:
    """Stub the one release read the loader makes.

    Generated loaders call their module's ``_read_release_parquet``; the NFL ones (``nfl_tag_loaders`` /
    ``nfl_adv_loaders`` / ``nfl_season_loaders``) read through ``nfl_loaders._fetch_nfl_seasons``, which calls ``nfl_loaders._fetch_release_parquet``.
    """
    name = "_fetch_release_parquet" if fn in _NFL else "_read_release_parquet"
    monkeypatch.setattr(_module(fn), name, read)


@pytest.fixture(autouse=True)
def _no_nfl_cache():
    from sportsdataverse.nfl import get_config, update_config

    prior = get_config().cache_mode
    update_config(cache_mode="off")
    yield
    update_config(cache_mode=prior)


def test_every_tag_has_a_loader() -> None:
    assert len(_TAG_LEAGUES) == 199
    for tag, leagues in _TAG_LEAGUES.items():
        assert {e["league"] for e in _NEW.values() if e["tag"] == tag} == leagues, tag
    assert len(_FNS) == 213


@pytest.mark.parametrize("fn", _FNS)
def test_loader_is_wired_to_its_release(fn: str) -> None:
    entry = _NEW[fn]

    assert entry["league"] in _TAG_LEAGUES[entry["tag"]]
    assert entry["base"] == "sdv_releases"
    assert entry["url"].startswith(entry["tag"] + "/")
    assert entry["url"].endswith(".parquet")
    assert entry.get("on_missing", "skip") == ("raise" if fn in _NFL else "skip")
    assert (_FIXTURES / _asset(fn)).exists(), "the fixture is a slice of this very asset"


@pytest.mark.parametrize("fn", _FNS)
def test_declared_schema_matches_the_published_columns(fn: str) -> None:
    """Order and dtype: the declared returns schema is the published parquet's, after the declared id casts."""
    published = dict(_fixture(fn).schema)
    casts = {c: t for key, t in _ID_CASTS.items() for c in _NEW[fn].get(key, [])}
    expected = {name: casts.get(name, dtype) for name, dtype in published.items()}

    assert expected == _declared(fn)
    assert list(published) == list(_declared(fn))
    for name in casts:
        assert name in published, f"{fn}: an id cast names {name!r}, which the asset does not carry"


@pytest.mark.parametrize("fn", _FNS)
def test_every_column_has_a_description(fn: str) -> None:
    assert list(_DESCRIBED[fn]) == list(_declared(fn))
    assert _NEW[fn]["notes"].strip()


@pytest.mark.parametrize("fn", _FNS)
def test_loader_reads_each_season_asset(fn: str, monkeypatch: pytest.MonkeyPatch) -> None:
    entry = _NEW[fn]
    urls: list[str] = []

    def fake(url: str) -> pl.DataFrame:
        urls.append(url)
        return _fixture(fn)

    _stub(monkeypatch, fn, fake)
    loader = _loader(fn)
    if fn in _SEASONAL:
        seasons = sorted({entry["min_season"], _season(fn)})
        out = loader(seasons)
        assert urls == [_BASE + _asset(fn, s) for s in seasons]
    else:
        out = loader()
        assert urls == [_BASE + entry["url"]]

    assert dict(out.schema) == _declared(fn)
    assert list(out.columns) == list(_declared(fn))
    assert out.height == 3 * len(urls)


@pytest.mark.parametrize("fn", [fn for fn in _SEASONAL if fn in _GENERATED])
def test_generated_loader_skips_a_missing_season_with_the_declared_empty_frame(
    fn: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    _stub(monkeypatch, fn, lambda url: None)

    with pytest.warns(UserWarning, match="no data for season"):
        out = _loader(fn)(_season(fn))

    assert out.height == 0
    assert dict(out.schema) == _declared(fn)


@pytest.mark.parametrize("fn", _NFL)
def test_nfl_loader_raises_on_a_missing_season(fn: str, monkeypatch: pytest.MonkeyPatch) -> None:
    def missing(url: str) -> pl.DataFrame:
        raise NoDataError(f"404 {url}")

    _stub(monkeypatch, fn, missing)
    with pytest.raises(NoDataError):
        _loader(fn)([_season(fn)])


@pytest.mark.parametrize("fn", _SEASONAL)
def test_seasons_below_the_floor_raise(fn: str) -> None:
    with pytest.raises(SeasonNotFoundError):
        _loader(fn)(_NEW[fn]["min_season"] - 1)


@pytest.mark.parametrize(("fn", "key"), [(fn, key) for fn in _FNS for key in _ID_CASTS if _NEW[fn].get(key)])
def test_string_ids_are_cast_to_integers(fn: str, key: str, monkeypatch: pytest.MonkeyPatch) -> None:
    ids, dtype = _NEW[fn][key], _ID_CASTS[key]
    as_str = _fixture(fn).with_columns(pl.col(ids).cast(pl.String))
    _stub(monkeypatch, fn, lambda url: as_str)

    loader = _loader(fn)
    out = loader(_season(fn)) if fn in _SEASONAL else loader()

    assert all(out.schema[c] == dtype for c in ids)
    assert out.select(ids).to_dicts() == _fixture(fn).select(pl.col(ids).cast(dtype)).to_dicts()


def test_nba_assets_are_keyed_by_the_season_end_year(monkeypatch: pytest.MonkeyPatch) -> None:
    """The public season is the START year: each NBA loader's first season reads the asset one year later."""
    for fn in [f for f in _FNS if f.startswith(("load_nba_stats_", "load_nbagl_stats_")) or f == "load_nba_odds"]:
        first = _NEW[fn]["min_season"]
        urls: list[str] = []
        _stub(monkeypatch, fn, lambda url, urls=urls, fn=fn: urls.append(url) or _fixture(fn))
        _loader(fn)(first)
        assert urls[0].endswith(f"_{first + 1}.parquet"), (fn, urls)


def test_the_season_column_holds_the_year_its_loader_documents() -> None:
    """``season_column`` in releases.yaml (``end`` unless stated) matches the real rows of each END-year asset."""
    checked = []
    for fn in _FNS:
        token = spec.SEASON_TOKEN.search(_NEW[fn]["url"])
        frame = _fixture(fn)
        if not (token and token.group(1)) or "season" not in frame.columns:
            continue
        offset = int(token.group(1)) if _NEW[fn].get("season_column", "end") == "end" else 0
        assert frame["season"].cast(pl.Int64).unique().to_list() == [_season(fn) + offset], fn
        checked.append(fn)
    assert "load_nba_odds" in checked and "load_nba_stats_gravity" in checked


@pytest.mark.parametrize("fn", _FNS)
def test_return_as_pandas(fn: str, monkeypatch: pytest.MonkeyPatch) -> None:
    _stub(monkeypatch, fn, lambda url: _fixture(fn))
    loader = _loader(fn)

    out = loader(_season(fn), return_as_pandas=True) if fn in _SEASONAL else loader(return_as_pandas=True)

    assert isinstance(out, pd.DataFrame)
    assert list(out.columns) == list(_declared(fn))
    assert len(out) == 3
    if fn in _NFL:
        default = loader(_season(fn))
        assert isinstance(default, pl.DataFrame)
        pd.testing.assert_frame_equal(out, default.to_pandas(use_pyarrow_extension_array=True))
        assert getattr(importlib.import_module("sportsdataverse"), fn) is loader


@pytest.mark.parametrize("fn", _FNS)
def test_loader_is_exported(fn: str) -> None:
    league = importlib.import_module(f"sportsdataverse.{_NEW[fn]['league']}")

    assert callable(getattr(league, fn))


def test_nfl_registry_matches_the_docs_metadata() -> None:
    """NFL is not a generated-loader league: pin the hand-written registry to the releases.yaml entries."""
    from sportsdataverse.nfl import nfl_tag_loaders

    registry = nfl_tag_loaders._NFL_TAG_RELEASES
    assert {f"load_nfl_{name}" for name in registry} == set(_NFL)
    for name, (url, floor, ids) in registry.items():
        entry = _NEW[f"load_nfl_{name}"]
        assert url == _BASE + entry["url"]
        assert floor == entry["min_season"]
        assert list(ids) == entry.get("id_int64", [])


@skip_if_no_live
@pytest.mark.parametrize(
    "fn,season",
    [(fn, s) for fn in _FNS for s in (sorted({_NEW[fn]["min_season"], _season(fn)}) if fn in _SEASONAL else [None])],
)
def test_published_parquet_matches_the_declared_schema(fn: str, season: int | None) -> None:
    """The first published season and the fixture's load non-empty, with the declared columns in order."""
    loader = _loader(fn)
    df = loader(season) if season is not None else loader()

    assert df.height > 0, f"{fn}({season}) is empty: check the url, tag or stem"
    if season == _season(fn) or season is None:
        assert dict(df.schema) == _declared(fn)
    else:  # an older season may lack columns added since (multi-season reads null-fill them), never add one (bar ``_RETIRED``)
        extra = set(df.columns) - set(_declared(fn))
        assert extra <= _RETIRED.get(fn, set()), sorted(extra)
        # the id casts must hold on the oldest season too, or a multi-season read unions them back to String
        assert all(df.schema[c] == pl.Int64 for c in _NEW[fn].get("id_int64", []) if c in df.columns)

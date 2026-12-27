"""Smoke suite for the WBB bigballR-family shims.

Every shim must (1) import, (2) produce output identical to the shared MBB
core called with the WBB knobs bound (``period_model=(4, 600, 300)``,
``league="wbb"``) — scrapers verified on committed offline fixtures, pure
transforms verified as delegation identities on the WBB oracle pbp frame.
Deep value parity vs the R oracle lives in the ``test_wbb_ncaa_*_parity.py``
files; this suite pins the shim wiring only.
"""

from __future__ import annotations

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from sportsdataverse.mbb.mbb_ncaa_game_pbp import _ncaa_bb_game_pbp, _ncaa_bb_play_by_play
from sportsdataverse.mbb.mbb_ncaa_lineups import (
    ncaa_mbb_lineups,
    ncaa_mbb_on_off,
    ncaa_mbb_player_combos,
    ncaa_mbb_player_lineups,
)
from sportsdataverse.mbb.mbb_ncaa_possession_seg import ncaa_mbb_possessions
from sportsdataverse.mbb.mbb_ncaa_schedule import (
    parse_ncaa_bb_team_roster,
    parse_ncaa_bb_team_schedule,
)
from sportsdataverse.mbb.mbb_ncaa_scoreboard import _ncaa_bb_date_games
from sportsdataverse.mbb.mbb_ncaa_stats_agg import ncaa_mbb_player_stats, ncaa_mbb_team_stats
from sportsdataverse.wbb.wbb_ncaa_game_pbp import ncaa_wbb_game_pbp, ncaa_wbb_play_by_play
from sportsdataverse.wbb.wbb_ncaa_lineups import (
    ncaa_wbb_lineups,
    ncaa_wbb_on_off,
    ncaa_wbb_player_combos,
    ncaa_wbb_player_lineups,
)
from sportsdataverse.wbb.wbb_ncaa_possession_seg import ncaa_wbb_possessions
from sportsdataverse.wbb.wbb_ncaa_schedule import ncaa_wbb_team_roster, ncaa_wbb_team_schedule
from sportsdataverse.wbb.wbb_ncaa_scoreboard import ncaa_wbb_date_games
from sportsdataverse.wbb.wbb_ncaa_stats_agg import ncaa_wbb_player_stats, ncaa_wbb_team_stats
from sportsdataverse.wbb.wbb_ncaa_team_ids import ncaa_wbb_team_ids, resolve_ncaa_team_id
from tests.mbb._bigballr_oracle import FIXTURES, HTML_DIR, load_oracle_pbp

WBB_PERIOD_MODEL = (4, 600, 300)
WBB_GAME = "5722355"
WBB_TEAM_ID = 592003  # South Carolina 2024-25
SCOREBOARD_HTML = "scoreboard_18423_12-05-2024.html"


def _golden(name: str) -> pl.DataFrame:
    """A committed wbigballR R-oracle output (``oracle/wbb/<name>.csv``; NA cells are the string NA)."""
    return pl.read_csv(FIXTURES / "oracle" / "wbb" / f"{name}.csv", null_values="NA", infer_schema_length=None)


class FakePbpFetcher:
    """Offline fetcher for the game-pbp shims (fixture-backed)."""

    def fetch_game_pbp(self, game_id: object, *, force: bool = False) -> str:
        return (HTML_DIR / f"pbp_{game_id}.html").read_text(encoding="utf-8")


class FakeHtmlFetcher:
    """Offline fetcher for the schedule/roster/scoreboard shims; records paths."""

    def __init__(self, filename: str) -> None:
        self._filename = filename
        self.paths: list[str] = []

    def fetch_html(self, path: str, *, force: bool = False) -> str:
        self.paths.append(path)
        return (HTML_DIR / self._filename).read_text(encoding="utf-8")


@pytest.fixture(scope="module")
def wbb_pbp() -> pl.DataFrame:
    """WBB oracle pbp frame — the canonical transform input."""
    return load_oracle_pbp("wbb")


@pytest.fixture(scope="module")
def wbb_lineups(wbb_pbp: pl.DataFrame) -> pl.DataFrame:
    return ncaa_mbb_lineups(wbb_pbp)


# ---------------------------------------------------------------------------
# scraper shims: fixture-based equality against the league-parameterized core
# ---------------------------------------------------------------------------


def test_ncaa_wbb_game_pbp_matches_core_quarter_model() -> None:
    """Shim == private core with period_model=(4, 600, 300) on a real capture."""
    expected = _ncaa_bb_game_pbp(WBB_GAME, fetcher=FakePbpFetcher(), period_model=WBB_PERIOD_MODEL)
    got = ncaa_wbb_game_pbp(WBB_GAME, fetcher=FakePbpFetcher())
    assert got.height > 0
    assert_frame_equal(got, expected)
    # quarters fix: a regulation WBB game must show 4 periods, not 2 halves
    # (wbigballR's halves math misreads this page as 2-OT; design.md).
    assert got["period"].max() == 4


def test_ncaa_wbb_play_by_play_matches_core_quarter_model() -> None:
    expected = _ncaa_bb_play_by_play([WBB_GAME], fetcher=FakePbpFetcher(), period_model=WBB_PERIOD_MODEL)
    got = ncaa_wbb_play_by_play([WBB_GAME], fetcher=FakePbpFetcher())
    golden = _golden("play_by_play").filter(pl.col("ID") == int(WBB_GAME))
    assert got.height == golden.height == 460
    assert (
        got.select("home_score", "away_score").row(-1) == golden.select("Home_Score", "Away_Score").row(-1) == (92, 60)
    )
    assert_frame_equal(got, expected)


def test_ncaa_wbb_date_games_matches_core_wbb_league() -> None:
    expected = _ncaa_bb_date_games(
        "12/05/2024",
        conference="All",
        conference_id=None,
        fetcher=FakeHtmlFetcher(SCOREBOARD_HTML),
        league="wbb",
    )
    fake = FakeHtmlFetcher(SCOREBOARD_HTML)
    got = ncaa_wbb_date_games("12/05/2024", fetcher=fake)
    assert got.height > 0
    assert_frame_equal(got, expected)
    # league="wbb" selects the WBB season_divisions id (18423 for 2024-25).
    assert fake.paths[0].startswith("season_divisions/18423/scoreboards")


def test_ncaa_wbb_date_games_missing_seasons_raise() -> None:
    """A season stats.ncaa.org never listed for WBB raises "Season Not Available".

    wbigballR's table lacked 2009-10 and 2025-26; the table swept from the site has both, so
    the example is 1990, before the site's WBB scoreboards begin.
    """
    with pytest.raises(ValueError, match="Season Not Available"):
        ncaa_wbb_date_games("12/05/1990", fetcher=FakeHtmlFetcher(SCOREBOARD_HTML))


def test_ncaa_wbb_team_ids_table() -> None:
    df = ncaa_wbb_team_ids()
    assert df.height == 6344  # 9 members in transition added 2026-12-27 (ncaa-mbb-hoops-data#24)
    assert df.columns == ["team", "conference", "id", "season"]
    assert df.schema["id"] == pl.Int64
    # 2025-26 backfilled 2026-08-01 via refresh_ncaa_team_ids (wbigballR, the
    # upstream data asset, stops at 2024-25). Pin it so a stale re-vendor of
    # the CSV can't silently drop the season and re-block WBB discovery.
    latest = df.filter(pl.col("season") == "2025-26")
    assert latest.height == 363
    # 2026-27 captured 2026-10-12 from stats.ncaa.org inst_team_list (D-I): 363 teams.
    assert df.filter(pl.col("season") == "2026-27").height == 363
    # Renamed upstream: the new label must be present AND the legacy one gone.
    # Asserting only the former would pass if a stale "Fairleigh Dickinson" row
    # co-existed with "FDU" while some other team silently went missing.
    assert latest.filter(pl.col("team") == "FDU").height == 1
    assert latest.filter(pl.col("team") == "Fairleigh Dickinson").height == 0


def test_ncaa_wbb_team_schedule_matches_core() -> None:
    html = (HTML_DIR / f"team_{WBB_TEAM_ID}.html").read_text(encoding="utf-8")
    expected = parse_ncaa_bb_team_schedule(html, WBB_TEAM_ID, league="wbb")
    got = ncaa_wbb_team_schedule(WBB_TEAM_ID, fetcher=FakeHtmlFetcher(f"team_{WBB_TEAM_ID}.html"))
    golden = _golden("team_schedule")
    assert got.height == golden.height == 39
    assert got["box_id"].cast(pl.Int64).to_list() == golden["Box_ID"].cast(pl.Int64).to_list()
    assert_frame_equal(got, expected)


def test_ncaa_wbb_team_schedule_resolves_wbb_table() -> None:
    """Name resolution hits the WOMEN'S crosswalk (deliberate wbigballR fix).

    wbigballR resolved names through bigballR::teamids (men's table), which
    for South Carolina 2024-25 yields 590724; the WBB table yields 592003.
    """
    assert resolve_ncaa_team_id("South Carolina", "2024-25", league="wbb") == WBB_TEAM_ID
    assert resolve_ncaa_team_id("South Carolina", "2024-25", league="mbb") != WBB_TEAM_ID
    fake = FakeHtmlFetcher(f"team_{WBB_TEAM_ID}.html")
    ncaa_wbb_team_schedule(team="South Carolina", season="2024-25", fetcher=fake)
    assert fake.paths == [f"teams/{WBB_TEAM_ID}"]


def test_ncaa_wbb_team_roster_matches_core() -> None:
    html = (HTML_DIR / f"roster_{WBB_TEAM_ID}.html").read_text(encoding="utf-8")
    expected = parse_ncaa_bb_team_roster(html, WBB_TEAM_ID)
    fake = FakeHtmlFetcher(f"roster_{WBB_TEAM_ID}.html")
    got = ncaa_wbb_team_roster(team="South Carolina", season="2024-25", fetcher=fake)
    assert got.height > 0
    assert_frame_equal(got, expected)
    assert fake.paths == [f"teams/{WBB_TEAM_ID}/roster"]


# ---------------------------------------------------------------------------
# transform shims: delegation identity (same frame in -> equal frame out)
# ---------------------------------------------------------------------------


def test_ncaa_wbb_lineups_delegates(wbb_pbp: pl.DataFrame, wbb_lineups: pl.DataFrame) -> None:
    golden = _golden("lineups")
    assert wbb_lineups.height == golden.height == 99
    assert wbb_lineups["pts"].sum() == golden["PTS"].sum()
    assert_frame_equal(ncaa_wbb_lineups(wbb_pbp), wbb_lineups)


def test_ncaa_wbb_player_lineups_delegates(wbb_lineups: pl.DataFrame) -> None:
    player = wbb_lineups["p1"][0]
    assert_frame_equal(
        ncaa_wbb_player_lineups(wbb_lineups, included=player),
        ncaa_mbb_player_lineups(wbb_lineups, included=player),
    )


def test_ncaa_wbb_player_combos_delegates(wbb_lineups: pl.DataFrame) -> None:
    assert_frame_equal(
        ncaa_wbb_player_combos(wbb_lineups, n=2),
        ncaa_mbb_player_combos(wbb_lineups, n=2),
    )


def test_ncaa_wbb_on_off_delegates(wbb_lineups: pl.DataFrame) -> None:
    player = wbb_lineups["p1"][0]
    assert_frame_equal(
        ncaa_wbb_on_off(player, wbb_lineups),
        ncaa_mbb_on_off(player, wbb_lineups),
    )


def test_ncaa_wbb_player_stats_delegates(wbb_pbp: pl.DataFrame) -> None:
    got = ncaa_wbb_player_stats(wbb_pbp)
    # per-game rows here; the R golden is the multi-game aggregate, so compare the totals
    assert got.height == 74  # observed count (players x games); the golden has no per-game rows
    assert got["pts"].sum() == _golden("player_stats")["PTS"].sum()
    assert_frame_equal(got, ncaa_mbb_player_stats(wbb_pbp))


def test_ncaa_wbb_team_stats_delegates(wbb_pbp: pl.DataFrame) -> None:
    got = ncaa_wbb_team_stats(wbb_pbp)
    golden = _golden("team_stats")
    assert sorted(zip(got["game_id"].cast(pl.Int64), got["team"], got["pts"])) == sorted(
        zip(golden["ID"], golden["Team"], golden["PTS"].cast(pl.Float64))
    )
    assert_frame_equal(got, ncaa_mbb_team_stats(wbb_pbp))


def test_ncaa_wbb_possessions_delegates(wbb_pbp: pl.DataFrame) -> None:
    got = ncaa_wbb_possessions(wbb_pbp)
    golden = _golden("possessions")
    assert got.height == golden.height == 652
    assert got["pts"].sum() == golden["PTS"].sum()
    assert_frame_equal(got, ncaa_mbb_possessions(wbb_pbp))


def test_return_as_pandas_passthrough(wbb_pbp: pl.DataFrame) -> None:
    """Every shim's return_as_pandas kwarg reaches the core."""
    import pandas as pd

    ids = ncaa_wbb_team_ids(return_as_pandas=True)
    assert isinstance(ids, pd.DataFrame)
    pd.testing.assert_frame_equal(ids, ncaa_wbb_team_ids().to_pandas())
    poss = ncaa_wbb_possessions(wbb_pbp, return_as_pandas=True)
    assert isinstance(poss, pd.DataFrame)
    pd.testing.assert_frame_equal(poss, ncaa_wbb_possessions(wbb_pbp).to_pandas())


# -- era-aware period model (rules/wbb.yaml#wbb-2016-four-quarters) -------------
# pbp_1613299 is a halves-era page (first-period clock runs from 20:00);
# pbp_5722355 is a quarters-era page (from 10:00). Both are committed captures.
HALVES_GAME = "1613299"
QUARTERS_GAME = "5722355"


def _html(game_id: str) -> str:
    return (HTML_DIR / f"pbp_{game_id}.html").read_text(encoding="utf-8")


def test_infer_wbb_period_model_from_page() -> None:
    from sportsdataverse.wbb.wbb_ncaa_game_pbp import infer_wbb_period_model

    assert infer_wbb_period_model(_html(HALVES_GAME)) == (2, 1200, 300)
    assert infer_wbb_period_model(_html(QUARTERS_GAME)) == (4, 600, 300)
    assert infer_wbb_period_model("<html></html>") == (4, 600, 300)


def test_ncaa_wbb_game_pbp_halves_era_page_parses_rows() -> None:
    """The defect: the quarters model on a halves page yields ZERO rows silently."""
    from sportsdataverse.mbb.mbb_ncaa_game_pbp import parse_ncaa_bb_game_pbp

    html = _html(HALVES_GAME)
    assert parse_ncaa_bb_game_pbp(html, HALVES_GAME, period_model=(4, 600, 300)).height == 0
    inferred = ncaa_wbb_game_pbp(HALVES_GAME, fetcher=FakePbpFetcher())
    pinned = ncaa_wbb_game_pbp(HALVES_GAME, season=2015, fetcher=FakePbpFetcher())
    expected = parse_ncaa_bb_game_pbp(html, HALVES_GAME, period_model=(2, 1200, 300))
    assert inferred.height == expected.height > 0
    assert inferred.equals(expected)
    assert pinned.equals(expected)
    assert inferred["period"].max() == 2


def test_ncaa_wbb_play_by_play_mixed_eras() -> None:
    df = ncaa_wbb_play_by_play([HALVES_GAME, QUARTERS_GAME], fetcher=FakePbpFetcher())
    per_game = df.group_by("game_id").agg(pl.col("period").max()).sort("game_id")
    assert per_game.height == 2
    assert set(per_game["period"].to_list()) == {2, 4}


def test_ncaa_wbb_game_pbp_season_pins_quarters() -> None:
    from sportsdataverse.mbb.mbb_ncaa_game_pbp import parse_ncaa_bb_game_pbp

    expected = parse_ncaa_bb_game_pbp(_html(QUARTERS_GAME), QUARTERS_GAME, period_model=(4, 600, 300))
    assert ncaa_wbb_game_pbp(QUARTERS_GAME, season="2024-25", fetcher=FakePbpFetcher()).equals(expected)


def test_ncaa_wbb_game_pbp_float_season_pins_halves() -> None:
    """``season=2015.0`` (a pandas-hopped year) is the halves era, not "2015.0" -> quarters -> 0 rows (R853-5)."""
    from sportsdataverse.mbb.mbb_ncaa_game_pbp import parse_ncaa_bb_game_pbp

    expected = parse_ncaa_bb_game_pbp(_html(HALVES_GAME), HALVES_GAME, period_model=(2, 1200, 300))
    got = ncaa_wbb_game_pbp(HALVES_GAME, season=2015.0, fetcher=FakePbpFetcher())
    assert got.height == expected.height > 0
    assert got.equals(expected)


@pytest.mark.parametrize("season", [float("nan"), ""])
def test_ncaa_wbb_game_pbp_missing_season_infers_the_era(season: object) -> None:
    """A NaN / blank season is no season: infer the era from the page, as ``None`` does (R853-7).

    It used to bind the quarters model, so the halves-era page parsed to 0 rows.
    """
    from sportsdataverse.mbb.mbb_ncaa_game_pbp import parse_ncaa_bb_game_pbp

    expected = parse_ncaa_bb_game_pbp(_html(HALVES_GAME), HALVES_GAME, period_model=(2, 1200, 300))
    got = ncaa_wbb_game_pbp(HALVES_GAME, season=season, fetcher=FakePbpFetcher())
    assert got.height == expected.height > 0
    assert got.equals(expected)

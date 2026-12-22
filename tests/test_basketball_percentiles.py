"""Team-game percentile ladders on real ESPN box scores (``tests/fixtures/basketball_percentiles/README.md``).

The oracle for the rates is the game page's own per-game function, :func:`team_game_rates`.
"""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

import sportsdataverse
from sportsdataverse.analytics.basketball_percentiles import (
    PERCENTILES,
    PERCENTILES_SCHEMA,
    TEAM_GAME_METRICS,
    TEAM_GAMES_SCHEMA,
    basketball_percentiles,
    basketball_team_games,
)
from sportsdataverse.nba.nba_game_page import game_regulation_periods, team_game_rates

FIX = Path(__file__).parent / "fixtures" / "basketball_percentiles"
GAME_PAGE_RATES = ("efg_pct", "tov_pct", "orb_pct", "ft_rate", "possessions", "off_rtg", "pace")
SLICES = {"wnba": "wnba_2026", "nba": "nba_2020", "wbb": "wbb_2007"}


def _read(league: str) -> tuple[pl.DataFrame, pl.DataFrame]:
    name = SLICES[league]
    return pl.read_parquet(FIX / f"{name}_team_box.parquet"), pl.read_parquet(FIX / f"{name}_schedule.parquet")


@pytest.fixture(scope="module")
def games() -> dict[str, pl.DataFrame]:
    return {lg: basketball_team_games(*_read(lg), lg) for lg in SLICES}


@pytest.mark.parametrize("league", list(SLICES))
def test_the_rates_are_the_game_pages(games, league):
    box, schedule = _read(league)
    ours = games[league]
    assert ours.schema == pl.Schema(TEAM_GAMES_SCHEMA) and ours.height > 0
    meta = {r["game_id"]: r for r in schedule.iter_rows(named=True)}
    ids = ours["game_id"].unique().sort()
    checked = 0
    for gid in ids.gather_every(max(1, len(ids) // 40)):
        m = meta[gid]
        page = team_game_rates(
            box.filter(pl.col("game_id") == gid),
            league=league,
            periods=int(m["status_period"]),
            regulation_periods=game_regulation_periods(
                league, season=m["season"], format_regulation_periods=m["format_regulation_periods"]
            ),
        ).with_columns(pl.col("team_id").cast(pl.Int64))
        both = page.join(ours.filter(pl.col("game_id") == gid), on="team_id", suffix="_ours", validate="1:1")
        assert both.height == 2
        for c in GAME_PAGE_RATES:
            assert both[f"{c}_ours"].to_list() == pytest.approx(both[c].to_list(), abs=1e-9), (gid, c)
            checked += both[c].drop_nulls().len()
    assert checked > 100


def test_exhibitions_and_the_play_in_are_out(games):
    _, schedule = _read("nba")
    kinds = schedule.group_by("season_type", "type_abbreviation").len().sort("season_type", "type_abbreviation").rows()
    assert kinds == [(2, "ALLSTAR", 1), (2, "STD", 28), (5, "STD", 1)]
    # the All-Star Game, the Rising Stars game (typed STD) and the Portland-Memphis play-in
    assert set(schedule["game_id"]) - set(games["nba"]["game_id"]) == {401197813, 401197814, 401236333}


def test_a_college_game_needs_two_division_one_teams():
    """2014-15 men: 400585684 was played against team 2823, which is not in Division I."""
    slices = FIX.parent / "rolling_windows"
    box = pl.read_parquet(slices / "mbb_team_box_2015_slice.parquet")
    schedule = pl.read_parquet(slices / "mbb_schedule_2015_slice.parquet")
    ours = basketball_team_games(box, schedule, "mbb")
    assert set(box["game_id"]) - set(ours["game_id"]) == {400585684}
    assert ours.height == 4 and ours["off_rtg"].null_count() == 0


def test_ladder_is_the_linear_quantile_of_the_season(games):
    ladder = basketball_percentiles(games["wnba"])
    assert ladder.schema == pl.Schema(PERCENTILES_SCHEMA)
    assert tuple(ladder["pctile"]) == PERCENTILES and ladder["season"].unique().to_list() == [2026]
    assert ladder["team_games"].unique().to_list() == [games["wnba"].height]
    for metric in TEAM_GAME_METRICS:
        values = sorted(games["wnba"][metric].drop_nulls().to_list())
        at = 0.9 * (len(values) - 1)
        lo = int(at)
        want = values[lo] + (at - lo) * (values[lo + 1] - values[lo])
        assert ladder.filter(pl.col("pctile") == 0.9)[metric].item() == pytest.approx(want, abs=1e-9), metric
        assert ladder[metric].is_sorted() and ladder[metric].null_count() == 0, metric


def test_unrecorded_stats_are_null_not_zero(games):
    """WBB 2006-07: no turnovers in the box, and no blocks, and half the games list 0 steals for both teams."""
    ours = games["wbb"]
    box, _ = _read("wbb")
    zero = box.group_by("game_id").agg(pl.col("blocks", "steals").fill_null(0).sum())
    no_steals = zero.filter(pl.col("steals") == 0)["game_id"]
    assert (zero["blocks"] == 0).all() and len(no_steals) == 228 and zero.height == 464
    assert set(ours.filter(pl.col("stl").is_null())["game_id"]) == set(no_steals)
    assert ours["possessions"].null_count() == ours["tov_pct"].null_count() == ours.height
    ladder = basketball_percentiles(ours)
    for metric in ("possessions", "pace", "off_rtg", "tov_pct", "blk", "blk_pct"):
        assert ladder[metric].null_count() == ladder.height, metric
    for metric in ("pts", "efg_pct", "ft_rate", "orb_pct"):
        assert ladder[metric].null_count() == 0, metric


def test_nba_rebound_rates_are_null_where_the_box_does_not_add_up(games):
    ladder = basketball_percentiles(games["nba"])
    assert games["nba"]["orb_pct"].is_null().mean() > 0.5
    assert ladder["orb_pct"].null_count() == ladder["drb_pct"].null_count() == 99
    assert ladder["reb"].null_count() == 0


def test_seasons_stack_and_empty_inputs_keep_the_schema(games):
    two = basketball_percentiles(pl.concat([games["wnba"], games["nba"]]))
    assert two.select("season", "pctile").rows() == [(y, p) for y in (2020, 2026) for p in PERCENTILES]
    none = basketball_team_games(*(f.head(0) for f in _read("nba")), "nba")
    assert none.schema == pl.Schema(TEAM_GAMES_SCHEMA) and none.height == 0
    assert basketball_percentiles(none).schema == pl.Schema(PERCENTILES_SCHEMA)
    with pytest.raises(ValueError, match="league must be one of"):
        basketball_team_games(*_read("nba"), "nfl")


def test_package_level_export():
    assert sportsdataverse.basketball_percentiles is basketball_percentiles
    assert sportsdataverse.basketball_team_games is basketball_team_games

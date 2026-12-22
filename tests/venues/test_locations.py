"""``team_game_locations`` on real ESPN schedules (``tests/fixtures/venues_locations/``, README there).

The NBA 2024-25 season is checked against an independent build: ``nba_rest_travel`` on the stats.nba.com
schedule with its own arena table. The women's college 2005 season is one where ESPN names almost no venues; the men's
2010 one lacks some, neutral sites included.
"""

from __future__ import annotations

import datetime as dt
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.nba import nba_rest_travel as rt
from sportsdataverse.venues import team_game_locations
from sportsdataverse.venues.locations import LOCATIONS_SCHEMA

ROOT = Path(__file__).parents[1] / "fixtures"
FIXTURES = ROOT / "venues_locations"
DEN, MIA, IND, SAS, WAS = 7, 14, 11, 24, 27
PARIS, MEXICO_CITY, AUSTIN = 10660, 5779, 7317
ASU, FRESNO, TEMPE = 9, 914, 833


def _read(name: str) -> pl.DataFrame:
    return pl.read_parquet(FIXTURES / f"{name}.parquet")


@pytest.fixture(scope="module")
def venues() -> pl.DataFrame:
    return _read("espn_venues")


@pytest.fixture(scope="module")
def nba(venues: pl.DataFrame) -> pl.DataFrame:
    return team_game_locations(_read("nba_schedule_2025"), venues)


@pytest.fixture(scope="module")
def wbb(venues: pl.DataFrame) -> pl.DataFrame:
    return team_game_locations(_read("wbb_schedule_2005"), venues)


def test_one_row_per_team_and_played_game(nba: pl.DataFrame):
    assert dict(nba.schema) == LOCATIONS_SCHEMA
    assert nba.height == 2 * (1329 - 5)  # the five postponed games were made up under other ids
    assert nba.select("game_id", "team_id").is_unique().all()


def test_nba_rest_and_travel_match_the_stats_nba_build(venues: pl.DataFrame):
    stats = (
        pl.read_parquet(ROOT / "bb_pro_season" / "nba_schedule_2025.parquet")
        .filter(pl.col("season_type").is_in(["regular-season", "nba-cup"]))
        .select(
            pl.col("season").cast(pl.Int64),
            pl.col("game_id").cast(pl.String),
            pl.col("game_date").str.slice(0, 10).str.to_date(),
            pl.col("home_team_id").cast(pl.Int64),
            pl.col("away_team_id").cast(pl.Int64),
        )
    )
    espn = _read("nba_schedule_2025").filter(pl.col("season_type") == 2)
    # ESPN id -> stats id: the pair that hosts on the same dates (All-Star teams share no such run)
    ids = (
        espn.filter(pl.col("status_type_name") == "STATUS_FINAL")
        .join(stats.select("game_date", stats_id="home_team_id"), on="game_date")
        .group_by(pl.col("home_id").cast(pl.Int64).alias("team_id"), "stats_id")
        .len()
        .filter(pl.col("len") >= 40)
        .sort("len", descending=True)
        .unique("team_id", keep="first")
    )
    assert ids.height == ids["stats_id"].n_unique() == 30
    espn = espn.filter(pl.col("home_id").cast(pl.Int64).is_in(ids["team_id"].implode()))
    ours = team_game_locations(espn, venues, rest_cap=rt.REST_CAP).join(ids, on="team_id", validate="m:1")
    oracle = rt.team_game_rest_travel(stats).join(stats.select("game_id", "game_date"), on="game_id")
    both = ours.join(
        oracle, left_on=["stats_id", "game_date"], right_on=["team_id", "game_date"], suffix="_o", validate="1:1"
    )
    assert both.height == ours.height == oracle.height == 2462
    assert (both["rest_days"] == both["rest_days_o"]).all()
    assert (both["b2b"] == (both["b2b_o"] == 1)).all()
    placed = both.filter(pl.col("travel_km").is_not_null())
    assert both.height - placed.height == 10  # to and from Paris (two games) and Mexico City, not in the table
    assert (placed["tz_shift"].abs() == placed["tz_shift_o"]).all()
    # the oracle keeps the Spurs' two Austin games in San Antonio; every other trip is within 18.7 km of it,
    # the largest from New Orleans, whose arena the venue table puts at the center of the city
    gap = (pl.col("travel_km") - pl.col("travel_km_o")).abs()
    austin = placed.filter(gap > 30)
    assert set(austin["game_date"]) <= {dt.date(2025, 2, d) for d in (20, 21, 22, 23)} and austin.height == 6
    assert placed.filter(gap <= 30).select(gap.max()).item() < 18.7


def test_distance_and_elevation_against_home(nba: pl.DataFrame):
    at_home = nba.filter(pl.col("venue_id") == pl.col("home_venue_id"))
    assert at_home["dist_from_home_km"].max() == 0.0 and at_home["elev_diff_m"].abs().max() == 0.0
    # Miami is at sea level and Denver a mile (1,609 m) up, two time zones west
    trip = nba.filter(pl.col("team_id") == MIA, pl.col("opponent_id") == DEN, ~pl.col("is_home")).row(0, named=True)
    assert 1550 < trip["elev_diff_m"] < 1650
    assert 2700 < trip["dist_from_home_km"] < 2850
    assert trip["tz_shift_from_home"] == -2.0


def test_designated_home_games_elsewhere_are_measured_from_home(nba: pl.DataFrame):
    spurs = nba.filter(pl.col("team_id") == SAS, pl.col("venue_id") == AUSTIN)
    assert spurs.height == 2 and spurs["is_home"].all()
    assert spurs["dist_from_home_km"].is_between(100, 130).all()


def test_an_unknown_venue_is_never_guessed(nba: pl.DataFrame):
    abroad = nba.filter(pl.col("venue_id").is_in([PARIS, MEXICO_CITY]))
    assert set(abroad["team_id"]) == {MIA, WAS, IND, SAS}
    measured = ("dist_from_home_km", "elev_diff_m", "tz_shift_from_home", "travel_km", "tz_shift")
    assert abroad.select(measured).null_count().row(0) == (abroad.height,) * len(measured)
    assert abroad["rest_days"].null_count() == 0
    back = nba.filter(pl.col("prev_game_id").is_in(abroad["game_id"].implode()), ~pl.col("venue_id").is_in([PARIS]))
    assert back.height == 4 and back["travel_km"].null_count() == 4  # not measured from home instead


def test_openers_start_from_home(nba: pl.DataFrame):
    first = nba.filter(pl.col("prev_game_id").is_null())
    assert first["rest_days"].null_count() == first.height and not first["b2b"].any()
    assert first["travel_km"].equals(first["dist_from_home_km"])


def test_postseason_rests_on_the_regular_season(nba: pl.DataFrame):
    first = nba.filter(pl.col("season_type") == 3).unique("team_id", keep="first", maintain_order=True)
    assert first.height == 16 and first["prev_game_id"].null_count() == 0


def test_a_season_with_few_venues_uses_listed_homes(wbb: pl.DataFrame):
    # ESPN names one venue for Arizona State's home games: the NCAA tournament's in Fresno
    asu = wbb.filter(pl.col("team_id") == ASU)
    assert asu["home_venue_id"].unique().to_list() == [TEMPE]
    assert asu["home_venue_source"].unique().to_list() == ["listed"]
    fresno = asu.filter(pl.col("venue_id") == FRESNO)
    assert fresno["venue_source"].to_list()[0] == "schedule"
    assert fresno["dist_from_home_km"].min() > 700


def test_filled_and_unplaced_sites(wbb: pl.DataFrame):
    named = _read("wbb_schedule_2005").filter(pl.col("venue_id").is_not_null()).height
    assert wbb.filter(pl.col("venue_source") == "schedule").height == 2 * named == 96
    filled = wbb.filter(pl.col("venue_source") == "home_venue")
    assert not filled["neutral_site"].any()
    host = filled.filter(pl.col("is_home"))
    assert (host["venue_id"] == host["home_venue_id"]).all()
    unplaced = wbb.filter(pl.col("venue_id").is_null())
    assert unplaced["venue_source"].null_count() == unplaced.height
    assert unplaced["travel_km"].null_count() == unplaced.height


def test_a_neutral_game_without_a_venue_stays_unplaced(venues: pl.DataFrame):
    # the men's college 2010 season: 5,761 games, 605 without a venue id, 132 of them at a neutral site
    games = _read("mbb_schedule_2010")
    out = team_game_locations(games, venues)
    neutral = games.filter(pl.col("venue_id").is_null() & pl.col("neutral_site"))
    rows = out.filter(pl.col("game_id").is_in(neutral["game_id"].implode()))
    assert neutral.height == 132 and rows.height == 264
    assert rows["venue_id"].null_count() == rows["venue_source"].null_count() == rows["travel_km"].null_count() == 264
    # the other 473 are played at the home team's venue, but for one whose home team has none known
    filled = out.filter(~pl.col("neutral_site"), pl.col("venue_source").is_null()).select("game_id").n_unique()
    assert filled == 1 and out.filter(pl.col("venue_source") == "home_venue").height == 2 * 472


def test_named_home_venue_wins(venues: pl.DataFrame):
    games = _read("nba_schedule_2025")
    named = pl.DataFrame({"team_id": [SAS], "season": [2025], "venue_id": [AUSTIN]})
    out = team_game_locations(games, venues, home_venues=named).filter(pl.col("team_id") == SAS)
    assert out["home_venue_id"].unique().to_list() == [AUSTIN]
    assert out["home_venue_source"].unique().to_list() == ["override"]
    assert out.filter(pl.col("venue_id") == AUSTIN)["dist_from_home_km"].to_list() == [0.0, 0.0]


def test_two_games_on_one_day_are_no_days_off(venues: pl.DataFrame):
    # the season's own games, the second of one real back-to-back moved to the first's date
    games = _read("nba_schedule_2025")
    b2b = team_game_locations(games, venues).filter(pl.col("b2b")).row(0, named=True)
    moved = games.with_columns(
        pl.when(pl.col("game_id") == b2b["game_id"])
        .then(b2b["game_date"] - dt.timedelta(days=1))
        .otherwise("game_date")
        .alias("game_date")
    )
    out = team_game_locations(moved, venues).filter(
        pl.col("game_id") == b2b["game_id"], pl.col("team_id") == b2b["team_id"]
    )
    assert out.select("rest_days", "b2b").row(0) == (0, True)


def test_loads_the_venue_table_when_none_is_passed(monkeypatch: pytest.MonkeyPatch, venues, nba):
    monkeypatch.setattr("sportsdataverse.venues.locations.load_espn_venues", lambda: venues)
    assert team_game_locations(_read("nba_schedule_2025")).equals(nba)
    pandas = team_game_locations(_read("nba_schedule_2025"), return_as_pandas=True)
    assert pandas.shape == nba.shape and str(pandas["prev_game_id"].dtype).startswith("int64")


def test_bad_schedules_are_refused(venues: pl.DataFrame):
    games = _read("nba_schedule_2025")
    with pytest.raises(ValueError, match="lacks .*venue_id"):
        team_game_locations(games.drop("venue_id"), venues)
    with pytest.raises(ValueError, match="repeats a game_id"):
        team_game_locations(pl.concat([games, games.head(1)]), venues)


def test_optional_columns_and_empty_schedules(venues: pl.DataFrame):
    games = _read("nba_schedule_2025")
    bare = games.select("game_id", "season", "game_date", "home_id", "away_id", "neutral_site", "venue_id")
    out = team_game_locations(bare, venues)
    assert out.height == 2 * games.height and out["start_utc"].null_count() == out.height
    empty = team_game_locations(games.clear(), venues)
    assert empty.height == 0 and dict(empty.schema) == LOCATIONS_SCHEMA

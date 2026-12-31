"""The ``game_locations`` build on real schedules and ESPN scoreboards (``tests/fixtures/game_locations/``)."""

from __future__ import annotations

import datetime as dt
import gzip
import json
from pathlib import Path

import polars as pl
import pytest

from sportsdataverse.errors import AssetFetchError, NoDataError
from sportsdataverse.venues import team_game_locations
from sportsdataverse.venues.venues_loaders import FIRST_SEASONS, LOCATIONS_SCHEMA
from tools import build_game_locations as build

FIXTURES = Path(__file__).parents[1] / "fixtures" / "game_locations"


def _scoreboard(league: str, season: int) -> pl.DataFrame:
    return build.scoreboard_games(
        json.loads(gzip.decompress((FIXTURES / f"{league}_scoreboard_{season}.json.gz").read_bytes()))
    )


def _shape(league: str, season: int) -> pl.DataFrame:
    espn = _scoreboard(league, season) if build.LEAGUES[league].scoreboard else None
    path = FIXTURES / f"{league}_schedule_{season}.parquet"
    return build.shape(league, season, pl.read_parquet(path) if path.exists() else espn, espn)


class _Vendored(build.Schedules):
    def _read(self, league: str, season: int) -> pl.DataFrame | None:
        return _shape(league, season) if (FIXTURES / f"{league}_schedule_{season}.parquet").exists() else None


class _Scoreboards(build.Schedules):
    def _read(self, league: str, season: int) -> pl.DataFrame | None:
        return _shape(league, season) if (FIXTURES / f"{league}_scoreboard_{season}.json.gz").exists() else None


def _neutral(games: pl.DataFrame) -> dict[int | None, int]:
    return dict(games.filter(pl.col("neutral_site"))["venue_id"].value_counts().iter_rows())


def test_every_league_has_a_first_season_and_a_source():
    assert build.LEAGUES.keys() == FIRST_SEASONS.keys()
    assert all(lg.schedule or lg.scoreboard or lg.hockeytech for lg in build.LEAGUES.values())


def test_the_nba_bubble_is_neutral_and_the_all_star_games_are_dropped():
    games = _shape("nba", 2020)
    assert games["home_id"].n_unique() == 30
    late = games.filter(pl.col("game_date") >= dt.date(2020, 7, 1), pl.col("status_type_name") == "STATUS_FINAL")
    assert late["neutral_site"].all() and set(late["venue_id"]) == {4066}
    # Orlando's own games in its own arena, Amway Center, are not
    assert not games.filter(pl.col("home_id") == 19, pl.col("game_date") < dt.date(2020, 7, 1))["neutral_site"].any()


def test_a_home_game_in_another_clubs_building_loses_its_venue():
    raw = pl.read_parquet(FIXTURES / "nba_schedule_2020.parquet")
    games = _shape("nba", 2020)
    lost = games.filter(pl.col("venue_id").is_null())
    assert lost.height == 6
    assert raw.filter(pl.col("game_id").cast(pl.Int64).is_in(lost["game_id"].implode()))["venue_id"].null_count() == 0
    # a season outside the list is left alone: the 49ers' last three home games of 2020 were in Arizona (venue 3970)
    niners = _shape("nfl", 2020).filter(pl.col("home_id") == 25)
    assert dict(niners["venue_id"].value_counts().iter_rows())[3970] == 3


def test_nhl_games_take_espns_venue_and_the_leagues_ids():
    games = _shape("nhl", 2020)
    # Toronto and Edmonton through the last game on September 28 (the release lacks the 12 round-robin games), two
    # in Stockholm, the opener in Prague (which ESPN lists at London's O2 Arena), and three outdoors that ESPN names no
    # site for: Dallas in the Cotton Bowl, Colorado at the Air Force Academy, Winnipeg in Regina
    assert _neutral(games) == {1838: 49, 5282: 69, 2214: 2, 6029: 1, 499: 1, 3713: 1, 3845: 1}
    assert games["game_date"].max() == dt.date(2020, 9, 28)
    assert games.filter(pl.col("game_date") > dt.date(2020, 8, 1))["neutral_site"].all()
    assert games["game_id"].min() > 2019020000 and set(games["home_id"]) <= set(build.NHL_TEAM_IDS.values())


def test_an_outdoor_nhl_game_is_neutral():
    games = _shape("nhl", 2016)
    outdoors = games.filter(pl.col("neutral_site"))
    # the Winter Classic in Foxborough, Minnesota's and Colorado's Stadium Series games
    assert set(outdoors.select("game_date", "home_id", "venue_id").iter_rows()) == {
        (dt.date(2016, 1, 1), 6, 3738),
        (dt.date(2016, 2, 21), 30, 3953),
        (dt.date(2016, 2, 27), 21, 4259),
    }


def test_a_game_espn_misplaces_takes_the_site_it_was_played_at():
    raw = _scoreboard("nhl", 2012)
    berlin = raw.filter(pl.col("game_date") == dt.date(2011, 10, 8), pl.col("away_abbr") == "BUF")
    assert berlin["venue_id"].to_list() == [2115]  # San Antonio
    games = _shape("nhl", 2012).filter(pl.col("game_id") == 2011020022)
    assert games.select("venue_id", "neutral_site").rows() == [(11593, True)]
    # Edmonton's Rogers Place (5282) opened in September 2016, yet ESPN lists five games of 2015-16 there
    assert (_scoreboard("nhl", 2016)["venue_id"] == 5282).sum() == 5
    assert (_shape("nhl", 2016)["venue_id"] == 5282).sum() == 0
    # Toronto's home in 2020-21 was Tampa; ESPN lists one game in Toronto (1838)
    assert pl.read_parquet(FIXTURES / "nba_schedule_2021.parquet").filter(home_id=28, venue_id=1838).height == 1
    assert 1838 not in _shape("nba", 2021).filter(home_id=28)["venue_id"].to_list()


def test_every_corrected_game_is_in_the_schedule():
    college = pl.read_parquet(FIXTURES / "misplaced_home_games.parquet")
    for league in ("cfb", "mbb", "wbb"):
        assert set(build.PLAYED_AT[league]) <= set(college.filter(pl.col("league") == league)["game_id"])
    for league, seasons in {"nba": (2021,), "nhl": (2012, 2016, 2020)}.items():
        ids = {g for s in seasons for g in _shape(league, s)["game_id"]}
        assert {g for g in build.PLAYED_AT[league] if g // 1_000_000 != 2010} <= ids  # no 2010-11 capture


def _college(league: str, season: int) -> tuple[pl.DataFrame, pl.DataFrame]:
    """The season's home games of the teams ESPN misplaces, as published and as the build reads them."""
    raw = pl.read_parquet(FIXTURES / "misplaced_home_games.parquet")
    raw = raw.filter(pl.col("league") == league, pl.col("season") == season).sort("game_id")
    return raw, build.shape(league, season, raw).sort("game_id")


@pytest.mark.parametrize("row", build.WRONG_ARENAS, ids=lambda r: f"{r[0]}-{r[1]}-{r[4]}")
def test_home_games_listed_in_another_schools_arena_move_to_the_teams_own(row):
    league, team, listed, played, first, last = row
    moved, filled = {}, pl.read_csv(build.GAME_SITES).filter(pl.col("league") == league)["game_id"]
    for season in range(first, (last or 2026) + 1):  # None: still wrong when the fixture was taken
        raw, games = _college(league, season)
        assert raw["game_id"].to_list() == games["game_id"].to_list()
        wrong = (raw["home_id"] == team) & (raw["venue_id"] == listed)
        if league != "cfb":
            wrong &= ~raw["neutral_site"].fill_null(False)
        moved[season] = wrong.sum()
        assert set(games.filter(wrong)["venue_id"]) <= {played}
        placed = [*build.PLAYED_AT.get(league, {}), *filled]
        kept = (raw["home_id"] == team) & ~wrong & ~raw["game_id"].is_in(placed)
        assert games.filter(kept)["venue_id"].to_list() == raw.filter(kept)["venue_id"].to_list()
    assert moved[first] and moved[last or 2026]  # the seasons named are the ones ESPN gets wrong


def test_a_neutral_game_in_that_arena_stays_there():
    _, games = _college("mbb", 2014)
    neutral = games.filter(pl.col("home_id") == 2534, pl.col("venue_id") == 2079)
    assert neutral.select("game_id", "neutral_site").rows() == [(400503909, True), (400503914, True)]


@pytest.mark.parametrize("league", ["cfb", "mbb", "wbb"])
def test_a_college_game_in_the_table_is_placed_where_the_table_says(league):
    raw = pl.read_parquet(FIXTURES / "misplaced_home_games.parquet").filter(pl.col("league") == league)
    ids = list(build.PLAYED_AT[league])
    listed = dict(raw.select("game_id", "venue_id").iter_rows())
    built = {}
    for season in raw.filter(pl.col("game_id").is_in(ids))["season"].unique():
        built |= dict(_college(league, season)[1].select("game_id", "venue_id").iter_rows())
    assert {g: built[g] for g in ids} == build.PLAYED_AT[league]
    assert not [g for g in ids if listed[g] == build.PLAYED_AT[league][g]]  # each one is still wrong on ESPN


@pytest.mark.parametrize("season", [2006, 2007])
def test_the_colts_play_at_the_rca_dome_until_2008(season):
    dome, lucas_oil, colts = 3888, 3812, 11
    schedules = _Scoreboards()
    games, after = schedules.get("nfl", season), schedules.get("nfl", 2008)
    # the first season that names their games is the first in the new stadium
    assert set(after.filter(pl.col("home_id") == colts)["venue_id"]) == {lucas_oil}
    homes = build.carried_homes("nfl", season, schedules)
    assert dict(homes.select("team_id", "venue_id").iter_rows())[colts] == dome
    venues = pl.read_parquet(FIXTURES.parent / "venues_locations" / "espn_venues.parquet")
    out = team_game_locations(games, venues, home_venues=homes).filter(pl.col("team_id") == colts)
    assert set(out.filter(pl.col("is_home"))["venue_id"]) == {dome}
    assert set(out["home_venue_id"]) == {dome}


def test_a_game_whose_stadium_the_venue_table_lacks_stays_unplaced():
    schema = dict.fromkeys(("latitude", "longitude", "elevation_m"), pl.Float64)
    venues = pl.DataFrame(schema={"venue_id": pl.Int64, **schema, "tz": pl.String})
    # Southwest Baptist's in Bolivar, MO and Lyon's in Batesville, AR: ESPN has no id for either
    for team in (2586, 101161):
        games = _college("cfb", 2024)[1].filter(pl.col("home_id") == team)
        out = team_game_locations(games, venues).filter(pl.col("is_home"))
        assert out.height and out["venue_id"].null_count() == out.height


def test_saint_peters_plays_in_its_own_stadium():
    raw, games = _college("cfb", 2003)
    home = raw["home_id"] == 2612
    # 3778 is Saint Peter's own: every game there is its home game, though ESPN calls it a stadium in Springfield, MO
    assert raw.filter(home)["venue_id"].drop_nulls().unique().to_list() == [3778]
    assert games.filter(home)["venue_id"].to_list() == raw.filter(home)["venue_id"].to_list()


def test_east_carolinas_home_is_in_north_carolina():
    raw, games = _college("mbb", 2005)
    homes = {
        n: build._host_homes(g).filter(pl.col("team_id") == 151)["venue_id"].item()
        for n, g in (("raw", raw), ("built", games))
    }
    assert homes == {"raw": 2094, "built": 2201}  # Minneapolis; Greenville, the travel origin of its road games too


def test_an_nhl_season_that_misses_a_month_of_espn_is_refused():
    espn = _scoreboard("nhl", 2020)
    short = espn.filter(pl.col("game_date") < dt.date(2020, 9, 1))
    with pytest.raises(ValueError, match="NHL games are not on ESPN's scoreboard"):
        build.shape("nhl", 2020, pl.read_parquet(FIXTURES / "nhl_schedule_2020.parquet"), short)
    with pytest.raises(ValueError, match="pass ESPN's scoreboard"):
        build.shape("nhl", 2020, pl.read_parquet(FIXTURES / "nhl_schedule_2020.parquet"))


def test_an_mlb_game_in_neither_clubs_park_is_neutral():
    games = _shape("mlb", 2019)
    assert games["game_id"].is_unique().all() and games["home_id"].n_unique() == 30
    # Tokyo, Monterrey (twice two), Omaha, London, Williamsport
    assert _neutral(games) == {2397: 2, 2701: 4, 5365: 1, 5381: 2, 2735: 1}


def test_college_football_keeps_the_eastern_date_of_a_night_game():
    games = _shape("cfb", 2022)
    assert set(games["season_type"]) == {2, 3}
    title = games.sort("date").row(-1, named=True)
    assert title["date"].startswith("2023-01-10T") and title["game_date"] == dt.date(2023, 1, 9)


@pytest.mark.parametrize("season", [2003, 2004])
def test_an_early_wnba_team_gets_the_home_it_had(season):
    schedules = _Vendored()
    homes = build.carried_homes("wnba", season, schedules)
    venues = pl.read_parquet(FIXTURES.parent / "venues_locations" / "espn_venues.parquet")
    out = team_game_locations(schedules.get("wnba", season), venues, home_venues=homes)
    # Charlotte in the Coliseum and Sacramento in Arco Arena. Houston moved to Toyota Center for 2004; ESPN has no
    # venue for the Compaq Center it left, so its 2003 home games stay unplaced
    want = {1: {4043}, 4: {None} if season == 2003 else {1394}, 13: {2247}}
    at_home = out.filter(pl.col("is_home"), ~pl.col("neutral_site"))
    assert {team: set(at_home.filter(pl.col("team_id") == team)["venue_id"]) for team in want} == want
    assert set(out.filter(pl.col("team_id") == 13)["home_venue_id"]) == {2247}  # its road trips start there too


def test_a_college_game_the_schedule_names_no_site_for_takes_the_one_in_the_table():
    raw = pl.read_parquet(FIXTURES / "unplaced_college_games.parquet")
    assert raw["venue_id"].null_count() == raw.height and raw["neutral_site"].all()
    sites = pl.read_csv(build.GAME_SITES)
    built = {
        (league, *row)
        for (league, season), games in raw.partition_by("league", "season", as_dict=True).items()
        for row in build.shape(league, season, games).select("season", "game_id", "venue_id").iter_rows()
    }
    assert built == set(sites.select("league", "season", "game_id", "venue_id").iter_rows())
    # a game of the 2012 Paradise Jam in St. Thomas; and a site the schedule does name is kept
    jam = sites.filter(pl.col("event") == "PARADISE JAM").row(0, named=True)
    named = raw.filter(pl.col("league") == jam["league"], pl.col("game_id") == jam["game_id"]).with_columns(
        venue_id=pl.lit(1830, pl.Int64)
    )
    assert build.shape(jam["league"], jam["season"], named)["venue_id"].to_list() == [1830]


@pytest.mark.parametrize("path", [build.FORMER_HOMES, build.GAME_SITES], ids=lambda p: p.stem)
def test_every_hand_checked_site_has_a_source_and_coordinates(path):
    table = pl.read_csv(path)
    assert table.null_count().sum_horizontal().item() == 0
    key = ["league", "game_id"] if "game_id" in table.columns else ["league", "team_id", "first_season"]
    assert table.select(key).is_unique().all()
    venues = pl.read_parquet(FIXTURES.parent / "venues_locations" / "espn_venues.parquet")
    assert set(table["venue_id"]) <= set(venues.drop_nulls(["latitude", "longitude"])["venue_id"].cast(pl.Int64))


def test_a_team_gets_its_home_from_the_nearest_season_that_names_it():
    homes = build.carried_homes("wnba", 2003, _Vendored())
    assert dict(homes.schema) == {"team_id": pl.Int64, "season": pl.Int64, "venue_id": pl.Int64}
    # ESPN names 2 of the 2003 season's sites. The Detroit Shock are at home in the Palace of Auburn Hills and the New
    # York Liberty in Madison Square Garden, not in the buildings ESPN lists today, in Tulsa (1911) and Newark (1826).
    home = dict(homes.select("team_id", "venue_id").iter_rows())
    assert (home[3], home[9]) == (3419, 1830)
    raw = _shape("wnba", 2003)
    assert {t: set(raw.filter(pl.col("home_id") == t)["home_venue_id"]) for t in (3, 9)} == {3: {1911}, 9: {1826}}


def test_build_refuses_a_season_the_venue_table_does_not_cover():
    parks = build.own_venues("mlb")
    out = build.build("mlb", 2019, _Vendored(), parks)
    assert out is not None and dict(out.schema) == LOCATIONS_SCHEMA
    assert out["dist_from_home_km"].null_count() == 0
    tokyo = out.filter(pl.col("venue_id") == 2397).sort("game_date")
    assert tokyo.filter(pl.col("team_id") == 133)["dist_from_home_km"].to_list() == [pytest.approx(8260, rel=0.01)] * 2
    assert build.build("mlb", 1999, _Vendored(), parks) is None
    with pytest.raises(ValueError, match="the venue table lacks 70.4%"):
        build.build("mlb", 2019, _Vendored(), parks.filter(pl.col("latitude") > 41))


@pytest.mark.parametrize("league", build.OWN_VENUES)
def test_every_venue_of_a_leagues_own_table_is_placed_once(league):
    table = build.own_venues(league)
    assert table["venue_id"].is_unique().all()
    assert table.select("latitude", "longitude", "elevation_m", "tz").null_count().sum_horizontal().item() == 0


def test_coors_field_is_among_the_highest_parks():
    parks = build.own_venues("mlb")
    high = parks.sort("elevation_m", descending=True)["venue_name"].head(2).to_list()
    assert "Coors Field" in high


def _pwhl_feed() -> dict[str, dict[str, dict]]:
    return json.loads(gzip.decompress((FIXTURES / "pwhl_schedule_feed.json.gz").read_bytes()))


class _HockeyTech:
    """The league's feed as captured, with the seasons view cut to what the build reads."""

    IDS = {1: (2024, 2), 3: (2024, 3), 5: (2025, 2), 6: (2025, 3), 8: (2026, 2), 9: (2026, 3), 11: (2027, 2)}

    def __init__(self, seasons: pl.DataFrame) -> None:
        self.seasons, self.asked = seasons, []

    def __call__(self, league: str, feed: str, view: str, params: dict) -> dict:
        assert (league, feed) == ("pwhl", "modulekit")
        if view == "seasons":
            return {"SiteKit": {"Seasons": self.seasons}}
        self.asked.append(params["season_id"])
        season, season_type = self.IDS[params["season_id"]]
        return _pwhl_feed()[str(season)][str(season_type)]


@pytest.fixture
def pwhl(monkeypatch) -> tuple[build.Schedules, _HockeyTech]:
    seasons = json.loads(gzip.decompress((FIXTURES / "pwhl_seasons_feed.json.gz").read_bytes()))["SiteKit"]["Seasons"]
    feed = _HockeyTech(seasons)
    monkeypatch.setattr(build, "hockeytech_api", feed)
    return build.Schedules(), feed


def test_the_pwhl_build_reads_the_regular_season_and_the_playoffs(pwhl):
    schedules, feed = pwhl
    games = schedules.get("pwhl", 2026)
    assert games is not None and sorted(feed.asked) == [8, 9]  # not 7, the preseason
    assert games.group_by("season_type").len().sort("season_type").rows() == [(2, 120), (3, 13)]
    assert schedules.get("pwhl", 2028) is None and schedules.get("pwhl", 2023) is None


@pytest.mark.parametrize(("season", "stops"), [(2024, 2), (2025, 9), (2026, 16), (2027, 24)])
def test_the_pwhl_takeover_tour_is_neutral(pwhl, season, stops):
    """The league's own count of neutral-site games in each season."""
    games = pwhl[0].get("pwhl", season)
    assert games is not None and games["neutral_site"].sum() == stops
    # Toronto and Seattle in Hamilton, 56 km from Toronto's rink; the Hamilton club that plays there now is at home
    hamilton = games.filter(pl.col("venue_id") == 35)
    assert hamilton["neutral_site"].to_list() == ([True] if season == 2026 else [False] * hamilton.height)


def test_every_pwhl_game_is_placed(pwhl):
    rinks = build.own_venues("pwhl")
    for season in (2024, 2025, 2026, 2027):
        out = build.build("pwhl", season, pwhl[0], rinks)
        assert out is not None and dict(out.schema) == LOCATIONS_SCHEMA
        assert out.select("dist_from_home_km", "start_utc").null_count().row(0) == (0, 0)
        at_home = out.filter(pl.col("is_home"), ~pl.col("neutral_site"))
        assert at_home["dist_from_home_km"].max() < build.PWHL_NEUTRAL_KM
    # two April 2027 games have no announced rink yet: they count as home games
    assert out.filter(pl.col("venue_source") == "home_venue")["game_id"].unique().sort().to_list() == [523, 524]
    # the New York club opened 2024 in Bridgeport and Elmont; Elmont's rink held the most of its games
    first = build.build("pwhl", 2024, pwhl[0], rinks)
    assert first is not None and set(first.filter(pl.col("team_id") == 4)["home_venue_id"]) == {6}


def test_a_new_pwhl_rink_stops_the_build(pwhl, monkeypatch):
    rinks = build.own_venues("pwhl").filter(pl.col("venue_id") != 50)  # one tour stop, Saskatoon
    monkeypatch.setattr(build, "own_venues", lambda league: rinks)
    with pytest.raises(ValueError, match=r"add HockeyTech venues \[50\] to pwhl_venues.csv"):
        pwhl[0].get("pwhl", 2027)


@pytest.mark.parametrize(
    "answer",
    [{}, {"SiteKit": {"Seasons": []}}, NoDataError("HTTP 404"), AssetFetchError("fetch failed")],
    ids=["refused", "no seasons", "404", "failed"],
)
def test_a_feed_failure_costs_only_its_own_file(pwhl, monkeypatch, tmp_path, capsys, answer):
    """The job ends red, and the files built before and after it still go out."""

    def feed(league, name, view, params):
        nonlocal season
        season += view == "seasons"  # asked once a season
        if season != 2026:
            return pwhl[1](league, name, view, params)
        if isinstance(answer, Exception):
            raise answer
        return answer

    season, sent = 2024, []
    monkeypatch.setattr(build, "hockeytech_api", feed)
    monkeypatch.setattr(build, "load_espn_venues", lambda: build.own_venues("mlb"))
    monkeypatch.setattr(build, "upload", sent.extend)
    args = ["--league", "pwhl", "--season", "2025", "2026", "2027", "--upload"]
    assert build.main(["--out", str(tmp_path), *args]) == 1
    assert [f.name for f in sent] == [f"pwhl_game_locations_{y}.parquet" for y in (2025, 2027)]
    assert "::error::pwhl 2026" in capsys.readouterr().out


def test_only_a_changed_file_is_uploaded(tmp_path):
    same, new = tmp_path / "a.parquet", tmp_path / "b.parquet"
    pl.DataFrame({"x": [1]}).write_parquet(same)
    pl.DataFrame({"x": [2]}).write_parquet(new)
    digest = "sha256:" + build.hashlib.sha256(same.read_bytes()).hexdigest()
    assert build.changed(
        [same, new], [{"name": "a.parquet", "digest": digest}, {"name": "b.parquet", "digest": digest}]
    ) == [new]


@pytest.mark.parametrize(
    ("league", "today", "season"),
    [
        ("nba", dt.date(2026, 9, 30), 2026),
        ("nba", dt.date(2026, 10, 1), 2027),
        ("nfl", dt.date(2027, 2, 7), 2026),
        ("cfb", dt.date(2026, 8, 1), 2026),
        ("mlb", dt.date(2027, 2, 28), 2026),
        ("pwhl", dt.date(2026, 10, 31), 2026),
        ("pwhl", dt.date(2026, 11, 1), 2027),
    ],
)
def test_the_current_season_turns_over_in_the_first_month(league, today, season):
    assert build.current_season(league, today) == season

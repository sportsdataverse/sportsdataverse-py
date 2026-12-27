"""The ``game_weather`` build on real plays, schedules and airport reports (``tests/fixtures/game_weather/``)."""

from __future__ import annotations

import datetime as dt
import json
from collections.abc import Iterator
from pathlib import Path
from types import SimpleNamespace

import polars as pl
import pytest

from sportsdataverse.errors import AssetFetchError, NoDataError
from sportsdataverse.venues import weather as wx
from tools import build_game_weather as build

FIXTURES = Path(__file__).parents[1] / "fixtures"
HERE = FIXTURES / "game_weather"
DENVER = 401547502  # Chiefs at Broncos, 2023-10-29


def _games(league: str, season: int) -> pl.DataFrame:
    games = pl.read_parquet(HERE / "games.parquet")
    return games.filter(pl.col("league") == league, pl.col("season") == season).drop("league")


def _plays(league: str, season: int) -> pl.DataFrame:
    plays = pl.read_parquet(HERE / "plays.parquet")
    return plays.filter(pl.col("league") == league, pl.col("season") == season).drop("league", "season")


def _minutes(league: str, season: int, shift: int | None = None) -> dict[int, tuple[int | None, ...]]:
    """Each game's kickoff, second half and final, in whole minutes after its scheduled kickoff."""
    games = _games(league, season)
    known = build.CLOCK_SHIFT.get((league, season), 0)
    times = build.play_times(_plays(league, season), games, known if shift is None else shift)
    out = times.join(games.select("game_id", "start_utc"), on="game_id").select(
        "game_id", *((pl.col(s) - pl.col("start_utc")).dt.total_minutes() for s in build.SLICES)
    )
    return {row[0]: row[1:] for row in out.iter_rows()}


@pytest.fixture
def denver(monkeypatch: pytest.MonkeyPatch) -> Iterator[list[str]]:
    """Serve the Denver game's captures to ``build``; the list collects the URLs it asked for."""
    asked: list[str] = []
    bodies = {
        wx.GHCNH_STATIONS_URL: FIXTURES / "venues_weather" / "ghcnh_station_list_trimmed.csv",
        wx.IEM_ASOS_URL: HERE / "asos_denver_20231029.csv",
    }

    class _Resp:
        status_code = 200

        def __init__(self, text: str) -> None:
            self.text = text

    def download(url: str, params: object = None, **_: object) -> _Resp:
        asked.append(url)
        return _Resp(bodies[url].read_text(encoding="utf-8"))

    monkeypatch.setattr(wx, "download", download)
    monkeypatch.setattr(build, "outdoor_games", _games)
    monkeypatch.setattr(build, "plays_of", _plays)
    monkeypatch.setattr(build, "load_nfl_schedule", lambda _: pl.read_parquet(HERE / "nfl_schedule_2023.parquet"))
    monkeypatch.setattr(build.time, "sleep", lambda _: None)
    wx._station_table.cache_clear()
    yield asked
    wx._station_table.cache_clear()


# --- when: ESPN's play clocks ------------------------------------------------------------------


def test_clocks_with_the_day_before_or_a_second_utc_offset_are_put_right():
    # every one of these games kicked off within ten minutes of its schedule and ran about three hours
    assert _minutes("nfl", 2014) == {400554421: (0, 90, 166), 400554248: (4, 89, 177)}
    assert _minutes("nfl", 2023) == {DENVER: (0, 100, 180)}
    assert _minutes("cfb", 2023) == {401532623: (8, 102, 175), 401520417: (1, 109, 191)}


def test_a_season_read_without_its_shift_is_hours_off():
    # five hours in November, four in September
    assert _minutes("nfl", 2014, shift=0) == {400554421: (300, 390, 466), 400554248: (244, 329, 417)}


def test_midnight_placeholders_and_stray_plays_do_not_move_a_slice(monkeypatch):
    # 400603903 and 400869090 have no clock left to read, so no times here
    assert _minutes("cfb", 2015) == {400757062: (4, 119, 176), 400757024: (16, 115, 185)}
    assert _minutes("cfb", 2016)[400869512] == (1, 115, 187)
    monkeypatch.setattr(build, "STRAY", 1e9)
    assert _minutes("cfb", 2015)[400757024] == (-169, 115, 185)
    monkeypatch.setattr(build, "NO_CLOCK", [])
    assert _minutes("cfb", 2016)[400869512] == (1, 115, 270)


def test_overtime_without_a_clock_does_not_end_before_regulation():
    # Missouri at Auburn, 2025: ESPN gives its only overtime play no clock
    games, plays = _games("cfb", 2025), _plays("cfb", 2025)
    rows = build.slices("cfb", games, build.play_times(plays, games))
    regulation = plays.filter(pl.col("period") == 4)["wallclock"].max()
    end = rows.filter(pl.col("slice") == "final")
    assert end["time_source"].to_list() == ["typical"]
    assert end["time_utc"].dt.strftime("%Y-%m-%dT%H:%M:%SZ").to_list() == [regulation]
    # and one play more, in the same quarter, is no overtime
    regular = build.play_times(plays.filter(pl.col("period") < 5), games)
    assert set(build.slices("cfb", games, regular)["time_source"]) == {"play_clock"}


def test_a_game_without_clocks_takes_the_leagues_typical_times():
    games = _games("cfb", 2015)
    rows = build.slices("cfb", games, build.play_times(_plays("cfb", 2015), games, -1))
    assert rows.height == 3 * games.height
    unclocked = rows.filter(pl.col("game_id") == 400603903)
    after = (unclocked["time_utc"] - unclocked["start_utc"]).dt.total_minutes()
    assert dict(zip(unclocked["slice"], after, strict=True)) == build.TYPICAL["cfb"]
    assert set(unclocked["time_source"]) == {"typical"}
    assert set(rows.filter(pl.col("game_id") != 400603903)["time_source"]) == {"play_clock"}
    # a season before the clocks has no play times at all
    assert set(build.slices("nfl", _games("nfl", 2014), None)["time_source"]) == {"typical"}


def test_a_late_kickoff_moves_the_slices_without_a_clock():
    games = _games("cfb", 2016)
    rows = build.slices("cfb", games, build.play_times(_plays("cfb", 2016), games, build.CLOCK_SHIFT[("cfb", 2016)]))
    after = pl.col("time_utc") - pl.col("start_utc")
    late = rows.filter(pl.col("game_id") == 400869605).select("slice", after.dt.total_minutes(), "time_source")
    # 58 minutes late, and only the first quarter has clocks
    assert late.rows() == [("kickoff", 58, "play_clock"), ("q3", 170, "typical"), ("final", 257, "typical")]
    # 71 minutes late with its third quarter unclocked: the clocked final stands
    late = rows.filter(pl.col("game_id") == 400869239).select("slice", after.dt.total_minutes(), "time_source")
    assert late.rows() == [("kickoff", 71, "play_clock"), ("q3", 183, "typical"), ("final", 284, "play_clock")]


def test_midnight_in_new_york_counts_only_when_the_plays_have_the_kickoff():
    # 6 pm in Honolulu
    games = _games("cfb", 2014)
    rows = build.slices("cfb", games, build.play_times(_plays("cfb", 2014), games, build.CLOCK_SHIFT[("cfb", 2014)]))
    kickoffs = rows.filter(pl.col("slice") == "kickoff").select("game_id", (pl.col("time_utc") - pl.col("start_utc")))
    assert dict(kickoffs.with_columns(pl.col("time_utc").dt.total_minutes()).iter_rows()) == {
        400548191: 8,
        400548213: 5,
    }
    # without clocks the same start is the placeholder for a kickoff nobody announced
    assert build.slices("cfb", games, None).is_empty()


def test_a_season_whose_plays_are_gone_is_refused(monkeypatch):
    monkeypatch.setattr(build, "_read_release_parquet", lambda _: None)
    with pytest.raises(AssetFetchError, match="play_by_play_2023"):
        build.plays_of("cfb", 2023)
    assert build.plays_of("nfl", 2013) is None


# --- where -------------------------------------------------------------------------------------


def test_a_college_game_under_sofis_roof_is_not_outdoors(monkeypatch):
    monkeypatch.setattr(build, "load_game_locations", lambda *_: pl.read_parquet(HERE / "locations.parquet"))
    venues = pl.read_parquet(HERE / "venues.parquet")
    monkeypatch.setattr(build, "load_espn_venues", lambda: venues)
    assert build.outdoor_games("cfb", 2023)["game_id"].to_list() == [401520216]
    monkeypatch.setattr(build, "load_espn_venues", lambda: venues.with_columns(indoor=pl.lit(False)))
    assert 401551752 in build.outdoor_games("cfb", 2023)["game_id"].to_list()


def test_an_nfl_roof_is_nflverses_word_and_the_venue_tables_only_when_it_has_none(monkeypatch):
    # in Atlanta: closed (401547403), then open (401547417); outdoors in Denver; Houston in January 2027, roof not said yet
    monkeypatch.setattr(build, "load_game_locations", lambda *_: pl.read_parquet(HERE / "locations_nfl.parquet"))
    monkeypatch.setattr(build, "load_nfl_schedule", lambda _: pl.read_parquet(HERE / "nfl_schedule_roofs.parquet"))
    venues = pl.read_parquet(HERE / "venues.parquet")
    monkeypatch.setattr(build, "load_espn_venues", lambda: venues)
    assert dict(build.outdoor_games("nfl", 2023).select("game_id", "roof").iter_rows()) == {
        401547417: "open",
        DENVER: "outdoors",
    }
    monkeypatch.setattr(build, "load_espn_venues", lambda: venues.with_columns(indoor=pl.lit(False)))
    assert build.outdoor_games("nfl", 2023)["game_id"].sort().to_list() == [401547417, DENVER, 401873187]


# --- what: the airport near the stadium --------------------------------------------------------


def test_denver_reads_denvers_airports_and_not_missouris(denver, capsys):
    df = build.build("nfl", 2023)
    assert df.schema == pl.Schema(build.SCHEMA)
    assert df["slice"].to_list() == list(build.SLICES)
    assert df["station"].to_list() == ["BJC", "BKF", "BJC"]  # Rocky Mountain had no report near the second half
    assert df["temp_c"].to_list() == [-3.0, -3.72, -4.0]
    assert df["wind_kph"].to_list() == [5.56, 5.56, 12.96]
    assert (df["observed_at"] - df["time_utc"]).abs().max() <= build.NEAR
    assert set(df["weather_kind"]) == {"observed"} and df["distance_km"].max() < 25
    # nflverse has 26 °F at kickoff, this is 26.6
    assert "100.0% of 1 kickoff temperatures" in capsys.readouterr().out
    assert denver == [wx.GHCNH_STATIONS_URL, wx.IEM_ASOS_URL]


def _nearest(game_id: int) -> dict[str, dict]:
    """The report chosen for each slice of a college game of 2023, from every report of the airports around it."""
    reports = pl.read_parquet(HERE / "reports.parquet")
    wanted = pl.read_parquet(HERE / "slices.parquet").filter(pl.col("game_id") == game_id)
    chosen = build.nearest_reports(wanted, reports.select("venue_id", "icao").unique(), reports.drop("venue_id"))
    return {row["slice"]: row for row in chosen.iter_rows(named=True)}


def test_rain_is_the_hours_total_and_not_a_special_reports_share():
    # kickoff 15:03. Winston-Salem's special report of 15:11 has the rain since 14:54, its routine one of 15:54 the hour's
    game = _nearest(401520216)
    assert game["kickoff"]["valid_time"].strftime("%H:%M") == "15:11"
    assert game["kickoff"]["precip_1h_in"] == 0.37
    # the routine report of 18:54 is a minute after the third quarter began and closes the hour it began in
    assert game["q3"]["valid_time"].strftime("%H:%M") == "18:54"
    assert {game[s]["station"] for s in build.SLICES} == {"INT"}


def test_an_hourly_report_some_minutes_late_still_closes_its_hour():
    # Concord reports at :50, except the one at 21:59
    closes = build.hourly_rain(pl.read_parquet(HERE / "reports.parquet")).filter(pl.col("icao") == "KJQF")
    minutes = closes.sort("_closes")["_closes"].dt.strftime("%H:%M").to_list()
    assert minutes == ["18:50", "19:50", "20:50", "21:59", "22:50"]
    assert closes["_rain"].to_list() == [0.0] * 5


def test_a_steady_wind_stronger_than_its_gust_is_a_typing_error():
    # Concord's 18:50 report has 50 knots with gusts to 20; its others that afternoon have 8 to 12
    kickoff = _nearest(401531409)["kickoff"]
    assert (kickoff["station"], kickoff["wind_speed_kt"]) == ("JQF", 9.0)


def test_an_airport_its_neighbours_contradict_is_left_out(monkeypatch):
    # Miami University's airport, 2 km away, was 10 °C warmer than the three others all evening
    game = _nearest(401532447)
    assert {game[s]["station"] for s in build.SLICES} == {"HAO"}
    assert [game[s]["temp_c"] for s in build.SLICES] == [6.67, 3.33, 2.78]
    monkeypatch.setattr(build, "TEMP_APART", 99.0)
    broken = _nearest(401532447)
    assert {broken[s]["station"] for s in build.SLICES} == {"OXD"}
    assert min(broken[s]["temp_c"] - game[s]["temp_c"] for s in build.SLICES) > 8


def test_the_nflverse_gate_allows_a_season_in_progress_only_what_chance_explains():
    assert build.disagrees(214, 0.89) and not build.disagrees(189, 0.901)
    # 17 of 20 happens to a sound source one time in three, 13 of 20 less than once in four hundred
    assert not build.disagrees(20, 17 / 20) and build.disagrees(20, 13 / 20)
    assert not build.disagrees(0, 1.0)


def test_a_season_that_disagrees_with_nflverse_is_refused(denver, monkeypatch, tmp_path):
    # trusting the station list, which has LRY nearest, reads 35.6 °F in Missouri for Denver's 26 °F
    listed = pl.when(pl.col("station") == "LRY").then(10.7).otherwise(20.0).alias("distance_km")
    monkeypatch.setattr(wx, "_reported_near", lambda df, *_: df.with_columns(listed))
    monkeypatch.setattr(build, "TEMP_APART", 99.0)  # the airports around it would give Missouri away
    monkeypatch.setattr(build, "FULL_SEASON", 1)
    with pytest.raises(ValueError, match="only 0.0% of 1 kickoff temperatures"):
        build.build("nfl", 2023)
    assert build.main(["--out", str(tmp_path), "--league", "nfl", "--season", "2023"]) == 1
    assert not list(tmp_path.iterdir())


def test_a_kept_answer_is_not_asked_for_again(denver, tmp_path):
    first = build.build("nfl", 2023, cache=tmp_path)
    assert denver.count(wx.IEM_ASOS_URL) == 1
    assert build.build("nfl", 2023, cache=tmp_path).equals(first)
    assert denver.count(wx.IEM_ASOS_URL) == 1


def test_iem_asking_to_slow_down_is_waited_out_and_any_other_failure_is_not(denver, monkeypatch):
    answers, waits = ["answered HTTP 429: slow down", "answered HTTP 429: slow down"], []
    real = wx._observed_frame

    def busy(*args):
        if answers:
            raise AssetFetchError(answers.pop())
        return real(*args)

    monkeypatch.setattr(wx, "_observed_frame", busy)
    monkeypatch.setattr(build.time, "sleep", waits.append)
    assert build.build("nfl", 2023).height == 3
    assert waits == [build.COOL_DOWN, build.COOL_DOWN, build.PAUSE]
    answers.append("answered HTTP 503")
    with pytest.raises(AssetFetchError, match="503"):
        build.build("nfl", 2023)
    answers.extend(["answered HTTP 429"] * build.TRIES)
    with pytest.raises(AssetFetchError, match="429"):
        build.build("nfl", 2023)


def test_a_game_no_airport_covers_takes_era5_and_one_era5_lacks_is_left_out(denver, monkeypatch, capsys, tmp_path):
    asked: list[dt.datetime] = []
    answer = "answered HTTP 404: no ERA5 chunk for that hour"

    def era5(lat: float, lon: float, start: dt.datetime, end: dt.datetime) -> pl.DataFrame:
        asked.append(start)
        raise AssetFetchError(answer)

    monkeypatch.setattr(wx, "_era5_frame", era5)
    monkeypatch.setattr(build, "MAX_STATION_KM", 5.0)
    days_later = dt.datetime(2023, 11, 3, tzinfo=dt.timezone.utc)
    empty = build.build("nfl", 2023, now=days_later)
    assert empty.is_empty() and empty.schema == pl.Schema(build.SCHEMA)
    assert "0 of 3 rows" in capsys.readouterr().out
    # the nearest whole hour to 20:25, 22:05 and 23:25
    assert [t.hour for t in asked] == [20, 22, 23]
    # an hour that old is in the store: refused, and the published file stays as it is
    assert build.main(["--out", str(tmp_path), "--league", "nfl", "--season", "2023"]) == 1
    # as is any other failure, however new the game
    answer = "answered HTTP 503"
    with pytest.raises(AssetFetchError, match="503"):
        build.build("nfl", 2023, now=days_later)
    assert not list(tmp_path.iterdir())


def test_a_game_era5_has_only_in_part_waits_whole(denver, monkeypatch, capsys):
    nearest = build.nearest_reports
    monkeypatch.setattr(build, "nearest_reports", lambda *a: nearest(*a).filter(pl.col("slice") != "final"))

    def era5(*_) -> pl.DataFrame:
        raise AssetFetchError("answered HTTP 404: no ERA5 chunk for that hour")

    monkeypatch.setattr(wx, "_era5_frame", era5)
    assert build.build("nfl", 2023, now=dt.datetime(2023, 11, 3, tzinfo=dt.timezone.utc)).is_empty()
    assert "0 of 3 rows" in capsys.readouterr().out


def test_a_season_without_a_row_yet_leaves_no_file(denver, monkeypatch, tmp_path):
    monkeypatch.setattr(build, "build", lambda *_, **__: pl.DataFrame(schema=build.SCHEMA))
    assert build.main(["--out", str(tmp_path), "--league", "nfl", "--season", "2023"]) == 0
    assert not list(tmp_path.iterdir())


# --- the command -------------------------------------------------------------------------------


def test_seasons_before_a_leagues_first_are_refused(tmp_path):
    with pytest.raises(ValueError, match="starts in 2014"):
        build.build("cfb", 2013)
    assert build.main(["--out", str(tmp_path), "--league", "nfl", "--season", "2005"]) == 1


def test_a_schedule_that_answers_404_fails_its_season_and_the_others_are_still_written(monkeypatch, tmp_path):
    def built(league: str, *_: object, **__: object) -> pl.DataFrame:
        if league == "mlb":
            raise NoDataError("HTTP 404")
        return pl.DataFrame({"game_id": [1]})

    monkeypatch.setattr(build, "build", built)
    assert build.main(["--out", str(tmp_path), "--league", "mlb", "nfl", "--season", "2023"]) == 1
    assert [f.name for f in tmp_path.iterdir()] == ["nfl_game_weather_2023.parquet"]


def test_a_partial_season_cannot_be_uploaded(tmp_path):
    with pytest.raises(SystemExit):
        build.main(["--out", str(tmp_path), "--season", "2023", "--limit", "5", "--upload"])


def test_upload_names_the_game_weather_release(denver, monkeypatch, tmp_path):
    sent: list[tuple] = []
    monkeypatch.setattr(build, "upload", lambda *a, **k: sent.append((a, k)))
    monkeypatch.setattr(build, "dropped", lambda *_: [])
    assert build.main(["--out", str(tmp_path), "--league", "nfl", "--season", "2023", "--upload"]) == 0
    ((files, tag, notes), kwargs) = sent[0]
    assert [f.name for f in files] == ["nfl_game_weather_2023.parquet"] and files[0].exists()
    assert tag == "game_weather" and kwargs == {"pkg_function": None}
    assert "Iowa" in notes and "Copernicus" in notes


def test_a_build_that_loses_published_games_is_not_uploaded(denver, monkeypatch, tmp_path, capsys):
    sent: list[list[Path]] = []
    asked: list[str] = []
    read = build._read_release_parquet
    published: pl.DataFrame | None = pl.DataFrame({"game_id": [DENVER, DENVER, 1]})

    def release(url: str) -> pl.DataFrame | None:
        if "/game_weather/" not in url:
            return read(url)
        asked.append(url)
        return published

    monkeypatch.setattr(build, "_read_release_parquet", release)
    monkeypatch.setattr(build, "upload", lambda files, *_, **__: sent.append(files))
    run = ["--out", str(tmp_path), "--league", "nfl", "--season", "2023", "--upload"]
    assert build.main(run) == 1 and not sent and not list(tmp_path.iterdir())
    assert "1 published games are missing, such as [1]" in capsys.readouterr().out
    assert asked == [f"{build.RELEASES}/game_weather/nfl_game_weather_2023.parquet"]
    assert build.main([*run, "--allow-drops"]) == 0 and len(sent) == 1
    # the first upload of a season has nothing to lose
    published = None
    assert build.main(run) == 0 and len(sent) == 2


# --- MLB: the plays' own UTC times, and MLB's word on the roof -----------------------------------


def _mlb(season: int) -> dict[int, tuple[int | None, ...]]:
    """Each MLB game's first pitch, fifth inning and end, in whole minutes after its scheduled start."""
    plays = pl.read_parquet(HERE / "mlb_plays.parquet").filter(pl.col("season") == season).drop("season")
    games = pl.read_parquet(HERE / "locations_mlb.parquet").unique("game_id").select("game_id", "start_utc")
    out = (
        build.mlb_times(plays, games)
        .join(games, on="game_id")
        .select("game_id", *((pl.col(s) - pl.col("start_utc")).dt.total_minutes() for s in build.SLICES_OF["mlb"]))
    )
    return {row[0]: row[1:] for row in out.iter_rows()}


def test_mlb_times_come_from_the_plays_and_a_long_rain_delay_is_kept():
    assert _mlb(2018) == {529641: (436, 515, 628)}  # seven hours of rain
    assert set(_mlb(2023)) == {718777, 718682}


def test_a_start_time_many_plays_share_is_not_the_first_pitch():
    # 16 plays of 287535 carry the same start, before the game; 287487's first is an hour early on its own, and MLB's
    # own first pitch says that game began on time, so it takes the usual times
    assert _mlb(2011) == {287535: (1, 82, 202)}


def test_a_clock_an_hour_off_leaves_the_game_to_the_usual_times():
    assert _mlb(2010) == {}
    games = pl.read_parquet(HERE / "locations_mlb.parquet").unique("game_id").filter(pl.col("game_id") == 264394)
    rows = build.slices("mlb", games, build.mlb_times(pl.read_parquet(HERE / "mlb_plays.parquet"), games))
    after = rows.select((pl.col("time_utc") - pl.col("start_utc")).dt.total_minutes()).to_series()
    assert rows["slice"].to_list() == ["first_pitch", "inning_5", "final"]
    assert after.to_list() == [1, 80, 184] and set(rows["time_source"]) == {"typical"}


@pytest.fixture
def mlb_2023(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    said = json.loads((HERE / "mlb_schedule_2023.json").read_text(encoding="utf-8"))
    monkeypatch.setattr(build, "mlb_schedule", lambda **_: said)
    monkeypatch.setattr(build, "load_game_locations", lambda *_: pl.read_parquet(HERE / "locations_mlb.parquet"))
    build.mlb_games.cache_clear()
    yield
    build.mlb_games.cache_clear()


def test_an_mlb_game_under_a_closed_roof_or_never_finished_that_day_is_left_out(mlb_2023):
    games = build.outdoor_games("mlb", 2023)
    # not here: Tropicana Field (718776), Toronto and Phoenix with the roof closed (718622, 718598), a suspended game
    # at Nationals Park (718203), one Citi Field called early and resumed (716404)
    assert {row[0]: row[1:] for row in games.select("game_id", "roof", "country").iter_rows()} == {
        718777: ("outdoors", "US"),
        718671: ("open", "US"),
        718603: ("open", "Canada"),
        717637: ("outdoors", "United Kingdom"),
        716581: ("outdoors", "US"),  # Coors Field: listed twice, rained out and then played
    }
    assert build.mlb_games(2023).filter(pl.col("game_id") == 718777)["temp"].to_list() == [42.0]


def test_an_mlb_season_is_held_to_mlbs_own_temperatures(mlb_2023):
    seen = pl.DataFrame({"game_id": [718777, 718777], "slice": ["first_pitch", "final"], "temp_c": [5.0, 30.0]})
    assert build.agreement(seen, build.mlb_games(2023)) == (1, 1.0)  # 41 °F against 42
    assert build.agreement(seen.with_columns(temp_c=pl.lit(12.0)), build.mlb_games(2023)) == (1, 0.0)


def test_an_mlb_season_with_no_temperature_to_compare_is_refused(mlb_2023, denver, monkeypatch):
    # Denver's football game has ESPN's id, which MLB's schedule does not know
    monkeypatch.setattr(build, "outdoor_games", lambda *_: _games("nfl", 2023))
    monkeypatch.setattr(build, "times_of", lambda *_: None)
    with pytest.raises(ValueError, match="none of the 1 games"):
        build.build("mlb", 2023)


# --- NHL: the official report's local times ------------------------------------------------------


def _reports() -> dict[str, str]:
    return json.loads((HERE / "nhl_reports.json").read_text(encoding="utf-8"))


def test_an_nhl_reports_twelve_hour_clock_is_read_past_noon_and_through_a_long_stop():
    utc = dt.timezone.utc
    # Lake Tahoe: noon Pacific, one period, then eight hours until the sun was off the ice
    times = build.nhl_periods(_reports()["2020020287"], dt.datetime(2021, 2, 20, 20, tzinfo=utc))
    assert times[0] == dt.datetime(2021, 2, 20, 20, 13, tzinfo=utc)
    assert times[2] == dt.datetime(2021, 2, 21, 5, 2, tzinfo=utc)
    assert times[-1] == dt.datetime(2021, 2, 21, 6, 49, tzinfo=utc)
    # Ann Arbor 2014 went to a shootout: ten times, the last of them the end
    times = build.nhl_periods(_reports()["2013020610"], dt.datetime(2014, 1, 1, 18, tzinfo=utc))
    assert len(times) == 10 and times[-1] == dt.datetime(2014, 1, 1, 21, 49, tzinfo=utc)


def test_an_nhl_report_in_a_zone_the_build_does_not_know_stops_it():
    abroad = _reports()["2020020287"].replace("PST", "CET")
    with pytest.raises(ValueError, match="CET"):
        build.nhl_periods(abroad, dt.datetime(2021, 2, 20, 20, tzinfo=dt.timezone.utc))


def test_an_nhl_game_without_a_report_takes_the_usual_times_and_an_outage_stops_the_build(monkeypatch):
    games = pl.read_parquet(HERE / "nhl_games.parquet").sort("game_id")
    asked = []

    def download(url: str, **_: object) -> object:
        asked.append(url)
        game = f"20{url.split('/20')[1][:2]}{url[-10:-4]}"
        if game == "2025020641":
            raise NoDataError("404")
        return SimpleNamespace(status_code=200, text=_reports()[game])

    monkeypatch.setattr(wx, "download", download)
    rows = build.slices("nhl", games, build.nhl_times(games))
    assert asked[0] == "https://www.nhl.com/scores/htmlreports/20132014/PL020610.HTM"
    source = dict(rows.select("game_id", "time_source").iter_rows())
    assert source == {
        2013020610: "game_report",
        2020020287: "game_report",
        2023020573: "game_report",
        2025020641: "typical",
    }

    def refused(**_: object) -> object:
        raise AssetFetchError("HTTP 503")

    monkeypatch.setattr(wx, "download", refused)
    with pytest.raises(AssetFetchError):
        build.nhl_times(games)


def test_an_nhl_report_cut_short_gives_no_times_and_a_page_without_any_stops_the_build(monkeypatch):
    games = pl.read_parquet(HERE / "nhl_games.parquet").filter(pl.col("game_id") == 2013020610)
    lines = _reports()["2013020610"].splitlines(keepends=True)

    def answered(page: str) -> pl.DataFrame:
        monkeypatch.setattr(wx, "download", lambda **_: SimpleNamespace(status_code=200, text=page))
        return build.nhl_times(games)

    assert answered("".join(lines)).height == 1
    assert answered("".join(lines[:6])).height == 1  # as the third period ends
    assert answered("".join(lines[:7])).is_empty()  # overtime has begun and nothing says when it ended
    with pytest.raises(AssetFetchError, match="gives no period times"):
        answered("<html><body>Service unavailable</body></html>")


def test_an_nhl_game_under_an_opened_roof_is_outdoors(monkeypatch):
    monkeypatch.setattr(build, "load_game_locations", lambda *_: pl.read_parquet(HERE / "locations_nhl.parquet"))
    monkeypatch.setattr(build, "load_espn_venues", lambda: pl.read_parquet(HERE / "venues_nhl.parquet"))
    # Miami's roof was open for the Winter Classic, Tampa has none, and 2025020014 was in its usual arena
    assert dict(build.outdoor_games("nhl", 2026).select("game_id", "roof").iter_rows()) == {
        2025020641: "open",
        2025020873: "outdoors",
    }

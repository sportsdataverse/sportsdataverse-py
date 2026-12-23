---
title: Venues, travel and weather
sidebar_label: Venues, travel and weather
description: "Venues, travel and weather: reference for the sdv-py `sportsdataverse.venues` subpackage."
sidebar_position: 50
---
# Venues, travel and weather

Where games are played. `load_espn_venues` loads one row per ESPN venue with its coordinates, elevation and time zone, and `team_game_locations` puts a schedule on it: each team's distance, elevation and clock against home, its rest, and its travel since the previous game. `load_game_locations` loads that for every season of eight leagues. The weather fetchers return observed weather (METARs at US airports, ERA5 reanalysis elsewhere) and NWS Model Output Statistics forecasts as they were issued: a forecast row is kept only when its run's estimated publish time is before the `issued_before` cutoff. Every weather row names its `source`; `sportsdataverse.venues.weather.ATTRIBUTION` holds the credit to ship with each.

## sportsdataverse-data releases

### load_espn_venues {#load_espn_venues}

`load_espn_venues(*, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Every ESPN venue that has hosted a covered league's game, with its location, elevation and time zone.

One row per venue that a schedule names in the NBA, WNBA, NFL, NHL, college football, or men's or women's college
basketball. ESPN uses one `venue_id` across its sports, so an arena two leagues share is one row, and
`leagues` lists both. `geo_source` says how a venue was placed: the building's own coordinates, or the center
of its city, which can be several km away (18 km for the Smoothie King Center in New Orleans). The two seasons
and the two game counts cover every league in `leagues` together.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per `venue_id`. If the file is not published, an empty frame and a warning.

| col_name | type | description |
|---|---|---|
| `venue_id` | Int64 | ESPN venue id; joins to venue_id in the ESPN schedule loaders. One id space across ESPN's sports. |
| `venue_name` | String | Venue name as ESPN lists it. |
| `city` | String | City of the venue. |
| `state` | String | State or province code of the venue; abroad often the country's name. |
| `country` | String | ISO 3166-1 alpha-2 country code of the venue ("US", "BS"). |
| `latitude` | Float64 | Latitude in decimal degrees at the point geo_source names. |
| `longitude` | Float64 | Longitude in decimal degrees at the point geo_source names. |
| `geo_source` | String | How the venue was placed: "wikidata" (the building), "curated_venue" (the building, placed by hand), "census_place" or "census_cousub" (the Census point of its city or township) or "curated_place" (its city, placed by hand). |
| `wikidata_id` | String | Wikidata item of the building; null when geo_source is not "wikidata". |
| `elevation_m` | Float64 | Ground elevation in meters at the latitude and longitude. |
| `elev_source` | String | "usgs_epqs" (USGS 3DEP Elevation Point Query Service), "terrain_tiles" (Terrain Tiles, outside its coverage) or "curated" (by hand). |
| `tz` | String | IANA time zone of the venue ("America/Denver"). |
| `indoor` | Boolean | Whether the playing surface is under a roof; a retractable roof counts, open or closed. ESPN's flag, corrected where it is wrong. An id ESPN uses for two buildings (2068, Richmond's stadium and its arena) has one answer. |
| `leagues` | String | Leagues whose schedules name the venue, comma separated ("mbb,nba,wbb"). |
| `first_season` | Int64 | First season with a game there, as each league's schedule numbers its seasons. |
| `last_season` | Int64 | Last season with a game there, as each league's schedule numbers its seasons. |
| `n_games` | Int64 | Games of those leagues there, scheduled ones included. |
| `n_neutral_games` | Int64 | How many of n_games were at a neutral site. |
| `notes` | String | Null unless a curated placement needs an explanation. |

**Example**

```python
from sportsdataverse.venues import load_espn_venues

venues = load_espn_venues()
print(venues.shape)

# The highest arenas

venues.sort("elevation_m", descending=True).select("venue_name", "city", "elevation_m").head()
```

### load_game_locations {#load_game_locations}

`load_game_locations(league: 'str', seasons: 'int | list[int]', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Where each team played each game: site, distance and elevation against home, rest and travel.

One row per team and game, regular season and postseason: what
`~sportsdataverse.venues.team_game_locations` returns for the league's whole schedule, with no schedule to
load first. The season being played is rebuilt daily and includes the games still to come.

Ids are those of the league's schedule: ESPN's, except the NHL's own game and team ids and MLB's own game, team and
venue ids. Every other `venue_id` is a row of `load_espn_venues`. Three things to know:

* ESPN's older schedules name few venues. A game without one is placed at the host's home
  (`venue_source == "home_venue"`), and a team whose season names too few gets its home from its nearest season
  that does (`home_venue_source == "override"`).
* `neutral_site` also covers the 2020 NBA, WNBA and NHL bubbles, MLB games in neither club's park, and a few
  outdoor NHL games whose stadium ESPN does not name, which have no distance.
* NFL games abroad before 2014 are not marked neutral, but the site and the distance are right.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `league` | `str` |  | `"nba"`, `"wnba"`, `"mbb"`, `"wbb"`, `"cfb"`, `"nfl"`, `"nhl"` or `"mlb"`. |
| `seasons` | `int \| list[int]` |  | One season or several, numbered as the league's schedule numbers them (2025 is the NBA's 2024-25 and the NFL's 2025-26). The first is 2001 for `"cfb"` and `"mlb"`, 2002 for `"nba"`, `"wnba"` and `"mbb"`, 2006 for `"nfl"`, 2011 for `"nhl"` and 2012 for `"wbb"`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per `game_id` and `team_id`. A season that is not published is skipped with a warning.

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | Game id, as the league's schedule gives it (ESPN's, or the NHL's or MLB's own). |
| `season` | Int64 | Season, as the league's schedule numbers it (ending year for the NBA, NHL and college basketball). |
| `season_type` | Int64 | Season type (2 regular season, 3 postseason). |
| `game_date` | Date | Date of the game. |
| `start_utc` | Datetime | Scheduled start in UTC; null when the schedule has no date. |
| `team_id` | Int64 | Id of the team the row describes (ESPN's, or the NHL's or MLB's own). |
| `opponent_id` | Int64 | The opponent's id, from the same source as team_id. |
| `is_home` | Boolean | Whether the team is listed as the home team. |
| `neutral_site` | Boolean | Whether the site is neutral; includes the 2020 bubbles, which ESPN lists as home games. |
| `venue_id` | Int64 | Venue of the game, a row of load_espn_venues (for MLB, the Stats API's venue id); null when unknown. |
| `venue_source` | String | "schedule", or "home_venue" when the schedule named no venue. |
| `home_venue_id` | Int64 | Venue id of the team's home that season. |
| `home_venue_source` | String | "schedule" (the team's most-used venue), "override" (from its nearest season that names venues) or "listed" (the building ESPN lists for the team today). |
| `dist_from_home_km` | Float64 | Great-circle distance from the team's home venue. |
| `elev_diff_m` | Float64 | Elevation of the game's venue minus the home venue's, in meters. |
| `tz_shift_from_home` | Float64 | Hours the clock moves from home to the game (east is positive). |
| `prev_game_id` | Int64 | The team's previous game that season; null for its opener. |
| `rest_days` | Int64 | Days off since the previous game (0 on a back-to-back). |
| `b2b` | Boolean | Whether the previous game was the day before (or the same day). |
| `travel_km` | Float64 | Great-circle distance from the previous game's venue (an opener: from home). |
| `tz_shift` | Float64 | Hours the clock moves from the previous game's venue (an opener: from home). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If the league is not one of the eight. |
| `SeasonNotFoundError` | If a season is before the league's first. |

**Example**

```python
from sportsdataverse.venues import load_game_locations

games = load_game_locations("nba", 2025)
print(games.shape)

# The most traveled teams

games.group_by("team_id").agg(pl.col("travel_km").sum()).sort("travel_km", descending=True).head()
```

## Iowa Environmental Mesonet (NWS METAR and MOS)

### weather_forecast_as_issued {#weather_forecast_as_issued}

`weather_forecast_as_issued(station: 'str', issued_before: 'dt.datetime', *, model: 'str' = 'GFS', lookback_hours: 'int' = 48, latest_only: 'bool' = True, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

NWS MOS point forecasts at a station as they stood before a cutoff: never a later run.

Reads IEM's MOS archive for runs in the `lookback_hours` before `issued_before` and keeps a
run only when `available_at = runtime + lag < issued_before` (per-model lag in
`_MOS_PUBLISH_LAG`; IEM records the model cycle, not the release time, so the lags are
estimates). `latest_only` returns only the newest such run, the forecast a reader had at the
cutoff. Pass the decision time: kickoff, kickoff minus 24 hours, or the publish time of whatever
uses the forecast; then filter `valid_time` to the hours around kickoff.

MOS exists only at US stations; abroad it returns no rows. Use `model="AVN"` for cutoffs
before 2003-12-16 (the archive starts 2000-06-01).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `station` | `str` |  | 4-character ICAO id, e.g. `KBUF`. |
| `issued_before` | `datetime` |  | The cutoff, timezone-aware (`datetime.timezone` or `zoneinfo.ZoneInfo`). Every returned row has `available_at < issued_before`. |
| `model` | `str` | `'GFS'` | IEM MOS model: `GFS` (MAV), `AVN`, `NAM` (MET), `ETA`, `MEX` (GFS extended), `NBS` / `NBE` (National Blend), `LAV` (LAMP). |
| `lookback_hours` | `int` | `48` | How far before the cutoff to look for runs (1-240). |
| `latest_only` | `bool` | `True` | Return only the newest qualifying run (default) instead of all of them. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per run and valid time; empty (same columns) when no run qualifies. | col_name | type | description | |---|---|---| | station | String | ICAO id, upper case, as IEM returns it | | model | String | IEM model name | | runtime | Datetime(us, UTC) | model cycle the forecast came from | | available_at | Datetime(us, UTC) | `runtime` + publish lag: earliest time the run counts as issued (an estimate) | | issued_before | Datetime(us, UTC) | the cutoff this frame was built for | | valid_time | Datetime(us, UTC) | time the forecast is for | | lead_hours | Int64 | `valid_time - runtime` in hours | | temp_f | Float64 | temperature, deg F | | dewpoint_f | Float64 | dew point, deg F | | cloud_cover | String | cloud category as the bulletin prints it (GFS: CL, FW, SC, BK, OV) | | sky_cover_pct | Float64 | NBM sky cover, percent | | wind_dir_deg | Float64 | wind direction, degrees | | wind_speed_kt | Float64 | wind speed, knots | | wind_gust_kt | Float64 | NBM gust, knots | | pop_6h_pct | Float64 | probability of precipitation in the 6 h ending at valid_time, percent | | pop_12h_pct | Float64 | probability of precipitation in the 12 h ending at valid_time, percent | | qpf_6h_cat | Float64 | MOS category (0 = none, higher = more) of the 6 h amount; null for NBS / NBE / LAV / MEX | | qpf_12h_cat | Float64 | MOS category (0 = none, higher = more) of the 12 h amount; null for NBS / NBE / LAV | | precip_type | String | precipitation type (R rain, S snow, Z freezing) | | qpf_6h_in | Float64 | NBS precipitation in the 6 h ending at valid_time, inches; null for every other model, NBE included | | qpf_12h_in | Float64 | NBS / NBE precipitation in the 12 h ending at valid_time, inches; null for every other model | | weather_kind | String | always `forecast_as_issued` | | source | String | always `iem_mos` |

| col_name | type | description |
|---|---|---|
| `station` | String | ICAO id, upper case, as IEM returns it. |
| `model` | String | MOS model under its IEM name: GFS, MEX, NAM, ETA, AVN, LAV, NBS or NBE. |
| `runtime` | Datetime | Model cycle the forecast came from. |
| `available_at` | Datetime | Earliest time the run counts as issued: runtime plus the model's publish lag (an estimate). |
| `issued_before` | Datetime | The cutoff this frame was built for. |
| `valid_time` | Datetime | Time the forecast is for, UTC. |
| `lead_hours` | Int64 | Hours from runtime to valid_time. |
| `temp_f` | Float64 | Temperature, deg F. |
| `dewpoint_f` | Float64 | Dew point, deg F. |
| `cloud_cover` | String | Cloud category as the bulletin prints it (GFS: CL, FW, SC, BK, OV). |
| `sky_cover_pct` | Float64 | NBM sky cover, percent. |
| `wind_dir_deg` | Float64 | Wind direction, degrees. |
| `wind_speed_kt` | Float64 | Wind speed, knots. |
| `wind_gust_kt` | Float64 | NBM gust, knots. |
| `pop_6h_pct` | Float64 | Probability of precipitation in the 6 h ending at valid_time, percent. |
| `pop_12h_pct` | Float64 | Probability of precipitation in the 12 h ending at valid_time, percent. |
| `qpf_6h_cat` | Float64 | MOS category (0 = none, higher = more) of the 6 h amount; null for NBS / NBE / LAV / MEX. |
| `qpf_12h_cat` | Float64 | MOS category (0 = none, higher = more) of the 12 h amount; null for NBS / NBE / LAV. |
| `precip_type` | String | Precipitation type (R rain, S snow, Z freezing). |
| `qpf_6h_in` | Float64 | NBS precipitation in the 6 h ending at valid_time, inches; null for every other model, NBE included. |
| `qpf_12h_in` | Float64 | NBS / NBE precipitation in the 12 h ending at valid_time, inches; null for every other model. |
| `weather_kind` | String | Always forecast_as_issued. |
| `source` | String | Always iem_mos. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | An unknown model, a naive or pytz cutoff, an empty station or a lookback out of range. |
| `AssetFetchError` | IEM could not be reached, refused the request, or answered something that is not its CSV. |
| `RuntimeError` | A returned row breaks the issued-before rule or came from another model (a bug or an upstream change; never expected). |

**Example**

```python
from datetime import datetime, timezone
from sportsdataverse.venues import weather_forecast_as_issued
ko = datetime(2023, 1, 15, 18, tzinfo=timezone.utc)
df = weather_forecast_as_issued("KBUF", issued_before=ko)

# The day-before forecast for the kickoff hour

from datetime import timedelta
import polars as pl
d1 = weather_forecast_as_issued("KBUF", issued_before=ko - timedelta(days=1))
d1.filter(pl.col("valid_time") == ko)
```

### weather_observed {#weather_observed}

`weather_observed(station: 'str', start: 'dt.datetime', end: 'dt.datetime', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

METAR observations at one US station for a UTC time window (`start` <= valid time < `end`).

From the Iowa Environmental Mesonet ASOS / METAR archive: routine and special reports
(`report_type` 3 and 4; the 5-minute high-frequency rows are left out), as the station
reported them. This is what happened, so it is `weather_kind = "observed"`: never a pregame
model feature (use `weather_forecast_as_issued` for that). Only US airports are accepted:
a non-US station's reports come from a foreign weather service and may not be redistributed (WMO
Resolution 40), so it raises before any request; use `weather_reanalysis` there. US ASOS data
goes back to about 2000.

IEM throttles each client to about one request per second; call it sequentially.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `station` | `str` |  | US ICAO id (`KBUF`, `PHNL`, `TJSJ`). |
| `start` | `datetime` |  | Window start, timezone-aware. |
| `end` | `datetime` |  | Window end (exclusive), timezone-aware, after `start`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per report, in time order; empty (same columns) when the station reported nothing in the window. | col_name | type | description | |---|---|---| | station | String | IEM station id (3 letters in the contiguous US, e.g. `BUF`) | | valid_time | Datetime(us, UTC) | observation time | | lat | Float64 | station latitude, degrees | | lon | Float64 | station longitude, degrees | | elevation_m | Float64 | station elevation, meters | | temp_c | Float64 | air temperature, deg C | | dewpoint_c | Float64 | dew point, deg C | | rel_humidity_pct | Float64 | relative humidity, percent | | wind_dir_deg | Float64 | wind direction, degrees from north (0 when calm) | | wind_speed_kt | Float64 | wind speed, knots | | wind_gust_kt | Float64 | gust, knots; null when the station reported none (ERA5 rows carry one even in light wind) | | precip_1h_in | Float64 | precipitation since the previous routine report, inches; 0.0001 = trace | | wx_codes | String | present-weather codes (`-SN`, `RA BR`) | | weather_kind | String | always `observed` | | source | String | always `metar_station` (credit in `ATTRIBUTION`) | | source_kind | String | always `observed_station` |

| col_name | type | description |
|---|---|---|
| `station` | String | IEM station id (3 letters in the contiguous US, e.g. BUF). |
| `valid_time` | Datetime | Time of the observation, UTC. |
| `lat` | Float64 | Station latitude, degrees. |
| `lon` | Float64 | Station longitude, degrees. |
| `elevation_m` | Float64 | Station elevation, meters. |
| `temp_c` | Float64 | Air temperature, deg C. |
| `dewpoint_c` | Float64 | Dew point, deg C. |
| `rel_humidity_pct` | Float64 | Relative humidity, percent. |
| `wind_dir_deg` | Float64 | Wind direction, degrees from north (0 when calm). |
| `wind_speed_kt` | Float64 | Wind speed, knots. |
| `wind_gust_kt` | Float64 | Gust, knots; null when the station reported none. |
| `precip_1h_in` | Float64 | Precipitation since the previous routine report, inches; 0.0001 = trace. |
| `wx_codes` | String | Present-weather codes (-SN, RA BR). |
| `weather_kind` | String | Always observed. |
| `source` | String | Always metar_station (credit in venues.weather.ATTRIBUTION). |
| `source_kind` | String | Always observed_station. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | A naive, pytz or reversed time window, or a station that is not a US ICAO id. |
| `AssetFetchError` | IEM could not be reached, refused the request, or answered something that is not its CSV. |

**Example**

```python
from datetime import datetime, timezone
import polars as pl
from sportsdataverse.venues import weather_observed
df = weather_observed(
    "KBUF",
    datetime(2023, 1, 15, 15, tzinfo=timezone.utc),
    datetime(2023, 1, 15, 21, tzinfo=timezone.utc),
)

# Pick the report nearest kickoff

ko = datetime(2023, 1, 15, 18, tzinfo=timezone.utc)
df.sort((pl.col("valid_time") - ko).abs()).head(1)
```

### weather_observed_at_venue {#weather_observed_at_venue}

`weather_observed_at_venue(lat: 'float', lon: 'float', start: 'dt.datetime', end: 'dt.datetime', *, country_iso: 'str', max_station_km: 'float' = 50.0, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

The observed weather for a venue: US airport METARs at home, ERA5 at the venue abroad.

For a US venue (`country_iso` `US`, or the territories `PR`, `GU`, `MP`, `VI`), the METARs
(`weather_observed`) of the nearest US airport within `max_station_km` that reported in the window,
trying up to three; a station that reports from farther away than that is skipped. Every other venue, and a
US venue with no such airport, gets hourly ERA5 at the venue (`weather_reanalysis`). Non-US stations
are never fetched: their reports fall under WMO Resolution 40. Every row says which path made it: `source`
(`metar_station` / `era5_reanalysis`) and `source_kind` (`observed_station` / `reanalysis`), with
`distance_km` from the venue to the station or grid cell.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `lat` | `float` |  | Venue latitude in degrees (-90 to 90). |
| `lon` | `float` |  | Venue longitude in degrees (-180 to 180). |
| `start` | `datetime` |  | Window start, timezone-aware. |
| `end` | `datetime` |  | Window end (exclusive), timezone-aware, after `start`. |
| `country_iso` | `str` |  | The venue's ISO 3166 alpha-2 country, from the venue table (`US`, `GB`, `MX`). |
| `max_station_km` | `float` | `50.0` | Farthest US airport to use before falling back to ERA5. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

The `weather_reanalysis` columns (`station` and `elevation_m` filled for METAR rows; `wx_codes` too).

| col_name | type | description |
|---|---|---|
| `station` | String | IEM station id of the airport used; null on ERA5 rows. |
| `valid_time` | Datetime | Time of the observation, or the ERA5 hour, in UTC. |
| `lat` | Float64 | Latitude of the station or of the ERA5 grid cell, degrees. |
| `lon` | Float64 | Longitude of the station or of the ERA5 grid cell, degrees. |
| `elevation_m` | Float64 | Station elevation, meters; null on ERA5 rows. |
| `temp_c` | Float64 | Air temperature, deg C. |
| `dewpoint_c` | Float64 | Dew point, deg C. |
| `rel_humidity_pct` | Float64 | Relative humidity, percent. |
| `wind_dir_deg` | Float64 | Wind direction, degrees from north (0 when calm). |
| `wind_speed_kt` | Float64 | Wind speed, knots. |
| `wind_gust_kt` | Float64 | Gust, knots; null when a station reported none, filled even in light wind on ERA5 rows. |
| `precip_1h_in` | Float64 | Precipitation, inches: since the previous routine report at a station, the hour ending at valid_time on ERA5 rows. |
| `wx_codes` | String | Present-weather codes a station reported (-SN, RA BR); null on ERA5 rows. |
| `weather_kind` | String | Always observed. |
| `source` | String | Where the row came from: metar_station or era5_reanalysis; venues.weather.ATTRIBUTION holds the credit each one needs. |
| `source_kind` | String | Kind of source: observed_station or reanalysis. |
| `distance_km` | Float64 | Distance from the venue to the station or to the grid cell's center, km. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | A coordinate or window as in `weather_reanalysis`, or an empty country. |
| `AssetFetchError` | A source could not be reached or answered something unreadable. |

**Example**

```python
from datetime import datetime, timedelta, timezone
from sportsdataverse.venues import weather_observed_at_venue
ko = datetime(2023, 1, 15, 18, tzinfo=timezone.utc)
us = weather_observed_at_venue(42.7738, -78.7870, ko - timedelta(hours=1), ko + timedelta(hours=3),
                               country_iso="US")
ko = datetime(2023, 10, 8, 13, 30, tzinfo=timezone.utc)
gb = weather_observed_at_venue(51.6043, -0.0664, ko - timedelta(hours=1), ko + timedelta(hours=3),
                               country_iso="GB")
```

## NOAA NCEI GHCNh station list

### weather_stations_nearest {#weather_stations_nearest}

`weather_stations_nearest(lat: 'float', lon: 'float', *, n: 'int' = 3, max_distance_km: 'float | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

The airport weather stations nearest a point, nearest first, with the distance in km.

Stations come from NOAA NCEI's GHCNh station inventory (CC0), restricted to the stations with an
ICAO id and coordinates: those report METARs (`weather_observed`) and, in the US, carry NWS
MOS forecasts (`weather_forecast_as_issued`). The inventory carries no period of record, so
a station that was not reporting on a game's date can be returned; check the observations and
fall back to the next station. The list is downloaded once per process.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `lat` | `float` |  | Venue latitude in degrees (-90 to 90). |
| `lon` | `float` |  | Venue longitude in degrees (-180 to 180). |
| `n` | `int` | `3` | How many stations to return (at least 1). |
| `max_distance_km` | `float \| None` | `None` | Drop stations farther than this; `None` keeps all `n`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per station, nearest first. | col_name | type | description | |---|---|---| | ghcn_id | String | GHCNh station id, e.g. `USW00014733` | | icao | String | ICAO id, e.g. `KBUF`; for a US airport, the id the observed and forecast fetchers take (non-US rows are station metadata only) | | station_name | String | GHCNh station name | | state | String | two-letter code where GHCNh has one (a US state, or `EN` for England), else null | | country_iso | String | ISO 3166 alpha-2 country code; US airports are coded `US`, `PR`, `GU`, `MP` or `VI`; no other code is accepted by `weather_observed` (see the module notes on licenses) | | lat | Float64 | station latitude, degrees | | lon | Float64 | station longitude, degrees | | elevation_m | Float64 | station elevation, meters; null where GHCNh has none | | distance_km | Float64 | great-circle distance from (lat, lon), km |

| col_name | type | description |
|---|---|---|
| `ghcn_id` | String | GHCNh station id, e.g. USW00014733. |
| `icao` | String | ICAO id, e.g. KBUF; for a US airport, the id the observed and forecast fetchers take (non-US rows are station metadata only). |
| `station_name` | String | Station name as GHCNh spells it, usually the airport's, in capitals. |
| `state` | String | Two-letter code where GHCNh has one (a US state, or EN for England), else null. |
| `country_iso` | String | ISO 3166 alpha-2 country code; US airports are coded US, PR, GU, MP or VI; no other code is accepted by weather_observed (see the module notes on licenses). |
| `lat` | Float64 | Station latitude, degrees. |
| `lon` | Float64 | Station longitude, degrees. |
| `elevation_m` | Float64 | Station elevation, meters; null where GHCNh has none. |
| `distance_km` | Float64 | Great-circle distance from (lat, lon), km. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | A coordinate out of range, or `n` below 1. |
| `AssetFetchError` | The station list could not be fetched or read. |

**Example**

```python
from sportsdataverse.venues import weather_stations_nearest
df = weather_stations_nearest(42.7738, -78.7870)
print(df.select("icao", "station_name", "distance_km"))

# Only stations within 30 km

df = weather_stations_nearest(42.7738, -78.7870, n=5, max_distance_km=30)

# Next step, observations at the nearest one

from datetime import datetime, timezone
from sportsdataverse.venues import weather_observed
obs = weather_observed(df["icao"][0], datetime(2023, 1, 15, 15, tzinfo=timezone.utc),
                       datetime(2023, 1, 15, 21, tzinfo=timezone.utc))
```

## ERA5 reanalysis (Copernicus, via Google ARCO-ERA5)

### weather_reanalysis {#weather_reanalysis}

`weather_reanalysis(lat: 'float', lon: 'float', start: 'dt.datetime', end: 'dt.datetime', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Hourly ERA5 reanalysis at a point, for the whole UTC hours in `start` <= hour < `end`.

ERA5 (Copernicus Climate Change Service / ECMWF) at the nearest 0.25-degree grid cell (about 28 km
north to south), read from Google's ARCO-ERA5 copy with two ranged GETs per variable and hour
(12 per hour, at most 72 hours per call); no account. A reanalysis is a model's best estimate of
what happened, not a measurement: `source_kind = "reanalysis"`. Like any observed value it is
never a pregame feature. ERA5 runs from 1940; the final data trail real time by about three
months, the preliminary ERA5T by about a week (ERA5T values can still be revised), and an hour past
the store's end raises.

License: CC BY 4.0, commercial use allowed with the credit in `ATTRIBUTION["era5_reanalysis"]`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `lat` | `float` |  | Latitude in degrees (-90 to 90). |
| `lon` | `float` |  | Longitude in degrees (-180 to 180). |
| `start` | `datetime` |  | Window start, timezone-aware; a partial hour rounds up. |
| `end` | `datetime` |  | Window end (exclusive), timezone-aware, after `start`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per hour, the `weather_observed` columns plus `distance_km`. | col_name | type | description | |---|---|---| | station | String | always null | | valid_time | Datetime(us, UTC) | the hour | | lat | Float64 | grid cell latitude, degrees | | lon | Float64 | grid cell longitude, degrees | | elevation_m | Float64 | always null | | temp_c | Float64 | 2 m temperature, deg C | | dewpoint_c | Float64 | 2 m dew point, deg C | | rel_humidity_pct | Float64 | relative humidity from those two (Magnus formula), percent | | wind_dir_deg | Float64 | 10 m wind direction it blows from, degrees (0 when calm) | | wind_speed_kt | Float64 | 10 m wind speed, knots | | wind_gust_kt | Float64 | instantaneous 10 m gust, knots; filled even in light wind, unlike a METAR's | | precip_1h_in | Float64 | total precipitation in the hour ending at valid_time, inches | | wx_codes | String | always null | | weather_kind | String | always `observed` | | source | String | always `era5_reanalysis` (credit in `ATTRIBUTION`) | | source_kind | String | always `reanalysis` | | distance_km | Float64 | from (lat, lon) to the grid cell's center, km |

| col_name | type | description |
|---|---|---|
| `station` | String | Always null: ERA5 is a grid, not a station. |
| `valid_time` | Datetime | The hour the values are for, UTC. |
| `lat` | Float64 | Grid cell latitude, degrees. |
| `lon` | Float64 | Grid cell longitude, degrees. |
| `elevation_m` | Float64 | Always null: ERA5 is a grid, not a station. |
| `temp_c` | Float64 | 2 m temperature, deg C. |
| `dewpoint_c` | Float64 | 2 m dew point, deg C. |
| `rel_humidity_pct` | Float64 | Relative humidity from those two (Magnus formula), percent. |
| `wind_dir_deg` | Float64 | 10 m wind direction it blows from, degrees (0 when calm). |
| `wind_speed_kt` | Float64 | 10 m wind speed, knots. |
| `wind_gust_kt` | Float64 | Instantaneous 10 m gust, knots; filled even in light wind, unlike a METAR's. |
| `precip_1h_in` | Float64 | Total precipitation in the hour ending at valid_time, inches. |
| `wx_codes` | String | Always null: ERA5 is a grid, not a station. |
| `weather_kind` | String | Always observed. |
| `source` | String | Always era5_reanalysis (credit in venues.weather.ATTRIBUTION). |
| `source_kind` | String | Always reanalysis. |
| `distance_km` | Float64 | From (lat, lon) to the grid cell's center, km. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | A coordinate out of range, a naive, pytz or reversed window, or over 72 hours. |
| `AssetFetchError` | The store could not be reached, has no chunk for an hour, or holds a format this reader does not decode. |

**Example**

```python
from datetime import datetime, timezone
from sportsdataverse.venues import weather_reanalysis
df = weather_reanalysis(51.6043, -0.0664, datetime(2023, 10, 8, 13, tzinfo=timezone.utc),
                        datetime(2023, 10, 8, 15, tzinfo=timezone.utc))
```

## Analytics

### team_game_locations {#team_game_locations}

`team_game_locations(games: 'pl.DataFrame', venues: 'pl.DataFrame | None' = None, *, home_venues: 'pl.DataFrame | None' = None, rest_cap: 'int | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Site, distance and elevation against home, rest and travel, for each team in each game.

Rest and travel run over a team's games of a season in date order, every season type passed in: a
postseason game rests on the last regular-season one. Filter `games` first to leave the preseason
or an exhibition out. Canceled, postponed and forfeited games (`status_type_name`) are dropped.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `games` | `DataFrame` |  | An ESPN schedule, one row per game, with `game_id`, `season`, `game_date`, `home_id`, `away_id`, `neutral_site` and `venue_id` (as `load_nba_schedule`, `load_wnba_schedule`, `load_mbb_schedule` and `load_wbb_schedule` return). `season_type`, `date` (the UTC start), `home_venue_id`, `away_venue_id` and `status_type_name` are used when present. Pass whole seasons: a missing game changes the next one's rest and travel. |
| `venues` | `DataFrame \| None` | `None` | The venue table; `None` loads `~sportsdataverse.venues.load_espn_venues`. |
| `home_venues` | `DataFrame \| None` | `None` | Home venues to use instead of the ones worked out here: `team_id`, `season`, `venue_id`, one row per team and season. |
| `rest_cap` | `int \| None` | `None` | Cap `rest_days` here, and give a season opener the cap. `None` leaves the days as they are, and an opener null. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

Two rows per game, sorted by season, team and date. | col_name | type | description | |---|---|---| | game_id | Int64 | ESPN game id | | season | Int64 | Season, as the schedule numbers it | | season_type | Int64 | ESPN season type (2 regular season, 3 postseason) | | game_date | Date | Game date, as the schedule gives it | | start_utc | Datetime | Scheduled start in UTC; null when the schedule has no `date` | | team_id | Int64 | ESPN team id | | opponent_id | Int64 | ESPN team id of the opponent | | is_home | Boolean | Whether the team is listed as the home team | | neutral_site | Boolean | Whether ESPN calls the site neutral | | venue_id | Int64 | ESPN venue id where the game is played; null when no venue id is known | | venue_source | String | `schedule`, or `home_venue` when the schedule named no venue | | home_venue_id | Int64 | ESPN venue id of the team's home that season | | home_venue_source | String | `override`, `schedule` or `listed` (see the module docs) | | dist_from_home_km | Float64 | Great-circle distance from the team's home venue | | elev_diff_m | Float64 | Elevation of the game's venue minus the home venue's, in meters | | tz_shift_from_home | Float64 | Hours the clock moves from home to the game (east is positive) | | prev_game_id | Int64 | The team's previous game that season; null for its opener | | rest_days | Int64 | Days off since the previous game (0 on a back-to-back) | | b2b | Boolean | Whether the previous game was the day before (or the same day) | | travel_km | Float64 | Great-circle distance from the previous game's venue (an opener: from home) | | tz_shift | Float64 | Hours the clock moves from the previous game's venue (an opener: from home) |

| col_name | type | description |
|---|---|---|
| `game_id` | Int64 | ESPN game id, as the schedule gives it. |
| `season` | Int64 | Season, as the schedule numbers it. |
| `season_type` | Int64 | ESPN season type (2 regular season, 3 postseason). |
| `game_date` | Date | Game date, as the schedule gives it. |
| `start_utc` | Datetime | Scheduled start in UTC; null when the schedule has no date. |
| `team_id` | Int64 | ESPN team id of the team the row describes. |
| `opponent_id` | Int64 | ESPN team id of the opponent. |
| `is_home` | Boolean | Whether the team is listed as the home team. |
| `neutral_site` | Boolean | Whether ESPN calls the site neutral. |
| `venue_id` | Int64 | ESPN venue id where the game is played; null when no venue id is known. |
| `venue_source` | String | "schedule", or "home_venue" when the schedule named no venue. |
| `home_venue_id` | Int64 | ESPN venue id of the team's home that season. |
| `home_venue_source` | String | "override", "schedule" or "listed" (see the module docs). |
| `dist_from_home_km` | Float64 | Great-circle distance from the team's home venue. |
| `elev_diff_m` | Float64 | Elevation of the game's venue minus the home venue's, in meters. |
| `tz_shift_from_home` | Float64 | Hours the clock moves from home to the game (east is positive). |
| `prev_game_id` | Int64 | The team's previous game that season; null for its opener. |
| `rest_days` | Int64 | Days off since the previous game (0 on a back-to-back). |
| `b2b` | Boolean | Whether the previous game was the day before (or the same day). |
| `travel_km` | Float64 | Great-circle distance from the previous game's venue (an opener: from home). |
| `tz_shift` | Float64 | Hours the clock moves from the previous game's venue (an opener: from home). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `games` lacks a required column or repeats a game. |

**Example**

```python
import polars as pl

from sportsdataverse.nba import load_nba_schedule
from sportsdataverse.venues import team_game_locations

sites = team_game_locations(load_nba_schedule([2025]))
print(sites.shape)

# Teams a long way above home on short rest

sites.filter((pl.col("elev_diff_m") > 1000) & pl.col("b2b"))
```

# Game weather fixtures

Real rows for `tests/tools/test_build_game_weather.py`, captured 2026-12-23 (football) and 2026-12-25 (MLB and NHL).

| File | What it is |
|---|---|
| `plays.parquet` | `period` and `wallclock` of every play of fifteen games, from the `espn_cfb_pbp` and `espn_nfl_pbp` releases, with `league` and `season` added |
| `games.parquet` | the same fifteen games as `outdoor_games` returned them (`game_locations` and `venues` releases, nflverse's roofs), with `league` added |
| `nfl_schedule_2023.parquet` | nflverse's schedule row for `2023_08_KC_DEN`: `espn`, `temp`, `wind`, `roof` |
| `asos_denver_20231029.csv` | IEM `asos.py`, exactly the request `build` makes for that day: `KAPA`, `KBJC`, `KBKF`, `KLRY`, 2023-10-29 19:15Z to 2023-10-30 00:36Z |
| `slices.parquet` | what `slices` returned for CFB 2023 games 401520216, 401531409 and 401532447 |
| `reports.parquet` | the IEM reports of the airports near those three stadiums, 70 minutes either side of the three slices |
| `locations.parquet`, `venues.parquet` | the `game_locations` rows of 401551752 and 401520216, and the stadiums of these games and the four below from `load_espn_venues` (read again on 2026-12-23 after the `venues` release's roof fix: SoFi Stadium is indoor) |
| `locations_nfl.parquet`, `nfl_schedule_roofs.parquet` | the `game_locations` rows and nflverse's `game_id`, `espn`, `roof` of four NFL games: 401547403 (Atlanta, closed), 401547417 (Atlanta, open), 401547502 (Denver, outdoors) and 401873187 (Houston, January 2027, no roof yet) |
| `mlb_schedule_2023.json` | the MLB Stats API's answer to `mlb_games(2023)`, cut to ten games (thirteen listings) |
| `mlb_plays.parquet` | `inning`, `start_time` and `end_time` of every plate appearance of six games, from the `mlb_pbp` release, with `season` added |
| `locations_mlb.parquet` | the `game_locations` rows of all of those games |
| `nhl_reports.json` | the "Period Start" and "Period End" cells of four games' official play-by-play reports (`www.nhl.com/scores/htmlreports`) |
| `nhl_games.parquet` | `game_id` and `start_utc` of the same four, from `game_locations` |
| `locations_nhl.parquet`, `venues_nhl.parquet` | the `game_locations` and `load_espn_venues` rows of three 2025-26 games |

The station list is `../venues_weather/ghcnh_station_list_trimmed.csv`.

What each game is here for:

| Game | Season | ESPN's clocks |
|---|---|---|
| 400554421 | NFL 2014 | all 142 plays carry the day before, and are five hours off |
| 400554248 | NFL 2014 | four hours off, one play hours from the rest, two with no clock |
| 400757062 | CFB 2015 | New York time labelled UTC, on the night daylight time ended; two midnights |
| 400757024 | CFB 2015 | 12 plays more than three hours from the rest of their period |
| 400603903 | CFB 2015 | none of 161 plays has a clock |
| 400869512 | CFB 2016 | 13 midnights |
| 400869605 | CFB 2016 | kicked off 58 minutes late, and nothing says when the second half began or ended |
| 400869239 | CFB 2016 | kicked off 72 minutes late, and nothing says when the second half began |
| 400548191, 400548213 | CFB 2014 | right; games in Hawaii at 6 pm, which is midnight in New York |
| 400869090 | CFB 2016 | 188 of 202 plays are midnight, the others empty |
| 401532623 | CFB 2023 | 68 of 136 plays carry the day before, two midnights |
| 401520417 | CFB 2023 | one midnight, one empty |
| 401752740 | CFB 2025 | regulation ended 3 hours and 34 minutes in, and the one overtime play has no clock; Missouri at Auburn |
| 401547502 | NFL 2023 | right; Chiefs at Broncos, the game that read Missouri's weather (`LRY`) |

And the four CFB 2023 games without plays here:

| Game | What it shows |
|---|---|
| 401520216 | Winston-Salem's special report at 15:11 has the rain since 14:54, the hourly one at 15:54 has the hour's |
| 401531409 | Concord's 18:50 report has a steady wind of 50 knots with gusts to 20; its 21:59 report is nine minutes late |
| 401532447 | Miami University's airport reads 10 °C warmer than its three neighbours all evening |
| 401551752 | the LA Bowl at SoFi Stadium, under a roof |

MLB games:

| Game | What it shows |
|---|---|
| 264394 | 2010, the whole clock an hour late |
| 287487 | 2011, the first play alone logged an hour early |
| 287535 | 2011, 16 plays share one start before the game |
| 529641 | 2018, seven hours of rain before the first pitch |
| 718777, 718682 | 2023, right; the first is at Wrigley Field |
| 718776 | Tropicana Field, "Dome" |
| 718671, 718598 | Chase Field with the roof open and closed |
| 718603, 718622 | Rogers Centre with the roof open and closed |
| 717637 | London Stadium |
| 718203 | Nationals Park, suspended and finished on another day |
| 716404 | Citi Field, called early and then resumed |
| 716581 | Coors Field, listed twice: rained out, then played |

NHL games:

| Game | What it shows |
|---|---|
| 2013020610 | Ann Arbor 2014, overtime and a shootout |
| 2020020287 | Lake Tahoe 2021, stopped for eight hours after one period |
| 2023020573, 2025020641 | Seattle and Miami under an opened roof |
| 2025020873 | Tampa 2026, outdoors |
| 2025020014 | an ordinary indoor game |

Sources: SportsDataverse releases (CC BY 4.0), nflverse (CC BY 4.0), IEM ASOS archive (NWS / FAA public-domain reports;
IEM asks for attribution), the MLB Stats API and the NHL's game reports (facts only).

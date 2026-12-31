# game_locations fixtures

Real schedules and ESPN scoreboards for `tests/tools/test_build_game_locations.py`, downloaded 2026-12-22. No row is
dropped or changed; only the columns (or JSON keys) `tools/build_game_locations.py` reads are kept.

| File | Source | Rows |
|---|---|---|
| `nba_schedule_2020.parquet` | `sportsdataverse-data` `espn_nba_schedules` | 1,157 games: the bubble, two All-Star games, 6 games in another club's building |
| `nba_schedule_2021.parquet` | `espn_nba_schedules` | 1,204 games; one Toronto home game is listed in Toronto, the others in Tampa |
| `wnba_schedule_2003.parquet` | `espn_wnba_schedules` | 256 games, 3 with a venue id |
| `wnba_schedule_2004.parquet` | `espn_wnba_schedules` | the next season, which names most venues |
| `cfb_schedule_2022.parquet` | `cfb_schedules` | 3,713 games of every division |
| `nhl_schedule_{2012,2016,2020}.parquet` | `nhl_schedules` | 1,316, 1,321 and 1,200 games |
| `mlb_schedule_2019.parquet` | `mlb_schedules` | 3,010 rows, spring training and postponements included |
| `nhl_scoreboard_{2012,2016,2020}.json.gz` | `site.web.api.espn.com/apis/site/v2/sports/hockey/nhl/scoreboard?dates=YYYYMM&limit=1000`, one request per month, events joined | 1,425, 1,431 and 1,513 events |
| `nfl_scoreboard_2020.json.gz` | the same endpoint for `football/nfl` | every event of September 2020 to February 2021 |
| `nfl_scoreboard_{2006,2007,2008}.json.gz` | the same, downloaded 2026-12-25 | every event of September to February; ESPN names the site of 1 Colts home game before 2008 |
| `pwhl_schedule_feed.json.gz` | HockeyTech `modulekit/schedule` for PWHL season ids 1, 3, 5, 6, 8, 9 and 11, downloaded 2026-12-25, under season and season type | 500 games: 2023-24 to 2026-27, playoffs included |
| `pwhl_seasons_feed.json.gz` | HockeyTech `modulekit/seasons`, the same day: the seasons, whole | 11 seasons |

`misplaced_home_games.parquet` (downloaded 2026-12-23) is a selection of 1,286 games: the home games of the 39 teams in
`WRONG_ARENAS`, in the seasons that table names, those of Saint Peter's (2003 to 2005; its stadium turned out to be the
right one, in the wrong state), and the college games in `PLAYED_AT`. They come from `cfb_schedules`,
`espn_mens_college_basketball_schedules` and `espn_womens_college_basketball_schedules`; `league` was added, and ids are
whole numbers.

`unplaced_college_games.parquet` (downloaded 2026-12-31) holds the 568 games of `tools/data/game_sites.csv` as
`espn_mens_college_basketball_schedules` and `espn_womens_college_basketball_schedules` publish them, all without a
venue id, in the same columns.

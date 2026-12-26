# venues_locations fixtures

Real release assets of `sportsdataverse/sportsdataverse-data`, downloaded 2026-12-22. Rows are untouched;
the schedules keep only the 12 columns `team_game_locations` reads. `nfl_stadium_id` was joined to the
venues on 2026-12-25, from the sdv-reference-data build that adds it.

| File | Source asset | Rows |
|---|---|---|
| `espn_venues.parquet` | `venues/espn_venues.parquet` (every column) | 905 venues |
| `nba_schedule_2025.parquet` | `espn_nba_schedules/nba_schedule_2025.parquet` | 1,329 games, 5 postponed |
| `mbb_schedule_2010.parquet` | `espn_mens_college_basketball_schedules/mbb_schedule_2010.parquet` | 5,761 games, 605 without a venue id (132 at a neutral site) |
| `wbb_schedule_2005.parquet` | `espn_womens_college_basketball_schedules/wbb_schedule_2005.parquet` | 4,856 games, 48 with a venue id |

The oracle for the NBA season's rest and travel is `sportsdataverse.nba.nba_rest_travel`, run on the
stats.nba.com schedule in `tests/fixtures/bb_pro_season`: another provider's schedule, and arena
coordinates collected separately.

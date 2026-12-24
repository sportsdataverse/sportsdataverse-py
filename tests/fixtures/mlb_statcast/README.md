<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [MLB Statcast (Baseball Savant) fixtures](#mlb-statcast-baseball-savant-fixtures)
  - [Live parser captures (2026-12-23)](#live-parser-captures-2026-12-23)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# MLB Statcast (Baseball Savant) fixtures

| File | Source | Notes |
|---|---|---|
| `search_2024-06-15_head.csv` | `GET https://baseballsavant.mlb.com/statcast_search/csv?all=true&type=details&player_type=batter&game_date_gt=2024-06-15&game_date_lt=2024-06-15` (the request `mlb_statcast_search("2024-06-15", "2024-06-15")` sends), captured 2026-09-17 | The header plus the first 46 data rows of the real 4,145-row response, byte-for-byte (UTF-8 BOM and Savant's quoting kept). Real 119-column header. Rows span 7 games and include empty-base pitches (blank `on_1b`/`on_2b`/`on_3b`) and a bases-loaded pitch (game 745329, AB 44), so the runner-id columns carry both blanks and ids. Guards the MLBAM id columns parsing as `Int64`, not `Float64`. |
| `search_minors_2024-06-01_head.csv` | `GET https://baseballsavant.mlb.com/statcast-search-minors/csv?all=true&type=details&player_type=batter&game_date_gt=2024-06-01&game_date_lt=2024-06-01&minors=true&wbc=false` (the request `mlb_statcast_search_minors("2024-06-01", "2024-06-01")` sends), captured 2026-09-17 | Header plus the first 5 data rows of the real 6,310-row response, byte-for-byte. MiLB affiliates (ROC/STP, NOR/GWN); without `minors=true` the same route returned 4,398 rows of MLB games. |
| `search_wbc_2023-03-11_head.csv` | `GET https://baseballsavant.mlb.com/statcast-search-world-baseball-classic/csv?all=true&type=details&player_type=batter&game_date_gt=2023-03-11&game_date_lt=2023-03-11&minors=false&wbc=true` (the request `mlb_statcast_search_wbc("2023-03-11", "2023-03-11")` sends), captured 2026-09-17 | Header plus the first 5 data rows of the real 2,288-row response, byte-for-byte. WBC pool play (JPN vs CZE, `game_type` F); without `wbc=true` the same route returned 3,198 rows of MLB spring training (`game_type` S). |
| `search_game_types_2025.parquet` | baseballr-data `mlb/statcast_raw/2025/2025-03.parquet`, `2025-07.parquet` and `2025-10.parquet` (the producer's committed whole-season `mlb_statcast_search` pull), read 2026-11-30 | Every row of 12 real 2025 games, one game type at a time, the lowest `game_pk`s of each: 2 spring training (`S`, 778693 778694), 2 exhibition (`E`, 787927 787928), 3 regular season (`R`, 778496 778499 778500, Opening Day), the All-Star Game (`A`, 778566), and one each of the wild-card round (`F`, 813059), division series (`D`, 813041), LCS (`L`, 813031) and World Series (`W`, 813022). 3,609 pitches; 57 of the 119 columns (the ones the model builders read). Values are unchanged. Guards `filter_season_type` and every builder's `season_type` (`tests/mlb/test_mlb_season_type.py`): 234 regular-season and 295 postseason PA-ending rows. |
| `player_page.html` | `GET https://baseballsavant.mlb.com/savant-player/592450` (the request `mlb_statcast_player(592450)` sends), committed 2026-06-17 with #108 (`7c26017054`) | A real Savant player page (Aaron Judge): `var serverVals = {"playerId": "592450", ...}` with the `statcast` table trimmed to 2 rows; `parse_mlb_statcast_player` gives a (2, 266) frame, the 266-column returns table (B-GB-29). Served as an HTTP 200 `text/html` body in `test_player_page_served_as_html_200_reaches_the_parser` (B-L81). |

Regenerate by re-running each request and keeping the first 47 (search) / 6 (minors, WBC) lines; do not hand-edit.
`search_game_types_2025.parquet` is rebuilt by selecting those `game_pk`s from the three monthly files and keeping the 57 columns the fixture holds (zstd level 19).
The other files in this directory predate this README and are not documented here.

## Live parser captures (2026-12-23)

One real response per endpoint, saved on 2026-12-23 (UTC) from the call in the table with `return_parsed=False`.
Each file is the header and the first rows of the real CSV, unchanged (the shortest cut that still parses to the same columns and types).
Each parses to the same columns and types as the full response. Do not hand-edit.

| File | Call |
|---|---|
| `leaderboard_active_spin.csv` | `mlb_statcast_leaderboard_active_spin()` |
| `leaderboard_arm_angles.csv` | `mlb_statcast_leaderboard_arm_angles()` |
| `leaderboard_arm_strength.csv` | `mlb_statcast_leaderboard_arm_strength()` |
| `leaderboard_baserunning.csv` | `mlb_statcast_leaderboard_baserunning()` |
| `leaderboard_baserunning_run_value.csv` | `mlb_statcast_leaderboard_baserunning_run_value()` |
| `leaderboard_basestealing_run_value.csv` | `mlb_statcast_leaderboard_basestealing_run_value()` |
| `leaderboard_bat_tracking.csv` | `mlb_statcast_leaderboard_bat_tracking()` |
| `leaderboard_batted_ball.csv` | `mlb_statcast_leaderboard_batted_ball()` |
| `leaderboard_catch_probability.csv` | `mlb_statcast_leaderboard_catch_probability()` |
| `leaderboard_catcher_blocking.csv` | `mlb_statcast_leaderboard_catcher_blocking()` |
| `leaderboard_catcher_framing.csv` | `mlb_statcast_leaderboard_catcher_framing()` |
| `leaderboard_catcher_throwing.csv` | `mlb_statcast_leaderboard_catcher_throwing()` |
| `leaderboard_custom.csv` | `mlb_statcast_leaderboard_custom()` |
| `leaderboard_exit_velocity_barrels.csv` | `mlb_statcast_leaderboard_exit_velocity_barrels()` |
| `leaderboard_expected_stats.csv` | `mlb_statcast_leaderboard_expected_stats()` |
| `leaderboard_fielding_run_value.html` | `mlb_statcast_leaderboard_fielding_run_value()` |
| `leaderboard_home_runs.csv` | `mlb_statcast_leaderboard_home_runs()` |
| `leaderboard_outfield_directional_oaa.csv` | `mlb_statcast_leaderboard_outfield_directional_oaa()` |
| `leaderboard_outfield_jump.csv` | `mlb_statcast_leaderboard_outfield_jump()` |
| `leaderboard_outs_above_average.csv` | `mlb_statcast_leaderboard_outs_above_average()` |
| `leaderboard_park_factors.html` | `mlb_statcast_leaderboard_park_factors()` |
| `leaderboard_percentile_rankings.csv` | `mlb_statcast_leaderboard_percentile_rankings()` |
| `leaderboard_pitch_arsenal_stats.csv` | `mlb_statcast_leaderboard_pitch_arsenal_stats()` |
| `leaderboard_pitch_arsenals.csv` | `mlb_statcast_leaderboard_pitch_arsenals()` |
| `leaderboard_pitch_movement.csv` | `mlb_statcast_leaderboard_pitch_movement()` |
| `leaderboard_pitch_tempo.csv` | `mlb_statcast_leaderboard_pitch_tempo()` |
| `leaderboard_pitcher_running_game.csv` | `mlb_statcast_leaderboard_pitcher_running_game()` |
| `leaderboard_poptime.csv` | `mlb_statcast_leaderboard_poptime()` |
| `leaderboard_running_splits.csv` | `mlb_statcast_leaderboard_running_splits()` |
| `leaderboard_spin_direction.csv` | `mlb_statcast_leaderboard_spin_direction()` |
| `leaderboard_sprint_speed.csv` | `mlb_statcast_leaderboard_sprint_speed()` |
| `leaderboard_swing_path.csv` | `mlb_statcast_leaderboard_swing_path()` |
| `leaderboard_swing_take.csv` | `mlb_statcast_leaderboard_swing_take()` |
| `leaderboard_swing_timing.csv` | `mlb_statcast_leaderboard_swing_timing()` |
| `leaderboard_timer_infractions.csv` | `mlb_statcast_leaderboard_timer_infractions()` |
| `leaderboard_year_to_year.csv` | `mlb_statcast_leaderboard_year_to_year()` |

The two `.html` files keep only the page's `<script>` block, with the first rows of its real `const data` array.

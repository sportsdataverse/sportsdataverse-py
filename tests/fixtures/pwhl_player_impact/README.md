<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [PWHL player-impact and routing slices](#pwhl-player-impact-and-routing-slices)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# PWHL player-impact and routing slices

Real published PWHL data, trimmed to five 2025 games (`game_id` 105-109; 106 and 107 went to a
five-minute overtime). Used by `tests/pwhl/test_pwhl_player_impact_real.py` (the four impact
functions on HockeyTech pbp + shifts, C-NF-5) and the `routing` tests in
`tests/pwhl/test_pwhl_prediction_model_shims.py` (supp-001), both from task 2.13.

Source: the `fastRhockey-pwhl-data` checkout (sportsdataverse/fastRhockey-pwhl-data, commit
`66c07d74c8`, 2026-10-12; the pbp and shifts parquet last changed in `3d23726422`, 2026-10-08).
Those files are what the `pwhl_pbp`, `pwhl_shifts`, `pwhl_schedules`, `pwhl_game_info` and
`pwhl_skater_boxscores` sportsdataverse-data releases (read by the `load_pwhl_*` loaders) publish.
Sliced on 2026-10-12 with `polars.read_parquet(...).filter(pl.col("game_id").is_in([105, 106, 107, 108, 109]))`;
every column and value is as published.

`play_by_play_2025_slice.parquet` was read again on 2026-12-24 with `load_pwhl_pbp([2025])` and the same filter,
after the 2026-12-23 republish filled the second player. Against the 2026-10-12 slice it has 545 more
`player_two_id` values (the visiting faceoff taker, the shot blocker and the player hit), 10 shootout attempts with their shooter
and goalie, three `goalie_out_*` columns, and five id columns as integers. No other value differs.

| File | Source file | Rows | Notes |
|---|---|---|---|
| `play_by_play_2025_slice.parquet` | `pwhl/pbp/parquet/play_by_play_2025.parquet` | 932 | all 107 columns; refreshed 2026-12-24 (below) |
| `shifts_2025_slice.parquet` | `pwhl/shifts/parquet/shifts_2025.parquet` | 3792 | all 14 columns |
| `pwhl_schedule_2025_slice.parquet` | `pwhl/schedules/parquet/pwhl_schedule_2025.parquet` | 5 | `game_json_url` dropped (an R `glue` extension column) |
| `game_info_2025_slice.parquet` | `pwhl/game_info/parquet/game_info_2025.parquet` | 5 | all 24 columns |
| `skater_box_2025_slice.parquet` | `pwhl/skater_box/parquet/skater_box_2025.parquet` | 189 | all 22 columns |
| `goalie_box_2025_slice.parquet` | `load_pwhl_goalie_boxscores([2025])` | 24 | games 105-109 and 161, player names dropped; read 2026-12-24 |
| `team_box_2025_slice.parquet` | `load_pwhl_team_boxscores([2025])` | 12 | games 105-109 and 161; read 2026-12-24 |
| `penalty_shot_pbp.parquet` | `load_pwhl_pbp([2025])` | 186 | game 161, which has a penalty shot (event `penaltyshot`, 16:56 of the first) and overtime; all 107 columns, read 2026-12-24 |
| `penalty_shot_shifts.parquet` | `load_pwhl_shifts([2025])` | 900 | game 161; all 14 columns, read 2026-12-24 |
| `goalie_changes.parquet` | `load_pwhl_pbp([2025])` | 21 | the `goalie_change` rows of games 137, 158 and 160, where a goalie was replaced; the 29 columns they fill, read 2026-12-24 |
| `arena_shots.parquet` | `load_pwhl_pbp([2025, 2026])` | 13,109 | every `shot` row of both seasons (235 games); the 34 columns the arena correction needs, read 2026-12-24 |
| `incoming_goalie_first_pbp.parquet` | `load_pwhl_pbp([2024])` | 181 | game 61, where a goalie swap (5:29 of the third) lists the goalie coming in before the one going out; all 107 columns, read 2026-12-26 |
| `late_pull_pbp.parquet` | `load_pwhl_pbp([2026])` | 159 | game 329, with a shot at an empty net while a penalty is served; all 107 columns, read 2026-12-24 |
| `late_pull_shifts.parquet` | `load_pwhl_shifts([2026])` | 787 | game 329; all 14 columns, read 2026-12-24 |

Facts the tests rely on, measured on these slices: shift `start_s` / `end_s` are seconds left on
the period clock; the adapted pbp and shift chart both end at 3600 / 3900 / 3900 / 3600 / 3600 game seconds;
faceoff rows name the home taker in `player_id` and the visiting one in `player_two_id`, with `home_win`; every goal row follows the
scoring `shot` row (`goal == True`). 296 on-net shots (25 goals), enough for `pwhl_shot_xg` to fit
its coordinate logistic (under 200 it falls back to a constant rate): sum(xg) = 25.000 without the second fit by
strength. 122 of the 296 shots are typed `Default` by the feed (28.6% over all of 2025)
and keep a null `secondary_type`. The feed's own strength (from the shift chart) has a power play at 3 of the slice's
8 power-play goals; the one replayed from the penalties has it at all 8.

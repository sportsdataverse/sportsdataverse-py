<!-- START doctoc generated TOC please keep comment here to allow auto update -->
<!-- DON'T EDIT THIS SECTION, INSTEAD RE-RUN doctoc TO UPDATE -->
**Table of Contents**  *generated with [DocToc](https://github.com/thlorenz/doctoc)*

- [Football game excitement fixtures](#football-game-excitement-fixtures)

<!-- END doctoc generated TOC please keep comment here to allow auto update -->

# Football game excitement fixtures

Real released plays, projected to the columns `cfb_game_excitement` / `nfl_game_excitement` read plus
`wp_before` and `pos_team_id` (the inputs of Game on Paper's own `calculateGEI`, which the tests restate),
sorted by `game_id`, `game_play_number`. Cut 2026-12-12 from the `sportsdataverse-data` release assets.
Used by `tests/common/test_football_game_excitement.py`.

| File | Source | Games | Why |
|---|---|---|---|
| `espn_cfb_pbp_gei_games.parquet` | `espn_cfb_pbp/play_by_play_2025.parquet` (asset updated 2026-12-03T13:05:00Z) | 401760426 (23-17, double overtime), 401756877 (67-7) | 2025's highest college GEI (8.60) and its lowest (0.04) |
| `espn_nfl_pbp_gei_games.parquet` | `espn_nfl_pbp/play_by_play_2025.parquet` (asset updated 2026-12-12T06:35:10Z) | 401772834 (40-37, overtime), 401772921 (GB 40, DAL 40, week 4), 401772808 (10-42) | 2025's highest NFL GEI (8.73), the season's tie (the last play goes to 0.5, no winner) and its lowest GEI (0.57) |

The highs and lows are from the whole 2025 seasons (956 college and 285 NFL games), where the function matched
`calculateGEI` restated from `wp_before` and `pos_team` on every game to within 1e-6 (`home_wp_before` is
float32-derived).

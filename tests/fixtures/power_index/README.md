# ESPN power index gate fixtures

Real published rows, cut on 2026-12-22. Nothing here is synthetic.

| File | Rows | Source |
|---|---|---|
| `nba_team_power_index.parquet` | 90 (30 teams, 2018 to 2020) | `espn_nba_team_power_index` release |
| `wnba_team_power_index.parquet` | 12 (2024) | `espn_wnba_team_power_index` release |
| `nfl_team_power_index.parquet` | 64 (32 teams, 2022 and 2023) | `espn_nfl_team_power_index` release |
| `nba_results.parquet` | 3,525 regular-season games, 2018 to 2020 | `load_nba_schedule` |
| `nba_team_box.parquet` | 7,048 team rows (one game, 2017-12-31, has no box score) | `load_nba_team_boxscore` |

Only the columns the gates read are kept. The WNBA and NFL gates use the game data already in
`../nba_prediction/` and `../nfl_prediction/`.

`last_updated` is ESPN's own compute time: October 2020 for the NBA rows, 2022-12-22 for NFL 2022
and 2024-02-26 for NFL 2023.

What the gates can and cannot see, checked by breaking the ratings on purpose:

- Stopping the opponent adjustment after one pass fails all four NBA and WNBA gates.
- Flipping the sign of home advantage fails the 2020 NBA gate.
- Dropping home advantage passes: schedules are close to balanced, so it barely moves a season rating.

Tests: `tests/nba/test_nba_power_index_gate.py`, `tests/nfl/test_nfl_ratings_oracle.py`.

The men's college gate (`tests/mbb/test_mbb_prediction_backtest.py`) uses the committed
`../mbb_prediction/espn_bpi_2024.parquet`, whose BPI values equal the `espn_mbb_team_power_index`
release row for row. Its opponent-adjusted correlation is 0.988 against 0.836 unadjusted.

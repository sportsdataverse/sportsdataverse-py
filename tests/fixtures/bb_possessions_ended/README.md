# Possessions a player ends: one team's season per league

Real captures for `tests/nba/test_nba_player_possessions_ended.py`, downloaded from the
sportsdataverse-data releases on 2026-12-24 and cut to every game of one team (San Antonio
2025-26, Las Vegas 2026), both teams' rows. Columns are only dropped, values are not edited (zstd
level 19).

| File | Rows | Release asset | Kept |
|---|---:|---|---|
| `nba_pbp_2026_team.parquet` | 54,456 | `nba_stats_pbp`, 2025-26 | `game_id, order_index, person_id, is_steal, is_block, is_rebound, is_offensive_rebound` |
| `nba_possessions_2026_team.parquet` | 21,116 | `nba_stats_possessions`, 2025-26 | `season, game_id, count_as_possession, def_player_1..5` |
| `nba_schedule_2026_team.parquet` | 106 | `nba_stats_schedules`, 2025-26 | `game_id, season_type`: 82 regular season, 23 playoffs, 1 NBA Cup final |
| `nba_hustle_player_2026_team.parquet` | 20 | `nba_stats_hustle`, player season totals, 2025-26 regular season | The team's players: `season, player_id, player_name, team_abbreviation, charges_drawn` |
| `nba_player_boxscores_2026_team.parquet` | 2,906 | `nba_stats_player_boxscores`, 2025-26 | The oracle: `game_id, team_id, person_id, name_i, steals, blocks` |
| `wnba_pbp_2026_team.parquet` | 20,655 | `wnba_stats_pbp`, 2026 | As the NBA file |
| `wnba_possessions_2026_team.parquet` | 7,979 | `wnba_stats_possessions`, 2026 | As the NBA file |
| `wnba_schedule_2026_team.parquet` | 50 | `wnba_stats_schedules`, 2026 | 44 regular season, 6 playoffs |
| `wnba_player_boxscores_2026_team.parquet` | 1,136 | `wnba_stats_player_boxscores`, 2026 | As the NBA file |

An opponent's totals cover only its games against the team, so only the team's own players are
season totals here: Victor Wembanyama 66 steals, 197 blocks (123 recovered) and 3 charges drawn on
3,911 defensive possessions; A'ja Wilson 58 steals and 79 blocks (43 recovered).

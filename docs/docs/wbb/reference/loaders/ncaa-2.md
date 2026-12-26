---
title: "WBB dataset loaders — NCAA (stats.ncaa.org): wbb–tournament"
sidebar_label: "NCAA (stats.ncaa.org): wbb–tournament"
sidebar_position: 3
description: "WBB dataset loaders — NCAA (stats.ncaa.org): wbb–tournament — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# WBB dataset loaders — NCAA (stats.ncaa.org): wbb–tournament

## load_ncaa_wbb_shots

Release: [ncaa_wbb_shots](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_wbb_shots) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_wbb_shots/ncaa_wbb_shots_{season}.parquet`
### Returns {#load_ncaa_wbb_shots-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season as its 4-digit ending year (integer; 2026 = 2025-26). A 'YYYY-YY' string is not accepted. |
| `team_id` | String | Unique team identifier. |
| `shooter_id` | String | Unique identifier for shooter. |
| `shot_x` | Float64 | Court x-coordinate of the attempt in feet, decoded from the stats.ncaa.org shot-chart map. |
| `shot_y` | Float64 | Court y-coordinate of the attempt in feet, decoded from the stats.ncaa.org shot-chart map. |
| `dist_ft` | Float64 | Shot distance from the basket in feet. |
| `shot_zone` | String | Labeled zone of the attempt (rim, mid-range, or three-point). |
| `shot_type` | String | Shot type label (e.g. 'Jump Shot', 'Layup'). |
| `made` | Boolean | Whether the shot was made. |
| `point_value` | Int64 | Point value of the attempt (2 or 3). |
| `period` | Null | Period of the game (1-4 quarters; 5+ for OT). |
| `sec_left` | Null | Seconds remaining in the period when the shot was taken (all-null in current captures). |
| `source` | String | Provider tag naming where the shot record came from (e.g., "ncaa" for stats.ncaa.org shot charts). |
| `contest_id` | String | stats.ncaa.org contest (game) identifier the shot belongs to, stored as a numeric string (e.g., "3728200"). |
| `ncaa_team_id` | String | stats.ncaa.org team identifier of the shooting team. |
| `espn_team_id` | Int32 | ESPN team id (canonical key). |
| `shooter_player_id` | String | stats.ncaa.org player identifier of the shooter. |
| `shooter_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the shooter. |
| `espn_game_id` | Int32 | ESPN game id (NA for bart-only rows). |

```python
load_ncaa_wbb_shots(seasons=2024)
```

## load_ncaa_wbb_rapm_within_team

Release: [ncaa_wbb_rapm_within_team](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_wbb_rapm_within_team) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_wbb_rapm_within_team/ncaa_wbb_rapm_within_team_{season}.parquet`
### Returns {#load_ncaa_wbb_rapm_within_team-returns}

| col_name | type | description |
|---|---|---|
| `team` | String | Team-side label or team identifier. |
| `player_code` | String | Short unique-within-team player code generated from the player's name (hoop-explorer convention). |
| `rapm_off` | Float64 | Ridge-regressed offensive RAPM per 100 possessions, estimated relative to the player's own teammates. |
| `rapm_def` | Float64 | Ridge-regressed defensive RAPM per 100 possessions relative to teammates; positive means good defense. |
| `team_off_poss` | Float64 | Team offensive possessions underlying the within-team fit. |
| `num_players` | Int64 | Number of players in the team's RAPM design matrix. |
| `rapm_net` | Float64 | Net RAPM — the sum of the offensive and defensive components, per 100 possessions. |
| `season` | Int32 | Season as its 4-digit ending year (integer; 2026 = 2025-26). A 'YYYY-YY' string is not accepted. |
| `player_id` | String | Unique player identifier. |
| `team_id` | String | Unique team identifier. |
| `person_id` | String | Unique player identifier (V3 endpoints). |

```python
load_ncaa_wbb_rapm_within_team(seasons=2024)
```

## load_wbb_ncaa_tournament_games

Release: [ncaa_tournament_games](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_tournament_games) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_tournament_games/wbb_ncaa_tournament_games.parquet`

:::caution[Coverage]
One season-less file: one row per NCAA tournament game from the first full round on, with teams, seeds, scores and the place in the bracket. The First Four and earlier play-in games are left out. 1982 to 2026; 2020 was not played. The field grew from 32 teams (1982) to 40 (1986), 48 (1989) and 64 (1994), so earlier seasons hold fewer games: 31, 39 and 47 against 63. The 1983 opening round is left out too.
:::

### Returns {#load_wbb_ncaa_tournament_games-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season of the tournament (Int64), keyed by its END year (2026 for the 2025-26 season). |
| `teams_left` | Int64 | Teams left when the game was played, which names the round (Int64): 64 first round, 32 second round, 16 regional semifinal, 8 regional final, 4 national semifinal, 2 championship. |
| `winner_id` | Int64 | ESPN team id of the winner (Int64). |
| `winner` | String | School name of the team that won the game, such as St. John's. |
| `winner_seed` | Int64 | Winner's seed in its region, 1 to 16 (Int64). |
| `loser_id` | Int64 | ESPN team id of the loser (Int64). |
| `loser` | String | School name of the team that lost the game, such as Penn State. |
| `loser_seed` | Int64 | Loser's seed in its region, 1 to 16 (Int64). |
| `winner_score` | Int64 | Points the winner scored (Int64). |
| `loser_score` | Int64 | Points the loser scored (Int64). |
| `source` | String | Where the game came from: "ncaa" (1982-2005), "wiki" (Wikipedia, 2006-2023) or "espn" (2024 on). |
| `region` | String | Name of the region that year; in some years regions carried the name of their host city. Null in the national semifinals and the championship. |
| `region_order` | Int64 | Order of the region on the bracket, 1 to 4 (Int64): the winners of 1 and 2 meet in a national semifinal, as do those of 3 and 4. Null in the national semifinals and the championship. |
| `bracket_slot` | Int64 | Place of the game within its round, counted down the bracket from 1 (Int64). The winner of slot n plays next in slot ceil(n / 2), so the column rebuilds the bracket. |
| `overtimes` | Int64 | Overtime periods played (Int64); 0 for a game that ended in regulation. |
| `no_contest` | Boolean | True for a game that was not played and advanced the winner; false on every row so far (Boolean). |
| `game_id` | Int64 | ESPN game id (Int64), from 2003 on; null in earlier seasons. |

```python
load_wbb_ncaa_tournament_games()
```

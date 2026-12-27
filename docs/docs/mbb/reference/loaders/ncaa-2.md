---
title: "MBB dataset loaders — NCAA (stats.ncaa.org): mbb–tournament"
sidebar_label: "NCAA (stats.ncaa.org): mbb–tournament"
sidebar_position: 3
description: "MBB dataset loaders — NCAA (stats.ncaa.org): mbb–tournament — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# MBB dataset loaders — NCAA (stats.ncaa.org): mbb–tournament

## load_ncaa_mbb_matchup_stints

Release: [ncaa_mbb_matchup_stints](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_mbb_matchup_stints) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_mbb_matchup_stints/ncaa_mbb_matchup_stints_{season}.parquet`
### Returns {#load_ncaa_mbb_matchup_stints-returns}

| col_name | type | description |
|---|---|---|
| `contest_id` | String | Identifier of the game (contest) the stint belongs to, stored as a numeric string (e.g., "3727922"). |
| `season` | Int64 | Season year. |
| `game_date` | String | Game date (YYYY-MM-DD). |
| `home` | String | Home. |
| `away` | String | Away record. |
| `game_stint_num` | Int64 | Sequential stint number within the game, incremented at every substitution by either team. |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `start_seconds` | Int64 | Elapsed game seconds at which the stint began. |
| `end_seconds` | Int64 | Elapsed game seconds at which the stint ended. |
| `duration_seconds` | Int64 | Duration of the lineup stint in seconds. |
| `matchup_key` | String | Combined home-plus-away lineup key identifying the ten-player matchup on the floor. |
| `home_lineup_key` | String | Sorted player-code key for the home five on the floor. |
| `away_lineup_key` | String | Sorted player-code key for the away five on the floor. |
| `home_lineup` | String | Delimited names of the home five on the floor during the stint. |
| `away_lineup` | String | Delimited names of the away five on the floor during the stint. |
| `end_home_score` | Int64 | Home team score when the stint ended. |
| `end_away_score` | Int64 | Away team score when the stint ended. |
| `n_events` | Int64 | Number of play-by-play events falling within the stint. |
| `n_possessions` | Int64 | Number of possessions falling within the stint. |
| `start_home_score` | Int64 | Home team score when the stint began. |
| `start_away_score` | Int64 | Away team score when the stint began. |
| `home_pts` | Int64 | Points scored by the home team during the stint. |
| `away_pts` | Int64 | Points scored by the away team during the stint. |
| `home_1` | String | Name of the home team's on-floor player in lineup slot 1 for the stint. |
| `home_2` | String | Name of the home team's on-floor player in lineup slot 2 for the stint. |
| `home_3` | String | Name of the home team's on-floor player in lineup slot 3 for the stint. |
| `home_4` | String | Name of the home team's on-floor player in lineup slot 4 for the stint. |
| `home_5` | String | Name of the home team's on-floor player in lineup slot 5 for the stint. |
| `away_1` | String | Name of the away team's on-floor player in lineup slot 1 for the stint. |
| `away_2` | String | Name of the away team's on-floor player in lineup slot 2 for the stint. |
| `away_3` | String | Name of the away team's on-floor player in lineup slot 3 for the stint. |
| `away_4` | String | Name of the away team's on-floor player in lineup slot 4 for the stint. |
| `away_5` | String | Name of the away team's on-floor player in lineup slot 5 for the stint. |

```python
load_ncaa_mbb_matchup_stints(seasons=2024)
```

## load_ncaa_mbb_metric_curves

Release: [ncaa_mbb_metric_curves](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_mbb_metric_curves) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_mbb_metric_curves/metric_curves_{season}.parquet`

:::caution[Coverage]
Field-goal percentage by shot distance in men's college basketball: one row per (league, team or player; distance bucket), built by sportsdataverse.analytics.metric_curves.metric_curves from the stats.ncaa.org shot charts (load_ncaa_mbb_shots). A team row's entity_id and a player row's team_id are ESPN team ids. A player row's entity_id is the stats.ncaa.org player id, which is new every season: ncaa_player_id in load_mbb_player_crosswalk maps it to ESPN. All ids are cast to Int64. Season is the ending year, so 2026 is 2025-26.
:::

### Returns {#load_ncaa_mbb_metric_curves-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season of the shot charts, as the year it ends in (2026 = 2025-26). |
| `entity_type` | String | Which aggregate the row is: "league", "team" or "player". |
| `entity_id` | Int64 | ESPN team id on a team row, the stats.ncaa.org player id on a player row (a new one every season), both Int64; null on the league row. |
| `entity_name` | String | NCAA team name on a team row, the shooter's name on a player row, null on the league row. |
| `team_id` | Int64 | ESPN team id (Int64) of the player's team; null on league and team rows (a team row's id is entity_id). |
| `id_source` | String | Whose player ids entity_id holds: always "ncaa" (stats.ncaa.org). |
| `metric` | String | Always "fg_pct_by_shot_distance". |
| `down` | Int64 | Null on every row; only the football curves of the shared contract use it. |
| `x_lo` | Float64 | Lower edge of the shot-distance bucket in feet, inclusive. |
| `x_hi` | Float64 | Upper edge of the shot-distance bucket in feet, exclusive. |
| `attempts` | Int64 | Field-goal attempts in the bucket. An empty bucket has no row. |
| `successes` | Int64 | Made field goals in the bucket. |
| `rate` | Float64 | Field-goal percentage in the bucket as a fraction, successes / attempts, with no smoothing. |
| `epa_per_att` | Float64 | Null on every row; only the football curves of the shared contract use it. |

```python
load_ncaa_mbb_metric_curves(seasons=2026)
```

## load_ncaa_mbb_shots

Release: [ncaa_mbb_shots](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_mbb_shots) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_mbb_shots/ncaa_mbb_shots_{season}.parquet`
### Returns {#load_ncaa_mbb_shots-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year. |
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
| `source` | String | Provider tag naming where the shot record came from (e.g., "ncaa"). |
| `contest_id` | String | Identifier of the contest (game) the shot was taken in, stored as a numeric string (e.g., "3727922"). |
| `ncaa_team_id` | String | stats.ncaa.org team identifier of the shooting team. |
| `espn_team_id` | Int32 | ESPN team id (canonical key). |
| `shooter_player_id` | String | stats.ncaa.org player identifier of the shooter. |
| `shooter_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the shooter. |
| `espn_game_id` | Int32 | ESPN game id (NA for bart-only rows). |

```python
load_ncaa_mbb_shots(seasons=2024)
```

## load_ncaa_mbb_rapm_within_team

Release: [ncaa_mbb_rapm_within_team](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_mbb_rapm_within_team) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_mbb_rapm_within_team/ncaa_mbb_rapm_within_team_{season}.parquet`
### Returns {#load_ncaa_mbb_rapm_within_team-returns}

| col_name | type | description |
|---|---|---|
| `team` | String | Team-side label or team identifier. |
| `player_code` | String | Short unique-within-team player code generated from the player's name (hoop-explorer convention). |
| `rapm_off` | Float64 | Ridge-regressed offensive RAPM per 100 possessions, estimated relative to the player's own teammates. |
| `rapm_def` | Float64 | Ridge-regressed defensive RAPM per 100 possessions relative to teammates; positive means good defense. |
| `team_off_poss` | Float64 | Team offensive possessions underlying the within-team fit. |
| `num_players` | Int64 | Number of players in the team's RAPM design matrix. |
| `rapm_net` | Float64 | Net RAPM — the sum of the offensive and defensive components, per 100 possessions. |
| `season` | Int32 | Season year. |
| `player_id` | String | Unique player identifier. |
| `team_id` | String | Unique team identifier. |
| `person_id` | String | Unique player identifier (V3 endpoints). |

```python
load_ncaa_mbb_rapm_within_team(seasons=2024)
```

## load_ncaa_mbb_rapm

Release: [ncaa_mbb_rapm](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_mbb_rapm) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_mbb_rapm/ncaa_mbb_rapm_{season}.parquet`
### Returns {#load_ncaa_mbb_rapm-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int32 | Season as its 4-digit ending year (integer; 2026 = 2025-26). A 'YYYY-YY' string is not accepted. |
| `player_id` | String | Unique player identifier. |
| `person_id` | String | Unique player identifier (V3 endpoints). |
| `player` | String | Player name. |
| `team` | String | Team-side label or team identifier. |
| `orapm` | Float64 | Offensive regularized adjusted plus-minus: points contributed per 100 possessions on offense, adjusted for the other 9 players on the floor. |
| `drapm` | Float64 | Defensive regularized adjusted plus-minus: points prevented per 100 possessions on defense (higher is better defense), adjusted for the other 9 players on the floor. |
| `rapm_net` | Float64 | Net RAPM (orapm plus drapm): overall point contribution per 100 possessions. Verified against live data: rapm_net == orapm + drapm exactly. |
| `off_poss` | Int64 | Offensive possessions the player was on court for; the regression weight behind orapm. |
| `def_poss` | Int64 | Defensive possessions the player was on court for; the regression weight behind drapm. |
| `estimand` | String | Fit-scope tag for the RAPM model that produced this row (observed value: 'league', a Division I-wide fit) -- one row per player-season, not per estimand. |
| `orapm_se` | Float64 | Posterior standard error of orapm (per 100 possessions) from the ridge fit. |
| `drapm_se` | Float64 | Posterior standard error of drapm (per 100 possessions) from the ridge fit. |
| `rapm_net_se` | Float64 | Posterior standard error of rapm_net (per 100 possessions) from the ridge fit. |

```python
load_ncaa_mbb_rapm(seasons=2024)
```

## load_mbb_ncaa_tournament_games

Release: [ncaa_tournament_games](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_tournament_games) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_tournament_games/mbb_ncaa_tournament_games.parquet`

:::caution[Coverage]
One season-less file: one row per NCAA tournament game from the round of 64 on, with teams, seeds, scores and the place in the bracket. The First Four and earlier play-in games are left out. 1985 to 2026, 63 games a season; 2020 was not played.
:::

### Returns {#load_mbb_ncaa_tournament_games-returns}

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
| `winner_score` | Int64 | Points the winner scored (Int64). Null for the one no-contest. |
| `loser_score` | Int64 | Points the loser scored (Int64). Null for the one no-contest. |
| `source` | String | Where the game came from: "ncaa" (1985-2022) or "espn" (2023 on). |
| `region` | String | Name of the region that year; in some years regions carried the name of their host city. Null in the national semifinals and the championship. |
| `region_order` | Int64 | Order of the region on the bracket, 1 to 4 (Int64): the winners of 1 and 2 meet in a national semifinal, as do those of 3 and 4. Null in the national semifinals and the championship. |
| `bracket_slot` | Int64 | Place of the game within its round, counted down the bracket from 1 (Int64). The winner of slot n plays next in slot ceil(n / 2), so the column rebuilds the bracket. |
| `overtimes` | Int64 | Overtime periods played (Int64); 0 for a game that ended in regulation. |
| `no_contest` | Boolean | True for a game that was not played and advanced the winner: only VCU against Oregon in 2021 (Boolean). |
| `game_id` | Int64 | ESPN game id (Int64), from 2003 on; null in earlier seasons and for the one no-contest. |

```python
load_mbb_ncaa_tournament_games()
```

---
title: "WBB dataset loaders — NCAA (stats.ncaa.org): wbb–tournament"
sidebar_label: "NCAA (stats.ncaa.org): wbb–tournament"
sidebar_position: 3
description: "WBB dataset loaders — NCAA (stats.ncaa.org): wbb–tournament — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# WBB dataset loaders — NCAA (stats.ncaa.org): wbb–tournament

## load_ncaa_wbb_lineups

Release: [ncaa_wbb_lineups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_wbb_lineups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_wbb_lineups/ncaa_wbb_lineups_{season}.parquet`
### Returns {#load_ncaa_wbb_lineups-returns}

| col_name | type | description |
|---|---|---|
| `lineup_key` | String | Sorted player-code key identifying the five-player unit on the floor (hoop-explorer convention). |
| `date` | String | Date in YYYY-MM-DD format. |
| `location_type` | String | Whether the lineup's team was the Home or Away side in the game. |
| `team` | String | Team-side label or team identifier. |
| `team_year` | Int64 | Season year of the team-season the lineup row belongs to. |
| `opponent` | String | Opponent. |
| `lineup_id` | String | Sorted-name identifier of the five-player lineup, joined from the on-floor player names. |
| `start_min` | Float64 | Game minute at which the stint began. |
| `end_min` | Float64 | Game minute at which the stint ended. |
| `duration_mins` | Float64 | Length of the stint in minutes. |
| `player_1` | String | Name of the first player (in sorted order) of the five-player lineup. |
| `player_2` | String | Name of the second player (in sorted order) of the five-player lineup. |
| `player_3` | String | Name of the third player (in sorted order) of the five-player lineup. |
| `player_4` | String | Name of the fourth player (in sorted order) of the five-player lineup. |
| `player_5` | String | Name of the fifth player (in sorted order) of the five-player lineup. |
| `players_in` | String | Delimited names of the players substituted in at the start of the stint. |
| `players_out` | String | Delimited names of the players substituted out at the end of the stint. |
| `start_scored` | Int64 | Team points scored at the moment the stint began. |
| `start_allowed` | Int64 | Points allowed at the moment the stint began. |
| `end_scored` | Int64 | Team points scored at the moment the stint ended. |
| `end_allowed` | Int64 | Points allowed at the moment the stint ended. |
| `start_diff` | Int64 | Score margin (scored minus allowed) when the stint began. |
| `end_diff` | Int64 | Score margin (scored minus allowed) when the stint ended. |
| `player_count_error` | Null | Flag marking stints where the reconciled on-floor count was not exactly five players (all-null when clean). |
| `poss` | Int64 | Poss. |
| `pts` | Int64 | Points scored. |
| `plus_minus` | Int64 | Plus/minus point differential while on court. |
| `fga` | Int64 | Field goal attempts. |
| `fgm` | Int64 | Field goals made. |
| `rima` | Int64 | Rim shots (dunks, layups, hooks, tip-ins) attempted by the lineup during the stint. |
| `rimm` | Int64 | Rim shots made by the lineup during the stint. |
| `rim_ast` | Int64 | Assisted rim makes by the lineup during the stint. |
| `mida` | Int64 | Mid-range shots attempted by the lineup during the stint. |
| `midm` | Int64 | Mid-range shots made by the lineup during the stint. |
| `mid_ast` | Int64 | Assisted mid-range makes by the lineup during the stint. |
| `fg2a` | Int64 | Two-point field goals attempted by the lineup during the stint. |
| `fg2m` | Int64 | Two-point field goals made by the lineup during the stint. |
| `tpa` | Int64 | Three-pointers attempted by the lineup during the stint. |
| `tpm` | Int64 | Three-pointers made by the lineup during the stint. |
| `tp_ast` | Int64 | Assisted three-point makes by the lineup during the stint. |
| `fta` | Int64 | Free throw attempts. |
| `ftm` | Int64 | Free throws made. |
| `orb` | Int64 | Offensive rebounds by the lineup during the stint. |
| `drb` | Int64 | Defensive rebounds by the lineup during the stint. |
| `to` | Int64 | To. |
| `stl` | Int64 | Steals. |
| `blk` | Int64 | Blocks. |
| `ast` | Int64 | Assists. |
| `foul` | Int64 | Fouls committed by the lineup during the stint. |
| `opp_poss` | Int64 | Opponent possessions while the lineup was on the floor during the stint. |
| `opp_pts` | Int64 | Opponent points. |
| `opp_plus_minus` | Int64 | Opponent scoring margin while the lineup was on the floor during the stint. |
| `opp_fga` | Int64 | Opponent field-goal attempts while the lineup was on the floor during the stint. |
| `opp_fgm` | Int64 | Opponent field goals made while the lineup was on the floor during the stint. |
| `opp_rima` | Int64 | Opponent rim shots attempted while the lineup was on the floor during the stint. |
| `opp_rimm` | Int64 | Opponent rim shots made while the lineup was on the floor during the stint. |
| `opp_rim_ast` | Int64 | Opponent assisted rim makes while the lineup was on the floor during the stint. |
| `opp_mida` | Int64 | Opponent mid-range shots attempted while the lineup was on the floor during the stint. |
| `opp_midm` | Int64 | Opponent mid-range shots made while the lineup was on the floor during the stint. |
| `opp_mid_ast` | Int64 | Opponent assisted mid-range makes while the lineup was on the floor during the stint. |
| `opp_fg2a` | Int64 | Opponent two-point attempts while the lineup was on the floor during the stint. |
| `opp_fg2m` | Int64 | Opponent two-point makes while the lineup was on the floor during the stint. |
| `opp_tpa` | Int64 | Opponent three-point attempts while the lineup was on the floor during the stint. |
| `opp_tpm` | Int64 | Opponent three-point makes while the lineup was on the floor during the stint. |
| `opp_tp_ast` | Int64 | Opponent assisted three-point makes while the lineup was on the floor during the stint. |
| `opp_fta` | Int64 | Opponent free-throw attempts while the lineup was on the floor during the stint. |
| `opp_ftm` | Int64 | Opponent free throws made while the lineup was on the floor during the stint. |
| `opp_orb` | Int64 | Opponent offensive rebounds while the lineup was on the floor during the stint. |
| `opp_drb` | Int64 | Opponent defensive rebounds while the lineup was on the floor during the stint. |
| `opp_to` | Int64 | Opponent turnovers while the lineup was on the floor during the stint. |
| `opp_stl` | Int64 | Opponent steals while the lineup was on the floor during the stint. |
| `opp_blk` | Int64 | Opponent blocks while the lineup was on the floor during the stint. |
| `opp_ast` | Int64 | Opponent assists while the lineup was on the floor during the stint. |
| `opp_foul` | Int64 | Opponent fouls committed while the lineup was on the floor during the stint. |
| `stint_num` | Int64 | Sequential on-floor stint number for the lineup within the game. |
| `contest_id` | String | Identifier of the game (contest) the lineup stint belongs to, stored as a numeric string (e.g., "3728200"). |
| `season` | Int64 | Season as its 4-digit ending year (integer; 2026 = 2025-26). A 'YYYY-YY' string is not accepted. |

```python
load_ncaa_wbb_lineups(seasons=2024)
```

## load_ncaa_wbb_matchup_stints

Release: [ncaa_wbb_matchup_stints](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_wbb_matchup_stints) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_wbb_matchup_stints/ncaa_wbb_matchup_stints_{season}.parquet`
### Returns {#load_ncaa_wbb_matchup_stints-returns}

| col_name | type | description |
|---|---|---|
| `contest_id` | String | NCAA contest identifier for the game the stint belongs to, stored as a numeric string (e.g., "3728200"). |
| `season` | Int64 | Season as its 4-digit ending year (integer; 2026 = 2025-26). A 'YYYY-YY' string is not accepted. |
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
load_ncaa_wbb_matchup_stints(seasons=2024)
```

## load_ncaa_wbb_metric_curves

Release: [ncaa_wbb_metric_curves](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_wbb_metric_curves) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_wbb_metric_curves/metric_curves_{season}.parquet`

:::caution[Coverage]
Field-goal percentage by shot distance in women's college basketball: one row per (league, team or player; distance bucket), built by sportsdataverse.analytics.metric_curves.metric_curves from the stats.ncaa.org shot charts (load_ncaa_wbb_shots). A team row's entity_id and a player row's team_id are ESPN team ids. A player row's entity_id is the stats.ncaa.org player id, which is new every season: ncaa_player_id in load_wbb_player_crosswalk maps it to ESPN. All ids are cast to Int64. Season is the ending year, so 2026 is 2025-26.
:::

### Returns {#load_ncaa_wbb_metric_curves-returns}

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
load_ncaa_wbb_metric_curves(seasons=2026)
```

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

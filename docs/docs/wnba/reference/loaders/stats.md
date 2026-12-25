---
title: "WNBA dataset loaders — Stats"
sidebar_label: "Stats"
sidebar_position: 3
description: "WNBA dataset loaders — Stats — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# WNBA dataset loaders — Stats

## load_wnba_stats_coaches

Release: [wnba_stats_coaches](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_coaches) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_stats_coaches/coaches_{season}.parquet`

:::caution[Coverage]
Published seasons: every season from the floor except 2019, which the release has no asset for; a request for one is skipped with a warning.
:::

### Returns {#load_wnba_stats_coaches-returns}

| col_name | type | description |
|---|---|---|
| `team_id` | Int64 | Unique team identifier. |
| `season` | Int32 | Season as a 4-digit starting year (integer). A 'YYYY-YY' string is not accepted. |
| `coach_id` | Int64 | Unique identifier for coach. |
| `first_name` | String | Player's first name. |
| `last_name` | String | Player's last name. |
| `coach_name` | String | Full name of the staff member as the feed renders it, exactly first_name plus a space plus last_name on every published row. |
| `is_assistant` | Int64 | Numeric staff-role code rather than a boolean flag: 1 head coach, 2 assistant coach, 3 trainer, 9 associate head coach, mapping one-to-one onto coach_type. |
| `coach_type` | String | Job title of the staff member, one of Head Coach, Associate Head Coach, Assistant Coach or Trainer in the published data. |
| `sort_sequence` | Null | Ordering field passed through unchanged from the stats.wnba.com coaches result set; it arrives empty, so every published row is null. |
| `sub_sort_sequence` | Int64 | Secondary display-ordering rank that tracks coach_type exactly: 1 head coach, 2 associate head coach, 5 assistant coach, 7 trainer. |
| `season_type` | String | Season type (1=pre-season, 2=regular season, 3=postseason, 4=off-season for ESPN; or string label for WNBA Stats). |

```python
load_wnba_stats_coaches(seasons=2026)
```

## load_wnba_stats_draft

Release: [wnba_stats_draft](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_draft) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_stats_draft/draft_{season}.parquet`
### Returns {#load_wnba_stats_draft-returns}

| col_name | type | description |
|---|---|---|
| `person_id` | Int64 | Unique player identifier (V3 endpoints). |
| `player_name` | String | Player name. |
| `season` | Int32 | Season as a 4-digit starting year (integer). A 'YYYY-YY' string is not accepted. |
| `round_number` | Int64 | Numeric round. |
| `round_pick` | Int64 | Round pick. |
| `overall_pick` | Int64 | Overall pick. |
| `draft_type` | String | CONSTANT in the published asset: every row reads 'Draft', so it does not currently distinguish the main draft from any other selection event. |
| `team_id` | Int64 | Unique team identifier. |
| `team_city` | String | Team city or region (e.g. 'Las Vegas'). |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `organization` | String | Organization. |
| `organization_type` | String | Organization type. |
| `player_profile_flag` | Int64 | Player profile flag. |

```python
load_wnba_stats_draft(seasons=2025)
```

## load_wnba_stats_game_rosters

Release: [wnba_stats_game_rosters](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_game_rosters) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_stats_game_rosters/game_rosters_{season}.parquet`
### Returns {#load_wnba_stats_game_rosters-returns}

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `first_name` | String | Player's first name. |
| `last_name` | String | Player's last name. |
| `jersey_num` | String | Jersey number worn by the player. |
| `team_id` | Int64 | Unique team identifier. |
| `team_city` | String | Team city or region (e.g. 'Las Vegas'). |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `season` | Int32 | Season as a 4-digit starting year (integer). A 'YYYY-YY' string is not accepted. |
| `game_id` | String | Unique game identifier. |

```python
load_wnba_stats_game_rosters(seasons=2026)
```

## load_wnba_stats_metric_curves

Release: [wnba_stats_metric_curves](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_metric_curves) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_stats_metric_curves/metric_curves_{season}.parquet`

:::caution[Coverage]
One row per (entity, metric, shot-distance bucket): the fg_pct_by_shot_distance curve, at league, team and player level, that sportsdataverse.analytics.metric_curves.metric_curves builds from the WNBA Stats shots. entity_id and team_id are the WNBA Stats team / person ids, cast to Int64: a player row's entity_id joins person_id in load_wnba_stats_shots and player_id in load_wnba_stats_rosters, and team_id joins their team_id.
:::

### Returns {#load_wnba_stats_metric_curves-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season the curve covers, the ENDING year as the nba_stats assets key it (1997 = 1996-97); WNBA rows carry the calendar year. |
| `entity_type` | String | Aggregation level of the row: "league" (every shot), "team" or "player". |
| `entity_id` | Int64 | Id of the entity the row describes, Int64 - the stats team_id on team rows and the person_id on player rows; null on league rows. |
| `entity_name` | String | Display name of the player or team as the stats shots carry it; null on league rows. |
| `team_id` | Int64 | On player rows, the stats team_id of most of the player's shots that season (Int64); null on league and team rows. |
| `id_source` | String | Id system of entity_id / team_id, 'nba_stats' (NBA) or 'wnba_stats' (WNBA). |
| `metric` | String | Curve name; every row is 'fg_pct_by_shot_distance'. |
| `down` | Int64 | Not used for shots (a football axis of the shared schema); always null. |
| `x_lo` | Float64 | Inclusive lower edge of the shot-distance bucket, in feet (edges fixed in metric_curves.BUCKET_EDGES). |
| `x_hi` | Float64 | Exclusive upper edge of the shot-distance bucket, in feet; a shot at exactly x_hi belongs to the next bucket up. |
| `attempts` | Int64 | Field-goal attempts in the bucket; always positive, since an empty bucket has no row. |
| `successes` | Int64 | Made field goals in the bucket. |
| `rate` | Float64 | successes divided by attempts (field-goal percentage), computed exactly with no smoothing. |
| `epa_per_att` | Float64 | Not used for shots; always null. |

```python
load_wnba_stats_metric_curves(seasons=2025)
```

## load_wnba_stats_officials

Release: [wnba_stats_officials](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_officials) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_stats_officials/officials_{season}.parquet`
### Returns {#load_wnba_stats_officials-returns}

| col_name | type | description |
|---|---|---|
| `official_id` | Int64 | Unique official / referee identifier. |
| `first_name` | String | Player's first name. |
| `last_name` | String | Player's last name. |
| `jersey_num` | String | Jersey number worn by the player. |
| `season` | Int32 | Season as a 4-digit starting year (integer). A 'YYYY-YY' string is not accepted. |
| `game_id` | String | Unique game identifier. |

```python
load_wnba_stats_officials(seasons=2026)
```

## load_wnba_stats_pbp

Release: [wnba_stats_pbp](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_pbp) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_stats_pbp/wnba_play_by_play_{season}.parquet`
### Returns {#load_wnba_stats_pbp-returns}

| col_name | type | description |
|---|---|---|
| `order_index` | Int64 | Stable ordering index of the event within the game's stats.wnba.com play-by-play. |
| `action_number` | Int64 | Sequential action number within a game (V3 PBP). |
| `clock` | String | Game clock value. |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `team_id` | Int64 | Unique team identifier. |
| `team_tricode` | String | Three-letter team code (e.g. 'LAS' / 'NYL'). |
| `person_id` | Int64 | Unique player identifier (V3 endpoints). |
| `player_name` | String | Player name. |
| `player_name_i` | String | Player name i. |
| `x_legacy` | Int64 | V2-format X coordinate (preserved for V3-to-V2 compatibility). |
| `y_legacy` | Int64 | V2-format Y coordinate (preserved for V3-to-V2 compatibility). |
| `shot_distance` | Int64 | Shot distance from the basket, in feet. |
| `shot_result` | String | Shot result ('Made' / 'Missed'). |
| `is_field_goal` | Int64 | 1 if the action was a field goal; 0 otherwise. |
| `score_home` | String | Score home. |
| `score_away` | String | Score away. |
| `points_total` | Int64 | Running total of points scored. |
| `location` | String | Filter results by game location. |
| `description` | String | Long-form description text. |
| `action_type` | String | Action type label (e.g. 'Made Shot', 'Substitution'). |
| `sub_type` | String | Action sub-type label. |
| `video_available` | Int64 | Video available. |
| `shot_value` | Int64 | Point value of the shot (2 or 3). |
| `action_id` | Int64 | Unique action identifier within a game (V3 PBP). |
| `game_id` | String | Unique game identifier. |
| `seconds_remaining` | Float64 | Seconds remaining in the period. |
| `event_type` | String | Event / play type code (V2 PBP). |
| `is_made_shot` | Boolean | True when the event is a made field goal. |
| `is_missed_shot` | Boolean | True when the event is a missed field goal. |
| `is_free_throw` | Boolean | True when the event is a free throw attempt. |
| `is_rebound` | Boolean | True when the event is a rebound (player or team). |
| `is_turnover` | Boolean | True when the event is a turnover. |
| `is_foul` | Boolean | True when the event is a foul. |
| `is_substitution` | Boolean | True when the event is a substitution. |
| `is_jump_ball` | Boolean | True when the event is a jump ball. |
| `is_timeout` | Boolean | True when the event is a timeout. |
| `is_period` | Boolean | True for period-start and period-end marker events. |
| `season` | Int64 | Season as a 4-digit starting year (integer). A 'YYYY-YY' string is not accepted. |

```python
load_wnba_stats_pbp(seasons=2025)
```

## load_wnba_stats_possessions

Release: [wnba_stats_possessions](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_possessions) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_stats_possessions/wnba_possessions_{season}.parquet`

:::caution[Coverage]
Read possessions from here, not from the wehoop-wnba-stats-data repository: the files committed there are older than this release.
:::

### Returns {#load_wnba_stats_possessions-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `possession_number` | Int64 | Possession number. |
| `offense_team_id` | Int64 | Unique identifier for offense team. |
| `defense_team_id` | Int64 | stats.wnba.com identifier of the defending team for the possession. |
| `start_order_index` | Int64 | order_index of the first event in the possession; joins to the wnba_stats_pbp table. |
| `end_order_index` | Int64 | order_index of the last event in the possession; joins to the wnba_stats_pbp table. |
| `start_seconds_remaining` | Float64 | Seconds remaining in the period when the possession began. |
| `end_seconds_remaining` | Float64 | Seconds remaining in the period when the possession ended. |
| `points` | Int64 | Points the offense scored in the possession (its score step), plus any score it made while on defense since its previous possession (a technical free throw, say), credited here with its shots. |
| `is_second_chance` | Boolean | True when the possession continued after an offensive rebound (contains a second-chance segment). |
| `number_in_period` | Int64 | Possession number within the period, resetting to 1 at each period start. |
| `possession_start_type` | String | How the possession began: OffDeadball, OffTimeout, OffMadeShot, OffMissedShot, or OffLiveBallTurnover. |
| `count_as_possession` | Boolean | False only for a possession starting with 2 seconds or less left in the period and no made basket before the period ends. |
| `fg2a` | Int64 | Two-point field goals attempted by the offense during the possession. |
| `fg2m` | Int64 | Two-point field goals made by the offense during the possession. |
| `fg3a` | Int64 | Three-point field goal attempts. |
| `fg3m` | Int64 | Three-point field goals made. |
| `fta` | Int64 | Free throw attempts. |
| `ftm` | Int64 | Free throws made. |
| `oreb` | Int64 | Offensive rebounds. |
| `dreb` | Int64 | Defensive rebounds. |
| `tov` | Int64 | Turnovers. |
| `off_player_1` | Int64 | stats.wnba.com identifier of offensive on-court player 1 of 5 for the possession (unordered slot). |
| `off_player_2` | Int64 | stats.wnba.com identifier of offensive on-court player 2 of 5 for the possession (unordered slot). |
| `off_player_3` | Int64 | stats.wnba.com identifier of offensive on-court player 3 of 5 for the possession (unordered slot). |
| `off_player_4` | Int64 | stats.wnba.com identifier of offensive on-court player 4 of 5 for the possession (unordered slot). |
| `off_player_5` | Int64 | stats.wnba.com identifier of offensive on-court player 5 of 5 for the possession (unordered slot). |
| `def_player_1` | Int64 | stats.wnba.com identifier of defensive on-court player 1 of 5 for the possession (unordered slot). |
| `def_player_2` | Int64 | stats.wnba.com identifier of defensive on-court player 2 of 5 for the possession (unordered slot). |
| `def_player_3` | Int64 | stats.wnba.com identifier of defensive on-court player 3 of 5 for the possession (unordered slot). |
| `def_player_4` | Int64 | stats.wnba.com identifier of defensive on-court player 4 of 5 for the possession (unordered slot). |
| `def_player_5` | Int64 | stats.wnba.com identifier of defensive on-court player 5 of 5 for the possession (unordered slot). |
| `season` | Int64 | Season as a 4-digit starting year (integer). A 'YYYY-YY' string is not accepted. |

```python
load_wnba_stats_possessions(seasons=2025)
```

## load_wnba_stats_game_lineups

Release: [wnba_stats_game_lineups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_game_lineups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_stats_game_lineups/wnba_lineups_{season}.parquet`
### Returns {#load_wnba_stats_game_lineups-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `action_number` | Int64 | Sequential action number within a game (V3 PBP). |
| `order_index` | Int64 | The pbp row's own event order within the game (absent from releases built before the lineups carried it; null where the pbp had no usable row key). One row per pbp row; action_number repeats on paired events (block + miss, steal + turnover), so join the pbp on (game_id, order_index) when both releases come from the same build. |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `home_player_1` | Int64 | stats.wnba.com identifier of home on-court player 1 of 5 for the lineup stint. |
| `home_player_2` | Int64 | stats.wnba.com identifier of home on-court player 2 of 5 for the lineup stint. |
| `home_player_3` | Int64 | stats.wnba.com identifier of home on-court player 3 of 5 for the lineup stint. |
| `home_player_4` | Int64 | stats.wnba.com identifier of home on-court player 4 of 5 for the lineup stint. |
| `home_player_5` | Int64 | stats.wnba.com identifier of home on-court player 5 of 5 for the lineup stint. |
| `away_player_1` | Int64 | stats.wnba.com identifier of away on-court player 1 of 5 for the lineup stint. |
| `away_player_2` | Int64 | stats.wnba.com identifier of away on-court player 2 of 5 for the lineup stint. |
| `away_player_3` | Int64 | stats.wnba.com identifier of away on-court player 3 of 5 for the lineup stint. |
| `away_player_4` | Int64 | stats.wnba.com identifier of away on-court player 4 of 5 for the lineup stint. |
| `away_player_5` | Int64 | stats.wnba.com identifier of away on-court player 5 of 5 for the lineup stint. |
| `season` | Int64 | Season as a 4-digit starting year (integer). A 'YYYY-YY' string is not accepted. |

```python
load_wnba_stats_game_lineups(seasons=2025)
```

## load_wnba_stats_player_boxscores

Release: [wnba_stats_player_boxscores](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_player_boxscores) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_stats_player_boxscores/player_boxscores_{season}.parquet`
### Returns {#load_wnba_stats_player_boxscores-returns}

| col_name | type | description |
|---|---|---|
| `team_id` | Int64 | Unique team identifier. |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `team_tricode` | String | Three-letter team code (e.g. 'LAS' / 'NYL'). |
| `side` | String | Side label (e.g. 'home', 'away', or 'overUnder'). |
| `person_id` | Int64 | Unique player identifier (V3 endpoints). |
| `first_name` | String | Player's first name. |
| `family_name` | String | Player's family / last name. |
| `name_i` | String | Initialed name (e.g. 'A. Wilson'). |
| `player_slug` | String | URL-safe player identifier. |
| `position` | String | Listed roster position (G, F, C, etc.). |
| `comment` | String | Player status / inactive reason (e.g. 'DNP - Coach's Decision', 'Inactive'). |
| `jersey_num` | String | Jersey number worn by the player. |
| `minutes` | String | Minutes played, formatted MM:SS (V3 PT-duration parsed) or decimal minutes (V2). |
| `field_goals_made` | Int64 | Field goals made (2-pt + 3-pt). |
| `field_goals_attempted` | Int64 | Field goal attempts (2-pt + 3-pt). |
| `field_goals_percentage` | Float64 | Field goal percentage (0-1 decimal). |
| `three_pointers_made` | Int64 | Three-point field goals made. |
| `three_pointers_attempted` | Int64 | Three-point field goal attempts. |
| `three_pointers_percentage` | Float64 | Three-point field goal percentage (0-1 decimal). |
| `free_throws_made` | Int64 | Free throws made. |
| `free_throws_attempted` | Int64 | Free throw attempts. |
| `free_throws_percentage` | Float64 | Free throw percentage (0-1 decimal). |
| `rebounds_offensive` | Int64 | Offensive rebounds. |
| `rebounds_defensive` | Int64 | Defensive rebounds. |
| `rebounds_total` | Int64 | Total rebounds. |
| `assists` | Int64 | Total assists. |
| `steals` | Int64 | Total steals. |
| `blocks` | Int64 | Total blocks. |
| `turnovers` | Int64 | Total turnovers. |
| `fouls_personal` | Int64 | Personal fouls. |
| `points` | Int64 | Points scored. |
| `plus_minus_points` | Float64 | Plus/minus point differential while on court. |
| `game_id` | String | Unique game identifier. |
| `season` | Int32 | Season as a 4-digit starting year (integer). A 'YYYY-YY' string is not accepted. |

```python
load_wnba_stats_player_boxscores(seasons=2026)
```

## load_wnba_stats_player_game_logs

Release: [wnba_stats_player_game_logs](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_player_game_logs) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_stats_player_game_logs/player_game_logs_{season}.parquet`
### Returns {#load_wnba_stats_player_game_logs-returns}

| col_name | type | description |
|---|---|---|
| `season_id` | String | Unique season identifier. |
| `team_id` | Int64 | Unique team identifier. |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `game_id` | String | Unique game identifier. |
| `game_date` | String | Game date (YYYY-MM-DD). |
| `matchup` | String | Matchup. |
| `wl` | String | Wl. |
| `min` | Int64 | Minutes played. |
| `fgm` | Int64 | Field goals made. |
| `fga` | Int64 | Field goals attempted. |
| `fg_pct` | Float64 | Field-goal percentage. |
| `fg3m` | Int64 | Three-point field goals made. |
| `fg3a` | Int64 | Three-point field goals attempted. |
| `fg3_pct` | Float64 | Three-point percentage. |
| `ftm` | Int64 | Free throws made. |
| `fta` | Int64 | Free throws attempted. |
| `ft_pct` | Float64 | Free-throw percentage. |
| `oreb` | Int64 | Offensive rebounds collected. |
| `dreb` | Int64 | Defensive rebounds collected. |
| `reb` | Int64 | Total rebounds collected. |
| `ast` | Int64 | Assists credited. |
| `stl` | Int64 | Steals recorded. |
| `blk` | Int64 | Total shots blocked. |
| `tov` | Int64 | Turnovers committed. |
| `pf` | Int64 | Personal fouls committed. |
| `pts` | Int64 | Total points scored. |
| `plus_minus` | Int64 | Plus-minus point differential. |
| `video_available` | Int64 | Video available. |
| `season` | Int32 | Season as a 4-digit starting year (integer). A 'YYYY-YY' string is not accepted. |
| `season_type` | String | Season type (1=pre-season, 2=regular season, 3=postseason, 4=off-season for ESPN; or string label for WNBA Stats). |
| `player_id` | Int64 | Unique player identifier. |
| `player_name` | String | Player name. |
| `fantasy_pts` | Float64 | Fantasy points. |
| `measure_type` | String | Stats API measure-type slice the row was pulled from (e.g. 'Base'). |

```python
load_wnba_stats_player_game_logs(seasons=2025)
```

## load_wnba_stats_rolling_windows

Release: [wnba_stats_rolling_windows](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_rolling_windows) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_stats_rolling_windows/rolling_windows_{season}.parquet`

:::caution[Coverage]
One row per (player, metric, window unit, window size): the rolling-window shooting form (fg_pct over field-goal attempts, fg3_pct over three-point attempts) that sportsdataverse.analytics.rolling_windows.rolling_windows builds from the WNBA Stats shots through the season's last game (as_of_date). entity_id and team_id are cast to Int64, the WNBA Stats person / team id dtype: entity_id joins person_id in load_wnba_stats_shots and player_id in load_wnba_stats_rosters.
:::

### Returns {#load_wnba_stats_rolling_windows-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season the rows describe, the ENDING year as the nba_stats assets key it (2026 = 2025-26); WNBA rows carry the calendar year. |
| `entity_type` | String | Aggregation level of the row; every published row is 'player'. |
| `entity_id` | Int64 | The player's stats person_id (Int64). |
| `entity_name` | String | The player's name on their latest shot through the season. |
| `team_id` | Int64 | Stats team_id (Int64) of the player's latest shot through the season, so a player traded mid-season carries the new team. |
| `metric` | String | Rate the window averages, 'fg_pct' (field-goal attempts) or 'fg3_pct' (three-point attempts). |
| `window_unit` | String | Event the window counts, 'fga' or 'fg3a'. |
| `window_n` | Int64 | Window size, in window_unit events. |
| `cur` | Float64 | Mean of the player's last window_n events through the season. |
| `prev` | Float64 | Mean of the window_n events immediately before cur's window; null unless a full window of earlier history exists. |
| `season_start` | Float64 | Mean of the window_n events immediately before the season started (form entering the season). |
| `career_baseline` | Float64 | Mean of every event before cur's window, earlier events in the same season included; null unless a full window of history precedes it. |
| `delta_prev` | Float64 | cur minus prev. |
| `delta_season` | Float64 | cur minus season_start. |
| `delta_career` | Float64 | cur minus career_baseline. |
| `delta_prev_rank` | Int64 | Rank of delta_prev among qualified rows of the same metric and window (1 = biggest riser, ties share the lowest rank); null unless qualified and prev exists. |
| `n` | Int64 | Events in cur's window; below window_n for a short career. |
| `qualified` | Boolean | True when n equals window_n (the window is full); filter on it before building a hottest-players list. |
| `last_event_date` | Date | Date of the player's latest event in the window. |
| `as_of_date` | Date | Date of the latest event in the season's shots, the cutoff every row is computed through. |
| `id_source` | String | Id system of entity_id / team_id, 'nba_stats' (NBA) or 'wnba_stats' (WNBA). |

```python
load_wnba_stats_rolling_windows(seasons=2025)
```

## load_wnba_stats_rosters

Release: [wnba_stats_rosters](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_rosters) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_stats_rosters/rosters_{season}.parquet`
### Returns {#load_wnba_stats_rosters-returns}

| col_name | type | description |
|---|---|---|
| `team_id` | Int64 | Unique team identifier. |
| `season` | Int32 | Season as a 4-digit starting year (integer). A 'YYYY-YY' string is not accepted. |
| `league_id` | String | League identifier ('10' = WNBA). |
| `player` | String | Player name. |
| `nickname` | String | Team or athlete nickname. |
| `player_slug` | String | URL-safe player identifier. |
| `num` | String | Jersey number worn by the player. |
| `position` | String | Listed roster position (G, F, C, etc.). |
| `height` | String | Player height (string e.g. '6-2' or inches). |
| `weight` | String | Player weight in pounds. |
| `birth_date` | String | Date of birth (YYYY-MM-DD). |
| `age` | Float64 | Player age (in years). |
| `exp` | String | Years of WNBA playing experience entering the season ('R' = rookie). |
| `school` | String | Player's school / college (when distinct from 'college'). |
| `player_id` | Int64 | Unique player identifier. |
| `how_acquired` | String | How the team acquired the player (draft, trade, free agency). |
| `supplemental_status` | Int64 | Numeric supplemental roster-status code from the stats.wnba.com roster feed. |
| `season_type` | String | Season type (1=pre-season, 2=regular season, 3=postseason, 4=off-season for ESPN; or string label for WNBA Stats). |

```python
load_wnba_stats_rosters(seasons=2026)
```

## load_wnba_stats_schedules

Release: [wnba_stats_schedules](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_schedules) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_stats_schedules/wnba_schedule_{season}.parquet`
### Returns {#load_wnba_stats_schedules-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `season` | Int64 | Season as a 4-digit starting year (integer). A 'YYYY-YY' string is not accepted. |
| `season_type` | String | Season type (1=pre-season, 2=regular season, 3=postseason, 4=off-season for ESPN; or string label for WNBA Stats). |
| `game_date` | String | Game date (YYYY-MM-DD). |
| `matchup` | String | Matchup. |
| `home_team_id` | Int64 | Unique identifier for the home team. |
| `home_team_abbreviation` | String | Three-letter abbreviation of the home team (e.g., "WAS"). |
| `home_team_name` | String | Home team name. |
| `home_pts` | Int64 | Final points scored by the home team. |
| `home_wl` | String | Result for the home team ('W' or 'L'); null before the game is final. |
| `away_team_id` | Int64 | Unique identifier for the away team. |
| `away_team_abbreviation` | String | Three-letter abbreviation of the away team (e.g., "ATL"). |
| `away_team_name` | String | Away team name. |
| `away_pts` | Int64 | Final points scored by the away team. |
| `away_wl` | String | Result for the away team ('W' or 'L'); null before the game is final. |

```python
load_wnba_stats_schedules(seasons=2025)
```

## load_wnba_stats_shots

Release: [wnba_stats_shots](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_shots) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_stats_shots/shots_{season}.parquet`

:::caution[Coverage]
Through 2010 the feed files a shot whose location was not recorded at x_legacy = y_legacy = 0 with shot_distance 0 (19 to 30% of a season's shots; none in the seasons just after). By sub_type 95 to 99.8% of a season's were at the rim; the others are jumpers, hooks, threes and a few untyped shots with no known spot. add_shot_zones and the shot-zone profiles handle both; a model on distance should drop them.
:::

### Returns {#load_wnba_stats_shots-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `season` | Int32 | Season as a 4-digit starting year (integer). A 'YYYY-YY' string is not accepted. |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `clock` | String | Game clock value. |
| `team_id` | Int64 | Unique team identifier. |
| `team_tricode` | String | Three-letter team code (e.g. 'LAS' / 'NYL'). |
| `person_id` | Int64 | Unique player identifier (V3 endpoints). |
| `player_name` | String | Player name. |
| `action_type` | String | Action type label (e.g. 'Made Shot', 'Substitution'). |
| `sub_type` | String | Action sub-type label. |
| `shot_result` | String | Shot result ('Made' / 'Missed'). |
| `shot_value` | Int64 | Point value of the shot (2 or 3). |
| `shot_distance` | Int64 | Shot distance from the basket, in feet. |
| `x_legacy` | Int64 | V2-format X coordinate (preserved for V3-to-V2 compatibility). |
| `y_legacy` | Int64 | V2-format Y coordinate (preserved for V3-to-V2 compatibility). |
| `description` | String | Long-form description text. |
| `score_home` | String | Score home. |
| `score_away` | String | Score away. |

```python
load_wnba_stats_shots(seasons=2026)
```

### See Also {#load_wnba_stats_shots-see-also}

- [sdvplot](https://sdvplot.sportsdataverse.org/) — court_coords() converts x_legacy / y_legacy to the court surface("wnba") draws

## load_wnba_stats_team_boxscores

Release: [wnba_stats_team_boxscores](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_team_boxscores) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_stats_team_boxscores/team_boxscores_{season}.parquet`
### Returns {#load_wnba_stats_team_boxscores-returns}

| col_name | type | description |
|---|---|---|
| `team_id` | Int64 | Unique team identifier. |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `team_tricode` | String | Three-letter team code (e.g. 'LAS' / 'NYL'). |
| `side` | String | Side label (e.g. 'home', 'away', or 'overUnder'). |
| `minutes` | String | Minutes played, formatted MM:SS (V3 PT-duration parsed) or decimal minutes (V2). |
| `field_goals_made` | Int64 | Field goals made (2-pt + 3-pt). |
| `field_goals_attempted` | Int64 | Field goal attempts (2-pt + 3-pt). |
| `field_goals_percentage` | Float64 | Field goal percentage (0-1 decimal). |
| `three_pointers_made` | Int64 | Three-point field goals made. |
| `three_pointers_attempted` | Int64 | Three-point field goal attempts. |
| `three_pointers_percentage` | Float64 | Three-point field goal percentage (0-1 decimal). |
| `free_throws_made` | Int64 | Free throws made. |
| `free_throws_attempted` | Int64 | Free throw attempts. |
| `free_throws_percentage` | Float64 | Free throw percentage (0-1 decimal). |
| `rebounds_offensive` | Int64 | Offensive rebounds. |
| `rebounds_defensive` | Int64 | Defensive rebounds. |
| `rebounds_total` | Int64 | Total rebounds. |
| `assists` | Int64 | Total assists. |
| `steals` | Int64 | Total steals. |
| `blocks` | Int64 | Total blocks. |
| `turnovers` | Int64 | Total turnovers. |
| `fouls_personal` | Int64 | Personal fouls. |
| `points` | Int64 | Points scored. |
| `plus_minus_points` | Float64 | Plus/minus point differential while on court. |
| `game_id` | String | Unique game identifier. |
| `season` | Int32 | Season as a 4-digit starting year (integer). A 'YYYY-YY' string is not accepted. |

```python
load_wnba_stats_team_boxscores(seasons=2026)
```

## load_wnba_stats_shot_quality

Release: [wnba_stats_shot_quality](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_shot_quality) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_stats_shot_quality/shot_quality_{season}.parquet`

:::caution[Coverage]
One row per qualified shooter per season type from stats.wnba.com's shotqualityleaders endpoint (LeagueID 10, the WNBA twin of nba.com's shot difficulty page), built by wehoop-wnba-stats-data; columns and slugs match load_nba_stats_shot_quality. Published for seasons 2025-2026 (calendar-year seasons; earlier seasons answer HTTP 500), regular season and playoffs; a season with no asset is skipped. Unlike the NBA table, avg_rotation_degrees is filled (regular season) and fg2m_rank is unreliable; the tracking averages have no published unit and may change scale between seasons. Ids are returned as published (no casts).
:::

### Returns {#load_wnba_stats_shot_quality-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season as its calendar year (2026 = the 2026 WNBA season), equal to the loader's seasons argument and the asset filename (Int64). |
| `season_type` | String | Season type of the capture as the raw store's slug: regular-season or playoffs. |
| `player_id` | Int64 | stats.wnba.com person id of the shooter (Int64); joins player_id / person_id in the other wnba_stats_* loaders. |
| `first_name` | String | Player's first name, as the wnba.com feed spells it. |
| `last_name` | String | Player's last name, as the wnba.com feed spells it. |
| `player_name` | String | Player's display name; first_name + " " + last_name on every row. |
| `jersey_num` | String | Player's jersey number as text. |
| `position` | String | Player's listed position ("G", "F-C"). |
| `team_id` | Int64 | stats.wnba.com team id of the player's team (Int64, e.g. 1611661313 = New York Liberty). |
| `team_city` | String | City or region of the player's team. |
| `team_name` | String | Nickname of the player's team. |
| `team_abbreviation` | String | Three-letter abbreviation of the player's team ("NYL"). |
| `avg_shot_quality` | Float64 | Mean shot quality (wnba.com's modeled make probability of each shot, 0-1) over the player's field-goal attempts: the expected FG%. |
| `avg_made_shot_quality` | Float64 | Mean shot quality (wnba.com's modeled make probability, 0-1) of the player's made field goals. |
| `avg_missed_shot_quality` | Float64 | Mean shot quality (wnba.com's modeled make probability, 0-1) of the player's missed field goals. |
| `min_shot_quality_on_make` | Float64 | Lowest shot quality (modeled make probability, 0-1) among the player's made field goals: the hardest make. |
| `avg_shot_quality_2pt` | Float64 | Mean shot quality (modeled make probability, 0-1) of the player's two-point attempts. |
| `avg_made_shot_quality_2pt` | Float64 | Mean shot quality (modeled make probability, 0-1) of the player's made two-point field goals. |
| `avg_missed_shot_quality_2pt` | Float64 | Mean shot quality (modeled make probability, 0-1) of the player's missed two-point field goals. |
| `avg_shot_quality_3pt` | Float64 | Mean shot quality (modeled make probability, 0-1) of the player's three-point attempts. 0 for a player with no three-point attempts. |
| `avg_made_shot_quality_3pt` | Float64 | Mean shot quality (modeled make probability, 0-1) of the player's made three-point field goals. |
| `avg_missed_shot_quality_3pt` | Float64 | Mean shot quality (modeled make probability, 0-1) of the player's missed three-point field goals. |
| `fg2m` | Int64 | Two-point field goals made in the season type. |
| `fg2m_rank` | Int64 | Meant as the rank of fg2m (1 = the most), but wnba.com fills it with the fg2a rank (equal to fg2a_rank) on every 2025 row (per the producer docs) and every 2026 regular-season row; only the 2026 playoff rows rank fg2m. Rank fg2m yourself. |
| `fg2a` | Int64 | Two-point field goals attempted in the season type. |
| `fg2a_rank` | Int64 | Rank of fg2a among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `fg3m` | Int64 | Three-point field goals made in the season type. |
| `fg3m_rank` | Int64 | Rank of fg3m among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `fg3a` | Int64 | Three-point field goals attempted in the season type (0 for a few players). |
| `fg3a_rank` | Int64 | Rank of fg3a among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `fgm` | Int64 | Field goals made in the season type (fg2m + fg3m). |
| `fgm_rank` | Int64 | Rank of fgm among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `fga` | Int64 | Field goals attempted in the season type (fg2a + fg3a); the endpoint lists only players above a server-side volume bar (the 2026 playoff rows go as low as 7). |
| `fga_rank` | Int64 | Rank of fga among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `fg_pct` | Float64 | Field-goal percentage, fgm / fga, as a decimal (0-1). |
| `fg_pct_above_expected` | Float64 | fg_pct minus avg_shot_quality (to within 0.001): positive = the player made more than the shots' difficulty predicts. |
| `fg3_pct` | Float64 | Three-point percentage, fg3m / fg3a, as a decimal (0-1); 0 when fg3a is 0. |
| `fg3_pct_above_expected` | Float64 | fg3_pct minus avg_shot_quality_3pt (to within 0.001): three-point shooting above the threes' expected rate. |
| `avg_defensive_hand_height` | Float64 | wnba.com's AVGDEFENSIVEHANDHEIGHT, passed through: mean height of the closest defender's hand at the player's shots; unit not published (35.6-83.0 in 2026, well below the NBA table's range; sdv-py's endpoint docs saw WNBA values near 6.5 in an earlier capture, so check the scale per season). |
| `avg_defender_ball_distance` | Float64 | wnba.com's AVGDEFENDERBALLDISTANCE, passed through: mean distance from the closest defender to the ball at the player's shots; unit not published (22.6-59.1 in 2026; sdv-py's endpoint docs saw WNBA values near 3 in an earlier capture). |
| `avg_shooter_speed` | Float64 | wnba.com's AVGSHOOTERSPEED, passed through: the shooter's mean speed at the shot; unit not published (2.1-9.1 in 2026). |
| `avg_rotation_degrees` | Float64 | Mean shooter body rotation at the shot, in degrees (-7.5 to 57.7 on the 2026 regular-season rows); 0.0 on every 2026 playoff row, where avg_rotation_degrees_rank is 1 for everyone. |
| `avg_defender_pressure_score` | Float64 | Mean defender pressure score on the player's attempts, wnba.com's own composite (unpublished formula; 0.76-0.90 in 2026). |
| `avg_shot_quality_rank` | Int64 | Rank of avg_shot_quality among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `avg_made_shot_quality_rank` | Int64 | Rank of avg_made_shot_quality among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `avg_missed_shot_quality_rank` | Int64 | Rank of avg_missed_shot_quality among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `min_shot_quality_on_make_rank` | Int64 | Rank of min_shot_quality_on_make among the season type's rows (1 = the lowest value; tied values share a rank), as nba.com ranks it. |
| `avg_shot_quality_2pt_rank` | Int64 | Rank of avg_shot_quality_2pt among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `avg_made_shot_quality_2pt_rank` | Int64 | Rank of avg_made_shot_quality_2pt among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `avg_missed_shot_quality_2pt_rank` | Int64 | Rank of avg_missed_shot_quality_2pt among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `avg_shot_quality_3pt_rank` | Int64 | Rank of avg_shot_quality_3pt among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `avg_made_shot_quality_3pt_rank` | Int64 | Rank of avg_made_shot_quality_3pt among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `avg_missed_shot_quality_3pt_rank` | Int64 | Rank of avg_missed_shot_quality_3pt among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `fg_pct_rank` | Int64 | Rank of fg_pct among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `fg_pct_above_expected_rank` | Int64 | Rank of fg_pct_above_expected among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `fg3_pct_rank` | Int64 | Rank of fg3_pct among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `fg3_pct_above_expected_rank` | Int64 | Rank of fg3_pct_above_expected among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `avg_defensive_hand_height_rank` | Int64 | Rank of avg_defensive_hand_height among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `avg_defender_ball_distance_rank` | Int64 | Rank of avg_defender_ball_distance among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `avg_shooter_speed_rank` | Int64 | Rank of avg_shooter_speed among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `avg_rotation_degrees_rank` | Int64 | Rank of avg_rotation_degrees among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. 1 on every 2026 playoff row (all 0.0 there). |
| `avg_defender_pressure_score_rank` | Int64 | Rank of avg_defender_pressure_score among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |

```python
load_wnba_stats_shot_quality(seasons=2026)
```

## load_wnba_stats_team_strength

Release: [wnba_stats_team_strength](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_team_strength) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_stats_team_strength/team_strength_{season}.parquet`

:::caution[Coverage]
One row per (season, team), regular season only: possession-adjusted offensive, defensive and net ratings (a ridge regression with a home-court term), strength of schedule and of victory, pace and the four factors for and against, built by sportsdataverse.wnba.wnba_team_strength from the WNBA Stats possessions and schedules. Every metric carries _rank (1 = best), _pct (percentile) and _n (its sample). season is the calendar year. The current season is as of the last nightly refresh.
:::

### Returns {#load_wnba_stats_team_strength-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (calendar year). |
| `team_id` | Int64 | stats.wnba.com team id (e.g. 1611661313 = New York Liberty). |
| `games` | Int64 | Games with at least one possession in the season. |
| `wins` | Int64 | Games won. From the schedule's final scores, regular season only. |
| `losses` | Int64 | Games lost. From the schedule's final scores, regular season only; a game never played counts for neither side. |
| `poss` | Int64 | Possessions. The team's offensive possessions counted from the possession rows. |
| `opp_poss` | Int64 | Defensive possessions in the season (the opponents' offensive possessions). |
| `pts` | Int64 | Points scored by the team. Over its offensive possessions. |
| `opp_pts` | Int64 | Points scored by the opponent. Over the team's defensive possessions. |
| `adj_off_rtg` | Float64 | Adjusted offensive rating: points per 100 possessions against an average defense on a neutral court. The ridge intercept plus the team's offense coefficient (points per 100 on each possession on offense, defense and home terms). |
| `adj_def_rtg` | Float64 | Adjusted defensive rating: points allowed per 100 possessions against an average offense on a neutral court. The ridge intercept plus the team's defense coefficient; lower is better. |
| `adj_net_rtg` | Float64 | Adjusted net rating: adj_off_rtg minus adj_def_rtg. |
| `sos` | Float64 | Strength of schedule: the mean adj_net_rtg of the opponents of the team's completed games, one weight per game (an opponent met four times counts four times). |
| `sov` | Float64 | Strength of victory: the mean adj_net_rtg of the opponents the team beat, one weight per win; null with no win. |
| `off_rtg` | Float64 | Offensive rating: points scored per 100 offensive possessions. |
| `def_rtg` | Float64 | Defensive rating: points allowed per 100 defensive possessions. |
| `net_rtg` | Float64 | Net rating: off_rtg minus def_rtg. |
| `pace` | Float64 | Possessions per 40 minutes, computed from the possessions and their game clock. |
| `efg_pct` | Float64 | Effective field-goal percentage, (FGM + 0.5 * 3PM) / FGA, as a fraction. |
| `tov_pct` | Float64 | Turnovers per offensive possession, as a fraction. |
| `orb_pct` | Float64 | Offensive rebound rate: offensive rebounds over offensive-rebound chances (own OREB plus the defense's DREB), as a fraction. |
| `ft_rate` | Float64 | Free-throw rate, FTA / FGA. |
| `opp_efg_pct` | Float64 | Opponents' effective field-goal percentage, (FGM + 0.5 * 3PM) / FGA, as a fraction. |
| `opp_tov_pct` | Float64 | Opponents' turnovers per possession (turnovers forced), as a fraction. |
| `opp_orb_pct` | Float64 | Opponents' offensive rebound rate, as a fraction (one minus the team's defensive rebound rate). |
| `opp_ft_rate` | Float64 | Opponents' free-throw rate, FTA / FGA. |
| `adj_off_rtg_rank` | Float64 | Rank of adj_off_rtg within the season (the highest value ranks 1; ties average), among teams that played at least half the most games any team played in the season; null for a non-qualifier, a null value, or fewer than five qualifiers. |
| `adj_def_rtg_rank` | Float64 | Rank of adj_def_rtg within the season (the lowest value ranks 1; ties average), among teams that played at least half the most games any team played in the season; null for a non-qualifier, a null value, or fewer than five qualifiers. |
| `adj_net_rtg_rank` | Float64 | Rank of adj_net_rtg within the season (the highest value ranks 1; ties average), among teams that played at least half the most games any team played in the season; null for a non-qualifier, a null value, or fewer than five qualifiers. |
| `sos_rank` | Float64 | Rank of sos within the season (the highest value ranks 1; the hardest schedule ranks 1; ties average), among teams that played at least half the most games any team played in the season; null for a non-qualifier, a null value, or fewer than five qualifiers. |
| `sov_rank` | Float64 | Rank of sov within the season (the highest value ranks 1; the strongest wins rank 1; ties average), among teams that played at least half the most games any team played in the season; null for a non-qualifier, a null value, or fewer than five qualifiers. |
| `off_rtg_rank` | Float64 | Rank of off_rtg within the season (the highest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose off_rtg_n is at least 660 offensive possessions (the sample at which the rate is half signal); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `def_rtg_rank` | Float64 | Rank of def_rtg within the season (the lowest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose def_rtg_n is at least 810 defensive possessions (the sample at which the rate is half signal); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `net_rtg_rank` | Float64 | Rank of net_rtg within the season (the highest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose net_rtg_n is at least 840 possessions (offense plus defense) (the sample at which the rate was, on the fit seasons, half signal); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `pace_rank` | Float64 | Rank of pace within the season, 1 = fastest. Among teams with at least half the most games played and pace_n of at least 7. |
| `efg_pct_rank` | Float64 | Rank of efg_pct within the season, 1 = best. Among teams with at least half the most games played and efg_pct_n of at least 750. |
| `tov_pct_rank` | Float64 | Rank of tov_pct within the season (the lowest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose tov_pct_n is at least 1,100 offensive possessions (the sample at which the rate is half signal); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `orb_pct_rank` | Float64 | Rank of orb_pct within the season (the highest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose orb_pct_n is at least 220 offensive-rebound chances (the sample at which the rate is half signal); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `ft_rate_rank` | Float64 | Rank of ft_rate within the season (the highest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose ft_rate_n is at least 720 field-goal attempts (the sample at which the rate is half signal); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `opp_efg_pct_rank` | Float64 | Rank of opp_efg_pct within the season (the lowest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose opp_efg_pct_n is at least 1,300 opponent field-goal attempts (the sample at which the rate was, on the fit seasons, half signal); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `opp_tov_pct_rank` | Float64 | Rank of opp_tov_pct within the season (the highest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose opp_tov_pct_n is at least 350 defensive possessions (the sample at which the rate was, on the fit seasons, half signal); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `opp_orb_pct_rank` | Float64 | Rank of opp_orb_pct within the season (the lowest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose opp_orb_pct_n is at least 860 opponent offensive-rebound chances (the sample at which the rate was, on the fit seasons, half signal); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `opp_ft_rate_rank` | Float64 | Rank of opp_ft_rate within the season (the lowest value ranks 1; ties average), among teams that played at least half the most games any team played in the season, whose opp_ft_rate_n is at least 880 opponent field-goal attempts (the sample at which the rate was, on the fit seasons, half signal); null for a non-qualifier, a sample under that gate, a null rate, or fewer than five qualifiers. |
| `adj_off_rtg_pct` | Float64 | Percentile of adj_off_rtg within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `adj_def_rtg_pct` | Float64 | Percentile of adj_def_rtg within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `adj_net_rtg_pct` | Float64 | Percentile of adj_net_rtg within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `sos_pct` | Float64 | Percentile of sos within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `sov_pct` | Float64 | Percentile of sov within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `off_rtg_pct` | Float64 | Percentile of off_rtg within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `def_rtg_pct` | Float64 | Percentile of def_rtg within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `net_rtg_pct` | Float64 | Percentile of net_rtg within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `pace_pct` | Float64 | Percentile of pace within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `efg_pct_pct` | Float64 | Percentile of efg_pct within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `tov_pct_pct` | Float64 | Percentile of tov_pct within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `orb_pct_pct` | Float64 | Percentile of orb_pct within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `ft_rate_pct` | Float64 | Percentile of ft_rate within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `opp_efg_pct_pct` | Float64 | Percentile of opp_efg_pct within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `opp_tov_pct_pct` | Float64 | Percentile of opp_tov_pct within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `opp_orb_pct_pct` | Float64 | Percentile of opp_orb_pct within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `opp_ft_rate_pct` | Float64 | Percentile of opp_ft_rate within the season among the same qualified teams: 100 * (n + 1 - rank) / (n + 1), n the number ranked, so the best team is under 100 and nobody is 0; null when the rank is null. |
| `adj_off_rtg_n` | Int64 | Sample size of adj_off_rtg: the team's offensive possessions in the season. |
| `adj_def_rtg_n` | Int64 | Sample size of adj_def_rtg: the team's defensive possessions in the season. |
| `adj_net_rtg_n` | Int64 | Sample size of adj_net_rtg: the team's offensive plus defensive possessions in the season. |
| `sos_n` | Int64 | Sample size of sos: the completed games against a rated opponent. |
| `sov_n` | Int64 | Sample size of sov: the wins against a rated opponent. |
| `off_rtg_n` | Int64 | Sample size of off_rtg: the team's offensive possessions in the season. |
| `def_rtg_n` | Int64 | Sample size of def_rtg: the team's defensive possessions in the season. |
| `net_rtg_n` | Int64 | Sample size of net_rtg: the team's offensive plus defensive possessions in the season. |
| `pace_n` | Int64 | Sample size of pace: the game clock the season's possessions used, in regulation games (48 minutes, 40 in the WNBA and college), rounded: about the games played, overtime adding a little. |
| `efg_pct_n` | Int64 | Sample size of efg_pct: the team's field-goal attempts in the season. |
| `tov_pct_n` | Int64 | Sample size of tov_pct: the team's offensive possessions in the season. |
| `orb_pct_n` | Int64 | Sample size of orb_pct: the team's offensive-rebound chances in the season. |
| `ft_rate_n` | Int64 | Sample size of ft_rate: the team's field-goal attempts in the season. |
| `opp_efg_pct_n` | Int64 | Sample size of opp_efg_pct: the opponents' field-goal attempts in the season. |
| `opp_tov_pct_n` | Int64 | Sample size of opp_tov_pct: the team's defensive possessions in the season. |
| `opp_orb_pct_n` | Int64 | Sample size of opp_orb_pct: the opponents' offensive-rebound chances in the season. |
| `opp_ft_rate_n` | Int64 | Sample size of opp_ft_rate: the opponents' field-goal attempts in the season. |

```python
load_wnba_stats_team_strength(seasons=2026)
```

## load_wnba_stats_gravity

Release: [wnba_stats_gravity](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_gravity) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/wnba_stats_gravity/gravity_{season}.parquet`

:::caution[Coverage]
One row per qualified player per season type from stats.wnba.com's gravityleaders endpoint, built by wehoop-wnba-stats-data; columns match load_nba_stats_gravity. The endpoint filters to qualified players server-side, so a missing player was below the bar. Published for seasons 2025-2026 (calendar-year seasons; earlier seasons answer HTTP 500), regular season and playoffs; a season with no asset is skipped. Ids are returned as published (no casts).
:::

### Returns {#load_wnba_stats_gravity-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season as its calendar year (2026 = the 2026 WNBA season), equal to the loader's seasons argument and the asset filename (Int64). |
| `season_type` | String | Season type of the capture as the raw store's slug: regular-season or playoffs. |
| `player_id` | Int64 | stats.wnba.com person id of the player (Int64); joins player_id / person_id in the other wnba_stats_* loaders. |
| `first_name` | String | Player's first name, as the wnba.com feed spells it. |
| `last_name` | String | Player's last name, as the wnba.com feed spells it. |
| `jersey_num` | String | Player's jersey number. |
| `team_id` | Int64 | stats.wnba.com team id of the player's team (Int64, e.g. 1611661313 = New York Liberty). |
| `team_abbreviation` | String | Three-letter abbreviation of the player's team ("NYL"). |
| `team_name` | String | Nickname of the player's team. |
| `team_city` | String | City or region of the player's team. |
| `frames` | Int64 | Tracking frames counted for the player; the four `*frames` columns below sum to it. |
| `gravity_score` | Float64 | Gravity score: wnba.com's model of how much defensive attention the player draws (higher = pulls defenders toward them; can be negative). Unpublished formula. |
| `avg_gravity_score` | Float64 | wnba.com's averaged gravity score, a second aggregation of the same measure; its weighting is not published. |
| `on_ball_perimeter_frames` | Int64 | Tracking frames with the player with the ball on the perimeter. |
| `on_ball_perimeter_gravity_score` | Float64 | Gravity score on the frames with the player with the ball on the perimeter. |
| `avg_on_ball_perimeter_gravity_score` | Float64 | Averaged gravity score on the frames with the player with the ball on the perimeter (as `avg_gravity_score`). |
| `off_ball_perimeter_frames` | Int64 | Tracking frames with the player off the ball on the perimeter. |
| `off_ball_perimeter_gravity_score` | Float64 | Gravity score on the frames with the player off the ball on the perimeter. |
| `avg_off_ball_perimeter_gravity_score` | Float64 | Averaged gravity score on the frames with the player off the ball on the perimeter (as `avg_gravity_score`). |
| `on_ball_interior_frames` | Int64 | Tracking frames with the player with the ball in the interior. |
| `on_ball_interior_gravity_score` | Float64 | Gravity score on the frames with the player with the ball in the interior. |
| `avg_on_ball_interior_gravity_score` | Float64 | Averaged gravity score on the frames with the player with the ball in the interior (as `avg_gravity_score`). |
| `off_ball_interior_frames` | Int64 | Tracking frames with the player off the ball in the interior. |
| `off_ball_interior_gravity_score` | Float64 | Gravity score on the frames with the player off the ball in the interior. |
| `avg_off_ball_interior_gravity_score` | Float64 | Averaged gravity score on the frames with the player off the ball in the interior (as `avg_gravity_score`). |
| `games_played` | Int64 | Games played in the season type (Int64). |
| `minutes` | Float64 | Minutes per game, as decimal minutes (e.g. `33.3`), not MM:SS. |
| `pts` | Float64 | Points per game. |
| `reb` | Float64 | Rebounds per game. |
| `ast` | Float64 | Assists per game. |

```python
load_wnba_stats_gravity(seasons=2026)
```

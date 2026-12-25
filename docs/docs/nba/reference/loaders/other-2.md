---
title: "NBA dataset loaders — Other: shot_xfg–odds"
sidebar_label: "Other: shot_xfg–odds"
sidebar_position: 8
description: "NBA dataset loaders — Other: shot_xfg–odds — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NBA dataset loaders — Other: shot_xfg–odds

## load_nba_shot_xfg

Release: [nba_shot_value](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_shot_value) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_shot_value/nba_shot_xfg_{season}.parquet`

:::caution[Coverage]
One row per field-goal attempt, scored by the shot-make model (xfg, xpoints). The shot-make booster was trained on the 2022-23 to 2024-25 regular seasons and its walk-forward check starts in 2018-19, so xfg before then is not validated (recentering still matches each season's make rate); it reads the play-by-play shot label, so it credits part of the shooter's skill to the shot. Season is the ending year, so 2026 is 2025-26.
:::

### Returns {#load_nba_shot_xfg-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | String | NBA stats game id (10-character string, e.g. 0022500001). |
| `season` | Int64 | NBA season, ending year (2026 = 2025-26). |
| `season_type_id` | String | Third digit of the game id: '2' regular season, '4' playoffs, '5' play-in, '6' NBA Cup final. |
| `period` | Int64 | Period of the shot (5 and up are overtimes). |
| `clock` | String | Game clock remaining in the period at the shot, ISO 8601 duration (e.g. PT11M36.00S). |
| `team_id` | Int64 | NBA stats id of the shooting team. |
| `person_id` | Int64 | NBA stats person id of the shooter (load_nba_shot_value calls it player_id). |
| `shot_value` | Int64 | Points the shot is worth if made (2 or 3). |
| `shot_distance` | Int64 | Shot distance in feet as the play-by-play records it (whole feet). The model does not read it; it uses the distance from x_legacy / y_legacy. |
| `x_legacy` | Int64 | Shot location, tenths of a foot left or right of the hoop. |
| `y_legacy` | Int64 | Shot location, tenths of a foot from the hoop toward half court. |
| `action_type` | String | Play-by-play action (Made Shot or Missed Shot). |
| `sub_type` | String | Play-by-play shot type (e.g. Jump Shot, Driving Layup Shot), written by the scorer after the play. |
| `shot_result` | String | Made or Missed. |
| `xfg_booster` | Float64 | Raw make chance (0-1) from the bundled shot-make booster (location, value and shot type; trained on the 2022-23 to 2024-25 regular seasons), before recentering. |
| `xfg` | Float64 | Make chance (0-1): xfg_booster after one logit shift per season so the regular-season mean equals that season's observed regular-season make rate. Every season type gets the same shift. |
| `xpoints` | Float64 | Expected points of the attempt: xfg x shot_value. |

```python
load_nba_shot_xfg(seasons=2026)
```

## load_nba_tracking_value

Release: [nba_tracking_value](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_tracking_value) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_tracking_value/nba_tracking_value_{season}.parquet`

:::caution[Coverage]
One row per player per season from stats.nba's player-tracking tables: rebounding, passing, drive, shot-diet, touch and rim-protection value over a role-bucket expectation. Season is the ending year, so 2026 is 2025-26.
:::

### Returns {#load_nba_tracking_value-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | NBA season, ending year (2026 = 2025-26). Regular season totals. |
| `player_id` | Int64 | NBA stats person id. |
| `team_id` | Int64 | NBA stats team id on the player's leaguedashptstats row. |
| `player_name` | String | Player name as stats.nba's tracking tables give it. |
| `position_bucket` | String | Role bucket (guard, wing or big) from the season's stats.nba player positions; every baseline below is computed within it. |
| `gp` | Int64 | Regular-season games played (stats.nba tracking tables). |
| `min` | Float64 | Minutes played (season total); the per-36 columns divide by it. |
| `reb` | Float64 | Rebounds (null when the Rebounding tracking table does not list the player, as for every reb_* and *reb_oe column). |
| `reb_chances` | Float64 | Rebound chances, stats.nba tracking. |
| `reb_baseline_rate` | Float64 | Rebounds per chance in the player's bucket this season (bucket rebounds / bucket chances). |
| `reb_expected` | Float64 | reb_chances x reb_baseline_rate. |
| `reb_oe` | Float64 | Rebounds over expected: reb - reb_expected. Positive = converts more chances than their bucket; sums to 0 within a bucket. |
| `reb_oe_per_36` | Float64 | reb_oe per 36 minutes played. |
| `oreb_oe` | Float64 | Offensive rebounds over expected, the same construction on offensive chances. |
| `dreb_oe` | Float64 | Defensive rebounds over expected, the same construction on defensive chances. |
| `ast` | Float64 | Regular-season assists, season total (stats.nba Passing tracking measure). |
| `passes` | Float64 | Passes made, stats.nba tracking. |
| `ast_baseline_rate` | Float64 | Assists per pass in the player's bucket this season. |
| `ast_expected` | Float64 | passes x ast_baseline_rate. |
| `ast_oe` | Float64 | Assists over expected: ast - ast_expected. Positive = more assists per pass than their bucket. |
| `ast_oe_per_36` | Float64 | ast_oe per 36 minutes played. |
| `ast_pts_created` | Float64 | Points created by the player's assists, as stats.nba's Passing table reports it. |
| `drives` | Float64 | Drives, stats.nba tracking. |
| `drive_pts` | Float64 | Points the player scored on their drives. |
| `drive_baseline_rate` | Float64 | Points per drive in the player's bucket this season. |
| `drive_expected` | Float64 | drives x drive_baseline_rate. |
| `drive_pts_oe` | Float64 | Drive points over expected: drive_pts - drive_expected. Positive = more points per drive than their bucket. |
| `drive_pts_oe_per_36` | Float64 | drive_pts_oe per 36 minutes played. |
| `drive_fta` | Float64 | Free-throw attempts drawn on drives. |
| `rim_pressure` | Float64 | Z-score of drive_fta / drives within the bucket (foul drawing on drives). Null when drives is 0. |
| `drive_ast` | Float64 | Assists on drives. |
| `drive_tov` | Float64 | Turnovers on drives. |
| `cs_fga` | Float64 | Catch-and-shoot field-goal attempts. |
| `cs_pts` | Float64 | Points on catch-and-shoot attempts. |
| `cs_pts_oe` | Float64 | Catch-and-shoot points over expected: cs_pts - cs_fga x the bucket's points per catch-and-shoot attempt. |
| `pu_fga` | Float64 | Pull-up field-goal attempts. |
| `pu_pts` | Float64 | Points on pull-up attempts. |
| `pu_pts_oe` | Float64 | Pull-up points over expected: pu_pts - pu_fga x the bucket's points per pull-up attempt. |
| `shot_diet_delta` | Float64 | cs_pts_oe / cs_fga minus pu_pts_oe / pu_fga, points per attempt. Positive = their edge comes from catch-and-shoot, negative = off the dribble. Null when either attempt count is 0. |
| `touches` | Float64 | Touches, stats.nba tracking. |
| `touch_pts` | Float64 | Points scored (stats.nba Possessions table). |
| `touch_baseline_rate` | Float64 | Points per touch in the player's bucket this season. |
| `touch_expected` | Float64 | touches x touch_baseline_rate. |
| `pts_per_touch_oe` | Float64 | Points over expected from touches: touch_pts - touch_expected, a season total in points (not a per-touch rate, despite the name). |
| `time_of_poss` | Float64 | Time of possession, minutes (stats.nba Possessions table, season total). |
| `time_of_poss_eff` | Float64 | Z-score of touch_pts / time_of_poss within the bucket: scoring per unit of time on the ball. |
| `d_fga` | Float64 | Opponent field-goal attempts at the rim defended by the player (stats.nba Defense table). |
| `d_fgm` | Float64 | Opponent field goals made at the rim on those attempts. |
| `d_fg_pct` | Float64 | Opponent FG% at the rim on those attempts, a fraction (stats.nba's value). |
| `normal_fg_pct` | Float64 | The bucket's rim FG% allowed this season, a fraction (bucket d_fgm / bucket d_fga): the expected rate. |
| `rim_protect_pts_saved` | Float64 | Points saved at the rim: (normal_fg_pct x d_fga - d_fgm) x 2. Positive = held shooters below their bucket's rate. |
| `rim_protect_pts_saved_per_36` | Float64 | rim_protect_pts_saved per 36 minutes played. |

```python
load_nba_tracking_value(seasons=2026)
```

## load_nba_playtype

Release: [nba_playtype](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_playtype) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_playtype/nba_playtype_{season}.parquet`

:::caution[Coverage]
One row per team per season: opponent-adjusted points per possession by Synergy play type and offensive play-type frequencies. Season is the ending year, so 2026 is 2025-26.
:::

### Returns {#load_nba_playtype-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | NBA season, ending year (2026 = 2025-26). Regular season only. |
| `team_id` | Int64 | NBA stats team id. |
| `team_abbreviation` | String | Team abbreviation from the team game log (its latest game that season). |
| `adj_off` | Float64 | Opponent-adjusted offense, points per 100 Synergy-tracked possessions: the sum over play types of off_freq x adj_off_ppp x 100. Higher = better offense. Never null. |
| `adj_def` | Float64 | Opponent-adjusted defense, points allowed per 100 Synergy-tracked defensive possessions, weighted by the team's defensive play-type mix (the seven types with defensive data). Lower = better defense. Never null. |
| `adj_net` | Float64 | adj_off minus adj_def, per 100 Synergy possessions. adj_off covers all 11 play types and adj_def only the 7 with defensive data, so the league mean is positive (+4.8 in 2026): rank teams against each other, not against 0. |
| `adj_off_ppp_Cut` | Float64 | Opponent-adjusted offensive points per possession on cuts (off-ball cuts to the basket): the team's raw PPP shifted by the league PPP minus its opponents' adjusted defensive PPP on the same play type, recentered so the possession-weighted league mean is unchanged. Null when the team has no Synergy row for it. |
| `adj_off_ppp_Handoff` | Float64 | Opponent-adjusted offensive points per possession on hand-offs: the team's raw PPP shifted by the league PPP minus its opponents' adjusted defensive PPP on the same play type, recentered so the possession-weighted league mean is unchanged. Null when the team has no Synergy row for it. |
| `adj_off_ppp_Isolation` | Float64 | Opponent-adjusted offensive points per possession on isolations: the team's raw PPP shifted by the league PPP minus its opponents' adjusted defensive PPP on the same play type, recentered so the possession-weighted league mean is unchanged. Null when the team has no Synergy row for it. |
| `adj_off_ppp_Misc` | Float64 | Opponent-adjusted offensive points per possession on miscellaneous possessions (Synergy's catch-all): the team's raw PPP shifted by the league PPP minus its opponents' adjusted defensive PPP on the same play type, recentered so the possession-weighted league mean is unchanged. Null when the team has no Synergy row for it. |
| `adj_off_ppp_OffRebound` | Float64 | Opponent-adjusted offensive points per possession on offensive-rebound putbacks: the team's raw PPP shifted by the league PPP minus its opponents' adjusted defensive PPP on the same play type, recentered so the possession-weighted league mean is unchanged. Null when the team has no Synergy row for it. |
| `adj_off_ppp_OffScreen` | Float64 | Opponent-adjusted offensive points per possession on plays coming off an off-ball screen: the team's raw PPP shifted by the league PPP minus its opponents' adjusted defensive PPP on the same play type, recentered so the possession-weighted league mean is unchanged. Null when the team has no Synergy row for it. |
| `adj_off_ppp_PRBallHandler` | Float64 | Opponent-adjusted offensive points per possession on pick-and-roll ball-handler plays: the team's raw PPP shifted by the league PPP minus its opponents' adjusted defensive PPP on the same play type, recentered so the possession-weighted league mean is unchanged. Null when the team has no Synergy row for it. |
| `adj_off_ppp_PRRollMan` | Float64 | Opponent-adjusted offensive points per possession on pick-and-roll roll-man plays: the team's raw PPP shifted by the league PPP minus its opponents' adjusted defensive PPP on the same play type, recentered so the possession-weighted league mean is unchanged. Null when the team has no Synergy row for it. |
| `adj_off_ppp_Postup` | Float64 | Opponent-adjusted offensive points per possession on post-ups: the team's raw PPP shifted by the league PPP minus its opponents' adjusted defensive PPP on the same play type, recentered so the possession-weighted league mean is unchanged. Null when the team has no Synergy row for it. |
| `adj_off_ppp_Spotup` | Float64 | Opponent-adjusted offensive points per possession on spot-ups: the team's raw PPP shifted by the league PPP minus its opponents' adjusted defensive PPP on the same play type, recentered so the possession-weighted league mean is unchanged. Null when the team has no Synergy row for it. |
| `adj_off_ppp_Transition` | Float64 | Opponent-adjusted offensive points per possession on transition plays: the team's raw PPP shifted by the league PPP minus its opponents' adjusted defensive PPP on the same play type, recentered so the possession-weighted league mean is unchanged. Null when the team has no Synergy row for it. |
| `adj_def_ppp_Cut` | Float64 | Opponent-adjusted points allowed per possession on cuts (off-ball cuts to the basket). Always null: Synergy publishes no defensive rows for this play type. |
| `adj_def_ppp_Handoff` | Float64 | Opponent-adjusted points allowed per possession on hand-offs (lower = better defense), adjusted for the offenses faced. Null when the team has no defensive Synergy row for it. |
| `adj_def_ppp_Isolation` | Float64 | Opponent-adjusted points allowed per possession on isolations (lower = better defense), adjusted for the offenses faced. Null when the team has no defensive Synergy row for it. |
| `adj_def_ppp_Misc` | Float64 | Opponent-adjusted points allowed per possession on miscellaneous possessions (Synergy's catch-all). Always null: Synergy publishes no defensive rows for this play type. |
| `adj_def_ppp_OffRebound` | Float64 | Opponent-adjusted points allowed per possession on offensive-rebound putbacks. Always null: Synergy publishes no defensive rows for this play type. |
| `adj_def_ppp_OffScreen` | Float64 | Opponent-adjusted points allowed per possession on plays coming off an off-ball screen (lower = better defense), adjusted for the offenses faced. Null when the team has no defensive Synergy row for it. |
| `adj_def_ppp_PRBallHandler` | Float64 | Opponent-adjusted points allowed per possession on pick-and-roll ball-handler plays (lower = better defense), adjusted for the offenses faced. Null when the team has no defensive Synergy row for it. |
| `adj_def_ppp_PRRollMan` | Float64 | Opponent-adjusted points allowed per possession on pick-and-roll roll-man plays (lower = better defense), adjusted for the offenses faced. Null when the team has no defensive Synergy row for it. |
| `adj_def_ppp_Postup` | Float64 | Opponent-adjusted points allowed per possession on post-ups (lower = better defense), adjusted for the offenses faced. Null when the team has no defensive Synergy row for it. |
| `adj_def_ppp_Spotup` | Float64 | Opponent-adjusted points allowed per possession on spot-ups (lower = better defense), adjusted for the offenses faced. Null when the team has no defensive Synergy row for it. |
| `adj_def_ppp_Transition` | Float64 | Opponent-adjusted points allowed per possession on transition plays. Always null: Synergy publishes no defensive rows for this play type. |
| `off_freq_Cut` | Float64 | Share (0-1) of the team's Synergy-tracked offensive possessions that were cuts (off-ball cuts to the basket); the 11 shares sum to 1. Team totals are summed player rows, so players under Synergy's listing minimum are missing. |
| `off_freq_Handoff` | Float64 | Share (0-1) of the team's Synergy-tracked offensive possessions that were hand-offs; the 11 shares sum to 1. Team totals are summed player rows, so players under Synergy's listing minimum are missing. |
| `off_freq_Isolation` | Float64 | Share (0-1) of the team's Synergy-tracked offensive possessions that were isolations; the 11 shares sum to 1. Team totals are summed player rows, so players under Synergy's listing minimum are missing. |
| `off_freq_Misc` | Float64 | Share (0-1) of the team's Synergy-tracked offensive possessions that were miscellaneous possessions (Synergy's catch-all); the 11 shares sum to 1. Team totals are summed player rows, so players under Synergy's listing minimum are missing. |
| `off_freq_OffRebound` | Float64 | Share (0-1) of the team's Synergy-tracked offensive possessions that were offensive-rebound putbacks; the 11 shares sum to 1. Team totals are summed player rows, so players under Synergy's listing minimum are missing. |
| `off_freq_OffScreen` | Float64 | Share (0-1) of the team's Synergy-tracked offensive possessions that were plays coming off an off-ball screen; the 11 shares sum to 1. Team totals are summed player rows, so players under Synergy's listing minimum are missing. |
| `off_freq_PRBallHandler` | Float64 | Share (0-1) of the team's Synergy-tracked offensive possessions that were pick-and-roll ball-handler plays; the 11 shares sum to 1. Team totals are summed player rows, so players under Synergy's listing minimum are missing. |
| `off_freq_PRRollMan` | Float64 | Share (0-1) of the team's Synergy-tracked offensive possessions that were pick-and-roll roll-man plays; the 11 shares sum to 1. Team totals are summed player rows, so players under Synergy's listing minimum are missing. |
| `off_freq_Postup` | Float64 | Share (0-1) of the team's Synergy-tracked offensive possessions that were post-ups; the 11 shares sum to 1. Team totals are summed player rows, so players under Synergy's listing minimum are missing. |
| `off_freq_Spotup` | Float64 | Share (0-1) of the team's Synergy-tracked offensive possessions that were spot-ups; the 11 shares sum to 1. Team totals are summed player rows, so players under Synergy's listing minimum are missing. |
| `off_freq_Transition` | Float64 | Share (0-1) of the team's Synergy-tracked offensive possessions that were transition plays; the 11 shares sum to 1. Team totals are summed player rows, so players under Synergy's listing minimum are missing. |

```python
load_nba_playtype(seasons=2026)
```

## load_nba_groups

Release: [nba_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_groups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_groups/nba_groups.parquet`

:::caution[Coverage]
One season-less file: one row per group lineage (the league, subdivisions, conferences, divisions) with the first and last season it had members. group_id is SDV's own id (e.g. nba:atlantic) and names a lineage: a rename that keeps continuity keeps the id, a new body gets a new one, and notes records each call. Seasons are the ENDING year (2025 = the 2024-25 season).
:::

### Returns {#load_nba_groups-returns}

| col_name | type | description |
|---|---|---|
| `league` | String | League code of the table ("nba"); the prefix of every group_id in it. |
| `group_id` | String | SDV group id, {league}:{slug}. It names a lineage: renames that keep continuity keep the id, and a new body (a new conference, or a merger the sources treat as new) gets a new one. |
| `level` | String | Hierarchy level of the group: "league", "subdivision", "conference" or "division". |
| `first_season` | Int32 | First season in which the group had at least one member (ENDING year: 2025 = the 2024-25 season). |
| `last_season` | Int32 | Last season in which the group had at least one member (ENDING year: 2025 = the 2024-25 season). |
| `notes` | String | Builder notes on the group: the lineage decisions behind its group_id and any source caveats. |

```python
load_nba_groups()
```

## load_nba_group_seasons

Release: [nba_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_groups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_groups/nba_group_seasons.parquet`

:::caution[Coverage]
One season-less file: one row per group per season it existed, with its name, short name, abbreviation and parent group AS OF that season (never today's label applied to the past) and its member count. season is the ENDING year (2025 = the 2024-25 season).
:::

### Returns {#load_nba_group_seasons-returns}

| col_name | type | description |
|---|---|---|
| `league` | String | League code of the table ("nba"); the prefix of every group_id in it. |
| `group_id` | String | SDV group id, {league}:{slug}. It names a lineage: renames that keep continuity keep the id, and a new body (a new conference, or a merger the sources treat as new) gets a new one. |
| `season` | Int32 | Season the row describes (ENDING year: 2025 = the 2024-25 season). |
| `level` | String | Hierarchy level of the group: "league", "subdivision", "conference" or "division". |
| `name` | String | Full name of the group as of that season -- the label in use then, not today's name. |
| `short_name` | String | Short display name of the group as of that season. |
| `abbreviation` | String | Abbreviation of the group as of that season. |
| `parent_group_id` | String | group_id one level up as of that season (division -> conference -> subdivision -> league); null at the top level or where no higher group applied that season. |
| `n_teams` | Int32 | Number of member teams in the group that season. |

```python
load_nba_group_seasons()
```

## load_nba_group_aliases

Release: [nba_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_groups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_groups/nba_group_aliases.parquet`

:::caution[Coverage]
One season-less file: every name, abbreviation, slug and source id that a source (espn, nba_stats, sdv) uses for a group, each with the seasons it is valid for (valid_from / valid_to, inclusive; null = unbounded). Match a source's conference or division label here to reach group_id.
:::

### Returns {#load_nba_group_aliases-returns}

| col_name | type | description |
|---|---|---|
| `league` | String | League code of the table ("nba"); the prefix of every group_id in it. |
| `group_id` | String | SDV group id, {league}:{slug}. It names a lineage: renames that keep continuity keep the id, and a new body (a new conference, or a merger the sources treat as new) gets a new one. |
| `source` | String | Source that uses this label or id (in this table: espn, nba_stats, sdv); "sdv" marks SDV's own labels. |
| `source_id` | String | The source's own id for the group (ESPN group id, NCAA conf_id, CFBD id, MLB division id) when it has one; null otherwise. |
| `name_kind` | String | Kind of label in value: "name", "short_name", "abbreviation", "slug" or "code". |
| `value` | String | The label exactly as the source writes it; match a source's conference or division label against it to reach group_id. |
| `valid_from` | Int32 | First season the alias is valid for, inclusive (ENDING year: 2025 = the 2024-25 season); null = unbounded. |
| `valid_to` | Int32 | Last season the alias is valid for, inclusive (ENDING year: 2025 = the 2024-25 season); null = unbounded (still in use). |

```python
load_nba_group_aliases()
```

## load_nba_odds

Release: [yahoo_nba_odds](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/yahoo_nba_odds) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/yahoo_nba_odds/odds_{season + 1}.parquet`

:::caution[Coverage]
Yahoo's NBA betting lines as captured daily: one row per (snapshot day, game, bet, option), covering money lines, spreads and totals with the share of wagers on each side where Yahoo gives it. An open bet repeats on every as_of_date. Files are named by the season's END year while the season column keeps Yahoo's START year, so seasons=2026 reads odds_2027.parquet and returns season 2026 (the 2026-27 season). Snapshots start on December 16, 2026 and are only added to, so 2026 is the first season.
:::

### Returns {#load_nba_odds-returns}

| col_name | type | description |
|---|---|---|
| `as_of_date` | Date | Day of the snapshot (Date, UTC). An open bet repeats on every snapshot, so filter to one as_of_date before counting. |
| `league` | String | League code ("nba" on every row). |
| `yahoo_game_id` | String | Yahoo game id, "nba.g." and a number ("nba.g.2026121602"). |
| `game_status` | String | Yahoo's status of the game at the snapshot: PREGAME or FINAL. |
| `start_time` | Datetime(time_unit='us', time_zone='UTC') | Scheduled start of the game, in UTC (Datetime). |
| `season` | Int64 | Season of the game as Yahoo keys it (Int64): its START year, 2026 for the 2026-27 season, equal to the loader's seasons argument. The file name and most other NBA tables use the END year. |
| `yahoo_home_team_id` | String | Yahoo team id of the home team ("nba.t.2"). |
| `yahoo_away_team_id` | String | Yahoo team id of the away team ("nba.t.13"). |
| `espn_home_team_id` | Int64 | ESPN team id of the home team (Int64), from the number in Yahoo's id: the two sources number the teams alike. |
| `espn_away_team_id` | Int64 | ESPN team id of the away team (Int64), from the number in Yahoo's id: the two sources number the teams alike. |
| `bet_id` | Int64 | Yahoo id of the bet (Int64); a bet holds two options. |
| `bet_type` | String | MONEY_LINE, SPREAD or OVER_UNDER. |
| `bet_status` | String | AVAILABLE while the bet is offered, CLOSED after. |
| `bet_event_state` | String | Whether the bet is on the game before it starts (PREGAME) or while it is played (LIVE). |
| `provider` | String | Source of the price as Yahoo names it ("ACTION_NETWORK"). |
| `option_id` | Int64 | Yahoo id of the option within the bet (Int64); with as_of_date, yahoo_game_id and bet_id it keys the row. |
| `option_name` | String | The option as Yahoo writes it: the team, with its points in a spread, or the over or under and its total. |
| `yahoo_option_team_id` | String | Yahoo team id the option is on; null in an OVER_UNDER bet. |
| `espn_option_team_id` | Int64 | ESPN team id the option is on (Int64); null in an OVER_UNDER bet. |
| `option_key` | String | "over" or "under" in an OVER_UNDER bet, "points" in a SPREAD; null in a MONEY_LINE. |
| `option_value` | Float64 | Points of a SPREAD option (negative for the favorite) or the total of an OVER_UNDER; null in a MONEY_LINE. |
| `odds_american` | Int64 | American price of the option (Int64). |
| `odds_decimal` | Float64 | Decimal price of the option: what a stake of 1 returns, stake included. |
| `wager_percentage` | Float64 | Share of the wagers on this option, 0 to 100, the two options of a bet adding to 100; null on many bets. |

```python
load_nba_odds(seasons=2026)
```

---
title: "NFL dataset loaders — Other: rosters–rushing"
sidebar_label: "Other: rosters–rushing"
sidebar_position: 14
description: "NFL dataset loaders — Other: rosters–rushing — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NFL dataset loaders — Other: rosters–rushing

## load_nfl_rosters

Release: [rosters](https://github.com/nflverse/nflverse-data/releases/tag/rosters) · asset `https://github.com/nflverse/nflverse-data/releases/download/rosters/roster_{season}.parquet`
### Returns {#load_nfl_rosters-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int32 | NFL season (year) the roster entry applies to. |
| `team` | String | Team abbreviation in the nflverse standard (relocations folded, e.g. 'OAK' -> 'LV', 'SD' -> 'LAC', 'STL' -> 'LA'). |
| `position` | String | Position the player is listed at on the roster (e.g. 'QB', 'WR', 'CB'). |
| `depth_chart_position` | String | Fine-grained depth-chart position label, which may differ from the broader position group. |
| `jersey_number` | Int32 | Uniform (jersey) number the player wears. |
| `status` | String | Roster status code for the player (e.g. 'ACT' active, 'INA' inactive, 'RES' reserve/injured). |
| `full_name` | String | Player's full display name. |
| `first_name` | String | Player's first (given) name. |
| `last_name` | String | Player's last (family) name. |
| `birth_date` | Date | Player's date of birth (YYYY-MM-DD). |
| `height` | Int32 | Player's height in inches. |
| `weight` | Int32 | Player's listed weight in pounds. |
| `college` | String | College or university the player attended. |
| `gsis_id` | String | NFL GSIS player identifier — the canonical nflverse player key used to join across datasets. |
| `espn_id` | String | ESPN player identifier for cross-system joins. |
| `sportradar_id` | String | Sportradar player identifier for cross-system joins. |
| `yahoo_id` | String | Yahoo Sports player identifier for cross-system joins. |
| `rotowire_id` | String | RotoWire player identifier for cross-system joins. |
| `pff_id` | String | Pro Football Focus (PFF) player identifier for cross-system joins. |
| `pfr_id` | String | Pro Football Reference (PFR) player identifier for cross-system joins. |
| `fantasy_data_id` | String | FantasyData player identifier for cross-system joins. |
| `sleeper_id` | String | Sleeper player identifier for cross-system joins. |
| `years_exp` | Int32 | Number of accrued NFL seasons of experience for the player. |
| `headshot_url` | String | URL of the player's headshot image. |
| `ngs_position` | String | Player's position as classified by NFL Next Gen Stats. |
| `week` | Int32 | Week of the season the roster snapshot applies to (weekly rosters only). |
| `game_type` | String | Type of game the roster snapshot applies to (e.g. 'REG', 'POST'). |
| `status_description_abbr` | String | Abbreviated roster status description code from the source feed. |
| `football_name` | String | Player's preferred football (commonly used) first name. |
| `esb_id` | String | Elias Sports Bureau (ESB) player identifier used for official NFL record-keeping. |
| `gsis_it_id` | String | NFL GSIS internal tracking identifier for the player. |
| `smart_id` | String | NFL SMART player identifier (GUID) used across modern NFL data feeds. |
| `entry_year` | Int32 | Calendar year the player first entered the NFL. |
| `rookie_year` | Int32 | Calendar year of the player's rookie season. |
| `draft_club` | String | Team abbreviation of the club that drafted the player. |
| `draft_number` | Int32 | Overall pick number at which the player was selected in the NFL draft. |

```python
load_nfl_rosters(seasons=2024)
```

## load_nfl_weekly_rosters

Release: [weekly_rosters](https://github.com/nflverse/nflverse-data/releases/tag/weekly_rosters) · asset `https://github.com/nflverse/nflverse-data/releases/download/weekly_rosters/roster_weekly_{season}.parquet`
### Returns {#load_nfl_weekly_rosters-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int32 | NFL season (year) the weekly roster snapshot applies to. |
| `team` | String | Team abbreviation in the nflverse standard (relocations folded, e.g. 'OAK' -> 'LV', 'SD' -> 'LAC', 'STL' -> 'LA'). |
| `position` | String | Position the player is listed at on the roster (e.g. 'QB', 'WR', 'CB'). |
| `depth_chart_position` | String | Fine-grained depth-chart position label, which may differ from the broader position group. |
| `jersey_number` | Int32 | Uniform (jersey) number the player wears. |
| `status` | String | Roster status code for the player (e.g. 'ACT' active, 'INA' inactive, 'RES' reserve/injured). |
| `full_name` | String | Player's full display name. |
| `first_name` | String | Player's first (given) name. |
| `last_name` | String | Player's last (family) name. |
| `birth_date` | Date | Player's date of birth (YYYY-MM-DD). |
| `height` | Int32 | Player's height in inches. |
| `weight` | Int32 | Player's listed weight in pounds. |
| `college` | String | College or university the player attended. |
| `gsis_id` | String | NFL GSIS player identifier — the canonical nflverse player key used to join across datasets. |
| `espn_id` | String | ESPN player identifier for cross-system joins. |
| `sportradar_id` | String | Sportradar player identifier for cross-system joins. |
| `yahoo_id` | String | Yahoo Sports player identifier for cross-system joins. |
| `rotowire_id` | String | RotoWire player identifier for cross-system joins. |
| `pff_id` | String | Pro Football Focus (PFF) player identifier for cross-system joins. |
| `pfr_id` | String | Pro Football Reference (PFR) player identifier for cross-system joins. |
| `fantasy_data_id` | String | FantasyData player identifier for cross-system joins. |
| `sleeper_id` | String | Sleeper player identifier for cross-system joins. |
| `years_exp` | Int32 | Number of accrued NFL seasons of experience for the player. |
| `headshot_url` | String | URL of the player's headshot image. |
| `ngs_position` | String | Player's position as classified by NFL Next Gen Stats. |
| `week` | Int32 | Week of the season the weekly roster snapshot applies to. |
| `game_type` | String | Type of game the weekly roster snapshot applies to (e.g. 'REG', 'POST'). |
| `status_description_abbr` | String | Abbreviated roster status description code from the source feed. |
| `football_name` | String | Player's preferred football (commonly used) first name. |
| `esb_id` | String | Elias Sports Bureau (ESB) player identifier used for official NFL record-keeping. |
| `gsis_it_id` | String | NFL GSIS internal tracking identifier for the player. |
| `smart_id` | String | NFL SMART player identifier (GUID) used across modern NFL data feeds. |
| `entry_year` | Int32 | Calendar year the player first entered the NFL. |
| `rookie_year` | Int32 | Calendar year of the player's rookie season. |
| `draft_club` | String | Team abbreviation of the club that drafted the player. |
| `draft_number` | Int32 | Overall pick number at which the player was selected in the NFL draft. |

```python
load_nfl_weekly_rosters(seasons=2024)
```

## load_nfl_depth_charts

Release: [depth_charts](https://github.com/nflverse/nflverse-data/releases/tag/depth_charts) · asset `https://github.com/nflverse/nflverse-data/releases/download/depth_charts/depth_charts_{season}.parquet`
### Returns {#load_nfl_depth_charts-returns}

| col_name | type | description |
|---|---|---|
| `dt` | String | The timestamp (ISO8601-formatted text) indicating when the data record was loaded. Can be used to assign the data set to a specific point in time during the season. |
| `team` | String | NFL team. Uses official abbreviations as per NFL.com |
| `player_name` | String | Full name of player |
| `espn_id` | String | ESPN ID - usual format is an integer with ~5 digits |
| `gsis_id` | String | Game Stats and Info Service ID: the primary ID for play-by-play data. |
| `pos_grp_id` | String | Player position group identifier |
| `pos_grp` | String | Player position group: formation of offense, defense, or special teams |
| `pos_id` | String | Player position identifier |
| `pos_name` | String | Player position name |
| `pos_abb` | String | Player position abbreviation |
| `pos_slot` | Int32 | A number assigned to each position in a formation |
| `pos_rank` | Int32 | Player's rank on depth chart grouped by pos_slot |

```python
load_nfl_depth_charts(seasons=2024)
```

## load_nfl_injuries

Release: [injuries](https://github.com/nflverse/nflverse-data/releases/tag/injuries) · asset `https://github.com/nflverse/nflverse-data/releases/download/injuries/injuries_{season}.parquet`
### Returns {#load_nfl_injuries-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int32 | 4 digit number indicating to which season(s) the specified timeframe belongs to. |
| `season_type` | String | REG or POST indicating if the timeframe belongs to regular or post season. |
| `game_type` | String | The most recent game type of that season that a player appeared on the roster. |
| `team` | String | NFL team. Uses official abbreviations as per NFL.com |
| `week` | Int32 | Season week. |
| `gsis_id` | String | Game Stats and Info Service ID: the primary ID for play-by-play data. |
| `position` | String | Primary position as reported by NFL.com |
| `full_name` | String | Full name as per NFL.com |
| `first_name` | String | First name of player |
| `last_name` | String | Last name of player |
| `report_primary_injury` | String | Primary injury listed on official injury report |
| `report_secondary_injury` | String | Secondary injury listed on official injury report |
| `report_status` | String | Player's status for game on official injury report |
| `practice_primary_injury` | String | Primary injury listed on practice injury report |
| `practice_secondary_injury` | String | Secondary injury listed on practice injury report |
| `practice_status` | String | Player's participation in practice |

```python
load_nfl_injuries(seasons=2024)
```

## load_nfl_snap_counts

Release: [snap_counts](https://github.com/nflverse/nflverse-data/releases/tag/snap_counts) · asset `https://github.com/nflverse/nflverse-data/releases/download/snap_counts/snap_counts_{season}.parquet`
### Returns {#load_nfl_snap_counts-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | String | Ten digit identifier for NFL game. |
| `pfr_game_id` | String | PFR game ID |
| `season` | Int32 | 4 digit number indicating to which season(s) the specified timeframe belongs to. |
| `game_type` | String | The most recent game type of that season that a player appeared on the roster. |
| `week` | Int32 | Season week. |
| `player` | String | Player name |
| `pfr_player_id` | String | ID from Pro Football Reference |
| `position` | String | Primary position as reported by NFL.com |
| `team` | String | NFL team. Uses official abbreviations as per NFL.com |
| `opponent` | String | Opposing team of player |
| `offense_snaps` | Float64 | Number of snaps on offense |
| `offense_pct` | Float64 | Percent of offensive snaps taken |
| `defense_snaps` | Float64 | Number of snaps on defense |
| `defense_pct` | Float64 | Percent of defensive snaps taken |
| `st_snaps` | Float64 | Number of snaps on special teams |
| `st_pct` | Float64 | Percent of special teams snaps taken |

```python
load_nfl_snap_counts(seasons=2024)
```

## load_nfl_ftn_charting

Release: [ftn_charting](https://github.com/nflverse/nflverse-data/releases/tag/ftn_charting) · asset `https://github.com/nflverse/nflverse-data/releases/download/ftn_charting/ftn_charting_{season}.parquet`
### Returns {#load_nfl_ftn_charting-returns}

| col_name | type | description |
|---|---|---|
| `ftn_game_id` | Int32 | FTN game ID |
| `nflverse_game_id` | String | nflverse identifier for games. Format is season, week, away_team, home_team |
| `season` | Int32 | 4 digit number indicating to which season(s) the specified timeframe belongs to. |
| `week` | Int32 | Season week. |
| `ftn_play_id` | Int32 | FTN play ID |
| `nflverse_play_id` | Int32 | Play ID used by nflverse, corresponds to GSIS play ID |
| `starting_hash` | String | hash the ball was place(L = left, M = middle, R = right) |
| `qb_location` | String | pre-snap position of quarterback(U = under center, S = shotgun, P = pistol) |
| `n_offense_backfield` | Int32 | number of players in the backfield at the snap |
| `n_defense_box` | Int32 | Number of defenders aligned in the box at the time of the snap, as charted by FTN Data. |
| `is_no_huddle` | Boolean | no huddle |
| `is_motion` | Boolean | motion occurred on the play before or at the time of the snap |
| `is_play_action` | Boolean | play-action pass |
| `is_screen_pass` | Boolean | screen pass |
| `is_rpo` | Boolean | play is considered run-pass option |
| `is_trick_play` | Boolean | trick play |
| `is_qb_out_of_pocket` | Boolean | quarterback moved out of pocket |
| `is_interception_worthy` | Boolean | interception worthy pass |
| `is_throw_away` | Boolean | quarterback thrown away |
| `read_thrown` | String | read the ball was thrown |
| `is_catchable_ball` | Boolean | catchable ball(defined by throws that are generally on target that are not defended away) |
| `is_contested_ball` | Boolean | contested ball(defined by whether or not the receiver is facing physical contact at the time of the catch) |
| `is_created_reception` | Boolean | created reception(defined by a reception that only occurs due to an exceptional play by the receiver) |
| `is_drop` | Boolean | receiver drop |
| `is_qb_sneak` | Boolean | quarterback sneak |
| `n_blitzers` | Int32 | number of blitzers |
| `n_pass_rushers` | Int32 | number of pass rushers |
| `is_qb_fault_sack` | Boolean | sack that is the fault of the quarterback |
| `date_pulled` | Datetime(time_unit='us', time_zone='UTC') | Date the data was retrieved from the FTN Data API by nflverse jobs |

```python
load_nfl_ftn_charting(seasons=2024)
```

## load_nfl_groups

Release: [nfl_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_groups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nfl_groups/nfl_groups.parquet`

:::caution[Coverage]
One season-less file: one row per group lineage (the league, subdivisions, conferences, divisions) with the first and last season it had members. group_id is SDV's own id (e.g. nfl:afc-east) and names a lineage: a rename that keeps continuity keeps the id, a new body gets a new one, and notes records each call. Seasons are the STARTING year (2025 = the 2025-26 season).
:::

### Returns {#load_nfl_groups-returns}

| col_name | type | description |
|---|---|---|
| `league` | String | League code of the table ("nfl"); the prefix of every group_id in it. |
| `group_id` | String | SDV group id, {league}:{slug}. It names a lineage: renames that keep continuity keep the id, and a new body (a new conference, or a merger the sources treat as new) gets a new one. |
| `level` | String | Hierarchy level of the group: "league", "subdivision", "conference" or "division". |
| `first_season` | Int32 | First season in which the group had at least one member (STARTING year: 2025 = the 2025-26 season). |
| `last_season` | Int32 | Last season in which the group had at least one member (STARTING year: 2025 = the 2025-26 season). |
| `notes` | String | Builder notes on the group: the lineage decisions behind its group_id and any source caveats. |

```python
load_nfl_groups()
```

## load_nfl_group_seasons

Release: [nfl_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_groups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nfl_groups/nfl_group_seasons.parquet`

:::caution[Coverage]
One season-less file: one row per group per season it existed, with its name, short name, abbreviation and parent group AS OF that season (never today's label applied to the past) and its member count. season is the STARTING year (2025 = the 2025-26 season).
:::

### Returns {#load_nfl_group_seasons-returns}

| col_name | type | description |
|---|---|---|
| `league` | String | League code of the table ("nfl"); the prefix of every group_id in it. |
| `group_id` | String | SDV group id, {league}:{slug}. It names a lineage: renames that keep continuity keep the id, and a new body (a new conference, or a merger the sources treat as new) gets a new one. |
| `season` | Int32 | Season the row describes (STARTING year: 2025 = the 2025-26 season). |
| `level` | String | Hierarchy level of the group: "league", "subdivision", "conference" or "division". |
| `name` | String | Full name of the group as of that season -- the label in use then, not today's name. |
| `short_name` | String | Short display name of the group as of that season. |
| `abbreviation` | String | Abbreviation of the group as of that season. |
| `parent_group_id` | String | group_id one level up as of that season (division -> conference -> subdivision -> league); null at the top level or where no higher group applied that season. |
| `n_teams` | Int32 | Number of member teams in the group that season. |

```python
load_nfl_group_seasons()
```

## load_nfl_group_aliases

Release: [nfl_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_groups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nfl_groups/nfl_group_aliases.parquet`

:::caution[Coverage]
One season-less file: every name, abbreviation, slug and source id that a source (espn, nflverse, sdv) uses for a group, each with the seasons it is valid for (valid_from / valid_to, inclusive; null = unbounded). Match a source's conference or division label here to reach group_id.
:::

### Returns {#load_nfl_group_aliases-returns}

| col_name | type | description |
|---|---|---|
| `league` | String | League code of the table ("nfl"); the prefix of every group_id in it. |
| `group_id` | String | SDV group id, {league}:{slug}. It names a lineage: renames that keep continuity keep the id, and a new body (a new conference, or a merger the sources treat as new) gets a new one. |
| `source` | String | Source that uses this label or id (in this table: espn, nflverse, sdv); "sdv" marks SDV's own labels. |
| `source_id` | String | The source's own id for the group (ESPN group id, NCAA conf_id, CFBD id, MLB division id) when it has one; null otherwise. |
| `name_kind` | String | Kind of label in value: "name", "short_name", "abbreviation", "slug" or "code". |
| `value` | String | The label exactly as the source writes it; match a source's conference or division label against it to reach group_id. |
| `valid_from` | Int32 | First season the alias is valid for, inclusive (STARTING year: 2025 = the 2025-26 season); null = unbounded. |
| `valid_to` | Int32 | Last season the alias is valid for, inclusive (STARTING year: 2025 = the 2025-26 season); null = unbounded (still in use). |

```python
load_nfl_group_aliases()
```

## load_nfl_drives

Release: [espn_nfl_drives](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_drives) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nfl_drives/drives_{season}.parquet`

:::caution[Coverage]
One row per ESPN drive, unrolled from each game summary's drives block by sportsdataverse/nfl-data and stamped with game_id, season, week, season_type and nflverse_game_id. Published 2002-2026 (season = START year); the 2026 asset also carries preseason games (season_type 1). start_yard_line and end_yard_line are measured from the home team's goal line, not the offense's; start_text has the offense-readable spot. A season with no asset raises NoDataError.
:::

### Returns {#load_nfl_drives-returns}

| col_name | type | description |
|---|---|---|
| `drive_id` | String | ESPN drive id as text: the ESPN game id followed by the drive's sequence number in the game (e.g. '4018726561' is drive 1 of game 401872656). |
| `team_id` | Int64 | ESPN NFL team id of the offense on the drive (Int64, e.g. 1 for the Atlanta Falcons). |
| `result` | String | ESPN's upper-case drive result code, e.g. 'TD', 'FG', 'PUNT', 'INT', 'DOWNS', 'MISSED FG', 'END OF HALF', 'END OF GAME' (20 distinct values in 2026). |
| `display_result` | String | ESPN's title-case display label for the drive result (e.g. 'Blocked Punt Touchdown', 'End of Half'). |
| `short_display_result` | String | ESPN's short display label for the drive result; identical to result on every 2026 row. |
| `description` | String | ESPN's one-line drive summary of plays, yards and time of possession, e.g. '6 plays, 19 yards, 0:50'. |
| `yards` | Int64 | Net yards the offense gained on the drive, per ESPN; negative when it lost ground (-29 to 99 in 2026). |
| `offensive_plays` | Int64 | ESPN's count of offensive plays on the drive (its offensivePlays field; 0-19 in 2026). |
| `is_score` | Boolean | True when ESPN flags the drive as a scoring drive (isScore): in 2026 the TD, FG and safety results, including scores by the other team such as 'INT TD', 'PUNT TD' and 'FUMBLE, SF'. |
| `start_period` | Int64 | Quarter in which the drive began, 1-4, with 5 for overtime. |
| `start_yard_line` | Int64 | ESPN's 0-100 field position where the drive began, measured from the HOME team's goal line, not the offense's: a home offense at its own 24 reads 24, an away offense at its own 8 reads 92. start_text gives the offense-readable spot. |
| `start_clock` | String | Game clock when the drive began, ESPN display text in M:SS remaining in the quarter. |
| `start_text` | String | ESPN's text spot where the drive began, team abbreviation plus yard line on that team's side (e.g. 'SEA 24'), or '50' at midfield. |
| `end_period` | Int64 | Quarter in which the drive ended, 1-4, with 5 for overtime. |
| `end_yard_line` | Int64 | ESPN's 0-100 field position where the drive ended, in the same home-goal-line frame as start_yard_line (home touchdown drives end at 100, away ones at 0). |
| `end_clock` | String | Game clock when the drive ended, ESPN display text in M:SS remaining; null on 528 of 5,570 drives in 2026, 381 of them drives that ended the half or the game. |
| `time_elapsed` | String | Time of possession of the drive as M:SS display text (e.g. '0:50'; up to '11:48' in 2026). |
| `n_plays` | Int64 | Number of entries in ESPN's raw plays array for the drive (1-27 in 2026); always at least offensive_plays because the array also holds entries ESPN does not count as offensive plays. |
| `game_id` | Int64 | ESPN event id of the game (Int64, e.g. 401872656). |
| `season` | Int64 | NFL season, the STARTING year (2026 = the 2026-27 season, playoffs included). |
| `week` | Int64 | ESPN week number of the game; it restarts at 1 within each season_type (2026: preseason weeks 1-4, regular season 1-14 so far), so pair it with season_type. |
| `season_type` | Int64 | ESPN season type of the game as an integer: 1 preseason, 2 regular season, 3 postseason (the 2026 asset holds 1 and 2 so far). |
| `nflverse_game_id` | String | nflverse game id 'season_week_away_home' from the nfl-raw crosswalk (String, e.g. '2026_01_ARI_LAC'); preseason games use the PRE form, e.g. '2026_PRE1_TEN_SF' for ESPN preseason week 2. |

```python
load_nfl_drives(seasons=2026)
```

## load_nfl_defense_vs_position

Release: [nfl_defense_vs_position](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_defense_vs_position) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nfl_defense_vs_position/defense_vs_position_{season}.parquet`

:::caution[Coverage]
One row per (season, defense team_id, position_group QB / RB / WR / TE): what each NFL defense allowed to that offensive group, sdv-py's defense_vs_position over one season of nfl_model_pbp, regular season + postseason, with groups from the nflverse season roster (nfl-data stage 08). Published 1999-2026 (31 teams before 2002); a season with no asset raises NoDataError. Every _pct reads higher = better defense. unattributed_target_share on the WR / TE rows is the share of passes naming no receiver (at most 0.11 in 1999, 0.044 in 2003, 0.057 in 2026).
:::

### Returns {#load_nfl_defense_vs_position-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (START year, Int64) of the plays, regular season plus postseason. |
| `team_id` | Int64 | ESPN team id (Int64) of the DEFENSE, via nfl-data's vendored crosswalk (the key nfl-data stage 06's tables carry). |
| `pos_team` | String | nflverse abbreviation of the defense from the vendored crosswalk (the current franchise, e.g. 'LV' in 1999). |
| `team_name` | String | The defense's team name from the vendored crosswalk (captured 2026-09-09), today's name (e.g. 'Atlanta Falcons'). |
| `division` | String | The defense's division (e.g. 'NFC South') from the vendored crosswalk: today's alignment, not re-dated for 1999-2001. |
| `conference` | String | 'AFC' or 'NFC' from the vendored crosswalk (today's alignment). |
| `position_group` | String | Offensive group the row's plays belong to: 'QB' (every dropback), 'RB' (RB and FB), 'WR' or 'TE'; carriers and receivers are grouped by nflverse roster position, matched on the gsis id. |
| `plays` | Int64 | Plays counted for the group (play_type pass or run on downs 1-4 with an EPA): for QB every dropback plus QB carries; for RB, WR and TE the carries and named targets of the group's players. A completion to a TE counts for QB and TE. |
| `games` | Int64 | Games in which the defense faced at least one of the group's plays. |
| `epa_per_play_allowed` | Float64 | Mean EPA of the group's plays against this defense; lower is the better defense. WR / TE rows are on targets naming a receiver. |
| `success_rate_allowed` | Float64 | Share (0-1) of the group's plays with EPA > 0; lower is the better defense. |
| `explosive_rate_allowed` | Float64 | Share (0-1) of the group's plays that are explosive: a dropback with EPA >= 2.4 or a carry with EPA >= 1.8; lower is the better defense. |
| `dropbacks` | Int64 | QB rows only (null otherwise): dropbacks faced, pass attempts plus sacks plus scrambles (nflfastR's pass flag). |
| `sack_rate_allowed` | Float64 | QB rows only: sacks per dropback, the rate at which the defense got sacks (0-1). Here HIGHER is the better defense. |
| `carries` | Int64 | RB rows only (null otherwise): designed carries by the season's rostered RBs and FBs (nflfastR's rush flag; a scramble is a dropback). |
| `rush_yards_per_carry_allowed` | Float64 | RB rows only: rushing yards per RB / FB carry (rushing_yards, yards_gained where that is null); lower is the better defense. |
| `targets` | Int64 | WR / TE rows only (null otherwise): non-sack dropbacks naming a receiver of the group. |
| `yards_per_target_allowed` | Float64 | WR / TE rows only: receiving yards per target naming a receiver, an incompletion or interception counting 0; lower is the better defense. |
| `qualified` | Boolean | True when games >= 3; only qualifiers get a _pct. |
| `unattributed_target_share` | Float64 | WR / TE rows only, the same value on both: of the passes thrown against the defense (dropbacks that are neither sacks nor scrambles), the share naming no receiver; null on QB and RB rows. |
| `epa_per_play_allowed_pct` | Float64 | Percentile (0-100) of epa_per_play_allowed among defenses with qualified true in the season's position group, league-wide, Weibull 100 * (n + 1 - rank) / (n + 1); higher = allowed less EPA per play. Null for a non-qualifier, a null metric or a group with under 5 qualifiers. |
| `success_rate_allowed_pct` | Float64 | Percentile (0-100) of success_rate_allowed among defenses with qualified true in the season's position group, league-wide, Weibull 100 * (n + 1 - rank) / (n + 1); higher = allowed fewer successes. Null for a non-qualifier, a null metric or a group with under 5 qualifiers. |
| `explosive_rate_allowed_pct` | Float64 | Percentile (0-100) of explosive_rate_allowed among defenses with qualified true in the season's position group, league-wide, Weibull 100 * (n + 1 - rank) / (n + 1); higher = allowed fewer explosives. Null for a non-qualifier, a null metric or a group with under 5 qualifiers. |
| `sack_rate_allowed_pct` | Float64 | QB rows only. Percentile (0-100) of sack_rate_allowed among defenses with qualified true in the season's position group, league-wide, Weibull 100 * (n + 1 - rank) / (n + 1); higher = sacked the quarterback MORE often (the one reversed column). Null for a non-qualifier, a null metric or a group with under 5 qualifiers. |
| `rush_yards_per_carry_allowed_pct` | Float64 | RB rows only. Percentile (0-100) of rush_yards_per_carry_allowed among defenses with qualified true in the season's position group, league-wide, Weibull 100 * (n + 1 - rank) / (n + 1); higher = allowed fewer yards per carry. Null for a non-qualifier, a null metric or a group with under 5 qualifiers. |
| `yards_per_target_allowed_pct` | Float64 | WR / TE rows only. Percentile (0-100) of yards_per_target_allowed among defenses with qualified true in the season's position group, league-wide, Weibull 100 * (n + 1 - rank) / (n + 1); higher = allowed fewer yards per named target. Null for a non-qualifier, a null metric or a group with under 5 qualifiers. |

```python
load_nfl_defense_vs_position(seasons=2026)
```

## load_nfl_league_averages

Release: [nfl_league_averages](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_league_averages) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nfl_league_averages/league_averages_{season}.parquet`

:::caution[Coverage]
One row per (season, level, entity, category, metric): the mean / median / sd / n baseline of every published metric column of nfl-data's team_summaries, passing, rushing and receiving tables plus the team-game frame behind load_nfl_percentiles (nfl-data stage 06, a port of cfbfastR-cfb-data's league_averages.py). The statistics describe the distribution of team, qualified-player or team-game rows over the population the _rank / _pct columns use, not a pooled per-play rate; regular season only, and level is always 'nfl'. Published 1999-2026; a season with no asset raises NoDataError.
:::

### Returns {#load_nfl_league_averages-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (START year, Int64) the baseline describes (regular season). |
| `level` | String | Tier the row is scoped to; always 'nfl' (the college twin's fbs / p4 / g5 split has no NFL counterpart). |
| `entity` | String | Population the statistics are taken over: 'team' (team_summaries, team_game) or 'player' (passing, rushing, receiving). |
| `category` | String | Source table of the metric: 'team_summaries', 'passing', 'rushing', 'receiving', or 'team_game' (the per-game frame behind load_nfl_percentiles). |
| `metric` | String | Name of the summarized column in that table (e.g. 'EPAplay', 'TEPA'). Ids, ranks, percentiles and sample-size (_n) columns are never metrics. |
| `mean` | Float64 | Unweighted mean of the metric across the qualifying rows with a finite value; averaging 32 teams' EPA/play is not EPA/play over every play league-wide. |
| `median` | Float64 | Median of the metric across the same qualifying, finite rows. |
| `sd` | Float64 | Sample standard deviation (ddof = 1) of the metric across the same rows; null when n == 1. |
| `n` | Int64 | Count of qualifying rows with a finite value the statistics are computed over, the same denominator as the matching _pct column. |
| `qualifier_min` | Float64 | Per-team-game leaderboard gate applied before summarizing a player category: 14.0 dropbacks (passing), 6.25 carries (rushing), 1.875 targets (receiving); null on the team categories. |

```python
load_nfl_league_averages(seasons=2026)
```

## load_nfl_metric_curves

Release: [nfl_metric_curves](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_metric_curves) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nfl_metric_curves/metric_curves_{season}.parquet`

:::caution[Coverage]
One row per (season, entity, metric, down, x bucket): league, team and player rate curves from sdv-py's metric_curves over one season of nfl_model_pbp, regular season + postseason (nfl-data stage 07): FG% by kick distance, completion% and EPA success by air yards, fourth-down conversion by yards to go, success by down x distance. Published 1999-2026; a season with no asset raises NoDataError, and a bucket with no attempt has no row. team_id (an ESPN team id, published as String) is cast to Int64. entity_id stays String: player rows carry the ESPN athlete id re-keyed from the gsis id (kept in gsis_id), but a player with no ESPN match keeps his gsis id there (id_source 'gsis'; no such row in 2026).
:::

### Returns {#load_nfl_metric_curves-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season the curve covers (START year, Int64), regular season plus postseason. |
| `entity_type` | String | 'league' (every attempt), 'team' (the offense, or the kicking team) or 'player' (the passer on the air-yards curves, the kicker on fg_pct_by_distance; the other two curves have no player rows). |
| `entity_id` | String | ESPN team id on team rows; on player rows the ESPN athlete id the producer re-keyed from the gsis id through sdv-py's players master; null on league rows. String; an unmatched player carries his gsis id here instead. |
| `entity_name` | String | nflverse team abbreviation as the pbp carries it on team rows (e.g. 'ATL'; a relocated club's old seasons keep the old abbreviation, such as 'OAK'), the nflfastR player name on player rows (e.g. 'J.Flacco'); null on league rows. |
| `team_id` | Int64 | On player rows, the ESPN team id of the team of most of the player's attempts in that bucket (published as String, cast to Int64); null on league and team rows. |
| `id_source` | String | Id system of entity_id: 'espn', or 'gsis' on a player row whose gsis id has no ESPN match in the players master (none in 2026). |
| `metric` | String | Curve name: 'fg_pct_by_distance', 'cmp_pct_by_air_yards', 'epa_by_air_yards', 'fourth_conv_by_ytg' or 'success_by_down_distance'. |
| `down` | Int64 | Down (1-4) on success_by_down_distance rows, that curve's second axis; null on every other metric. |
| `x_lo` | Float64 | Inclusive lower edge of the bucket, in yards: kick_distance for fg_pct_by_distance, air_yards for the air-yards curves, ydstogo for the fourth-down and down-distance curves. Edges are fixed in metric_curves.BUCKET_EDGES. |
| `x_hi` | Float64 | Exclusive upper edge of the bucket, in the same yards (100 is an open top); an attempt at exactly x_hi falls in the next bucket, and one outside every bucket (e.g. a field goal under 15 yards) is dropped. |
| `attempts` | Int64 | Attempts in the bucket, always at least 1: field-goal attempts, thrown passes (not sacks) with air yards, fourth-down pass / run plays (a penalty-nullified play is excluded), or pass / run plays on downs 1-4. |
| `successes` | Int64 | Attempts in the bucket that succeeded: a made field goal, a completion (cmp_pct_by_air_yards), EPA > 0 (epa_by_air_yards, success_by_down_distance), or a fourth-down rushing / passing first down or offensive touchdown. |
| `rate` | Float64 | successes / attempts (0-1), computed exactly with no smoothing. |
| `epa_per_att` | Float64 | Mean nflfastR EPA of the bucket's attempts that have one; null when none does. |
| `gsis_id` | String | On player rows, the nflfastR gsis id (e.g. '00-0026158') the row was re-keyed from; null on league and team rows. |

```python
load_nfl_metric_curves(seasons=2026)
```

## load_nfl_receiving

Release: [nfl_receiving](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_receiving) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nfl_receiving/receiving_{season}.parquet`

:::caution[Coverage]
One row per receiver per team per regular season (a player traded mid-season has a row for each team): targets, EPA, yards, catch rate and the spread of his per-game EPA, with a rank, percentile and position-group percentile for each leaderboard metric (nfl-data stage 06 over nfl_model_pbp). Targets are thrown passes naming the receiver on pass / run scrimmage plays that stood; in 2003-2008, whose feed names no receiver on incompletions, the producer fills him from the play description as nflfastR does. Ranks and percentiles are among qualifiers, 1.875 targets per team game. Published 1999-2026; a season with no asset raises NoDataError.
:::

### Returns {#load_nfl_receiving-returns}

| col_name | type | description |
|---|---|---|
| `team_id` | Int64 | ESPN team id (Int64) of the team the player's plays were for, via nfl-data's vendored crosswalk; a player traded mid-season has one row per team. |
| `pos_team` | String | nflverse abbreviation of that team from the vendored 32-team crosswalk (the current franchise: a relocated club's old seasons read LV, LAC, LA). |
| `team_name` | String | Team name from the vendored crosswalk (captured 2026-09-09), today's name rather than the season's (e.g. 'Houston Texans'). |
| `division` | String | Division of the team (e.g. 'AFC South') from the vendored crosswalk: today's alignment, not re-dated for 1999-2001. |
| `conference` | String | 'AFC' or 'NFC' from the vendored crosswalk (today's alignment). |
| `season` | Int64 | Season (START year, Int64), regular season only. |
| `player_id` | String | nflverse gsis id of the receiver (String, e.g. '00-0039849'). |
| `receiver_player_name` | String | nflfastR's short name of the receiver (e.g. 'T.Johnson'), the first non-null on his targets for this team. |
| `plays` | UInt32 | Targets: thrown passes (not sacks) naming this receiver on scrimmage plays that stood, for this team; same value as targets. |
| `games` | UInt32 | Games in which the receiver was targeted for this team. |
| `team_games` | UInt32 | Games in which the team had a target in this table, i.e. its regular-season games played; the qualifier gate's denominator. |
| `TEPA` | Float64 | Total EPA summed over the receiver's targets. |
| `EPAplay` | Float64 | EPA per target (TEPA / targets). |
| `yards` | Float64 | Receiving yards on the receiver's catches (nflfastR receiving_yards, yards_gained where that is null); incompletions add nothing. |
| `success` | Float64 | Share (0-1) of the receiver's targets with EPA > 0. |
| `comp` | Float64 | Receptions: targets that were completed passes (Float64 count). |
| `targets` | UInt32 | Targets: thrown passes (not sacks) naming this receiver for this team; 2003-2008 receivers on unnamed incompletions are filled from the play description as nflfastR's clean_pbp does. |
| `passing_td` | Float64 | Receiving touchdowns: targets that were passing touchdowns (nflfastR pass_touchdown; the column keeps the source flag's name). |
| `fumbles` | Float64 | Targets on which nflfastR's fumble flag is set (a fumble occurred on the play; the flag does not say who fumbled). |
| `catchpct` | Float64 | Catch rate, comp / targets (0-1). |
| `playsgame` | Float64 | Targets per game (plays / games). |
| `EPAgame` | Float64 | EPA per game (TEPA / games, the games he was targeted in). |
| `yardsplay` | Float64 | Receiving yards per target (yards / plays). |
| `yardsgame` | Float64 | Receiving yards per game (yards / games). |
| `dispersion_games` | Int64 | Games with at least one target by the player for this team: the sample behind the five dispersion columns (equal to games in this league). |
| `EPAplay_sd` | Float64 | Population sd (ddof = 0) of the player's per-game EPA per target (a game's EPA sum over his targets that game, divided by them) across dispersion_games; null under 3 games. |
| `EPAplay_p10` | Float64 | Floor: 10th percentile of the player's per-game EPA per target across dispersion_games, linear interpolation (R type 7); null under 3 games. |
| `EPAplay_p90` | Float64 | Ceiling: 90th percentile of the player's per-game EPA per target across dispersion_games, linear interpolation (R type 7); null under 3 games. |
| `boom_rate` | Float64 | Share of dispersion_games in which his EPA per target was more than one EPAplay_sd ABOVE his own unweighted per-game mean (not EPAplay); strict, so equal games are neither. Null under 3 games. |
| `bust_rate` | Float64 | Share of dispersion_games in which his EPA per target was more than one EPAplay_sd BELOW his own unweighted per-game mean (not EPAplay); strict. Null under 3 games. |
| `TEPA_rank` | Float64 | Rank of total EPA among this season's qualifiers (targets >= 1.875 x team_games), 1 = highest, ties averaged; null for a non-qualifier or a null metric. |
| `EPAgame_rank` | Float64 | Rank of EPA per game among this season's qualifiers (targets >= 1.875 x team_games), 1 = highest, ties averaged; null for a non-qualifier or a null metric. |
| `EPAplay_rank` | Float64 | Rank of EPA per target among this season's qualifiers (targets >= 1.875 x team_games), 1 = highest, ties averaged; null for a non-qualifier or a null metric. |
| `success_rank` | Float64 | Rank of success rate among this season's qualifiers (targets >= 1.875 x team_games), 1 = highest, ties averaged; null for a non-qualifier or a null metric. |
| `comp_rank` | Float64 | Rank of receptions among this season's qualifiers (targets >= 1.875 x team_games), 1 = highest, ties averaged; null for a non-qualifier or a null metric. |
| `targets_rank` | Float64 | Rank of targets among this season's qualifiers (targets >= 1.875 x team_games), 1 = highest, ties averaged; null for a non-qualifier or a null metric. |
| `catchpct_rank` | Float64 | Rank of catch rate among this season's qualifiers (targets >= 1.875 x team_games), 1 = highest, ties averaged; null for a non-qualifier or a null metric. |
| `yards_rank` | Float64 | Rank of receiving yards among this season's qualifiers (targets >= 1.875 x team_games), 1 = highest, ties averaged; null for a non-qualifier or a null metric. |
| `passing_td_rank` | Float64 | Rank of receiving touchdowns among this season's qualifiers (targets >= 1.875 x team_games), 1 = highest, ties averaged; null for a non-qualifier or a null metric. |
| `fumbles_rank` | Float64 | Rank of fumbles (targets with a fumble) among this season's qualifiers (targets >= 1.875 x team_games), 1 = lowest (low is good), ties averaged; null for a non-qualifier or a null metric. |
| `yardsplay_rank` | Float64 | Rank of yards per target among this season's qualifiers (targets >= 1.875 x team_games), 1 = highest, ties averaged; null for a non-qualifier or a null metric. |
| `yardsgame_rank` | Float64 | Rank of yards per game among this season's qualifiers (targets >= 1.875 x team_games), 1 = highest, ties averaged; null for a non-qualifier or a null metric. |
| `boom_rate_rank` | Float64 | Rank of boom rate among this season's qualifiers (targets >= 1.875 x team_games), 1 = highest, ties averaged; null for a non-qualifier or a null metric. |
| `TEPA_pct` | Float64 | Percentile (0-100) of total EPA among the qualifiers (targets >= 1.875 x team_games) that have it, Weibull 100 * (n + 1 - rank) / (n + 1); higher = better. Null for a non-qualifier. |
| `EPAgame_pct` | Float64 | Percentile (0-100) of EPA per game among the qualifiers (targets >= 1.875 x team_games) that have it, Weibull 100 * (n + 1 - rank) / (n + 1); higher = better. Null for a non-qualifier. |
| `EPAplay_pct` | Float64 | Percentile (0-100) of EPA per target among the qualifiers (targets >= 1.875 x team_games) that have it, Weibull 100 * (n + 1 - rank) / (n + 1); higher = better. Null for a non-qualifier. |
| `success_pct` | Float64 | Percentile (0-100) of success rate among the qualifiers (targets >= 1.875 x team_games) that have it, Weibull 100 * (n + 1 - rank) / (n + 1); higher = better. Null for a non-qualifier. |
| `comp_pct` | Float64 | Percentile (0-100) of receptions among the qualifiers (targets >= 1.875 x team_games) that have it, Weibull 100 * (n + 1 - rank) / (n + 1); higher = better. Null for a non-qualifier. |
| `targets_pct` | Float64 | Percentile (0-100) of targets among the qualifiers (targets >= 1.875 x team_games) that have it, Weibull 100 * (n + 1 - rank) / (n + 1); higher = better. Null for a non-qualifier. |
| `catchpct_pct` | Float64 | Percentile (0-100) of catch rate among the qualifiers (targets >= 1.875 x team_games) that have it, Weibull 100 * (n + 1 - rank) / (n + 1); higher = better. Null for a non-qualifier. |
| `yards_pct` | Float64 | Percentile (0-100) of receiving yards among the qualifiers (targets >= 1.875 x team_games) that have it, Weibull 100 * (n + 1 - rank) / (n + 1); higher = better. Null for a non-qualifier. |
| `passing_td_pct` | Float64 | Percentile (0-100) of receiving touchdowns among the qualifiers (targets >= 1.875 x team_games) that have it, Weibull 100 * (n + 1 - rank) / (n + 1); higher = better. Null for a non-qualifier. |
| `fumbles_pct` | Float64 | Percentile (0-100) of fumbles (targets with a fumble) among the qualifiers (targets >= 1.875 x team_games) that have it, Weibull 100 * (n + 1 - rank) / (n + 1); higher = a lower value (low is good). Null for a non-qualifier. |
| `yardsplay_pct` | Float64 | Percentile (0-100) of yards per target among the qualifiers (targets >= 1.875 x team_games) that have it, Weibull 100 * (n + 1 - rank) / (n + 1); higher = better. Null for a non-qualifier. |
| `yardsgame_pct` | Float64 | Percentile (0-100) of yards per game among the qualifiers (targets >= 1.875 x team_games) that have it, Weibull 100 * (n + 1 - rank) / (n + 1); higher = better. Null for a non-qualifier. |
| `boom_rate_pct` | Float64 | Percentile (0-100) of boom rate among the qualifiers (targets >= 1.875 x team_games) that have it, Weibull 100 * (n + 1 - rank) / (n + 1); higher = better. Null for a non-qualifier. |
| `EPAplay_n` | Int64 | Sample size behind EPAplay: the receiver's targets (0 where EPAplay is null). |
| `success_n` | Int64 | Sample size behind success: the receiver's targets (0 where success is null). |
| `yardsplay_n` | Int64 | Sample size behind yardsplay: the receiver's targets (0 where yardsplay is null). |
| `catchpct_n` | Int64 | Sample size behind catchpct: the receiver's targets (0 where catchpct is null). |
| `EPAgame_n` | Int64 | Sample size behind EPAgame: the games he was targeted in (0 where EPAgame is null). |
| `yardsgame_n` | Int64 | Sample size behind yardsgame: the games he was targeted in (0 where yardsgame is null). |
| `playsgame_n` | Int64 | Sample size behind playsgame: the games he was targeted in (0 where playsgame is null). |
| `fbs_class` | String | Always 'NFL': the college tables' Power / Group classification column, kept so a filter shared with the college tables works. |
| `position_group` | String | Position group from the season's nflverse roster (load_nfl_rosters position, joined on the gsis id): 'QB', 'RB' (RB and FB), 'WR', 'TE' or 'other'; null when the player has no roster row or is listed under two groups. |
| `TEPA_pos_pct` | Float64 | Percentile (0-100) of total EPA among the qualifiers in the same position_group, from their _rank on the same Weibull formula; higher = better. Null for a non-qualifier, a null position_group or a group with under 10 qualifiers. |
| `EPAgame_pos_pct` | Float64 | Percentile (0-100) of EPA per game among the qualifiers in the same position_group, from their _rank on the same Weibull formula; higher = better. Null for a non-qualifier, a null position_group or a group with under 10 qualifiers. |
| `EPAplay_pos_pct` | Float64 | Percentile (0-100) of EPA per target among the qualifiers in the same position_group, from their _rank on the same Weibull formula; higher = better. Null for a non-qualifier, a null position_group or a group with under 10 qualifiers. |
| `success_pos_pct` | Float64 | Percentile (0-100) of success rate among the qualifiers in the same position_group, from their _rank on the same Weibull formula; higher = better. Null for a non-qualifier, a null position_group or a group with under 10 qualifiers. |
| `comp_pos_pct` | Float64 | Percentile (0-100) of receptions among the qualifiers in the same position_group, from their _rank on the same Weibull formula; higher = better. Null for a non-qualifier, a null position_group or a group with under 10 qualifiers. |
| `targets_pos_pct` | Float64 | Percentile (0-100) of targets among the qualifiers in the same position_group, from their _rank on the same Weibull formula; higher = better. Null for a non-qualifier, a null position_group or a group with under 10 qualifiers. |
| `catchpct_pos_pct` | Float64 | Percentile (0-100) of catch rate among the qualifiers in the same position_group, from their _rank on the same Weibull formula; higher = better. Null for a non-qualifier, a null position_group or a group with under 10 qualifiers. |
| `yards_pos_pct` | Float64 | Percentile (0-100) of receiving yards among the qualifiers in the same position_group, from their _rank on the same Weibull formula; higher = better. Null for a non-qualifier, a null position_group or a group with under 10 qualifiers. |
| `passing_td_pos_pct` | Float64 | Percentile (0-100) of receiving touchdowns among the qualifiers in the same position_group, from their _rank on the same Weibull formula; higher = better. Null for a non-qualifier, a null position_group or a group with under 10 qualifiers. |
| `fumbles_pos_pct` | Float64 | Percentile (0-100) of fumbles (targets with a fumble) among the qualifiers in the same position_group, from their _rank on the same Weibull formula; higher = a lower value (low is good). Null for a non-qualifier, a null position_group or a group with under 10 qualifiers. |
| `yardsplay_pos_pct` | Float64 | Percentile (0-100) of yards per target among the qualifiers in the same position_group, from their _rank on the same Weibull formula; higher = better. Null for a non-qualifier, a null position_group or a group with under 10 qualifiers. |
| `yardsgame_pos_pct` | Float64 | Percentile (0-100) of yards per game among the qualifiers in the same position_group, from their _rank on the same Weibull formula; higher = better. Null for a non-qualifier, a null position_group or a group with under 10 qualifiers. |
| `boom_rate_pos_pct` | Float64 | Percentile (0-100) of boom rate among the qualifiers in the same position_group, from their _rank on the same Weibull formula; higher = better. Null for a non-qualifier, a null position_group or a group with under 10 qualifiers. |

```python
load_nfl_receiving(seasons=2026)
```

## load_nfl_rolling_windows

Release: [nfl_rolling_windows](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_rolling_windows) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nfl_rolling_windows/rolling_windows_{season}.parquet`

:::caution[Coverage]
One row per (entity, window_unit, metric, window_n): a player's last-N dropbacks / targets / carries or a team's last-N plays, EPA per play and success rate against the previous N, the season start and the career baseline, from sdv-py's rolling_windows over every espn_nfl_pbp season 2002..season (nfl-data espn stage 64), scrimmage plays on downs 1-4 with an EPA, regular season + postseason, Pro Bowl excluded. Published 2002-2026, each computed through the season's last game in the pbp (as_of_date); a season with no asset raises NoDataError. team_id (an ESPN team id, published as String) is cast to Int64; entity_id (ESPN athlete or team id) stays String, as rolling_windows emits it.
:::

### Returns {#load_nfl_rolling_windows-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season (START year, Int64) the rows run through; only entities with an event in this season appear. |
| `entity_type` | String | 'player' (dropback, target and carry windows) or 'team' (play windows). |
| `entity_id` | String | ESPN athlete id on player rows, ESPN team id on team rows; String, as published and as rolling_windows emits it. |
| `entity_name` | String | Name on the entity's latest event: the player's name as the ESPN pbp carries it (e.g. 'Josh Allen') or the team's display name (e.g. 'Atlanta Falcons'). |
| `team_id` | Int64 | ESPN team id of the offense on the entity's latest event, so a traded player carries his current team (published as String, cast to Int64); equals entity_id on team rows. |
| `metric` | String | Value the window averages: 'epa' (EPA per event) or 'success_rate' (share of events that are an EPA success, the pbp's EPA_success flag). |
| `window_unit` | String | Event the window counts: 'dropback' (the pbp's pass flag, sacks included), 'target', 'carry' (the pbp's rush flag) or 'play' (every counted offensive play of a team). |
| `window_n` | Int64 | Window size in window_unit events: dropback 50 / 100 / 300, target 30 / 60, carry 50 / 100, play 150 / 300 (sdv-py rolling_windows.WINDOWS). |
| `cur` | Float64 | Mean of the entity's last window_n events through the season (over fewer when the history is shorter; see n). |
| `prev` | Float64 | Mean of the window_n events immediately before cur's window; null unless a full window of earlier history (back to 2002) exists. |
| `season_start` | Float64 | Mean of the window_n events immediately before the season began, the entity's form entering it (no event of this season); null unless that full window exists. |
| `career_baseline` | Float64 | Mean of every event before cur's window back to 2002, this season's earlier events included; null unless at least window_n such events exist. |
| `delta_prev` | Float64 | cur minus prev, rounded to 12 decimals; null when prev is. |
| `delta_season` | Float64 | cur minus season_start, rounded to 12 decimals; null when season_start is. |
| `delta_career` | Float64 | cur minus career_baseline, rounded to 12 decimals; null when career_baseline is. |
| `delta_prev_rank` | Int64 | Rank of delta_prev among qualified rows with a prev that share entity_type, window_unit, window_n and metric (1 = biggest riser, ties share the lowest rank); null otherwise. |
| `n` | Int64 | Events in cur's window: window_n, or fewer when the entity's history is shorter. |
| `qualified` | Boolean | True when n equals window_n (the window is full); filter on it before building a hottest list. |
| `last_event_date` | Date | Date of the entity's latest event: its game's kickoff day in US/Eastern (from nfl-raw's ESPN crosswalk). |
| `as_of_date` | Date | Date of the season's latest event (US/Eastern kickoff day), the cutoff every row is computed through; one value per asset. |

```python
load_nfl_rolling_windows(seasons=2026)
```

## load_nfl_rushing

Release: [nfl_rushing](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_rushing) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nfl_rushing/rushing_{season}.parquet`

:::caution[Coverage]
One row per rusher per team per regular season (a player traded mid-season has a row for each team): carries, EPA, yards, yardage tiers, stuff rate, a one-score split and the spread of his per-game EPA, with a rank, percentile and position-group percentile for each leaderboard metric (nfl-data stage 06 over nfl_model_pbp). Carries are designed rushes on pass / run scrimmage plays that stood; a QB scramble is a dropback and is not here. Ranks and percentiles are among qualifiers, 6.25 carries per team game. Published 1999-2026; a season with no asset raises NoDataError.
:::

### Returns {#load_nfl_rushing-returns}

| col_name | type | description |
|---|---|---|
| `team_id` | Int64 | ESPN team id (Int64) of the team the player's plays were for, via nfl-data's vendored crosswalk; a player traded mid-season has one row per team. |
| `pos_team` | String | nflverse abbreviation of that team from the vendored 32-team crosswalk (the current franchise: a relocated club's old seasons read LV, LAC, LA). |
| `team_name` | String | Team name from the vendored crosswalk (captured 2026-09-09), today's name rather than the season's (e.g. 'Houston Texans'). |
| `division` | String | Division of the team (e.g. 'AFC South') from the vendored crosswalk: today's alignment, not re-dated for 1999-2001. |
| `conference` | String | 'AFC' or 'NFC' from the vendored crosswalk (today's alignment). |
| `season` | Int64 | Season (START year, Int64), regular season only. |
| `player_id` | String | nflverse gsis id of the rusher (String, e.g. '00-0039373'). |
| `rusher_player_name` | String | nflfastR's short name of the rusher (e.g. 'A.Estime'), the first non-null on his carries for this team. |
| `plays` | UInt32 | Carries: designed rushes (nflfastR rush_attempt, QB scrambles excluded since they count as dropbacks) on scrimmage plays that stood, for this team. |
| `games` | UInt32 | Games in which the player had a carry for this team. |
| `team_games` | UInt32 | Games in which the team had a carry in this table, i.e. its regular-season games played; the qualifier gate's denominator. |
| `TEPA` | Float64 | Total EPA summed over the player's carries. |
| `EPAplay` | Float64 | EPA per carry (TEPA / carries). |
| `yards` | Float64 | Rushing yards on the player's carries (nflfastR rushing_yards, yards_gained where that is null). |
| `success` | Float64 | Share (0-1) of the player's carries with EPA > 0. |
| `rushing_td` | Float64 | Rushing touchdowns: carries that were rushing touchdowns (nflfastR rush_touchdown). |
| `fumbles` | Float64 | Carries on which nflfastR's fumble flag is set (a fumble occurred on the play; the flag does not say who fumbled). |
| `playsgame` | Float64 | Carries per game (plays / games). |
| `EPAgame` | Float64 | EPA per game (TEPA / games, the games he had a carry in). |
| `yardsplay` | Float64 | Rushing yards per carry (yards / plays). |
| `yardsgame` | Float64 | Rushing yards per game (yards / games). |
| `dispersion_games` | Int64 | Games with at least one carry by the player for this team: the sample behind the five dispersion columns (equal to games in this league). |
| `EPAplay_sd` | Float64 | Population sd (ddof = 0) of the player's per-game EPA per carry (a game's EPA sum over his carries that game, divided by them) across dispersion_games; null under 3 games. |
| `EPAplay_p10` | Float64 | Floor: 10th percentile of the player's per-game EPA per carry across dispersion_games, linear interpolation (R type 7); null under 3 games. |
| `EPAplay_p90` | Float64 | Ceiling: 90th percentile of the player's per-game EPA per carry across dispersion_games, linear interpolation (R type 7); null under 3 games. |
| `boom_rate` | Float64 | Share of dispersion_games in which his EPA per carry was more than one EPAplay_sd ABOVE his own unweighted per-game mean (not EPAplay); strict, so equal games are neither. Null under 3 games. |
| `bust_rate` | Float64 | Share of dispersion_games in which his EPA per carry was more than one EPAplay_sd BELOW his own unweighted per-game mean (not EPAplay); strict. Null under 3 games. |
| `line_yards_share` | Float64 | Share (0-1) of his carries that gained 4 or fewer yards, losses included (Football Outsiders' line cut-point); the three tier shares sum to 1. |
| `second_level_share` | Float64 | Share (0-1) of his carries that gained 5-10 yards (Football Outsiders' second level). |
| `open_field_share` | Float64 | Share (0-1) of his carries that gained 11 or more yards (Football Outsiders' open field). |
| `stuff_rate` | Float64 | Share (0-1) of his carries for 0 or fewer yards; low is good. |
| `EPAplay_one_score` | Float64 | EPA per carry with the score within 8 points at the snap (nflfastR score_differential, the offense's margin before the play); null with no such carry. |
| `EPAplay_one_score_n` | Int64 | Carries behind EPAplay_one_score (score within 8 at the snap). |
| `EPAplay_not_one_score` | Float64 | EPA per carry with the score margin over 8 points at the snap; null with no such carry. |
| `EPAplay_not_one_score_n` | Int64 | Carries behind EPAplay_not_one_score; the two _n columns sum to plays. |
| `TEPA_rank` | Float64 | Rank of total EPA among this season's qualifiers (carries >= 6.25 x team_games), 1 = highest, ties averaged; null for a non-qualifier or a null metric. |
| `EPAgame_rank` | Float64 | Rank of EPA per game among this season's qualifiers (carries >= 6.25 x team_games), 1 = highest, ties averaged; null for a non-qualifier or a null metric. |
| `EPAplay_rank` | Float64 | Rank of EPA per carry among this season's qualifiers (carries >= 6.25 x team_games), 1 = highest, ties averaged; null for a non-qualifier or a null metric. |
| `success_rank` | Float64 | Rank of success rate among this season's qualifiers (carries >= 6.25 x team_games), 1 = highest, ties averaged; null for a non-qualifier or a null metric. |
| `plays_rank` | Float64 | Rank of carries among this season's qualifiers (carries >= 6.25 x team_games), 1 = highest, ties averaged; null for a non-qualifier or a null metric. |
| `yards_rank` | Float64 | Rank of rushing yards among this season's qualifiers (carries >= 6.25 x team_games), 1 = highest, ties averaged; null for a non-qualifier or a null metric. |
| `rushing_td_rank` | Float64 | Rank of rushing touchdowns among this season's qualifiers (carries >= 6.25 x team_games), 1 = highest, ties averaged; null for a non-qualifier or a null metric. |
| `fumbles_rank` | Float64 | Rank of fumbles (carries with a fumble) among this season's qualifiers (carries >= 6.25 x team_games), 1 = lowest (low is good), ties averaged; null for a non-qualifier or a null metric. |
| `yardsplay_rank` | Float64 | Rank of yards per carry among this season's qualifiers (carries >= 6.25 x team_games), 1 = highest, ties averaged; null for a non-qualifier or a null metric. |
| `yardsgame_rank` | Float64 | Rank of yards per game among this season's qualifiers (carries >= 6.25 x team_games), 1 = highest, ties averaged; null for a non-qualifier or a null metric. |
| `boom_rate_rank` | Float64 | Rank of boom rate among this season's qualifiers (carries >= 6.25 x team_games), 1 = highest, ties averaged; null for a non-qualifier or a null metric. |
| `stuff_rate_rank` | Float64 | Rank of stuff rate among this season's qualifiers (carries >= 6.25 x team_games), 1 = lowest (low is good), ties averaged; null for a non-qualifier or a null metric. |
| `TEPA_pct` | Float64 | Percentile (0-100) of total EPA among the qualifiers (carries >= 6.25 x team_games) that have it, Weibull 100 * (n + 1 - rank) / (n + 1); higher = better. Null for a non-qualifier. |
| `EPAgame_pct` | Float64 | Percentile (0-100) of EPA per game among the qualifiers (carries >= 6.25 x team_games) that have it, Weibull 100 * (n + 1 - rank) / (n + 1); higher = better. Null for a non-qualifier. |
| `EPAplay_pct` | Float64 | Percentile (0-100) of EPA per carry among the qualifiers (carries >= 6.25 x team_games) that have it, Weibull 100 * (n + 1 - rank) / (n + 1); higher = better. Null for a non-qualifier. |
| `success_pct` | Float64 | Percentile (0-100) of success rate among the qualifiers (carries >= 6.25 x team_games) that have it, Weibull 100 * (n + 1 - rank) / (n + 1); higher = better. Null for a non-qualifier. |
| `plays_pct` | Float64 | Percentile (0-100) of carries among the qualifiers (carries >= 6.25 x team_games) that have it, Weibull 100 * (n + 1 - rank) / (n + 1); higher = better. Null for a non-qualifier. |
| `yards_pct` | Float64 | Percentile (0-100) of rushing yards among the qualifiers (carries >= 6.25 x team_games) that have it, Weibull 100 * (n + 1 - rank) / (n + 1); higher = better. Null for a non-qualifier. |
| `rushing_td_pct` | Float64 | Percentile (0-100) of rushing touchdowns among the qualifiers (carries >= 6.25 x team_games) that have it, Weibull 100 * (n + 1 - rank) / (n + 1); higher = better. Null for a non-qualifier. |
| `fumbles_pct` | Float64 | Percentile (0-100) of fumbles (carries with a fumble) among the qualifiers (carries >= 6.25 x team_games) that have it, Weibull 100 * (n + 1 - rank) / (n + 1); higher = a lower value (low is good). Null for a non-qualifier. |
| `yardsplay_pct` | Float64 | Percentile (0-100) of yards per carry among the qualifiers (carries >= 6.25 x team_games) that have it, Weibull 100 * (n + 1 - rank) / (n + 1); higher = better. Null for a non-qualifier. |
| `yardsgame_pct` | Float64 | Percentile (0-100) of yards per game among the qualifiers (carries >= 6.25 x team_games) that have it, Weibull 100 * (n + 1 - rank) / (n + 1); higher = better. Null for a non-qualifier. |
| `boom_rate_pct` | Float64 | Percentile (0-100) of boom rate among the qualifiers (carries >= 6.25 x team_games) that have it, Weibull 100 * (n + 1 - rank) / (n + 1); higher = better. Null for a non-qualifier. |
| `stuff_rate_pct` | Float64 | Percentile (0-100) of stuff rate among the qualifiers (carries >= 6.25 x team_games) that have it, Weibull 100 * (n + 1 - rank) / (n + 1); higher = a lower value (low is good). Null for a non-qualifier. |
| `EPAplay_n` | Int64 | Sample size behind EPAplay: the player's carries (0 where EPAplay is null). |
| `success_n` | Int64 | Sample size behind success: the player's carries (0 where success is null). |
| `yardsplay_n` | Int64 | Sample size behind yardsplay: the player's carries (0 where yardsplay is null). |
| `EPAgame_n` | Int64 | Sample size behind EPAgame: the games he had a carry in (0 where EPAgame is null). |
| `yardsgame_n` | Int64 | Sample size behind yardsgame: the games he had a carry in (0 where yardsgame is null). |
| `playsgame_n` | Int64 | Sample size behind playsgame: the games he had a carry in (0 where playsgame is null). |
| `fbs_class` | String | Always 'NFL': the college tables' Power / Group classification column, kept so a filter shared with the college tables works. |
| `position_group` | String | Position group from the season's nflverse roster (load_nfl_rosters position, joined on the gsis id): 'QB', 'RB' (RB and FB), 'WR', 'TE' or 'other'; null when the player has no roster row or is listed under two groups. |
| `TEPA_pos_pct` | Float64 | Percentile (0-100) of total EPA among the qualifiers in the same position_group, from their _rank on the same Weibull formula; higher = better. Null for a non-qualifier, a null position_group or a group with under 10 qualifiers. |
| `EPAgame_pos_pct` | Float64 | Percentile (0-100) of EPA per game among the qualifiers in the same position_group, from their _rank on the same Weibull formula; higher = better. Null for a non-qualifier, a null position_group or a group with under 10 qualifiers. |
| `EPAplay_pos_pct` | Float64 | Percentile (0-100) of EPA per carry among the qualifiers in the same position_group, from their _rank on the same Weibull formula; higher = better. Null for a non-qualifier, a null position_group or a group with under 10 qualifiers. |
| `success_pos_pct` | Float64 | Percentile (0-100) of success rate among the qualifiers in the same position_group, from their _rank on the same Weibull formula; higher = better. Null for a non-qualifier, a null position_group or a group with under 10 qualifiers. |
| `plays_pos_pct` | Float64 | Percentile (0-100) of carries among the qualifiers in the same position_group, from their _rank on the same Weibull formula; higher = better. Null for a non-qualifier, a null position_group or a group with under 10 qualifiers. |
| `yards_pos_pct` | Float64 | Percentile (0-100) of rushing yards among the qualifiers in the same position_group, from their _rank on the same Weibull formula; higher = better. Null for a non-qualifier, a null position_group or a group with under 10 qualifiers. |
| `rushing_td_pos_pct` | Float64 | Percentile (0-100) of rushing touchdowns among the qualifiers in the same position_group, from their _rank on the same Weibull formula; higher = better. Null for a non-qualifier, a null position_group or a group with under 10 qualifiers. |
| `fumbles_pos_pct` | Float64 | Percentile (0-100) of fumbles (carries with a fumble) among the qualifiers in the same position_group, from their _rank on the same Weibull formula; higher = a lower value (low is good). Null for a non-qualifier, a null position_group or a group with under 10 qualifiers. |
| `yardsplay_pos_pct` | Float64 | Percentile (0-100) of yards per carry among the qualifiers in the same position_group, from their _rank on the same Weibull formula; higher = better. Null for a non-qualifier, a null position_group or a group with under 10 qualifiers. |
| `yardsgame_pos_pct` | Float64 | Percentile (0-100) of yards per game among the qualifiers in the same position_group, from their _rank on the same Weibull formula; higher = better. Null for a non-qualifier, a null position_group or a group with under 10 qualifiers. |
| `boom_rate_pos_pct` | Float64 | Percentile (0-100) of boom rate among the qualifiers in the same position_group, from their _rank on the same Weibull formula; higher = better. Null for a non-qualifier, a null position_group or a group with under 10 qualifiers. |
| `stuff_rate_pos_pct` | Float64 | Percentile (0-100) of stuff rate among the qualifiers in the same position_group, from their _rank on the same Weibull formula; higher = a lower value (low is good). Null for a non-qualifier, a null position_group or a group with under 10 qualifiers. |

```python
load_nfl_rushing(seasons=2026)
```

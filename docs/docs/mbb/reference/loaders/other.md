---
title: "MBB dataset loaders — Other"
sidebar_label: "Other"
sidebar_position: 5
description: "MBB dataset loaders — Other — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# MBB dataset loaders — Other

## load_mbb_pbp

Release: [espn_mens_college_basketball_pbp](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_pbp) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_mens_college_basketball_pbp/play_by_play_{season}.parquet` · [dataset page](https://github.com/sportsdataverse/hoopR-mbb-data/blob/main/docs/datasets/pbp.md)

:::caution[Coverage]
Published seasons: every season from the floor except 2004 and 2005, which the release has no asset for; a request for one is skipped with a warning.
:::

### Returns {#load_mbb_pbp-returns}

| col_name | type | description |
|---|---|---|
| `game_play_number` | Int32 | Sequential play number within the game. |
| `id` | Int64 | Id. |
| `play_id` | Int64 | ESPN play id, the same value as id as an Int64, under the name the game-story and win-probability frames use; sdv-py adds it at load when the release does not ship it. |
| `sequence_number` | Int32 | Sequence number representing a shot-possession (V3 PBP). |
| `type_id` | Int32 | Type identifier (numeric). |
| `type_text` | String | Display text for the type field. |
| `text` | String | Text description of the play / record. |
| `away_score` | Int32 | Away team's score after the play. Rebuilt from the scoring plays in feed order when that reaches the official final (score_source 'rebuilt'), otherwise ESPN's per-play value (score_source 'espn'). Seasons published before the repair carry ESPN's per-play value. |
| `home_score` | Int32 | Home team's score after the play. Rebuilt from the scoring plays in feed order when that reaches the official final (score_source 'rebuilt'), otherwise ESPN's per-play value (score_source 'espn'). Seasons published before the repair carry ESPN's per-play value. |
| `period_number` | Int32 | Numeric period (1-4 for quarters; 5+ for OT). |
| `period_display_value` | String | Period display label (e.g. '1st Quarter', 'OT'). |
| `clock_display_value` | String | Game clock display string (e.g. '8:32'). |
| `scoring_play` | Boolean | TRUE if the play resulted in points scored. |
| `score_value` | Int32 | Point value of the play (2 / 3 / 1). |
| `team_id` | Int32 | Unique team identifier. |
| `athlete_id_1` | Int32 | Primary athlete identifier (e.g. shooter). |
| `wallclock` | String | Wallclock. |
| `shooting_play` | Boolean | TRUE if the play was a shooting attempt. |
| `points_attempted` | Int32 | Point value at stake on the shot attempt (3 for threes, 2 for other field goals, 1 for free throws), from the ESPN play type. |
| `short_description` | String | Shortened version of ESPN's play description text, without score context. |
| `athlete_id_2` | Int32 | Secondary athlete identifier (e.g. assister / fouler). |
| `game_id` | Int32 | Unique game identifier. |
| `season` | Int32 | Season year. |
| `season_type` | Int32 | Season type (1=pre-season, 2=regular season, 3=postseason, 4=off-season for ESPN; or string label for WNBA Stats). |
| `home_team_id` | Int32 | Unique identifier for the home team. |
| `home_team_name` | String | Home team name. |
| `home_team_mascot` | String | Home team mascot. |
| `home_team_abbrev` | String | Home team three-letter abbreviation. |
| `home_team_name_alt` | String | Alternate home team name. |
| `away_team_id` | Int32 | Unique identifier for the away team. |
| `away_team_name` | String | Away team name. |
| `away_team_mascot` | String | Away team mascot. |
| `away_team_abbrev` | String | Away team three-letter abbreviation. |
| `away_team_name_alt` | String | Alternate away team name. |
| `game_spread` | Float64 | The home team's line as ESPN gives it (negative = home favored, e.g. -5.5), the negation of home_team_spread. Null when the game has no line. |
| `home_favorite` | Boolean | TRUE when the home team is favored by the line (game_spread < 0, so home_team_spread > 0; a pick'em keeps the stored flag). Null when the game has no line. |
| `game_spread_available` | Boolean | TRUE if a point spread was available. |
| `home_team_spread` | Float64 | The line as the expected home margin (positive = home favored, negative = away favored). Null when the game has no line. |
| `half` | Int32 | Half of the game (1 or 2). |
| `time` | String | Time / clock value. |
| `clock_minutes` | Int32 | Clock minutes split out for convenience. |
| `clock_seconds` | Int32 | Clock seconds split out for convenience. |
| `home_timeout_called` | Boolean | True when the home team called a timeout on the play. |
| `away_timeout_called` | Boolean | True when the away team called a timeout on the play. |
| `lag_period` | Int32 | Period number of the previous play in the same game (period_number shifted forward one row within game_id), and null on each game's first play. |
| `lead_period` | Int32 | Period number of the next play in the same game (period_number shifted back one row within game_id), and null on each game's final play. |
| `lag_half` | Int32 | A lag column on the half |
| `lead_half` | Int32 | A lead column on the half |
| `start_period_seconds_remaining` | Int32 | Seconds left in the current period when the play started, computed as 60 times the game clock minutes plus the seconds, so 1200 at the tip of each 20-minute half and 300 at the start of an overtime. |
| `start_game_seconds_remaining` | Int32 | Seconds remaining in the game at the start of the play. |
| `end_period_seconds_remaining` | Int32 | Seconds left in the period when the play ended. |
| `end_game_seconds_remaining` | Int32 | Seconds remaining in the game at the end of the play. |
| `game_date` | Date | Game date (YYYY-MM-DD). |
| `game_date_time` | Datetime(time_unit='us', time_zone='America/New_York') | Game start date/time (ISO 8601). |
| `coordinate_x` | Float64 | X coordinate on the court (half-court layout). |
| `coordinate_y` | Float64 | Y coordinate on the court (half-court layout). |
| `coordinate_x_raw` | Float64 | X coordinate as returned by the API before any adjustment. |
| `coordinate_y_raw` | Float64 | Y coordinate as returned by the API before any adjustment. |
| `athlete_name_1` | String | Display name of the first athlete in the ESPN play participants (e.g., the shooter on a shot attempt). |
| `athlete_name_2` | String | Display name of the second athlete in the ESPN play participants (e.g., the assisting player), when present. |
| `athlete_name_3` | String | Display name of the third athlete in the ESPN play participants, when present. |
| `media_id` | String | Media identifier (video / image). |
| `score_source` | String | Where this game's home_score/away_score come from: 'rebuilt' (summed from the scoring plays and equal to the official final on the last play) or 'espn' (ESPN's per-play values, kept when the rebuild misses the final or the game has no final). Absent from seasons published before the repair. Select it by name: it is the play-by-play builder's last column, but a release can carry columns after it. |
| `pregame_home_prob` | Float64 | Model's pre-game win probability for the home team (0-1), constant within a game. Present only on assets published with the WP model (2003, 2006-07 to 2019-20 and the 2021+ republishes); absent on other seasons (rules/mbb.yaml#mbb-2003-pbp-wp-columns). |
| `home_win_prob` | Float64 | Estimated probability that the home team wins the game, given at each play, on a 0 to 1 scale where higher favors the home team. |

```python
load_mbb_pbp(seasons=2024)
```

## load_mbb_percentiles

Release: [espn_mens_college_basketball_percentiles](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_percentiles) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_mens_college_basketball_percentiles/percentiles_{season}.parquet`

:::caution[Coverage]
The 1st to 99th percentile of a season's Division I men's team-games: 99 rows a season, one per percentile, one column per team-game rate, built by sportsdataverse.analytics.basketball_percentiles.basketball_percentiles. Each column is ranked on its own, so a row is not one team's game, and a high rung of tov_pct is a turnover-prone game. The rates are the game page's own. Season is the ending year, so 2026 is 2025-26.
:::

### Returns {#load_mbb_percentiles-returns}

| col_name | type | description |
|---|---|---|
| `pctile` | Float64 | Rung of the ladder, 0.01 to 0.99. Every other cell is the value at that quantile of the season's team-games. |
| `pts` | Float64 | Points scored by a team in a game. |
| `possessions` | Float64 | Estimated possessions in the game. |
| `pace` | Float64 | Possessions per 40 minutes. |
| `off_rtg` | Float64 | Points scored per 100 possessions. |
| `net_rtg` | Float64 | Points scored minus points allowed, per 100 possessions. |
| `efg_pct` | Float64 | Effective field-goal percentage as a fraction, (FGM + 0.5 * 3PM) / FGA. |
| `ts_pct` | Float64 | True-shooting percentage as a fraction, points / (2 * (FGA + 0.44 * FTA)). |
| `fg_pct` | Float64 | Field-goal percentage as a fraction. |
| `fg2_pct` | Float64 | Two-point field-goal percentage as a fraction. |
| `fg3_pct` | Float64 | Three-point field-goal percentage as a fraction. |
| `ft_pct` | Float64 | Free-throw percentage as a fraction. |
| `fg3a_rate` | Float64 | Share of field-goal attempts that were threes. |
| `ft_rate` | Float64 | Free-throw attempts per field-goal attempt. |
| `tov_pct` | Float64 | Share of plays ending in a turnover. A high rung is a turnover-prone game, not a good one. |
| `orb_pct` | Float64 | Share of available offensive rebounds the team took. |
| `drb_pct` | Float64 | Share of available defensive rebounds the team took. |
| `ast_pct` | Float64 | Assists per made field goal. |
| `stl_pct` | Float64 | Steals per opponent possession. |
| `blk_pct` | Float64 | Blocks per opponent two-point attempt. |
| `reb` | Float64 | Total rebounds by a team in a game. |
| `ast` | Float64 | Assists by a team in a game. |
| `stl` | Float64 | Steals by a team in a game. |
| `blk` | Float64 | Blocks by a team in a game. |
| `tov` | Float64 | Turnovers by a team in a game. |
| `season` | Int64 | Season end-year (2026 = the 2025-26 season). |
| `team_games` | Int64 | Team-games between Division I teams the ladder ranks. ESPN's box scores cover 88% of them in 2004-05, 96% in the next two seasons and 99% or more from 2007-08. |

```python
load_mbb_percentiles(seasons=2026)
```

## load_mbb_ratings

Release: [mbb_ratings](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mbb_ratings) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mbb_ratings/mbb_ratings_{season}.parquet`
### Returns {#load_mbb_ratings-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year. |
| `team_id` | String | Unique team identifier. |
| `adj_o` | Float64 | Adj o. |
| `adj_d` | Float64 | Adj d. |
| `adj_em` | Float64 | Adj em. |
| `adj_tempo` | Float64 | Opponent-adjusted possessions per 40 minutes, solved by the same fixed point as the efficiency ratings under the additive model that a game's pace is the two teams' tempos less the season's mean. A season asset built before December 2026 counts overtime in full and reads about 0.5 possessions high. |
| `raw_o` | Float64 | Raw o. |
| `raw_d` | Float64 | Raw d. |
| `games` | Int64 | Games played. |
| `rank` | Int64 | Rank. |
| `adj_em_z` | Float64 | Within-season z-score of adj_em, computed as adj_em minus the season mean divided by the season standard deviation, so each season is centered at zero with unit spread. |
| `adj_o_blend` | Float64 | Adjusted offensive efficiency with the season sim's preseason prior blended in: the same fixed point as adj_o, each Division I team shrunk toward last season's regressed rating as if it had played prior_games extra games at it. |
| `adj_d_blend` | Float64 | Adjusted defensive efficiency with the preseason prior blended in, on the same basis as adj_o_blend (lower is better). |
| `adj_em_blend` | Float64 | adj_o_blend - adj_d_blend: the adjusted efficiency margin with the preseason prior, the rating the pregame projection uses. A team with g games is rated about g / (g + prior_games) on this season. |
| `rank_blend` | Int64 | Dense rank of adj_em_blend within the season (1 = best). |
| `prior_games` | Float64 | The preseason prior's weight in games (4 men, 3 women, fit by tools/fit_preseason_prior.py); 0 when the previous season is not released, and the blend then equals the raw rating. The five blend columns are in season assets built after 2026-11-13 (#1193); an asset published before then lacks them until the producer rebuilds it. |

```python
load_mbb_ratings(seasons=2025)
```

## load_mbb_rolling_windows

Release: [espn_mens_college_basketball_rolling_windows](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_rolling_windows) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_mens_college_basketball_rolling_windows/rolling_windows_{season}.parquet`

:::caution[Coverage]
Shooting form in men's college basketball: one row per (player, metric, window size) with the make rate over the player's last 50 and 200 field-goal attempts (fg_pct) and three-point attempts (fg3_pct), next to the attempts just before them, the form entering the season and the career. Built by sportsdataverse.analytics.rolling_windows.rolling_windows from the ESPN shots, counting attempts from earlier seasons. Division I shooters only. entity_id is the ESPN athlete id and team_id the ESPN team id, both cast to Int64: they join athlete_id and team_id in load_mbb_player_boxscore. Filter on qualified before ranking players. Season is the ending year, so 2026 is 2025-26.
:::

### Returns {#load_mbb_rolling_windows-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season the windows run through, as the year it ends in (2026 = 2025-26). |
| `entity_type` | String | Always "player". |
| `entity_id` | Int64 | ESPN athlete id of the shooter (Int64). It follows the player across seasons and schools. |
| `entity_name` | String | Shooter's name from the play-by-play; null on the few rows where ESPN left it out (under 2% of shots a season). |
| `team_id` | Int64 | ESPN team id (Int64) of the shooter's latest counted attempt through the season. |
| `metric` | String | What the row measures: "fg_pct" or "fg3_pct". |
| `window_unit` | String | What the window counts: "fga" (every field-goal attempt) or "fg3a" (three-point attempts), regular season and postseason. |
| `window_n` | Int64 | Window size in attempts (50 or 200), not games. |
| `cur` | Float64 | Make rate over the player's last n attempts through the season (the current window). |
| `prev` | Float64 | Make rate over the window_n attempts just before the current window; null unless that whole window exists. |
| `season_start` | Float64 | Make rate over the last window_n attempts before the season began; null unless the player had taken that many by then. |
| `career_baseline` | Float64 | Make rate over every recorded attempt (2005-06 on) before the current window; null unless there are at least window_n of them. |
| `delta_prev` | Float64 | cur - prev; null when either side is null. |
| `delta_season` | Float64 | cur - season_start; null when either side is null. |
| `delta_career` | Float64 | cur - career_baseline; null when either side is null. |
| `delta_prev_rank` | Int64 | Rank of delta_prev among the season's qualified rows of the same window, 1 = biggest riser; ties share the lowest rank. |
| `n` | Int64 | Attempts the current window holds -- window_n, or fewer for a player who has not taken that many. |
| `qualified` | Boolean | True when n equals window_n. Filter on it before ranking players. |
| `last_event_date` | Date | Date of the player's latest counted attempt through the season. |
| `as_of_date` | Date | Date of the latest counted attempt in the league that season, the date the windows are current through. |
| `id_source` | String | Whose player ids entity_id holds: always "espn". |

```python
load_mbb_rolling_windows(seasons=2026)
```

## load_mbb_shots

Release: [espn_mens_college_basketball_shots](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_shots) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_mens_college_basketball_shots/shots_{season}.parquet` · [dataset page](https://github.com/sportsdataverse/hoopR-mbb-data/blob/main/docs/datasets/shots.md)

:::caution[Coverage]
Published seasons: 2003 and 2006 onward; the release has no 2004 or 2005 asset (the MBB pbp release has the same gap). A request for either is skipped with a warning, and a request for only those returns the documented columns with zero rows. Through 2013 ESPN records a missed shot with score_value 0, so filtering on score_value 2 or 3 keeps makes only (every season reads 100% shooting); take a miss's value from type_text there. From 2014 a miss carries 2 or 3, except some JumpShot rows of 2023 to 2025 that still read 0 or 1 and a few dozen Not Available rows a season from 2019.
:::

### Returns {#load_mbb_shots-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | Int32 | Unique game identifier. |
| `season` | Int32 | Season year. |
| `period_number` | Int32 | Numeric period (1-4 for quarters; 5+ for OT). |
| `clock_display_value` | String | Game clock display string (e.g. '8:32'). |
| `team_id` | Int32 | Unique team identifier. |
| `athlete_id_1` | Int32 | Primary athlete identifier (e.g. shooter). |
| `athlete_id_2` | Int32 | Secondary athlete identifier (e.g. assister / fouler). |
| `type_id` | Int32 | Type identifier (numeric). |
| `type_text` | String | Display text for the type field. |
| `scoring_play` | Boolean | TRUE if the play resulted in points scored. |
| `score_value` | Int32 | Point value of the play (2 / 3 / 1). |
| `coordinate_x` | Float64 | X coordinate on the court (half-court layout). |
| `coordinate_y` | Float64 | Y coordinate on the court (half-court layout). |
| `coordinate_x_raw` | Float64 | X coordinate as returned by the API before any adjustment. |
| `coordinate_y_raw` | Float64 | Y coordinate as returned by the API before any adjustment. |
| `athlete_name_1` | String | Display name of the shooter credited on the attempt in ESPN's play participants. |
| `athlete_name_2` | String | Display name of the second athlete tied to the attempt (typically the assister), when present. |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `team_mascot` | String | Mascot/nickname of the shooting team from ESPN's team record. |
| `team_abbrev` | String | Abbreviation for team. |

```python
load_mbb_shots(seasons=2025)
```

## load_mbb_standings

Release: [espn_mens_college_basketball_standings](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_standings) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_mens_college_basketball_standings/standings_{season}.parquet` · [dataset page](https://github.com/sportsdataverse/hoopR-mbb-data/blob/main/docs/datasets/standings.md)
### Returns {#load_mbb_standings-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int32 | Season year. |
| `group_id` | String | ESPN group id. |
| `group_name` | String | Full name of the conference the team's standings row belongs to (e.g., "Atlantic Coast Conference"). |
| `group_abbreviation` | String | ESPN's abbreviation code for the conference, inconsistently cased and formatted across conferences (e.g., "acc", "aeast", "American"). |
| `group_short_name` | String | Abbreviated conference label ESPN prints in standings tables, such as ACC, Big Ten or Am. East, one value per group_id. |
| `team_id` | Int32 | Unique team identifier. |
| `team_uid` | String | ESPN universal team identifier (UID format 's:40~l:...~t:...'). |
| `team_slug` | String | URL-safe team identifier (e.g. 'lasvegas-aces' / 'aces'). |
| `team_location` | String | Team city or location string. |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `team_display_name` | String | Full team display name. |
| `team_short_display_name` | String | Short team display name (e.g. 'Aces'). |
| `team_color` | String | Team primary color (hex without leading '#'). |
| `team_alternate_color` | String | Team alternate color (hex without leading '#'). |
| `team_logo` | String | Team logo image URL. |
| `stat_name` | String | Stat key. |
| `stat_display_name` | String | Stat display name. |
| `stat_short_display_name` | String | Compact label ESPN uses for the standings statistic in narrow displays (e.g., "PPG", "OPP PPG", "GB"); null for some statistics. |
| `stat_description` | String | ESPN's longer-form label for the standings statistic, which can differ from stat_display_name (streak is described as Current Streak and playoffSeed as Playoff Seed). |
| `stat_abbreviation` | String | Short code ESPN prints for the standings statistic in a table header, such as W, L, PCT, GB or STRK; it diverges from stat_short_display_name for playoff seed and the home and conference record rows. |
| `stat_type` | String | Stat type code (e.g. "win", "loss"). |
| `display_value` | String | Display-formatted value. |
| `value` | Float64 | Numeric or string value field. |

```python
load_mbb_standings(seasons=2025)
```

## load_mbb_rosters

Release: [espn_mens_college_basketball_rosters](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_rosters) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_mens_college_basketball_rosters/rosters_{season}.parquet` · [dataset page](https://github.com/sportsdataverse/hoopR-mbb-data/blob/main/docs/datasets/rosters.md)
### Returns {#load_mbb_rosters-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int32 | Season year. |
| `team_id` | Int32 | Unique team identifier. |
| `team_slug` | String | URL-safe team identifier (e.g. 'lasvegas-aces' / 'aces'). |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `team_display_name` | String | Full team display name. |
| `team_short_display_name` | String | Short team display name (e.g. 'Aces'). |
| `team_color` | String | Team primary color (hex without leading '#'). |
| `team_alternate_color` | String | Team alternate color (hex without leading '#'). |
| `team_logo` | String | Team logo image URL. |
| `athlete_id` | Int32 | Unique athlete identifier (ESPN). |
| `uid` | String | ESPN UID string. |
| `guid` | String | Stable cross-league team GUID. |
| `full_name` | String | Player's full name. |
| `display_name` | String | Display name. |
| `short_name` | String | Short display name. |
| `first_name` | String | Player's first name. |
| `last_name` | String | Player's last name. |
| `jersey` | String | Jersey number worn by the player. |
| `position_abbreviation` | String | Position abbreviation ('G' / 'F' / 'C'). |
| `position_name` | String | Listed roster position ('Guard', 'Forward', 'Center'). |
| `position_id` | String | Unique position identifier. |
| `height` | String | Player height (string e.g. '6-2' or inches). |
| `weight` | String | Player weight in pounds. |
| `age` | String | Player age (in years). |
| `date_of_birth` | String | Date of birth (YYYY-MM-DD). |
| `birth_place_city` | String | Birth place city. |
| `birth_place_state` | String | Birth place state. |
| `birth_place_country` | String | Birth place country. |
| `experience_years` | String | Experience years. |
| `experience_display_value` | String | Experience display value. |
| `headshot_href` | String | Headshot image URL. |
| `headshot_alt` | String | Alternative-text label for the headshot. |
| `link_web` | String | Web link / URL. |
| `status_id` | String | Status identifier. |
| `status_name` | String | Status label. |
| `status_type` | String | Status type. |

```python
load_mbb_rosters(seasons=2025)
```

## load_mbb_officials

Release: [espn_mens_college_basketball_officials](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_officials) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_mens_college_basketball_officials/officials_{season}.parquet` · [dataset page](https://github.com/sportsdataverse/hoopR-mbb-data/blob/main/docs/datasets/officials.md)

:::caution[Coverage]
Published seasons: every season from the floor except 2010, which the release has no asset for; a request for one is skipped with a warning.
:::

### Returns {#load_mbb_officials-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int32 | Season year. |
| `game_id` | Int32 | Unique game identifier. |
| `official_full_name` | String | Full name of the game official as published in ESPN's gameInfo officials list; in this release it is byte-identical to official_display_name on every row. |
| `official_display_name` | String | Display form of the official's name used by ESPN's game feed, which duplicates official_full_name for all 18,284 rows of the 2025 release. |
| `official_position` | String | ESPN's role label for the crew member, which is the constant Referee for every men's college basketball official in this release rather than a distinct crew chief or umpire designation. |
| `official_position_id` | Int32 | ESPN's numeric code for the official's role, constant at 40 (Referee) across the entire men's college basketball officials release. |
| `official_order` | Int32 | Position of the official within the game's listed officiating crew. |

```python
load_mbb_officials(seasons=2025)
```

## load_mbb_game_rosters

Release: [espn_mens_college_basketball_game_rosters](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_mens_college_basketball_game_rosters) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_mens_college_basketball_game_rosters/game_rosters_{season}.parquet` · [dataset page](https://github.com/sportsdataverse/hoopR-mbb-data/blob/main/docs/datasets/game_rosters.md)
### Returns {#load_mbb_game_rosters-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int32 | Season year. |
| `game_id` | Int32 | Unique game identifier. |
| `team_id` | Int32 | Unique team identifier. |
| `team_slug` | String | URL-safe team identifier (e.g. 'lasvegas-aces' / 'aces'). |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `team_display_name` | String | Full team display name. |
| `home_away` | String | Game venue label ('home' or 'away'). |
| `athlete_id` | Int32 | Unique athlete identifier (ESPN). |
| `athlete_uid` | String | ESPN athlete UID (universal identifier). |
| `athlete_guid` | String | ESPN athlete GUID. |
| `athlete_display_name` | String | Athlete display name (full). |
| `athlete_short_name` | String | Athlete short display name. |
| `athlete_first_name` | String | Player's first (given) name. It is null on every row of the 2025 file; use athlete_display_name instead. |
| `athlete_last_name` | String | Player's last (family) name. It is null on every row of the 2025 file; use athlete_display_name instead. |
| `athlete_jersey` | String | Athlete jersey number. |
| `athlete_position` | String | Athlete position. |
| `athlete_headshot` | String | URL of the player's ESPN headshot image, whose filename is the athlete_id (verified equal for all 190,365 non-null rows in 2025); null when ESPN publishes no photo for that player. |
| `starter` | Boolean | TRUE if the player was in the starting lineup; FALSE otherwise. |
| `did_not_play` | Boolean | TRUE if the player did not appear in the game. |
| `active` | Boolean | TRUE if the row represents an active record (player / team / season). |
| `ejected` | Boolean | TRUE if the player was ejected from the game. |
| `reason` | String | Reason. |

```python
load_mbb_game_rosters(seasons=2025)
```

## load_mbb_groups

Release: [mbb_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mbb_groups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mbb_groups/mbb_groups.parquet`

:::caution[Coverage]
One season-less file: one row per group lineage (the league, subdivisions, conferences, divisions) with the first and last season it had members. group_id is SDV's own id (e.g. mbb:big-east) and names a lineage: a rename that keeps continuity keeps the id, a new body gets a new one, and notes records each call. Seasons are the ENDING year (2025 = the 2024-25 season).
:::

### Returns {#load_mbb_groups-returns}

| col_name | type | description |
|---|---|---|
| `league` | String | League code of the table ("mbb"); the prefix of every group_id in it. |
| `group_id` | String | SDV group id, {league}:{slug}. It names a lineage: renames that keep continuity keep the id, and a new body (a new conference, or a merger the sources treat as new) gets a new one. |
| `level` | String | Hierarchy level of the group: "league", "subdivision", "conference" or "division". |
| `first_season` | Int32 | First season in which the group had at least one member (ENDING year: 2025 = the 2024-25 season). |
| `last_season` | Int32 | Last season in which the group had at least one member (ENDING year: 2025 = the 2024-25 season). |
| `notes` | String | Builder notes on the group: the lineage decisions behind its group_id and any source caveats. |

```python
load_mbb_groups()
```

## load_mbb_group_seasons

Release: [mbb_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mbb_groups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mbb_groups/mbb_group_seasons.parquet`

:::caution[Coverage]
One season-less file: one row per group per season it existed, with its name, short name, abbreviation and parent group AS OF that season (never today's label applied to the past) and its member count. season is the ENDING year (2025 = the 2024-25 season).
:::

### Returns {#load_mbb_group_seasons-returns}

| col_name | type | description |
|---|---|---|
| `league` | String | League code of the table ("mbb"); the prefix of every group_id in it. |
| `group_id` | String | SDV group id, {league}:{slug}. It names a lineage: renames that keep continuity keep the id, and a new body (a new conference, or a merger the sources treat as new) gets a new one. |
| `season` | Int32 | Season the row describes (ENDING year: 2025 = the 2024-25 season). |
| `level` | String | Hierarchy level of the group: "league", "subdivision", "conference" or "division". |
| `name` | String | Full name of the group as of that season -- the label in use then, not today's name. |
| `short_name` | String | Short display name of the group as of that season. |
| `abbreviation` | String | Abbreviation of the group as of that season. |
| `parent_group_id` | String | group_id one level up as of that season (division -> conference -> subdivision -> league); null at the top level or where no higher group applied that season. |
| `n_teams` | Int32 | Number of member teams in the group that season. |

```python
load_mbb_group_seasons()
```

## load_mbb_group_aliases

Release: [mbb_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mbb_groups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mbb_groups/mbb_group_aliases.parquet`

:::caution[Coverage]
One season-less file: every name, abbreviation, slug and source id that a source (espn, kenpom, ncaa, sdv) uses for a group, each with the seasons it is valid for (valid_from / valid_to, inclusive; null = unbounded). Match a source's conference or division label here to reach group_id.
:::

### Returns {#load_mbb_group_aliases-returns}

| col_name | type | description |
|---|---|---|
| `league` | String | League code of the table ("mbb"); the prefix of every group_id in it. |
| `group_id` | String | SDV group id, {league}:{slug}. It names a lineage: renames that keep continuity keep the id, and a new body (a new conference, or a merger the sources treat as new) gets a new one. |
| `source` | String | Source that uses this label or id (in this table: espn, kenpom, ncaa, sdv); "sdv" marks SDV's own labels. |
| `source_id` | String | The source's own id for the group (ESPN group id, NCAA conf_id, CFBD id, MLB division id) when it has one; null otherwise. |
| `name_kind` | String | Kind of label in value: "name", "short_name", "abbreviation", "slug" or "code". |
| `value` | String | The label exactly as the source writes it; match a source's conference or division label against it to reach group_id. |
| `valid_from` | Int32 | First season the alias is valid for, inclusive (ENDING year: 2025 = the 2024-25 season); null = unbounded. |
| `valid_to` | Int32 | Last season the alias is valid for, inclusive (ENDING year: 2025 = the 2024-25 season); null = unbounded (still in use). |

```python
load_mbb_group_aliases()
```

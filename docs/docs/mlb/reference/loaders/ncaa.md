---
title: "MLB dataset loaders — NCAA (stats.ncaa.org)"
sidebar_label: "NCAA (stats.ncaa.org)"
sidebar_position: 2
description: "MLB dataset loaders — NCAA (stats.ncaa.org) — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# MLB dataset loaders — NCAA (stats.ncaa.org)

## load_ncaa_baseball_pbp

Release: [ncaa_baseball_pbp](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_pbp) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_baseball_pbp/ncaa_baseball_pbp_{season}.parquet`

:::caution[Coverage]
All seasons were parsed again from the play text on 2026-12-30. The 1,687 games with no play text (1,641 in 2019, 46 in 2017) have one row each and no plays. Game g4367066 (2017) repeats the first 31 plays of g4370643, probably a game that was stopped and finished later. To parse the plays again with the installed version, pass one game's rows at a time to decompose_college_baseball_plays: it judges the page's tense from the whole list.
:::

### Returns {#load_ncaa_baseball_pbp-returns}

| col_name | type | description |
|---|---|---|
| `contest_id` | String | NCAA contest identifier for the game the play belongs to, holding the same value as `game_key`. |
| `inning` | Int64 | Inning in which the play occurred, starting at 1 and going above 9 in extra innings. |
| `inning_top_bot` | String | Half of the inning in which the play occurred: `top` or `bot` (bottom). |
| `batting` | String | Name of the team at bat on the play. |
| `fielding` | String | Name of the team in the field on the play. |
| `play_number` | Int64 | Sequence number of the play within the game. It can skip numbers (2019-2023, most often in 2021-2023), because rows that only gave an inning's totals are left out, so don't use it to count plays. |
| `score_away` | Int64 |  |
| `score_home` | Int64 |  |
| `batter` | String | MLBAM player id of the batter. |
| `play_type` | String | Play category the NCAA baseball parser classified from the play text: single, double, triple, home_run, strikeout, walk, hit_by_pitch, groundout, flyout, lineout, out, double_play, fielders_choice, reached_on_error, stolen_base, wild_pitch, passed_ball, runner_advance, substitution, other, or unknown when the clause could not be classified. |
| `hit_trajectory` | String | Batted-ball trajectory: one of ground, line, fly, pop, foul. |
| `fielded_position` | String | Fielder who starts the play as a short code (e.g. 'ss', 'cf'), or where the ball went when the text names no fielder (e.g. 'left field'); nearly always null when the batter reached on an error, whose fielder is in error_position. |
| `is_hit` | Boolean | Whether the plate appearance resulted in a hit. |
| `is_out` | Boolean | Whether the play recorded at least one out. |
| `strikeout_type` | String | How the strikeout ended: 'swinging' or 'looking'. |
| `is_sacrifice` | Boolean | Whether the play was scored as a sacrifice. |
| `sac_type` | String | Kind of sacrifice when one was scored: 'fly' or 'bunt'. |
| `is_double_play` | Boolean | Whether the play resulted in a double play. |
| `rbi` | Int64 | Runs batted in credited to the batter on the play. |
| `count_balls` | Int64 | Ball count when the plate appearance resolved. |
| `count_strikes` | Int64 | Strike count when the plate appearance resolved. |
| `pitch_sequence` | String | Per-pitch result string for the plate appearance (e.g. 'BBKKS'), one character per pitch. |
| `error_position` | String | Fielding position credited with the error, as the feed labels it (e.g. 'ss', 'rf', 'c'). |
| `unearned` | Boolean | Whether the run(s) on the play were scored as unearned. |
| `runs_scored` | Int64 | Runs that scored on the play. |
| `scoring_runners` | List(String) | List of runner names who scored on the play. |
| `runners_advanced` | List(String) | List of 'runner->base' strings describing each runner's advance on the play. |
| `outs_on_play` | Int64 | Number of outs recorded on the play (0-3). |
| `is_scoring_play` | Boolean | Flag indicating that the play put points on the board (1 = scoring play, 0 = not). |
| `description` | String | Long-form description text. |
| `source` | String | Where the row came from: "capture" when parsed from the saved stats.ncaa.org page, "legacy_r" when carried over from the older R-built files (2017 to 2023 only). |
| `espn_game_id` | String |  |
| `game_key` | String | NCAA contest identifier for the game the row belongs to; the join key to the other ncaa_baseball_* tables. |
| `game_date` | String | Game date (YYYY-MM-DD). |
| `location` | String | Team city/region (e.g. "Los Angeles"). |
| `attendance` | Int64 | Reported attendance (NA on the redesigned page). |
| `season` | Int64 | Season year. |

```python
load_ncaa_baseball_pbp(seasons=2023)
```

## load_ncaa_baseball_schedule

Release: [ncaa_baseball_schedules](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_schedules) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_baseball_schedules/ncaa_baseball_schedule_{season}.parquet`
### Returns {#load_ncaa_baseball_schedule-returns}

| col_name | type | description |
|---|---|---|
| `team_id` | String | Unique ESPN team identifier. |
| `team_name` | String | Team name. |
| `date` | String | Date in YYYY-MM-DD format. |
| `game_number` | Int64 | Game number within a doubleheader. |
| `opponent_id` | String | Unique identifier for opponent. |
| `opponent` | String |  |
| `result` | String | Win/loss/tie result for `team_id`. |
| `outcome` | String | Result for the team the row is keyed to: 'W', 'L' or 'T'. |
| `team_score` | Int64 | Team's score / final score. |
| `opponent_score` | Int64 | Opponent score. |
| `contest_id` | String | Unique identifier for the game, issued by the NCAA. |
| `attendance` | Int64 | Reported attendance (NA on the redesigned page). |
| `division` | Int64 | NCAA division (1, 2, 3). |
| `season` | Int64 | Season year. |

```python
load_ncaa_baseball_schedule(seasons=2023)
```

## load_ncaa_baseball_teams

Release: [ncaa_baseball_teams](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_teams) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_baseball_teams/ncaa_baseball_teams_{season}.parquet`
### Returns {#load_ncaa_baseball_teams-returns}

| col_name | type | description |
|---|---|---|
| `team_id` | String | Unique ESPN team identifier. |
| `team_name` | String | Team name. |
| `division` | Int64 | NCAA division (1, 2, 3). |
| `season` | Int64 | Season year. |

```python
load_ncaa_baseball_teams(seasons=2025)
```

## load_ncaa_baseball_rosters

Release: [ncaa_baseball_rosters](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_rosters) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_baseball_rosters/ncaa_baseball_rosters_{season}.parquet`
### Returns {#load_ncaa_baseball_rosters-returns}

| col_name | type | description |
|---|---|---|
| `team_id` | String | Unique ESPN team identifier. |
| `team_name` | String | Team name. |
| `player_id` | String | stats.ncaa.org player identifier. |
| `player_name` | String | Player name. |
| `jersey` | String | Jersey number worn by the player. |
| `statcrew_jersey` | String | StatCrew jersey number; present in the schema but entirely unpopulated in the published asset. |
| `player_class` | String | Class year as the feed reports it (Fr., So., Jr., Sr.); '---' when unreported. |
| `position` | String | Position the NCAA baseball feed reports for the player. |
| `height` | String | Height (feet and inches). |
| `weight` | Int64 | Weight in pounds. |
| `hometown` | String |  |
| `high_school` | String | High school the player attended, as listed on the roster (e.g., "East Ridge"); sometimes includes the city and state, and null when not reported. |
| `games_played` | Int64 | Games played. |
| `games_started` | Int64 | Games the player started in the season. |
| `season` | Int64 | Season year. |

```python
load_ncaa_baseball_rosters(seasons=2025)
```

## load_ncaa_baseball_linescore

Release: [ncaa_baseball_linescore](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_linescore) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_baseball_linescore/ncaa_baseball_linescore_{season}.parquet`
### Returns {#load_ncaa_baseball_linescore-returns}

| col_name | type | description |
|---|---|---|
| `contest_id` | String | NCAA contest identifier for the game, the same value as `game_key`. |
| `team` | String | Team. |
| `home_away` | String | Venue label for the team ('home' or 'away'). |
| `inning` | String | Inning that the row's `runs` value covers, stored as text. |
| `runs` | Int64 | Runs the team scored in the inning given by `inning`. |
| `runs_total` | Int64 | Total runs scored by the team across the whole game. |
| `hits` | Int64 | Total hits by the team across the whole game, not just the row's inning. |
| `errors` | Int64 | Total errors charged to the team across the whole game, not just the row's inning. |
| `game_date` | String | Game date (YYYY-MM-DD). |
| `venue` | String |  |
| `attendance` | Int64 | Reported attendance (NA on the redesigned page). |
| `source` | String | Where the row came from: "capture" when parsed from the saved stats.ncaa.org page, "legacy_r" when carried over from the older R-built files (2017 to 2023 only). |
| `espn_game_id` | String |  |
| `game_key` | String | NCAA contest identifier for the game the row belongs to; the join key to the other ncaa_baseball_* tables. |
| `location` | String | Team city/region (e.g. "Los Angeles"). |
| `season` | Int64 | Season year. |

```python
load_ncaa_baseball_linescore(seasons=2025)
```

## load_ncaa_baseball_team_stats

Release: [ncaa_baseball_team_stats](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_team_stats) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_baseball_team_stats/ncaa_baseball_team_stats_{season}.parquet`
### Returns {#load_ncaa_baseball_team_stats-returns}

| col_name | type | description |
|---|---|---|
| `contest_id` | String | NCAA contest identifier for the game the row belongs to, matching `game_key`. |
| `category` | String | Category label. |
| `stat` | String |  |
| `period` | String | Inning number. |
| `away_team` | String | Away team name. |
| `away_value` | String | Away team's value for the stat named by the row, as a string (the table is long/tidy, one stat per row). |
| `home_team` | String | Home team name. |
| `home_value` | String | Home team's value for the stat named by the row, as a string (the table is long/tidy, one stat per row). |
| `source` | String | Where the row came from: "capture" when parsed from the saved stats.ncaa.org page, "legacy_r" when carried over from the older R-built files (2017 to 2023 only). |
| `espn_game_id` | String |  |
| `game_key` | String | NCAA contest identifier for the game the row belongs to; the join key to the other ncaa_baseball_* tables. |
| `game_date` | String | Game date (YYYY-MM-DD). |
| `location` | String | Team city/region (e.g. "Los Angeles"). |
| `attendance` | Int64 | Reported attendance (NA on the redesigned page). |
| `season` | Int64 | Season year. |

```python
load_ncaa_baseball_team_stats(seasons=2025)
```

## load_ncaa_baseball_player_stats

Release: [ncaa_baseball_player_stats](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_player_stats) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_baseball_player_stats/ncaa_baseball_player_stats_{season}.parquet`
### Returns {#load_ncaa_baseball_player_stats-returns}

| col_name | type | description |
|---|---|---|
| `contest_id` | String | NCAA contest identifier for the game the row belongs to, the same id as `game_key`. |
| `team_id` | String | stats.ncaa.org id of the team that season, as in load_ncaa_baseball_rosters() (which lacks some lower-division opponents); null for an opponent outside the NCAA. |
| `number` | String | Jersey number. |
| `name` | String | Display name. |
| `position` | String | Position the NCAA baseball feed reports for the player. |
| `r` | String | Runs scored by the batter on batting rows, or runs allowed by the pitcher on pitching rows. |
| `ab` | String | At-bats by the batter. |
| `h` | String | Hits by the batter on batting rows, or hits allowed by the pitcher on pitching rows. |
| `2b` | String | Doubles hit by the batter. |
| `3b` | String | Triples hit by the batter. |
| `tb` | String | Total bases accumulated by the batter. |
| `hr` | String | Home runs hit by the batter over the covered sample. |
| `rbi` | String | Runs batted in by the batter. |
| `bb` | String | Bases on balls (walks) drawn by the batter on batting rows, or allowed by the pitcher on pitching rows. |
| `hbp` | String | Times the batter was hit by a pitch. |
| `sf` | String | Sacrifice flies hit by the batter. |
| `sh` | String | Sacrifice hits (bunts) laid down by the batter. |
| `k` | String | Strikeouts by the batter. |
| `opp_dp` | String | Double plays turned by the opposing defense against this side. |
| `cs` | String | Times the baserunner was caught stealing. |
| `picked` | String | Times the baserunner was picked off. |
| `sb` | String | Stolen bases by the baserunner. |
| `ibb` | String | Intentional bases on balls drawn by the batter. |
| `kl` | String | Strikeouts looking -- called third strikes, as opposed to swinging strikeouts. |
| `category` | String | Category label. |
| `source` | String | Where the row came from: "capture" when parsed from the saved stats.ncaa.org page, "legacy_r" when carried over from the older R-built files (2017 to 2023 only). |
| `espn_game_id` | String |  |
| `game_key` | String | NCAA contest identifier for the game the row belongs to; the join key to the other ncaa_baseball_* tables. |
| `game_date` | String | Game date (YYYY-MM-DD). |
| `location` | String | Team city/region (e.g. "Los Angeles"). |
| `attendance` | Int64 | Reported attendance (NA on the redesigned page). |
| `ip` | String | Innings pitched by the pitcher, where the digit after the decimal point counts outs, such as 1.1 for one and a third innings. |
| `er` | String | Earned runs allowed by the pitcher. |
| `so` | String | Strikeouts: the batter's strikeouts on the batting line, the pitcher's strikeouts recorded on the pitching line. |
| `bf` | String | Batters faced by the pitcher. |
| `2b_a` | String | Doubles allowed by the pitcher. |
| `3b_a` | String | Triples allowed by the pitcher. |
| `bk` | String | Balks charged to the pitcher. |
| `hr_a` | String | Home runs allowed by the pitcher. |
| `wp` | String | Wild pitches charged to the pitcher. |
| `hb` | String | Batters hit by a pitch from this pitcher. |
| `inh_run` | String | Inherited runners on base when this relief pitcher entered. |
| `inh_run_score` | String | Inherited runners who subsequently scored. |
| `sha` | String | Sacrifice hits allowed by the pitcher. |
| `sfa` | String | Sacrifice flies allowed by the pitcher. |
| `tuer` | String | Team unearned runs scored while this pitcher was in the game. |
| `pickoffs` | String | Baserunners picked off by the pitcher. |
| `po` | String | Putouts recorded by the fielder. |
| `a` | String | Fielding assists credited to the player. |
| `tc` | String | Total chances for the fielder (putouts + assists + errors). |
| `e` | String | Errors charged to the fielder. |
| `ci` | String | Times the batter reached base on catcher's interference. |
| `pb` | String | Passed balls charged to the catcher. |
| `sba` | String | Stolen bases allowed while this catcher was behind the plate. |
| `csb` | String | Runners caught stealing while this catcher was behind the plate. |
| `idp` | String | Times the batter grounded into a double play. |
| `tp` | String | Triple plays the player took part in. |
| `sbapct` | String | Stolen-base success rate allowed by the catcher, as a PROPORTION on 0-1 (e.g. 0.625), not a percentage. |
| `season` | Int64 | Season year. |
| `team` | String | School name as the box page writes it. |
| `player_id` | String | stats.ncaa.org id of the player that season, as in load_ncaa_baseball_rosters(); null on a team's total row, where name is the school. |

```python
load_ncaa_baseball_player_stats(seasons=2025)
```

## load_ncaa_baseball_player_batting_from_pbp

Release: [ncaa_baseball_player_batting_from_pbp](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_player_batting_from_pbp) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_baseball_player_batting_from_pbp/ncaa_baseball_player_batting_from_pbp_{season}.parquet`

:::caution[Coverage]
Not official statistics: batting lines added up from the plays, for the seasons whose stats.ncaa.org box pages list the players but no numbers (2013 and 2015-2023; 2014 has official lines in load_ncaa_baseball_player_stats). One row per listed player with a batting play in the game. A batter whose name in the plays fits no listed player, or fits two teammates, has no row (1.4-3.1% of plate appearances a season), and games without plays are absent: the file covers 25-42% of the games in 2013, 2015 and 2016, so do not read season totals there, 91% in 2017, 98% in 2019 and all of them in the other seasons. Stolen bases and caught stealing are undercounted (when a player had one, 84-86% and 91-93% match); pitching and fielding are not included.
:::

### Returns {#load_ncaa_baseball_player_batting_from_pbp-returns}

| col_name | type | description |
|---|---|---|
| `contest_id` | String | stats.ncaa.org contest id of the game. |
| `game_date` | String | Date of the game as the NCAA page writes it. |
| `team` | String | School name as the play-by-play writes it. |
| `team_id` | String | stats.ncaa.org id of the team that season. |
| `number` | String | Uniform number the box page lists for the player. |
| `name` | String | Player name the box page lists. |
| `position` | String | Position the box page lists for the player. |
| `pa` | Int64 | Plate appearances found in the plays. |
| `ab` | Int64 | At bats found in the plays. |
| `r` | Int64 | Runs scored by the player in the plays. |
| `h` | Int64 | Hits found in the plays. |
| `2b` | Int64 | Doubles hit by the batter. |
| `3b` | Int64 | Triples hit by the batter. |
| `hr` | Int64 | Home runs hit by the batter. |
| `rbi` | Int64 | Runs batted in credited in the play text. |
| `bb` | Int64 | Walks drawn by the batter. |
| `hbp` | Int64 | Times the batter was hit by a pitch. |
| `k` | Int64 | Times the batter struck out. |
| `sf` | Int64 | Sacrifice flies hit by the batter. |
| `sh` | Int64 | Sacrifice hits (bunts) laid down by the batter. |
| `sb` | Int64 | Stolen bases on plays of their own; steals inside another play are missed. |
| `cs` | Int64 | Times the runner was caught stealing; undercounted, because one inside another play is missed. |
| `season` | Int64 | Calendar year the season was played in. |

```python
load_ncaa_baseball_player_batting_from_pbp(seasons=2023)
```

## load_ncaa_baseball_player_pitching_from_pbp

Release: [ncaa_baseball_player_pitching_from_pbp](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_player_pitching_from_pbp) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_baseball_player_pitching_from_pbp/ncaa_baseball_player_pitching_from_pbp_{season}.parquet`

:::caution[Coverage]
Not official statistics: pitching lines added up from the plays, for the seasons whose stats.ncaa.org box pages list the pitchers but no numbers (2013 and 2015-2023; 2014 has official lines in load_ncaa_baseball_player_stats). One row per pitcher and game with a play against him. There are no runs or earned runs, so no ERA. Built the same way for the seasons with official lines, outs, hits, walks and strikeouts are all exact on 99.0-99.8% of them. Games without plays are absent: the file covers 25-42% of the games in 2013, 2015 and 2016, so do not read season totals there, 91% in 2017, 98% in 2019 and all of them in the other seasons.
:::

### Returns {#load_ncaa_baseball_player_pitching_from_pbp-returns}

| col_name | type | description |
|---|---|---|
| `contest_id` | String | stats.ncaa.org contest id of the game. |
| `game_date` | String | Date of the game as the NCAA page writes it. |
| `team` | String | School name as the NCAA box page writes it. |
| `team_id` | String | stats.ncaa.org id of the team that season; empty on a few hundred rows from 2019 on. |
| `player_id` | String | stats.ncaa.org id of the pitcher, as in load_ncaa_baseball_player_stats. |
| `number` | String | Uniform number the box page lists for the pitcher. |
| `name` | String | Pitcher's name as the box page lists it. |
| `position` | String | Position the box page lists for the pitcher. |
| `app_order` | Int64 | Order in which he pitched for his team in the game; 1 is the starter. |
| `ip` | String | Innings pitched as box scores write them, so 5.2 is five and two thirds. |
| `outs` | Int64 | Outs recorded while he was pitching. |
| `bf` | Int64 | Batters faced by the pitcher. |
| `h` | Int64 | Hits allowed by the pitcher. |
| `hr_a` | Int64 | Home runs allowed by the pitcher. |
| `bb` | Int64 | Walks issued by the pitcher, intentional ones included. |
| `so` | Int64 | Batters struck out by the pitcher. |
| `hb` | Int64 | Batters hit by a pitch from this pitcher. |
| `wp` | Int64 | Wild pitches thrown by the pitcher. |
| `changes_unmatched` | Int64 | His team's pitching changes in the game that name nobody on its list; above 0 the line may be a teammate's. |
| `season` | Int32 | Calendar year the season was played in. |

```python
load_ncaa_baseball_player_pitching_from_pbp(seasons=2023)
```

## load_ncaa_baseball_situational_stats

Release: [ncaa_baseball_situational_stats](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_situational_stats) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_baseball_situational_stats/ncaa_baseball_situational_stats_{season}.parquet`
### Returns {#load_ncaa_baseball_situational_stats-returns}

| col_name | type | description |
|---|---|---|
| `contest_id` | String | NCAA contest identifier for the game the row belongs to, stored as a string such as `6317419`. |
| `team_seq` | Int64 | Side indicator for the row: 0 and 1 distinguish the two teams in the contest. |
| `player` | String |  |
| `position` | String | Position the NCAA baseball feed reports for the player. |
| `with_runrs` | String | Situational split as a 'successes-opportunities' pair string (e.g. '5-13'), not a numeric rate -- plate appearances with runners on base. |
| `hits_scorepos` | String | Situational split as a 'successes-opportunities' pair string (e.g. '5-13'), not a numeric rate -- at-bats with runners in scoring position. |
| `vs_lhp` | String | Situational split as a 'successes-opportunities' pair string (e.g. '5-13'), not a numeric rate -- batting against left-handed pitching. |
| `vs_rhp` | String | Situational split as a 'successes-opportunities' pair string (e.g. '5-13'), not a numeric rate -- batting against right-handed pitching. |
| `leadoff_pct` | String | Situational split as a 'successes-opportunities' pair string (e.g. '5-13'), not a numeric rate -- leadoff batters reaching base; despite the name it is a pair string, not a percentage. |
| `rbi3rd` | String | Situational split as a 'successes-opportunities' pair string (e.g. '5-13'), not a numeric rate -- chances to drive in a runner from third. |
| `h_pinchit` | String | Situational split as a 'successes-opportunities' pair string (e.g. '5-13'), not a numeric rate -- pinch-hitting appearances. |
| `adv_ops` | String | Situational split as a 'successes-opportunities' pair string (e.g. '5-13'), not a numeric rate -- advancing-opportunity situations. |
| `with_2_outs` | String | Situational split as a 'successes-opportunities' pair string (e.g. '5-13'), not a numeric rate -- plate appearances with two outs. |
| `with_runrs2` | String | Situational split as a 'successes-opportunities' pair string (e.g. '5-13'), not a numeric rate -- secondary runners-on split emitted by the feed. |
| `with_scorepos2` | String | Situational split as a 'successes-opportunities' pair string (e.g. '5-13'), not a numeric rate -- secondary runners-in-scoring-position split emitted by the feed. |
| `bases_empty` | String | Situational split as a 'successes-opportunities' pair string (e.g. '5-13'), not a numeric rate -- plate appearances with the bases empty. |
| `bases_loaded` | String | Situational split as a 'successes-opportunities' pair string (e.g. '5-13'), not a numeric rate -- plate appearances with the bases loaded. |
| `category` | String | Category label. |
| `source` | String | Where the row came from: "capture" when parsed from the saved stats.ncaa.org page, "legacy_r" when carried over from the older R-built files (2017 to 2023 only). |
| `espn_game_id` | String |  |
| `game_key` | String | NCAA contest identifier for the game the row belongs to; the join key to the other ncaa_baseball_* tables. |
| `game_date` | String | Game date (YYYY-MM-DD). |
| `location` | String | Team city/region (e.g. "Los Angeles"). |
| `attendance` | Int64 | Reported attendance (NA on the redesigned page). |
| `runners` | String | Situational split as a 'successes-opportunities' pair string (e.g. '5-13'), not a numeric rate -- plate appearances with runners on base. |
| `vs_lhb` | String | Situational split as a 'successes-opportunities' pair string (e.g. '5-13'), not a numeric rate -- pitching against left-handed batters. |
| `with_2outs` | String | Situational split as a 'successes-opportunities' pair string (e.g. '5-13'), not a numeric rate -- two-out split under the feed's second, unpunctuated key (distinct column from with_2_outs). |
| `emtpy` | String | Situational split as a 'successes-opportunities' pair string (e.g. '5-13'), not a numeric rate -- bases-empty split under the upstream feed's misspelled key ('emtpy', sic). |
| `with_scorepos` | String | Situational split as a 'successes-opportunities' pair string (e.g. '5-13'), not a numeric rate -- plate appearances with runners in scoring position. |
| `with_runners2` | String | Situational split as a 'successes-opportunities' pair string (e.g. '5-13'), not a numeric rate -- secondary runners-on split emitted by the feed alongside with_runrs2. |
| `vs_rhb` | String | Situational split as a 'successes-opportunities' pair string (e.g. '5-13'), not a numeric rate -- pitching against right-handed batters. |
| `field_pct` | String | Situational split as a 'successes-opportunities' pair string (e.g. '5-13'), not a numeric rate -- fielding chances handled cleanly; despite the name it is a pair string, not a fielding percentage. |
| `season` | Int64 | Season year. |

```python
load_ncaa_baseball_situational_stats(seasons=2025)
```

## load_ncaa_baseball_games

Release: [ncaa_baseball_games](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_games) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_baseball_games/ncaa_baseball_games_{season}.parquet`
### Returns {#load_ncaa_baseball_games-returns}

| col_name | type | description |
|---|---|---|
| `game_key` | String | NCAA contest identifier for the game the row belongs to; the join key to the other ncaa_baseball_* tables. |
| `contest_id` | String | NCAA contest identifier for the game, issued by the NCAA and holding the same kind of id as `game_key`. |
| `game_pbp_id` | Int64 | NCAA id of the game's play-by-play page; filled only on `legacy_r` rows, null on `capture` rows. |
| `season` | Int64 | Season year. |
| `source` | String | Where the row came from: "capture" when parsed from the saved stats.ncaa.org page, "legacy_r" when carried over from the older R-built files (2017 to 2023 only). |
| `espn_game_id` | String |  |
| `away_team` | String | Away team name. |
| `away_final` | Int64 | Final runs scored by the away team. |
| `home_team` | String | Home team name. |
| `home_final` | Int64 | Final runs scored by the home team. |

```python
load_ncaa_baseball_games(seasons=2024)
```

## load_ncaa_baseball_groups

Release: [ncaa_baseball_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_groups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_baseball_groups/ncaa_baseball_groups.parquet`

:::caution[Coverage]
One season-less file: one row per group lineage (the league, subdivisions, conferences, divisions) with the first and last season it had members. group_id is SDV's own id (e.g. ncaa_baseball:acc) and names a lineage: a rename that keeps continuity keeps the id, a new body gets a new one, and notes records each call. Seasons are the calendar year.
:::

### Returns {#load_ncaa_baseball_groups-returns}

| col_name | type | description |
|---|---|---|
| `league` | String | League code of the table ("ncaa_baseball"); the prefix of every group_id in it. |
| `group_id` | String | SDV group id, {league}:{slug}. It names a lineage: renames that keep continuity keep the id, and a new body (a new conference, or a merger the sources treat as new) gets a new one. |
| `level` | String | Hierarchy level of the group: "league", "subdivision", "conference" or "division". |
| `first_season` | Int32 | First season in which the group had at least one member (calendar year). |
| `last_season` | Int32 | Last season in which the group had at least one member (calendar year). |
| `notes` | String | Builder notes on the group: the lineage decisions behind its group_id and any source caveats. |

```python
load_ncaa_baseball_groups()
```

## load_ncaa_baseball_group_seasons

Release: [ncaa_baseball_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_groups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_baseball_groups/ncaa_baseball_group_seasons.parquet`

:::caution[Coverage]
One season-less file: one row per group per season it existed, with its name, short name, abbreviation and parent group AS OF that season (never today's label applied to the past) and its member count. season is the calendar year.
:::

### Returns {#load_ncaa_baseball_group_seasons-returns}

| col_name | type | description |
|---|---|---|
| `league` | String | League code of the table ("ncaa_baseball"); the prefix of every group_id in it. |
| `group_id` | String | SDV group id, {league}:{slug}. It names a lineage: renames that keep continuity keep the id, and a new body (a new conference, or a merger the sources treat as new) gets a new one. |
| `season` | Int32 | Season the row describes (calendar year). |
| `level` | String | Hierarchy level of the group: "league", "subdivision", "conference" or "division". |
| `name` | String | Full name of the group as of that season -- the label in use then, not today's name. |
| `short_name` | String | Short display name of the group as of that season. |
| `abbreviation` | String | Abbreviation of the group as of that season. |
| `parent_group_id` | String | group_id one level up as of that season (division -> conference -> subdivision -> league); null at the top level or where no higher group applied that season. |
| `n_teams` | Int32 | Number of member teams in the group that season. |

```python
load_ncaa_baseball_group_seasons()
```

## load_ncaa_baseball_group_aliases

Release: [ncaa_baseball_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_groups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_baseball_groups/ncaa_baseball_group_aliases.parquet`

:::caution[Coverage]
One season-less file: every name, abbreviation, slug and source id that a source (ncaa, sdv) uses for a group, each with the seasons it is valid for (valid_from / valid_to, inclusive; null = unbounded). Match a source's conference or division label here to reach group_id.
:::

### Returns {#load_ncaa_baseball_group_aliases-returns}

| col_name | type | description |
|---|---|---|
| `league` | String | League code of the table ("ncaa_baseball"); the prefix of every group_id in it. |
| `group_id` | String | SDV group id, {league}:{slug}. It names a lineage: renames that keep continuity keep the id, and a new body (a new conference, or a merger the sources treat as new) gets a new one. |
| `source` | String | Source that uses this label or id (in this table: ncaa, sdv); "sdv" marks SDV's own labels. |
| `source_id` | String | The source's own id for the group (ESPN group id, NCAA conf_id, CFBD id, MLB division id) when it has one; null otherwise. |
| `name_kind` | String | Kind of label in value: "name", "short_name", "abbreviation", "slug" or "code". |
| `value` | String | The label exactly as the source writes it; match a source's conference or division label against it to reach group_id. |
| `valid_from` | Int32 | First season the alias is valid for, inclusive (calendar year); null = unbounded. |
| `valid_to` | Int32 | Last season the alias is valid for, inclusive (calendar year); null = unbounded (still in use). |

```python
load_ncaa_baseball_group_aliases()
```

## load_ncaa_baseball_team_group_seasons

Release: [ncaa_baseball_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_groups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_baseball_groups/ncaa_baseball_team_group_seasons_{season}.parquet`

:::caution[Coverage]
One row per team, id space and season: the SDV subdivision, conference and division group ids the team belonged to that season (null where a level does not apply), the team name as of that season, where the membership came from, and whether a second source agreed (null when only one source covers the season). team_id is a string in the id space team_id_source names: every D-I team has an ncaa_org row (the stats.ncaa.org org id) and, where the ncaa_baseball_crosswalk maps the school, a copy under its ESPN college-baseball team id (team_id_source espn, notes ncaa_org_id=N). The two id spaces overlap (an ESPN id can be another school's NCAA org id), so filter on team_id_source before joining on team_id. season is the calendar year; seasons 2010-2026.
:::

### Returns {#load_ncaa_baseball_team_group_seasons-returns}

| col_name | type | description |
|---|---|---|
| `league` | String | League code of the table ("ncaa_baseball"); the prefix of every group_id in it. |
| `season` | Int32 | Season of the membership (calendar year). |
| `team_id` | String | Team id as a string: the ESPN team id where ESPN covers the team, otherwise the league's own id; team_id_source says which. |
| `team_id_source` | String | Id space of team_id (in this table: ncaa_org). |
| `team_name` | String | Team name as of that season, not today's. |
| `subdivision_id` | String | SDV group_id of the team's subdivision that season (e.g. FBS / FCS, Division I); null where the league has no subdivision level. |
| `conference_id` | String | SDV group_id of the team's conference that season; null where the team had no conference (an independent, or a season played without conferences). |
| `division_id` | String | SDV group_id of the team's division that season; null where the level does not apply. |
| `source` | String | Source the membership was taken from -- the most reliable per-season source for that era. |
| `sources_agree` | Boolean | Whether a second source agreed on the membership; null when only one source covers the season. |
| `notes` | String | Builder notes on the team-season, such as a source disagreement or which of several listed memberships was kept. |

```python
load_ncaa_baseball_team_group_seasons(seasons=2024)
```

## load_ncaa_softball_espn_team_crosswalk

Release: [ncaa_softball_crosswalk](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_softball_crosswalk) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_softball_crosswalk/ncaa_softball_espn_team_crosswalk.parquet`

:::caution[Coverage]
One season-less file: one row per stats.ncaa.org D-I softball team-season (unique season, ncaa_team_id), 1982-2025 (the source, a Feb 2025 stats.ncaa.org scrape, ends at 2025), each mapped to ESPN's college-softball team id, a third ESPN id system (Alabama: 560 in softball, 148 in baseball, 333 in football and basketball). espn_team_id is published as a numeric string and cast to Int64; it is null for the 41 unmatched team-seasons, whose 9 schools are listed in the release's csv-only ncaa_softball_espn_unmatched table (no loader). Conference labels are sparse: '-' on nearly every row before 1997 and on 232 of 233 rows in 1998, so conference_id is null there.
:::

### Returns {#load_ncaa_softball_espn_team_crosswalk-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season of the team-season (the spring year, Int64), 1982-2025. |
| `ncaa_team_id` | Int64 | stats.ncaa.org org id of the school (Int64): stable across seasons (not a per-season team id), the same id space as the ncaa_org team_id in sdv-reference-data's ncaa_softball groups tables. |
| `ncaa_season_team_id` | Int64 | stats.ncaa.org per-season team id; always null for softball, since the softball source has none (the column keeps the baseball crosswalk's layout). |
| `ncaa_team` | String | stats.ncaa.org's name for the school as given in the source scrape; one name per school across all its seasons here (e.g. 'Ball St.', 'App State'). |
| `ncaa_conference` | String | stats.ncaa.org's conference label for the team-season. The scrape writes today's conference names into past seasons (Arizona reads 'Pac-12' from 1997); '-' means none listed, and a few independents carry the school's own name or 'DI Independent'. |
| `conference_id` | String | SDV group id of the team's conference that season (e.g. 'ncaa_softball:sec'), mapped from ncaa_conference; null for an independent or a '-' label. |
| `espn_team_id` | Int64 | ESPN college-softball team id (Int64, cast from the published numeric string), e.g. 560 for Alabama; one ESPN id per school across seasons. Null for the 41 unmatched team-seasons. |
| `espn_display_name` | String | ESPN's display name for the team (e.g. 'Alabama Crimson Tide'), from sdv-reference-data's snapshot of ESPN's college-softball team list (446 teams, 2026-11-02): today's name, not the season's; null when unmatched. |
| `espn_location` | String | ESPN's location name for the team (e.g. 'Alabama'), from sdv-reference-data's snapshot of ESPN's college-softball team list (446 teams, 2026-11-02): today's name, not the season's; null when unmatched. |
| `espn_mascot` | String | ESPN's team name field, the mascot (e.g. 'Crimson Tide'), from sdv-reference-data's snapshot of ESPN's college-softball team list (446 teams, 2026-11-02): today's name, not the season's; null when unmatched. |
| `espn_abbreviation` | String | ESPN's abbreviation for the team (e.g. 'ALA'), from sdv-reference-data's snapshot of ESPN's college-softball team list (446 teams, 2026-11-02): today's name, not the season's; null when unmatched. |
| `match_method` | String | How espn_team_id was found: 'exact' (the normalized stats.ncaa.org name matches one ESPN softball team), 'school_hint' (the school's ESPN basketball name, from the mbb/wbb crosswalks, matches one), 'alias' (curated/ncaa_softball_espn_aliases.csv, checked by hand) or 'unmatched' (espn_team_id null). The build can also emit 'org' and 'ambiguous'; neither occurs in the published asset. |

```python
load_ncaa_softball_espn_team_crosswalk()
```

## load_ncaa_softball_espn_schools

Release: [ncaa_softball_crosswalk](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_softball_crosswalk) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_softball_crosswalk/ncaa_softball_espn_schools.parquet`

:::caution[Coverage]
One row per NCAA school (ncaa_team_id) that played D-I softball in 1982-2025 (343 schools): its latest stats.ncaa.org name, first and last D-I season, and its one ESPN college-softball team id, the school-level roll-up of load_ncaa_softball_espn_team_crosswalk. espn_team_id is published as a numeric string and cast to Int64; it is null for the 9 unmatched schools (the rows of the release's csv-only ncaa_softball_espn_unmatched table; none played D-I softball after 2014).
:::

### Returns {#load_ncaa_softball_espn_schools-returns}

| col_name | type | description |
|---|---|---|
| `ncaa_team_id` | Int64 | stats.ncaa.org org id of the school (Int64), stable across seasons; one row per id. |
| `ncaa_team` | String | stats.ncaa.org's name for the school in its latest D-I season (e.g. 'Abilene Christian'). |
| `first_season` | Int64 | First D-I softball season of the school in the crosswalk (spring year, Int64); a school can have gaps between first_season and last_season. |
| `last_season` | Int64 | Last D-I softball season of the school in the crosswalk (spring year, Int64); 2025 for a current D-I program, as the crosswalk ends at 2025. |
| `espn_team_id` | Int64 | The school's ESPN college-softball team id (Int64, cast from the published numeric string), e.g. 560 for Alabama; null for the 9 schools with no ESPN match. |
| `espn_display_name` | String | ESPN's display name for that team (e.g. 'Abilene Christian Wildcats'), from ESPN's college-softball team list snapshot (2026-11-02); null when unmatched. |

```python
load_ncaa_softball_espn_schools()
```

## load_ncaa_softball_groups

Release: [ncaa_softball_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_softball_groups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_softball_groups/ncaa_softball_groups.parquet`

:::caution[Coverage]
One season-less file: one row per group lineage (the league, subdivisions, conferences, divisions) with the first and last season it had members. group_id is SDV's own id (e.g. ncaa_softball:acc) and names a lineage: a rename that keeps continuity keeps the id, a new body gets a new one, and notes records each call. Seasons are the calendar year.
:::

### Returns {#load_ncaa_softball_groups-returns}

| col_name | type | description |
|---|---|---|
| `league` | String | League code of the table ("ncaa_softball"); the prefix of every group_id in it. |
| `group_id` | String | SDV group id, {league}:{slug}. It names a lineage: renames that keep continuity keep the id, and a new body (a new conference, or a merger the sources treat as new) gets a new one. |
| `level` | String | Hierarchy level of the group: "league", "subdivision", "conference" or "division". |
| `first_season` | Int32 | First season in which the group had at least one member (calendar year). |
| `last_season` | Int32 | Last season in which the group had at least one member (calendar year). |
| `notes` | String | Builder notes on the group: the lineage decisions behind its group_id and any source caveats. |

```python
load_ncaa_softball_groups()
```

## load_ncaa_softball_group_seasons

Release: [ncaa_softball_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_softball_groups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_softball_groups/ncaa_softball_group_seasons.parquet`

:::caution[Coverage]
One season-less file: one row per group per season it existed, with its name, short name, abbreviation and parent group AS OF that season (never today's label applied to the past) and its member count. season is the calendar year.
:::

### Returns {#load_ncaa_softball_group_seasons-returns}

| col_name | type | description |
|---|---|---|
| `league` | String | League code of the table ("ncaa_softball"); the prefix of every group_id in it. |
| `group_id` | String | SDV group id, {league}:{slug}. It names a lineage: renames that keep continuity keep the id, and a new body (a new conference, or a merger the sources treat as new) gets a new one. |
| `season` | Int32 | Season the row describes (calendar year). |
| `level` | String | Hierarchy level of the group: "league", "subdivision", "conference" or "division". |
| `name` | String | Full name of the group as of that season -- the label in use then, not today's name. |
| `short_name` | String | Short display name of the group as of that season. |
| `abbreviation` | String | Abbreviation of the group as of that season. |
| `parent_group_id` | String | group_id one level up as of that season (division -> conference -> subdivision -> league); null at the top level or where no higher group applied that season. |
| `n_teams` | Int32 | Number of member teams in the group that season. |

```python
load_ncaa_softball_group_seasons()
```

## load_ncaa_softball_group_aliases

Release: [ncaa_softball_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_softball_groups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_softball_groups/ncaa_softball_group_aliases.parquet`

:::caution[Coverage]
One season-less file: every name, abbreviation, slug and source id that a source (ncaa, sdv) uses for a group, each with the seasons it is valid for (valid_from / valid_to, inclusive; null = unbounded). Match a source's conference or division label here to reach group_id.
:::

### Returns {#load_ncaa_softball_group_aliases-returns}

| col_name | type | description |
|---|---|---|
| `league` | String | League code of the table ("ncaa_softball"); the prefix of every group_id in it. |
| `group_id` | String | SDV group id, {league}:{slug}. It names a lineage: renames that keep continuity keep the id, and a new body (a new conference, or a merger the sources treat as new) gets a new one. |
| `source` | String | Source that uses this label or id (in this table: ncaa, sdv); "sdv" marks SDV's own labels. |
| `source_id` | String | The source's own id for the group (ESPN group id, NCAA conf_id, CFBD id, MLB division id) when it has one; null otherwise. |
| `name_kind` | String | Kind of label in value: "name", "short_name", "abbreviation", "slug" or "code". |
| `value` | String | The label exactly as the source writes it; match a source's conference or division label against it to reach group_id. |
| `valid_from` | Int32 | First season the alias is valid for, inclusive (calendar year); null = unbounded. |
| `valid_to` | Int32 | Last season the alias is valid for, inclusive (calendar year); null = unbounded (still in use). |

```python
load_ncaa_softball_group_aliases()
```

## load_ncaa_softball_team_group_seasons

Release: [ncaa_softball_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_softball_groups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_softball_groups/ncaa_softball_team_group_seasons_{season}.parquet`

:::caution[Coverage]
One row per team, id space and season: the SDV subdivision, conference and division group ids the team belonged to that season (null where a level does not apply), the team name as of that season, where the membership came from, and whether a second source agreed. team_id is a string in the id space team_id_source names: every team has an ncaa_org row (the stats.ncaa.org org id) and, where the ncaa_softball_crosswalk maps the school, a copy under its ESPN college-softball team id (team_id_source espn, notes ncaa_org_id=N). The two id spaces overlap (an ESPN id can be another school's NCAA org id), so filter on team_id_source before joining on team_id. The source gives no conference for most teams in the earliest seasons, and the 2026 memberships are carried from stats.ncaa.org's 2026 baseball lists. season is the calendar year; seasons 1982-2026.
:::

### Returns {#load_ncaa_softball_team_group_seasons-returns}

| col_name | type | description |
|---|---|---|
| `league` | String | League code of the table ("ncaa_softball"); the prefix of every group_id in it. |
| `season` | Int32 | Season of the membership (calendar year). |
| `team_id` | String | Team id as a string: the ESPN team id where ESPN covers the team, otherwise the league's own id; team_id_source says which. |
| `team_id_source` | String | Id space of team_id (in this table: ncaa_org, espn). The two overlap, so filter on this column before joining on team_id. |
| `team_name` | String | Team name as of that season, not today's. |
| `subdivision_id` | String | SDV group_id of the team's subdivision that season (e.g. FBS / FCS, Division I); null where the league has no subdivision level. |
| `conference_id` | String | SDV group_id of the team's conference that season; null where the team had no conference (an independent, or a season played without conferences). |
| `division_id` | String | SDV group_id of the team's division that season; null where the level does not apply. |
| `source` | String | Source the membership was taken from -- the most reliable per-season source for that era. |
| `sources_agree` | Boolean | Whether ESPN's conference agreed with the membership; null when only one source covers the team and season (every season before 2026). |
| `notes` | String | Builder notes on the team-season, such as a source disagreement, a membership carried from another season's or sport's list, or ncaa_org_id=N on an ESPN copy. |

```python
load_ncaa_softball_team_group_seasons(seasons=2026)
```

## load_ncaa_baseball_espn_team_crosswalk

Release: [ncaa_baseball_crosswalk](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_crosswalk) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_baseball_crosswalk/ncaa_baseball_espn_team_crosswalk.parquet`

:::caution[Coverage]
One season-less file: one row per stats.ncaa.org D-I baseball team-season (unique season, ncaa_team_id), 2010-2026, each mapped to ESPN's college-baseball team id, a separate ESPN id system (Alabama: 148 in baseball, 560 in softball, 333 in football and basketball). espn_team_id is published as a numeric string and cast to Int64.
:::

### Returns {#load_ncaa_baseball_espn_team_crosswalk-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season of the team-season (the spring year, Int64), 2010-2026. |
| `ncaa_team_id` | Int64 | stats.ncaa.org org id of the school (Int64), stable across seasons (not the per-season team id). |
| `ncaa_season_team_id` | Int64 | stats.ncaa.org per-season team id (Int64), the one in its team page links; null on 14 rows. |
| `ncaa_team` | String | stats.ncaa.org's name for the school (e.g. 'A&M-Corpus Christi'). |
| `ncaa_conference` | String | Conference of the team that season, as stats.ncaa.org names it. |
| `conference_id` | String | SDV group id of the team's conference that season (e.g. 'ncaa_baseball:sec'), mapped from ncaa_conference; null on 7 rows, all independents. |
| `espn_team_id` | Int64 | ESPN college-baseball team id (Int64, cast from the published numeric string), e.g. 148 for Alabama; one ESPN id per school across seasons. |
| `espn_display_name` | String | ESPN's display name for the team (e.g. 'Akron Zips'): today's name, not the season's. |
| `espn_location` | String | ESPN's location name for the team (e.g. 'Akron'): today's name, not the season's. |
| `espn_mascot` | String | ESPN's team name field, the mascot (e.g. 'Zips'): today's name, not the season's. |
| `espn_abbreviation` | String | ESPN's abbreviation for the team (e.g. 'AKR'): today's, not the season's. |
| `match_method` | String | How espn_team_id was found: 'exact' (the normalized stats.ncaa.org name matches one ESPN baseball team), 'school_hint' (the school's ESPN basketball name matches one) or 'alias' (checked by hand). |

```python
load_ncaa_baseball_espn_team_crosswalk()
```

## load_ncaa_baseball_espn_schools

Release: [ncaa_baseball_crosswalk](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/ncaa_baseball_crosswalk) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/ncaa_baseball_crosswalk/ncaa_baseball_espn_schools.parquet`

:::caution[Coverage]
One row per NCAA school (ncaa_team_id) that played D-I baseball in 2010-2026 (323 schools): its latest stats.ncaa.org name, first and last D-I season, and its one ESPN college-baseball team id, the school-level roll-up of load_ncaa_baseball_espn_team_crosswalk. espn_team_id is published as a numeric string and cast to Int64.
:::

### Returns {#load_ncaa_baseball_espn_schools-returns}

| col_name | type | description |
|---|---|---|
| `ncaa_team_id` | Int64 | stats.ncaa.org org id of the school (Int64), stable across seasons; one row per id. |
| `ncaa_team` | String | stats.ncaa.org's name for the school in its latest D-I season (e.g. 'Abilene Christian'). |
| `first_season` | Int64 | First D-I baseball season of the school in the crosswalk (spring year, Int64), 2010 at the earliest; a school can have gaps between first_season and last_season. |
| `last_season` | Int64 | Last D-I baseball season of the school in the crosswalk (spring year, Int64); 2026 for a current D-I program. |
| `espn_team_id` | Int64 | The school's ESPN college-baseball team id (Int64, cast from the published numeric string), e.g. 148 for Alabama. |
| `espn_display_name` | String | ESPN's display name for that team (e.g. 'Abilene Christian Wildcats'). |

```python
load_ncaa_baseball_espn_schools()
```

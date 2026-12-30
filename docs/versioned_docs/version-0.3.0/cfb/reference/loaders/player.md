---
title: "CFB dataset loaders — Player"
sidebar_label: "Player"
sidebar_position: 9
description: "CFB dataset loaders — Player — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# CFB dataset loaders — Player

## load_cfb_player_war

Release: [cfb_player_war](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/cfb_player_war) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/cfb_player_war/cfb_player_war_{season}.parquet`
### Returns {#load_cfb_player_war-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | CFB season the WAR was fit on (FBS regular season only; each season is fit on its own). |
| `player_id` | Int64 | ESPN athlete id of the rated player (Int64; the roster and play-by-play join key). |
| `player_name` | String | The name the play-by-play gives the player most often that season. |
| `position` | String | `QB`, `RB` (RB and FB), `WR` or `TE`, from the roster; `QB` for every rated player in a QB-only season (2004-2013). |
| `team` | String | Team the player made the most model plays for that season. |
| `team_id` | Int64 | ESPN team id of `team`. |
| `model_set` | String | Pass models the season was fit with: `split` (air/YAC, 2026), `pass` (one pass model, 2014-2025) or `qb` (QBs only, 2004-2013). |
| `n_teams` | Int64 | FBS offenses in the season, the base of the replacement depths. |
| `pass_attempts` | Int64 | Passes in the QB pass model, sacks excluded (QBs; 0 for others). |
| `sacks` | Int64 | Sacks taken, rated as rushes (QBs; 0 for others). |
| `rush_attempts` | Int64 | Rushes in the rush models, scrambles included, sacks excluded. |
| `targets` | Int64 | Targets in the receiver pass models (RB, WR, TE; 0 for QBs). |
| `replacement_passer` | Boolean | QB pooled into the replacement level (under 10% of every team's QB plays); null for others. |
| `replacement_receiver` | Boolean | Receiver past the position's per-season FBS depth by targets; null for QBs. |
| `replacement_rusher` | Boolean | Non-QB rusher past the per-season FBS depth by rushes of their rushing pool (RBs alone; WRs and TEs ranked together); null for QBs. |
| `air_ipa` | Float64 | Air-yards WPA added per target: the model intercept (receivers in `split`; null otherwise). |
| `yac_ipa` | Float64 | Yards-after-catch WPA added per target (receivers in `split`; null otherwise). |
| `pass_ipa` | Float64 | Whole-play WPA added per pass or target from the one pass model (QBs in every season, receivers in `pass`; null for receivers in `split`). |
| `rush_ipa` | Float64 | WPA added per rush (QBs: rushes and sacks). |
| `air_war` | Float64 | Air wins above replacement: plays x (`air_ipa` - replacement level's); receivers in `split`, null otherwise. |
| `yac_war` | Float64 | Yards-after-catch wins above replacement (receivers in `split`; null otherwise). |
| `pass_war` | Float64 | Passing or receiving wins above replacement; `air_war + yac_war` for receivers in `split`. |
| `rush_war` | Float64 | Rushing wins above replacement. |
| `war` | Float64 | Total wins above replacement, `pass_war + rush_war`. |
| `war_sd` | Float64 | Standard deviation of `war` over the drive resamples. |
| `war_lower` | Float64 | 2.5th percentile of `war` over the drive resamples. |
| `war_upper` | Float64 | 97.5th percentile of `war` over the drive resamples. |
| `n_boot` | Int64 | Drive resamples behind the interval (50 in the published release; a resample too thin to fit is not counted). |

```python
load_cfb_player_war(seasons=2024)
```

## load_cfb_players_crosswalk

Release: [cfb_crosswalk](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/cfb_crosswalk) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/cfb_crosswalk/cfb_players_crosswalk_{season}.parquet`

:::caution[Coverage]
One row per ESPN athlete and ESPN team in a season that at least one of CBS, Fox or Yahoo matched, from their box scores. 2016 is CBS-only: Fox and Yahoo ids start in 2017. Rarely, one provider id maps to two ESPN athlete ids, so a join from the provider side can return extra rows. For one table across seasons and sources (also NCAA, 247Sports and On3), use load_cfb_player_aliases.
:::

### Returns {#load_cfb_players_crosswalk-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int32 | College football season (the fall year). |
| `espn_team_id` | Int32 | ESPN team id the athlete played for that season. A player on two teams in one season has one row per team. |
| `espn_athlete_id` | String | ESPN athlete id as a string (e.g. '4683912'). Cast it before joining ESPN player loaders such as load_cfb_player_box, which carry it as an integer; load_cfb_player_aliases keeps it as a string. |
| `espn_player_name` | String | Player name as ESPN's game rosters give it. |
| `cbs_player_id` | String | CBS Sports player id matched to the ESPN athlete for this team and season (e.g. '26698324'); null when no CBS box score in the season names the player. Filled 87-100% of rows from 2016. |
| `cbs_player_name` | String | Player name as CBS Sports prints it in its box scores; null when cbs_player_id is null. |
| `fox_athlete_id` | String | Fox Sports player id matched to the ESPN athlete for this team and season (e.g. '188486'); null when no Fox box score names the player. Empty in 2016 (Fox history starts in 2017), 83-95% from 2017. |
| `fox_player_name` | String | Player name as Fox Sports prints it in its box scores; null when fox_athlete_id is null. |
| `yahoo_player_id` | String | Yahoo Sports player id in Yahoo's dotted form (e.g. 'ncaaf.p.323333'); null when no Yahoo box score names the player. Empty in 2016 and 31-64% filled in 2017-2022, 91-94% from 2023. |
| `yahoo_player_name` | String | Player name as Yahoo Sports prints it in its box scores; null when yahoo_player_id is null. |

```python
load_cfb_players_crosswalk(seasons=2024)
```

## load_cfb_player_box

Release: [espn_cfb_player_box](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_cfb_player_box) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_cfb_player_box/player_box_{season}.parquet`

:::caution[Coverage]
ESPN restarts the week number at 1 for the postseason, so week <= N alone pulls bowl and playoff games into a through-week-N cut. Lower-division playoff rounds also run as postseason weeks that overlap the regular-season numbers (2025: D-II and D-III rounds in postseason weeks 13-14, from November 22), while FBS conference championships are regular-season week 15. FCS playoff caveat: ESPN labels the FCS playoff rounds before the semifinals as regular season in most seasons since at least 2014 (all 20 such games in 2024 and 2025; 2025: weeks 14-16), so season_type == 'regular' keeps them; is_postseason marks them where the schedule's notes name the round, which they do not in 2016-2018 (blank notes) or for a few games in 2008, 2013 and 2014. For a through-week-N cut, filter season_type in ('regular', 'spring_regular') (spring_regular is 2020's spring season) and is_postseason == False first. The box carries no week column; join the schedule's week. season_type and season_type_id are load_cfb_schedule's columns, joined on game_id at load (for a game the schedule lacks: a pair the release already ships, else the play-by-play's own seasonType where the frame has it, else null). is_postseason is True for a postseason season type or a game whose schedule notes name the FCS, Division II or Division III championship bracket.
:::

### Returns {#load_cfb_player_box-returns}

| col_name | type | description |
|---|---|---|
| `stat_1` | String | First value of ESPN's raw athlete stats array, written only when the category's key list does not line up with the stats list; on those rows the named per-category columns are all null. |
| `stat_2` | String | Second value of ESPN's raw athlete stats array, written only on rows where the category keys did not line up and the named columns could not be filled. |
| `stat_3` | String | Third value of ESPN's raw athlete stats array, written only on rows where the category keys did not line up and the named columns could not be filled. |
| `stat_4` | String | Fourth value of ESPN's raw athlete stats array, written only on rows where the category keys did not line up and the named columns could not be filled. |
| `stat_5` | String | Fifth value of ESPN's raw athlete stats array, written only on rows where the category keys did not line up and the named columns could not be filled. |
| `category` | String | ESPN box-score category of the row, such as passing, rushing, receiving, defensive or fumbles. Columns of other categories are null. |
| `athlete_id` | Int64 | ESPN athlete id. |
| `athlete_name` | String | Full name of the player. |
| `jersey` | String | Jersey number. |
| `team_id` | Int64 | ESPN team id. |
| `rushingAttempts` | String | Rushing attempts. |
| `rushingYards` | String | Net rushing yards gained. |
| `yardsPerRushAttempt` | String | Yards gained per rushing attempt. |
| `rushingTouchdowns` | String | Rushing touchdowns. |
| `longRushing` | String | Longest rush of the game, in yards. |
| `receptions` | String | Passes the player caught in the game (ESPN box score), stored as a numeric string (e.g., "4"); null on rows from non-receiving stat categories. |
| `receivingYards` | String | Receiving yards gained. |
| `yardsPerReception` | String | Yards gained per reception. |
| `receivingTouchdowns` | String | Receiving touchdowns. |
| `longReception` | String | Longest reception of the game, in yards. |
| `totalTackles` | String | Player's total tackles, solo plus assisted (ESPN box score). |
| `soloTackles` | String | Player's solo (unassisted) tackles (ESPN box score). |
| `sacks` | String | Sacks credited to the player (ESPN box score). |
| `tacklesForLoss` | String | Player's tackles made behind the line of scrimmage (ESPN box score). |
| `passesDefended` | String | Passes the player broke up or defended (ESPN box score). |
| `hurries` | String | Quarterback hurries credited to the player (ESPN box score). |
| `defensiveTouchdowns` | String | Touchdowns the player scored on defense (ESPN box score). |
| `interceptions` | String | Interceptions thrown on `passing` rows, and interceptions made on `interceptions` rows. |
| `interceptionYards` | String | Yards returned on interceptions. |
| `interceptionTouchdowns` | String | Touchdowns scored on interception returns. |
| `kickReturns` | String | Number of kickoff returns by the player (ESPN box score). |
| `kickReturnYards` | String | Total kickoff-return yards by the player (ESPN box score). |
| `yardsPerKickReturn` | String | Average yards per kickoff return for the player (ESPN box score). |
| `longKickReturn` | String | Player's longest kickoff return of the game, in yards (ESPN box score). |
| `kickReturnTouchdowns` | String | Kickoff returns the player took for touchdowns (ESPN box score). |
| `fieldGoalsMade/fieldGoalAttempts` | String | Field goals made and attempted, as ESPN's combined string. |
| `fieldGoalPct` | String | Field-goal percentage. |
| `longFieldGoalMade` | String | Longest field goal made, in yards. |
| `extraPointsMade/extraPointAttempts` | String | Extra points made and attempted, as ESPN's combined string. |
| `totalKickingPoints` | String | Total points scored by kicking. |
| `punts` | String | Punts attempted. |
| `puntYards` | String | Total punt yards. |
| `grossAvgPuntYards` | String | Gross average yards per punt, before return yardage. |
| `touchbacks` | String | Punts or kickoffs that resulted in a touchback. |
| `puntsInside20` | String | Punts downed inside the opponent 20-yard line. |
| `longPunt` | String | Longest punt of the game, in yards. |
| `puntReturns` | String | Punt returns attempted. |
| `puntReturnYards` | String | Yards gained on punt returns. |
| `yardsPerPuntReturn` | String | Yards gained per punt return. |
| `longPuntReturn` | String | Longest punt return of the game, in yards. |
| `puntReturnTouchdowns` | String | Touchdowns scored on punt returns. |
| `game_id` | Int64 | ESPN game identifier. |
| `season` | Int64 | Season (4-digit year). |
| `fumbles` | String | Number of times the player fumbled in the game (ESPN box score). |
| `fumblesLost` | String | Number of the player's fumbles lost to the opponent (ESPN box score). |
| `fumblesRecovered` | String | Number of fumbles the player recovered (ESPN box score). |
| `completions/passingAttempts` | String | Completions and pass attempts, as ESPN's combined string. |
| `passingYards` | String | Net passing yards gained. |
| `yardsPerPassAttempt` | String | Yards gained per pass attempt. |
| `passingTouchdowns` | String | Passing touchdowns. |
| `adjQBR` | String | Adjusted Total QBR for the quarterback. |
| `season_type` | String | The game's season-type label from load_cfb_schedule, joined on game_id at load: "regular", "postseason", "offseason" (all-star games), and 2020's "spring_regular" / "spring_postseason". A game the schedule lacks keeps a pair the release already ships, else takes the play-by-play seasonType where the frame has one, else is null. The table has no week column; join the schedule's week and filter season_type in ("regular", "spring_regular") before a through-week cut. FCS caveat: ESPN labels the FCS playoff rounds before the semifinals "regular" in most seasons since at least 2014 (all 20 such games in 2024 and 2025), so pair it with is_postseason == False. |
| `season_type_id` | Int64 | load_cfb_schedule's season-type integer for the game (1 preseason, 2 regular, 3 postseason, 4 offseason, 5 and 6 for 2020's spring regular season and postseason), joined on game_id at load. A game the schedule lacks keeps a pair the release already ships, else takes the play-by-play seasonType where the frame has one, else is null. |
| `is_postseason` | Boolean | True for a postseason game: a postseason season type (season_type_id 3, or 6 for 2020's spring postseason), or a game whose load_cfb_schedule notes name the FCS (I-AA), Division II or Division III championship bracket. That catches the FCS playoff rounds before the semifinals that ESPN labels season_type "regular" (20 of the 23 FCS bracket games in both 2024 and 2025). Conference title games are False. For a game the schedule lacks it follows season_type_id (null when that is null). Before 2019 ESPN's notes leave some FCS rounds unnamed (every round in 2016-2018), so those read False. |

```python
load_cfb_player_box(seasons=2024)
```

## load_cfb_player_aliases

Release: [cfb_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/cfb_groups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/cfb_groups/cfb_player_aliases.parquet`

:::caution[Coverage]
One season-less file: every player id another source (cbs, fox, ncaa, yahoo, and the 247Sports / On3 recruit ids as sports247 / on3) uses for an ESPN athlete (athlete_id, a string; athlete_id_source = espn), with the ESPN team the match was made on (team_id) and the seasons it held (valid_from / valid_to, inclusive). match_method and match_confidence carry the matching leg's own method and score. Filter on source before joining on source_player_id. stats.ncaa.org roster ids (source ncaa) are new every season. Seasons are the STARTING year (2025 = the fall 2025 season).
:::

### Returns {#load_cfb_player_aliases-returns}

| col_name | type | description |
|---|---|---|
| `league` | String | League code of the table ("cfb"). |
| `athlete_id` | String | ESPN athlete id the provider id points to, as a string (e.g. "4433134"). Join on it to reach ESPN player data; the ESPN player loaders (load_cfb_player_box and its siblings) carry it as Int64, so cast first with pl.col("athlete_id").cast(pl.Int64). |
| `athlete_id_source` | String | Id space of athlete_id; always "espn" in this table. |
| `source` | String | Provider whose player id this is (in this table: cbs, fox, ncaa, on3, sports247, yahoo). An on3 or sports247 row is a recruit: its season is the recruiting class and its team the school the recruit committed to. |
| `source_player_id` | String | The source's own player id (e.g. Yahoo ncaaf.p.316907, Fox 76284). It means something only within its source, so filter on source first. stats.ncaa.org roster ids (source ncaa) are new every season. |
| `team_id` | String | ESPN team id (a string) the athlete was on in these seasons: the team block the match was made in, an ESPN team-season of load_cfb_team_group_seasons. On an on3 or sports247 recruit row it is the school the recruit committed to, whatever team the athlete later played for. |
| `source_team_id` | String | The source's own team id when the matching leg gives one (the season's stats.ncaa.org team id; Fox's team id on rows from the CFB rosters crosswalk; the On3 school key of an On3 recruit's commitment); null otherwise. |
| `valid_from` | Int32 | First season the id is on that team, inclusive (STARTING year: 2025 = the fall 2025 season). |
| `valid_to` | Int32 | Last season the id is on that team, inclusive (STARTING year: 2025 = the fall 2025 season). A gap or a change of match method splits the window into two rows. |
| `match_method` | String | The matching leg's own method (exact_name, fuzzy_jw, the NCAA tiers name_jersey / name / last_jersey / jaro_winkler, CFB rosters name, the 247Sports / On3 recruit tiers name_position / name); crosswalk for a leg that names none; propagated when a pair matched in another season was carried to this provider id; override for a hand-verified override. |
| `match_confidence` | Float64 | The leg's own match confidence where it gives one (the lowest in the window); the NCAA tiers score 1.0 / 0.95 / 0.9 / 0.85, the recruit tiers name_position / name 1.0 / 0.95, and CFB rosters name 0.95; null otherwise. |
| `evidence` | String | The release asset or sportsdataverse/sdv-reference-data file the row came from. |

```python
load_cfb_player_aliases()
```

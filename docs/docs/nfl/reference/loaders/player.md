---
title: "NFL dataset loaders — Player"
sidebar_label: "Player"
sidebar_position: 9
description: "NFL dataset loaders — Player — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NFL dataset loaders — Player

## load_nfl_player_aliases

Release: [nfl_groups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_groups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nfl_groups/nfl_player_aliases.parquet`

:::caution[Coverage]
One season-less file: every player id another source (cbs, fox, yahoo) uses for an ESPN athlete (athlete_id, a string; athlete_id_source = espn), with the ESPN team the match was made on (team_id) and the seasons it held (valid_from / valid_to, inclusive). match_method and match_confidence carry the matching leg's own method and score. Filter on source before joining on source_player_id. Seasons are the STARTING year (2025 = the 2025-26 season).
:::

### Returns {#load_nfl_player_aliases-returns}

| col_name | type | description |
|---|---|---|
| `league` | String | League code of the table ("nfl"). |
| `athlete_id` | String | ESPN athlete id the provider id points to, as a string (e.g. "4433134"). Join on it to reach ESPN player data. |
| `athlete_id_source` | String | Id space of athlete_id; always "espn" in this table. |
| `source` | String | Provider whose player id this is (in this table: cbs, fox, yahoo). |
| `source_player_id` | String | The source's own player id (e.g. Yahoo nfl.p.8040, Fox 76284). It means something only within its source, so filter on source first. |
| `team_id` | String | ESPN team id (a string) the athlete was on in these seasons: the team block the match was made in, an ESPN team-season of load_nfl_team_group_seasons. |
| `source_team_id` | String | The source's own team id when the matching leg gives one (the season's stats.ncaa.org team id; the Fox / Yahoo / CBS team for the NFL); null otherwise. |
| `valid_from` | Int32 | First season the id is on that team, inclusive (STARTING year: 2025 = the 2025-26 season). |
| `valid_to` | Int32 | Last season the id is on that team, inclusive (STARTING year: 2025 = the 2025-26 season). A gap or a change of match method splits the window into two rows. |
| `match_method` | String | The matching leg's own method (exact_name, fuzzy_jw, the NCAA tiers name_jersey / name / last_jersey / jaro_winkler, CFB rosters name); crosswalk for a leg that names none; propagated when a pair matched in another season was carried to this provider id; override for a hand-verified override. |
| `match_confidence` | Float64 | The leg's own match confidence where it gives one (the lowest in the window); the NCAA tiers score 1.0 / 0.95 / 0.9 / 0.85; null otherwise. |
| `evidence` | String | The release asset or sportsdataverse/sdv-reference-data file the row came from. |

```python
load_nfl_player_aliases()
```

## load_nfl_player_box

Release: [espn_nfl_player_box](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/espn_nfl_player_box) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/espn_nfl_player_box/player_box_{season}.parquet`

:::caution[Coverage]
One row per (game, team, athlete, ESPN stat category): sportsdataverse/nfl-data turns each boxscore.players category's keys into columns, so only that category's columns are filled and every stat is ESPN's display string (cast before arithmetic). A passing row ESPN served without a QBR value fills the named passing columns except adjQBR (QBRating is also null on most 2013 passing rows) and repeats ESPN's seven values in stat_1-stat_7. In 2002-2005 every passing row is like this, in 2006-2019 and 2021 only 6 to 23 a season, and in 2026 all 249 preseason passing rows plus 4 regular-season ones so far. The 2020 and 2022-2025 assets have no stat_* columns, so a multi-season read null-fills them. Published 2002-2026 (season = START year; 2026 includes preseason games). A season with no asset raises NoDataError.
:::

### Returns {#load_nfl_player_box-returns}

| col_name | type | description |
|---|---|---|
| `completions/passingAttempts` | String | Passing category: completions and pass attempts as ESPN's combined 'C/ATT' text (e.g. '21/34'). Null on other categories. |
| `passingYards` | String | Passing category: passing yards for the passer, as text. |
| `yardsPerPassAttempt` | String | Passing category: yards per pass attempt, one decimal, as text. |
| `passingTouchdowns` | String | Passing category: touchdown passes thrown, as text. |
| `interceptions` | String | Interceptions as text, filled in two categories: on passing rows the interceptions the passer threw, on interceptions-category rows the interceptions the defender made. |
| `sacks-sackYardsLost` | String | Passing category: times sacked and yards lost to sacks as ESPN's combined 'sacks-yards' text (e.g. '1-10'). |
| `adjQBR` | String | Passing category: ESPN's adjusted Total QBR for the passer (0-100), as text; '--' where ESPN shows no value. Null on passing rows ESPN served without a QBR value; their other values are in the named passing columns and, by position, in stat_1-stat_7. |
| `QBRating` | String | Passing category: NFL passer rating for the passer (0-158.3 scale), as text. Null on most passing rows of 2013, where the value ESPN served last is not the passer rating. |
| `category` | String | ESPN box-score stat category of the row: passing, rushing, receiving, fumbles, defensive, interceptions, kickReturns, puntReturns, kicking or punting. It decides which stat columns are filled; the rest are null. |
| `athlete_id` | Int64 | ESPN athlete id of the player (Int64). |
| `athlete_name` | String | Player's full name as ESPN displays it in the box score. |
| `jersey` | String | Player's jersey number as ESPN lists it, as text; 822 rows from 2026 preseason games carry a letter suffix ESPN appends (O, D or S, e.g. '12O'). |
| `team_id` | Int64 | ESPN NFL team id of the player's team (Int64, e.g. 1 for the Atlanta Falcons). |
| `rushingAttempts` | String | Rushing category: rushing attempts, as text. |
| `rushingYards` | String | Rushing category: rushing yards, as text; can be negative. |
| `yardsPerRushAttempt` | String | Rushing category: yards per rushing attempt, one decimal, as text. |
| `rushingTouchdowns` | String | Rushing category: rushing touchdowns, as text. |
| `longRushing` | String | Rushing category: longest rush of the game in yards, as text. |
| `receptions` | String | Receiving category: receptions, as text. |
| `receivingYards` | String | Receiving category: receiving yards, as text; can be negative. |
| `yardsPerReception` | String | Receiving category: yards per reception, one decimal, as text. |
| `receivingTouchdowns` | String | Receiving category: receiving touchdowns, as text. |
| `longReception` | String | Receiving category: longest reception of the game in yards, as text. |
| `receivingTargets` | String | Receiving category: times the player was targeted, as text. |
| `totalTackles` | String | Defensive category: total tackles, solo plus assisted, as text (never below soloTackles in 2026). |
| `soloTackles` | String | Defensive category: solo (unassisted) tackles, as text. |
| `sacks` | String | Defensive category: sacks credited to the player, as text; half sacks read '0.5'. |
| `tacklesForLoss` | String | Defensive category: tackles for loss, as text. |
| `passesDefended` | String | Defensive category: passes defended, as text. |
| `QBHits` | String | Defensive category: quarterback hits, as text. |
| `defensiveTouchdowns` | String | Defensive category: touchdowns the player scored on defense, as text. |
| `kickReturns` | String | Kick-return category: kickoff returns, as text. |
| `kickReturnYards` | String | Kick-return category: kickoff-return yards, as text. |
| `yardsPerKickReturn` | String | Kick-return category: yards per kickoff return, one decimal, as text. |
| `longKickReturn` | String | Kick-return category: longest kickoff return of the game in yards, as text. |
| `kickReturnTouchdowns` | String | Kick-return category: kickoff returns taken for touchdowns, as text. |
| `fieldGoalsMade/fieldGoalAttempts` | String | Kicking category: field goals made and attempted as ESPN's combined 'made/att' text (e.g. '2/3'). |
| `fieldGoalPct` | String | Kicking category: field-goal percentage on a 0-100 scale, one decimal, as text. |
| `longFieldGoalMade` | String | Kicking category: longest field goal made in yards, as text ('0' when none was made). |
| `extraPointsMade/extraPointAttempts` | String | Kicking category: extra points made and attempted as ESPN's combined 'made/att' text. |
| `totalKickingPoints` | String | Kicking category: points the kicker scored on field goals and extra points, as text. |
| `punts` | String | Punting category: punts, as text. |
| `puntYards` | String | Punting category: total punt yards, as text. |
| `grossAvgPuntYards` | String | Punting category: gross average yards per punt (before returns), one decimal, as text. |
| `touchbacks` | String | Punting category: punts that went for touchbacks, as text; filled only on punting rows. |
| `puntsInside20` | String | Punting category: punts downed inside the opponent's 20-yard line, as text. |
| `longPunt` | String | Punting category: longest punt of the game in yards, as text. |
| `interceptionYards` | String | Interceptions category: interception return yards, as text; can be negative. |
| `interceptionTouchdowns` | String | Interceptions category: interceptions returned for touchdowns, as text. |
| `puntReturns` | String | Punt-return category: punt returns, as text. |
| `puntReturnYards` | String | Punt-return category: punt-return yards, as text; can be negative. |
| `yardsPerPuntReturn` | String | Punt-return category: yards per punt return, one decimal, as text. |
| `longPuntReturn` | String | Punt-return category: longest punt return of the game in yards, as text. |
| `puntReturnTouchdowns` | String | Punt-return category: punt returns taken for touchdowns, as text. |
| `game_id` | Int64 | ESPN event id of the game (Int64, e.g. 401872656). |
| `season` | Int64 | NFL season, the STARTING year (2026 = the 2026-27 season, playoffs included). |
| `week` | Int64 | ESPN week number of the game; it restarts at 1 within each season_type (in 2026 both the preseason and the regular season start at week 1), so pair it with season_type. |
| `season_type` | Int64 | ESPN season type of the game as an integer: 1 preseason, 2 regular season, 3 postseason (the 2026 asset holds 1 and 2 so far). |
| `nflverse_game_id` | String | nflverse game id 'season_week_away_home' from the nfl-raw crosswalk (String, e.g. '2026_01_ARI_LAC'); preseason games use the PRE form, e.g. '2026_PRE1_TEN_SF' for ESPN preseason week 2. |
| `fumbles` | String | Fumbles category: fumbles by the player, as text. |
| `fumblesLost` | String | Fumbles category: the player's fumbles lost to the opponent, as text. |
| `fumblesRecovered` | String | Fumbles category: fumbles the player recovered, as text. |
| `stat_1` | String | Value 1 of a passing row ESPN served one value short of its keys (no QBR value), kept by position: completions/attempts as 'C/ATT' text, the completions/passingAttempts value. Filled only on those rows, in addition to the named column; absent from the 2020 and 2022-2025 assets (a multi-season read null-fills it); in 2002-2005 every passing row has it. |
| `stat_2` | String | Value 2 of a passing row ESPN served one value short of its keys (no QBR value), kept by position: passing yards, the passingYards value. Filled only on those rows, in addition to the named column; absent from the 2020 and 2022-2025 assets (a multi-season read null-fills it); in 2002-2005 every passing row has it. |
| `stat_3` | String | Value 3 of a passing row ESPN served one value short of its keys (no QBR value), kept by position: yards per pass attempt, the yardsPerPassAttempt value. Filled only on those rows, in addition to the named column; absent from the 2020 and 2022-2025 assets (a multi-season read null-fills it); in 2002-2005 every passing row has it. |
| `stat_4` | String | Value 4 of a passing row ESPN served one value short of its keys (no QBR value), kept by position: touchdown passes, the passingTouchdowns value. Filled only on those rows, in addition to the named column; absent from the 2020 and 2022-2025 assets (a multi-season read null-fills it); in 2002-2005 every passing row has it. |
| `stat_5` | String | Value 5 of a passing row ESPN served one value short of its keys (no QBR value), kept by position: interceptions, the interceptions value. Filled only on those rows, in addition to the named column; absent from the 2020 and 2022-2025 assets (a multi-season read null-fills it); in 2002-2005 every passing row has it. |
| `stat_6` | String | Value 6 of a passing row ESPN served one value short of its keys (no QBR value), kept by position: sacks and yards lost as 'sacks-yards' text, the sacks-sackYardsLost value. Filled only on those rows, in addition to the named column; absent from the 2020 and 2022-2025 assets (a multi-season read null-fills it); in 2002-2005 every passing row has it. |
| `stat_7` | String | Value 7 of a passing row ESPN served one value short of its keys (no QBR value), kept by position: passer rating. Filled only on those rows. Equals QBRating, except on 17 of the 23 such rows in 2013, where it is another number and QBRating is null; absent from the 2020 and 2022-2025 assets (a multi-season read null-fills it); in 2002-2005 every passing row has it. |

```python
load_nfl_player_box(seasons=2026)
```

## load_nfl_player_percentiles

Release: [nfl_player_percentiles](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_player_percentiles) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nfl_player_percentiles/player_percentiles_{season}.parquet`

:::caution[Coverage]
One row per (position_group, pctile): the value of every ranked player metric at the 1st-99th percentile of the season's qualifiers of nfl-data's passing, rushing or receiving table, the thresholds behind those tables' _pct columns (nfl-data stage 06, regular season). Not the same table as load_nfl_percentiles (the team-game ladder): position_group names the player table, not a roster position, and a metric that table does not rank is null on its rows. Qualifiers: 14 dropbacks, 6.25 carries or 1.875 targets per team game. Published 1999-2026; a season with no asset raises NoDataError.
:::

### Returns {#load_nfl_player_percentiles-returns}

| col_name | type | description |
|---|---|---|
| `position_group` | String | Player table the row's thresholds come from: 'passing', 'rushing' or 'receiving' (the table, not a roster position); 99 rows each. |
| `pctile` | Float64 | Percentile level of the row, 0.01 to 0.99 (1st to 99th). |
| `TEPA` | Float64 | Value of total EPA over the player's dropbacks, carries or targets at this pctile among the season's qualifiers of the table (linear interpolation); set on passing, rushing and receiving rows. |
| `EPAgame` | Float64 | Value of EPA per game played at this pctile among the season's qualifiers of the table (linear interpolation); set on passing, rushing and receiving rows. |
| `EPAplay` | Float64 | Value of EPA per play (per dropback, carry or target) at this pctile among the season's qualifiers of the table (linear interpolation); set on passing, rushing and receiving rows. |
| `success` | Float64 | Value of success rate (share of the player's plays with EPA > 0) at this pctile among the season's qualifiers of the table (linear interpolation); set on passing, rushing and receiving rows. |
| `comppct` | Float64 | Value of completion rate (completions / pass attempts, 0-1) at this pctile among the season's qualifiers of the table (linear interpolation); passing rows only, null on the others. |
| `yards` | Float64 | Value of total yards (passing, rushing or receiving) at this pctile among the season's qualifiers of the table (linear interpolation); set on passing, rushing and receiving rows. |
| `yardsplay` | Float64 | Value of yards per play (per pass attempt, carry or target) at this pctile among the season's qualifiers of the table (linear interpolation); set on passing, rushing and receiving rows. |
| `yardsgame` | Float64 | Value of yards per game played at this pctile among the season's qualifiers of the table (linear interpolation); set on passing, rushing and receiving rows. |
| `sack_adj_yards` | Float64 | Value of passing yards minus yards lost on sacks at this pctile among the season's qualifiers of the table (linear interpolation); passing rows only, null on the others. |
| `yardsdropback` | Float64 | Value of sack-adjusted passing yards per dropback at this pctile among the season's qualifiers of the table (linear interpolation); passing rows only, null on the others. |
| `detmer` | Float64 | Value of the Detmer score, (yards / (400 * games)) * (TD + INT) / (1 + \|TD - INT\|) at this pctile among the season's qualifiers of the table (linear interpolation); passing rows only, null on the others. |
| `detmergame` | Float64 | Value of the per-game Detmer score (the same formula on per-game yards, TDs and interceptions) at this pctile among the season's qualifiers of the table (linear interpolation); passing rows only, null on the others. |
| `passing_td` | Float64 | Value of touchdowns (TD passes on passing rows, receiving TDs on receiving rows) at this pctile among the season's qualifiers of the table (linear interpolation); null on rushing rows. |
| `pass_int` | Float64 | Value of interceptions thrown at this pctile among the season's qualifiers of the table (linear interpolation); passing rows only, null on the others. Low is good, so the row at pctile p holds the (1 - p) quantile, the value a player with _pct = 100p has. |
| `sacked` | Float64 | Value of sacks taken at this pctile among the season's qualifiers of the table (linear interpolation); passing rows only, null on the others. Low is good, so the row at pctile p holds the (1 - p) quantile, the value a player with _pct = 100p has. |
| `cpoe` | Float64 | Value of mean nflfastR CPOE (completion percentage over expected, in percentage points) at this pctile among the season's qualifiers of the table (linear interpolation); passing rows only, null on the others. |
| `qb_epa_play` | Float64 | Value of mean nflfastR qb_epa per dropback at this pctile among the season's qualifiers of the table (linear interpolation); passing rows only, null on the others. |
| `epa_cpoe_composite` | Float64 | Value of the EPA + CPOE composite (mean of the EPAplay and cpoe z-scores among qualifying passers) at this pctile among the season's qualifiers of the table (linear interpolation); passing rows only, null on the others. |
| `boom_rate` | Float64 | Value of boom rate (share of games more than one sd above the player's own per-game EPA/play mean) at this pctile among the season's qualifiers of the table (linear interpolation); set on passing, rushing and receiving rows. |
| `plays` | Float64 | Value of carries (the plays column) at this pctile among the season's qualifiers of the table (linear interpolation); rushing rows only, null on the others. |
| `rushing_td` | Float64 | Value of rushing touchdowns at this pctile among the season's qualifiers of the table (linear interpolation); rushing rows only, null on the others. |
| `fumbles` | Float64 | Value of fumbles (carries or targets on which a fumble occurred) at this pctile among the season's qualifiers of the table (linear interpolation); rushing and receiving rows, null on passing. Low is good, so the row at pctile p holds the (1 - p) quantile, the value a player with _pct = 100p has. |
| `stuff_rate` | Float64 | Value of stuff rate (share of carries for 0 or fewer yards) at this pctile among the season's qualifiers of the table (linear interpolation); rushing rows only, null on the others. Low is good, so the row at pctile p holds the (1 - p) quantile, the value a player with _pct = 100p has. |
| `comp` | Float64 | Value of receptions at this pctile among the season's qualifiers of the table (linear interpolation); receiving rows only, null on the others. |
| `targets` | Float64 | Value of targets at this pctile among the season's qualifiers of the table (linear interpolation); receiving rows only, null on the others. |
| `catchpct` | Float64 | Value of catch rate (receptions / targets, 0-1) at this pctile among the season's qualifiers of the table (linear interpolation); receiving rows only, null on the others. |
| `season` | Int64 | Season (START year, Int64) of the ladder, regular season. |

```python
load_nfl_player_percentiles(seasons=2026)
```

## load_nfl_player_war

Release: [nfl_player_war](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nfl_player_war) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nfl_player_war/nfl_player_war_{season}.parquet`

:::caution[Coverage]
One row per player and regular season: wins above replacement for quarterbacks, runners and receivers by the method of the nflWAR paper, split into its passing and rushing parts. season is the starting calendar year.
:::

### Returns {#load_nfl_player_war-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | NFL season the WAR was fit on (regular season only; each season is fit on its own). |
| `player_id` | String | GSIS player id (`00-00xxxxx`). |
| `player_name` | String | The name the play-by-play gives the player most often that season. |
| `position` | String | `QB`, `RB` (RB and FB), `WR` or `TE`, from the roster. |
| `team` | String | Team they made the most model plays for that season. |
| `pass_attempts` | Int64 | Targeted passes in the pass models (QBs; 0 for others). |
| `sacks` | Int64 | Sacks taken, rated as rushes (QBs; 0 for others). |
| `rush_attempts` | Int64 | Rushes in the rush models, scrambles included, sacks excluded. |
| `targets` | Int64 | Targets in the pass models (RB, WR, TE; 0 for QBs). |
| `replacement_passer` | Boolean | QB pooled into the replacement level (under 10% of every team's QB plays); null for others. |
| `replacement_receiver` | Boolean | Receiver past the position's league depth by targets; null for QBs. |
| `replacement_rusher` | Boolean | Non-QB rusher past the league depth by rushes of their rushing pool (RBs alone; WRs and TEs ranked together); null for QBs. |
| `air_ipa` | Float64 | Air-yards WPA added per pass (QB) or target (others): the model intercept. |
| `yac_ipa` | Float64 | Yards-after-catch WPA added per pass or target. |
| `rush_ipa` | Float64 | WPA added per rush (QBs: rushes and sacks). |
| `air_war` | Float64 | Air wins above replacement: plays x (`air_ipa` - replacement level's). |
| `yac_war` | Float64 | Yards-after-catch wins above replacement. |
| `rush_war` | Float64 | Rushing wins above replacement. |
| `war` | Float64 | Total wins above replacement (the three parts summed). |
| `war_sd` | Float64 | Standard deviation of `war` over the drive resamples; null when `n_boot` is 0. |
| `war_lower` | Float64 | 2.5th percentile of `war` over the drive resamples; null when `n_boot` is 0. |
| `war_upper` | Float64 | 97.5th percentile of `war` over the drive resamples; null when `n_boot` is 0. |
| `n_boot` | Int64 | Drive resamples behind the interval (0 when none; a resample too thin to fit is not counted). |

```python
load_nfl_player_war(seasons=2026)
```

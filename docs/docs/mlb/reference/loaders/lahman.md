---
title: "MLB dataset loaders — Lahman"
sidebar_label: "Lahman"
sidebar_position: 1
description: "MLB dataset loaders — Lahman — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# MLB dataset loaders — Lahman

## load_mlb_lahman_people

Release: [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/people.parquet`

:::caution[Coverage]
One season-less file: every person in the database, with birth, death, size, hands and career dates, and their Retrosheet and Baseball Reference ids. For MLB player ids, join load_mlb_chadwick_register() with left_on='retro_id', right_on='key_retro'. From the Lahman Baseball Database (https://sabr.org/lahman-database/), copyright SABR, CC BY-SA 3.0 (https://creativecommons.org/licenses/by-sa/3.0/): credit SABR, and share anything you adapt from the data under the same license.
:::

### Returns {#load_mlb_lahman_people-returns}

| col_name | type | description |
|---|---|---|
| `id` | Int64 | Row number in the source; no other table uses it. |
| `player_id` | String | Lahman player id (playerID), such as ruthba01. One row each: players, managers and others with a Hall of Fame vote or award. |
| `birth_year` | Int64 | Year of birth; null when unknown. |
| `birth_month` | Int64 | Month of birth; null when unknown. |
| `birth_day` | Int64 | Day of birth; null when unknown. |
| `birth_city` | String | City of birth; null when unknown. |
| `birth_country` | String | Country of birth; null when unknown. |
| `birth_state` | String | State of birth; null when unknown. |
| `death_year` | Int64 | Year of death; null for the living or unknown. |
| `death_month` | Int64 | Month of death; null for the living or unknown. |
| `death_day` | Int64 | Day of death; null for the living or unknown. |
| `death_country` | String | Country of death; null for the living or unknown. |
| `death_state` | String | State of death; null for the living or unknown. |
| `death_city` | String | City of death; null for the living or unknown. |
| `name_first` | String | First name the player used. |
| `name_last` | String | Last name, with no suffix split off. |
| `name_given` | String | Given names, usually first and middle. |
| `weight` | Int64 | Playing weight in pounds. |
| `height` | Int64 | Height in inches. |
| `bats` | String | Batting hand: R, L or B for both. |
| `throws` | String | Throwing hand: R or L; B or S, on six people, for both. |
| `debut` | Date | Date of the first major league game; null for people who never played in one, and for nearly all who played only in the Negro Leagues. |
| `bbref_id` | String | Baseball Reference id (bbrefID). Joins key_bbref in load_mlb_chadwick_register(). 12 ids sit on two people each. |
| `final_game` | Date | Date of the last major league game (finalGame); null for players still active, for many last seen in 2023 or 2024, and for nearly everyone without a debut date. |
| `retro_id` | String | Retrosheet id (retroID). Joins the load_mlb_retrosheet_* player ids, and key_retro in load_mlb_chadwick_register(), whose key_mlbam is MLB's id. 21 ids sit on two people each, so check a join for repeated rows. |

```python
load_mlb_lahman_people()
```

## load_mlb_lahman_teams

Release: [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/teams.parquet`

:::caution[Coverage]
One season-less file: one row per team and season, 1871 on, with standings, team batting, pitching and fielding totals, attendance and park factors. From the Lahman Baseball Database (https://sabr.org/lahman-database/), copyright SABR, CC BY-SA 3.0 (https://creativecommons.org/licenses/by-sa/3.0/): credit SABR, and share anything you adapt from the data under the same license.
:::

### Returns {#load_mlb_lahman_teams-returns}

| col_name | type | description |
|---|---|---|
| `year_id` | Int64 | Season, as a year (yearID). |
| `lg_id` | String | League (lgID): AL, NL, earlier major leagues and Negro Leagues. NA is the National Association, not a missing value. |
| `team_id` | String | Lahman team id for that season (teamID), such as NYA. With year_id it is the key of the other tables' team columns. |
| `franch_id` | String | Franchise id (franchID), the same across a team's moves and renames. Joins teams to teams_franchises. |
| `div_id` | String | Division: E, C or W; null in a season without divisions. |
| `rank` | Int64 | Position in the division's or league's final standings. |
| `g` | Int64 | Games played by the team. |
| `g_home` | Int64 | Home games played (Ghome). |
| `w` | Int64 | Wins. For Negro League teams, only games within the league, while player statistics cover all major league opponents; for independent teams, all games. |
| `l` | Int64 | Losses. For Negro League teams, only games within the league; for independent teams, all games. |
| `div_win` | Boolean | True for a division winner; null in a season without division winners, 1994 included. |
| `wc_win` | Boolean | True for a wild card team; null in a season without wild cards. |
| `lg_win` | Boolean | True for the league champion; null where the source has no answer. |
| `ws_win` | Boolean | True for the World Series winner; null where the source has no answer, as in a season without one. |
| `r` | Int64 | Runs scored, not runs allowed. |
| `ab` | Int64 | Official at bats. |
| `h` | Int64 | Hits by the team's batters. |
| `doubles` | Int64 | Doubles (2B in the source). |
| `triples` | Int64 | Triples (3B in the source). |
| `hr` | Int64 | Home runs by the team's batters. |
| `bb` | Int64 | Walks drawn by the team's batters. |
| `so` | Int64 | Strikeouts by the team's batters. |
| `sb` | Int64 | Bases stolen by the batter or team. |
| `cs` | Int64 | Times the team was caught stealing. |
| `hbp` | Int64 | Times the team's batters were hit by a pitch. Null for AL and NL teams from 1876 to 1886 and 1911 to 1969; for 1911 on, sum the batting table. |
| `sf` | Int64 | Sacrifice flies by the team's batters. Null for AL and NL teams before 1970; for 1954 to 1969, sum the batting table. |
| `ra` | Int64 | Runs scored by opponents. |
| `er` | Int64 | Earned runs allowed. |
| `era` | Float64 | Team earned run average. |
| `cg` | Int64 | Complete games by the team's pitchers. |
| `sho` | Int64 | Shutouts by the team's pitchers. |
| `sv` | Int64 | Saves by the team's pitchers. |
| `ip_outs` | Int64 | Outs pitched, innings times 3 (IPouts). |
| `ha` | Int64 | Hits allowed by the team. |
| `hra` | Int64 | Home runs allowed by the team. |
| `bba` | Int64 | Walks allowed by the team. |
| `soa` | Int64 | Strikeouts by the team's pitchers. |
| `e` | Int64 | Errors by the team. |
| `dp` | Int64 | Double plays turned by the team. |
| `fp` | Float64 | Team fielding percentage. |
| `name` | String | Team's full name that season. |
| `park` | String | Name of the team's home ballpark. |
| `attendance` | Int64 | Home attendance for the season. |
| `bpf` | Int64 | Three-year park factor for batters; 100 is neutral. |
| `ppf` | Int64 | Three-year park factor for pitchers; 100 is neutral. |
| `team_id_br` | String | Team id used by Baseball Reference (teamIDBR). |
| `team_id_lahman45` | String | Team id used in version 4.5 of this database (teamIDlahman45). |
| `team_id_retro` | String | Team id used by Retrosheet (teamIDretro). Joins the load_mlb_retrosheet_* team columns. |

```python
load_mlb_lahman_teams()
```

## load_mlb_lahman_teams_franchises

Release: [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/teams_franchises.parquet`

:::caution[Coverage]
One season-less file: one row per franchise, tying together the team ids it has used. From the Lahman Baseball Database (https://sabr.org/lahman-database/), copyright SABR, CC BY-SA 3.0 (https://creativecommons.org/licenses/by-sa/3.0/): credit SABR, and share anything you adapt from the data under the same license.
:::

### Returns {#load_mlb_lahman_teams_franchises-returns}

| col_name | type | description |
|---|---|---|
| `franch_id` | String | Franchise id (franchID), the same across a team's moves and renames. Joins teams to teams_franchises. |
| `franch_name` | String | Franchise name (franchName). |
| `active` | String | Y for a franchise still playing, N for one that is not, NA for a National Association franchise. |
| `na_assoc` | String | Franchise id on the other side of the National Association (NAassoc): on an Association franchise the later one it became, such as ATL for BNA, and on the later one the Association franchise. |

```python
load_mlb_lahman_teams_franchises()
```

## load_mlb_lahman_teams_half

Release: [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/teams_half.parquet`

:::caution[Coverage]
One season-less file: team records by half for the split seasons, 1892 to 1981. Negro League rows cover only the half's first-place team, without a record. From the Lahman Baseball Database (https://sabr.org/lahman-database/), copyright SABR, CC BY-SA 3.0 (https://creativecommons.org/licenses/by-sa/3.0/): credit SABR, and share anything you adapt from the data under the same license.
:::

### Returns {#load_mlb_lahman_teams_half-returns}

| col_name | type | description |
|---|---|---|
| `year_id` | Int64 | Season, as a year (yearID). |
| `lg_id` | String | League (lgID): AL, NL, earlier major leagues and Negro Leagues. NA is the National Association, not a missing value. |
| `team_id` | String | Lahman team id for that season (teamID), such as NYA. Join teams on year_id and team_id. |
| `half` | Int64 | Half of the split season: 1 or 2. |
| `div_id` | String | Division: E, C or W; null in a season without divisions. |
| `div_win` | Boolean | The source holds only N (false) and blank here. |
| `rank` | Int64 | Position in the half's standings. |
| `g` | Int64 | Games played in the half. |
| `w` | Int64 | Wins in the half. |
| `l` | Int64 | Losses in the half. |

```python
load_mlb_lahman_teams_half()
```

## load_mlb_lahman_parks

Release: [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/parks.parquet`

:::caution[Coverage]
One season-less file: one row per major league ballpark. From the Lahman Baseball Database (https://sabr.org/lahman-database/), copyright SABR, CC BY-SA 3.0 (https://creativecommons.org/licenses/by-sa/3.0/): credit SABR, and share anything you adapt from the data under the same license.
:::

### Returns {#load_mlb_lahman_parks-returns}

| col_name | type | description |
|---|---|---|
| `id` | Int64 | Id in the source, from 256 up; no other table uses it. |
| `park_alias` | String | Other names of the ballpark, separated by semicolons. |
| `park_key` | String | Ballpark id (parkkey), such as NYC16. Joins home_games, and parkid in load_mlb_retrosheet_ballparks() for all but 30 parks. |
| `park_name` | String | Name of the ballpark. |
| `city` | String | City the ballpark is in. |
| `state` | String | State or province. |
| `country` | String | Country, as an abbreviation. |

```python
load_mlb_lahman_parks()
```

## load_mlb_lahman_home_games

Release: [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/home_games.parquet`

:::caution[Coverage]
One season-less file: one row per team, season and ballpark: home games played there, with dates and attendance. AL, NL, FL and the 19th-century leagues, without the Negro Leagues. From the Lahman Baseball Database (https://sabr.org/lahman-database/), copyright SABR, CC BY-SA 3.0 (https://creativecommons.org/licenses/by-sa/3.0/): credit SABR, and share anything you adapt from the data under the same license.
:::

### Returns {#load_mlb_lahman_home_games-returns}

| col_name | type | description |
|---|---|---|
| `year_id` | Int64 | Season, as a year (yearkey in the source). |
| `lg_id` | String | League (leaguekey in the source). NA is the National Association, not a missing value. |
| `team_id` | String | Lahman team id for that season (teamkey in the source). Join teams on year_id and team_id. |
| `park_key` | String | Ballpark id (parkkey), such as NYC16. Joins home_games to parks. |
| `span_first` | Date | Date of the team's first home game at the park that season. |
| `span_last` | Date | Date of the team's last home game at the park that season. |
| `games` | Int64 | Home games the team played at the park. |
| `openings` | Int64 | Dates with attendance; fewer than games when there were doubleheaders. 0 on 190 rows up to 1911 means unknown. |
| `attendance` | Int64 | Total attendance at the park for the team's games. 0 on 190 rows up to 1911 means unknown; the zeros of 2020 are real. |

```python
load_mlb_lahman_home_games()
```

## load_mlb_lahman_batting

Release: [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/batting.parquet`

:::caution[Coverage]
One season-less file: one row per player, season and stint with a team, 1871 on. From the Lahman Baseball Database (https://sabr.org/lahman-database/), copyright SABR, CC BY-SA 3.0 (https://creativecommons.org/licenses/by-sa/3.0/): credit SABR, and share anything you adapt from the data under the same license.
:::

### Returns {#load_mlb_lahman_batting-returns}

| col_name | type | description |
|---|---|---|
| `player_id` | String | Lahman player id (playerID), such as ruthba01. Joins every Lahman player table; people has the ids of other sources. |
| `year_id` | Int64 | Season, as a year (yearID). |
| `stint` | Int64 | Order of the player's stints in the season, from 1: a player traded once has stints 1 and 2. 298 player seasons, all in the Negro Leagues or with independent teams, have no stint 1. |
| `team_id` | String | Lahman team id for that season (teamID), such as NYA. Join teams on year_id and team_id. |
| `lg_id` | String | League (lgID): AL, NL, earlier major leagues and Negro Leagues. NA is the National Association, not a missing value. |
| `g` | Int64 | Games played in the season with that team. |
| `ab` | Int64 | Official at bats. |
| `r` | Int64 | Runs scored, not runs allowed. |
| `h` | Int64 | Hits by the batter. |
| `doubles` | Int64 | Doubles (2B in the source). |
| `triples` | Int64 | Triples (3B in the source). |
| `hr` | Int64 | Home runs by the batter. |
| `rbi` | Int64 | Runs batted in (RBI). |
| `sb` | Int64 | Bases stolen by the batter or team. |
| `cs` | Int64 | Times caught stealing. |
| `bb` | Int64 | Walks, intentional ones included. |
| `so` | Int64 | Strikeouts by the batter. |
| `ibb` | Int64 | Intentional walks received. |
| `hbp` | Int64 | Times hit by a pitch. |
| `sh` | Int64 | Sacrifice hits (bunts). |
| `sf` | Int64 | Sacrifice flies; null before the statistic was kept. |
| `gidp` | Int64 | Times grounded into a double play. |

```python
load_mlb_lahman_batting()
```

## load_mlb_lahman_pitching

Release: [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/pitching.parquet`

:::caution[Coverage]
One season-less file: one row per pitcher, season and stint with a team, 1871 on. From the Lahman Baseball Database (https://sabr.org/lahman-database/), copyright SABR, CC BY-SA 3.0 (https://creativecommons.org/licenses/by-sa/3.0/): credit SABR, and share anything you adapt from the data under the same license.
:::

### Returns {#load_mlb_lahman_pitching-returns}

| col_name | type | description |
|---|---|---|
| `player_id` | String | Lahman player id (playerID), such as ruthba01. Joins every Lahman player table; people has the ids of other sources. |
| `year_id` | Int64 | Season, as a year (yearID). |
| `stint` | Int64 | Order of the player's stints in the season, from 1: a player traded once has stints 1 and 2. 298 player seasons, all in the Negro Leagues or with independent teams, have no stint 1. |
| `team_id` | String | Lahman team id for that season (teamID), such as NYA. Join teams on year_id and team_id. |
| `lg_id` | String | League (lgID): AL, NL, earlier major leagues and Negro Leagues. NA is the National Association, not a missing value. |
| `w` | Int64 | Wins credited to the pitcher. |
| `l` | Int64 | Losses charged to the pitcher. |
| `g` | Int64 | Games the pitcher appeared in. |
| `gs` | Int64 | Games started as pitcher. |
| `cg` | Int64 | Complete games pitched. |
| `sho` | Int64 | Shutouts pitched. |
| `sv` | Int64 | Saves credited to the pitcher. |
| `ip_outs` | Int64 | Outs recorded, innings pitched times 3 (IPouts). |
| `h` | Int64 | Hits allowed by the pitcher. |
| `er` | Int64 | Earned runs allowed. |
| `hr` | Int64 | Home runs allowed. |
| `bb` | Int64 | Walks issued by the pitcher. |
| `so` | Int64 | Strikeouts by the pitcher. |
| `ba_opp` | Float64 | Opponents' batting average (BAOpp), as published. 9.99, on 173 Federal League rows of 1914 and 1915, stands for missing; four 1925 Negro League values above 1 are errors. |
| `era` | Float64 | Earned run average, as published; null when no out was recorded. |
| `ibb` | Int64 | Intentional walks issued. |
| `wp` | Int64 | Wild pitches thrown. |
| `hbp` | Int64 | Batters hit by a pitch. |
| `bk` | Int64 | Balks committed. |
| `bfp` | Int64 | Batters faced by the pitcher (BFP). 0 on 68 Federal League rows of 1914 and 1915 whose pitcher recorded outs: unknown there. |
| `gf` | Int64 | Games finished in relief. |
| `r` | Int64 | Runs allowed, earned or not. |
| `sh` | Int64 | Sacrifice hits by opposing batters. |
| `sf` | Int64 | Sacrifice flies by opposing batters. |
| `gidp` | Int64 | Double plays grounded into by opposing batters. |

```python
load_mlb_lahman_pitching()
```

## load_mlb_lahman_fielding

Release: [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/fielding.parquet`

:::caution[Coverage]
One season-less file: one row per player, season, stint and position, 1871 on. Outfield positions are one row, OF: see load_mlb_lahman_fielding_of_split. From the Lahman Baseball Database (https://sabr.org/lahman-database/), copyright SABR, CC BY-SA 3.0 (https://creativecommons.org/licenses/by-sa/3.0/): credit SABR, and share anything you adapt from the data under the same license.
:::

### Returns {#load_mlb_lahman_fielding-returns}

| col_name | type | description |
|---|---|---|
| `player_id` | String | Lahman player id (playerID), such as ruthba01. Joins every Lahman player table; people has the ids of other sources. |
| `year_id` | Int64 | Season, as a year (yearID). |
| `stint` | Int64 | Order of the player's stints in the season, from 1: a player traded once has stints 1 and 2. 298 player seasons, all in the Negro Leagues or with independent teams, have no stint 1. |
| `team_id` | String | Lahman team id for that season (teamID), such as NYA. Join teams on year_id and team_id. |
| `lg_id` | String | League (lgID): AL, NL, earlier major leagues and Negro Leagues. NA is the National Association, not a missing value. |
| `pos` | String | Position: P, C, 1B, 2B, 3B, SS or OF, with a few PH and PR rows in the Negro Leagues. |
| `g` | Int64 | Games at the position. |
| `gs` | Int64 | Games started at the position. |
| `inn_outs` | Int64 | Time in the field as outs, innings times 3 (InnOuts). Null when unknown; so is 0 on most 1925 rows of the NNL and ECL. |
| `po` | Int64 | Putouts in the field. |
| `a` | Int64 | Assists in the field. |
| `e` | Int64 | Errors in the field. |
| `dp` | Int64 | Double plays taken part in. |
| `pb` | Int64 | Passed balls, for catchers. |
| `wp` | Int64 | Wild pitches while catching; 0 or null at other positions. |
| `sb` | Int64 | Bases stolen against the catcher. |
| `cs` | Int64 | Runners caught stealing by the catcher. |
| `zr` | Int64 | Zone rating (ZR). The source fills it only for some catchers, 1954 to 1969. |

```python
load_mlb_lahman_fielding()
```

## load_mlb_lahman_fielding_of

Release: [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/fielding_of.parquet`

:::caution[Coverage]
One season-less file: games by outfield position, 1871 to 1955, without the Negro Leagues. From the Lahman Baseball Database (https://sabr.org/lahman-database/), copyright SABR, CC BY-SA 3.0 (https://creativecommons.org/licenses/by-sa/3.0/): credit SABR, and share anything you adapt from the data under the same license.
:::

### Returns {#load_mlb_lahman_fielding_of-returns}

| col_name | type | description |
|---|---|---|
| `player_id` | String | Lahman player id (playerID), such as ruthba01. Joins every Lahman player table; people has the ids of other sources. |
| `year_id` | Int64 | Season, as a year (yearID). |
| `stint` | Int64 | Order of the player's stints in the season, from 1: a player traded once has stints 1 and 2. 298 player seasons, all in the Negro Leagues or with independent teams, have no stint 1. |
| `g_lf` | Int64 | Games in left field (Glf). |
| `g_cf` | Int64 | Games in center field (Gcf). |
| `g_rf` | Int64 | Games in right field (Grf). |

```python
load_mlb_lahman_fielding_of()
```

## load_mlb_lahman_fielding_of_split

Release: [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/fielding_of_split.parquet`

:::caution[Coverage]
One season-less file: fielding at LF, CF and RF, 1891 on, for the seasons in which the position is known: AL and NL from 1954, Negro Leagues and independent teams 1891 to 1948. For earlier AL and NL seasons see load_mlb_lahman_fielding_of. From the Lahman Baseball Database (https://sabr.org/lahman-database/), copyright SABR, CC BY-SA 3.0 (https://creativecommons.org/licenses/by-sa/3.0/): credit SABR, and share anything you adapt from the data under the same license.
:::

### Returns {#load_mlb_lahman_fielding_of_split-returns}

| col_name | type | description |
|---|---|---|
| `player_id` | String | Lahman player id (playerID), such as ruthba01. Joins every Lahman player table; people has the ids of other sources. |
| `year_id` | Int64 | Season, as a year (yearID). |
| `stint` | Int64 | Order of the player's stints in the season, from 1: a player traded once has stints 1 and 2. 298 player seasons, all in the Negro Leagues or with independent teams, have no stint 1. |
| `team_id` | String | Lahman team id for that season (teamID), such as NYA. Join teams on year_id and team_id. |
| `lg_id` | String | League (lgID): AL, NL, earlier major leagues and Negro Leagues. NA is the National Association, not a missing value. |
| `pos` | String | Outfield position: LF, CF or RF. |
| `g` | Int64 | Games at the position. |
| `gs` | Int64 | Games started at the position. |
| `inn_outs` | Int64 | Time in the field as outs, innings times 3 (InnOuts). 0 means unknown on most 1925 rows of the NNL and ECL. |
| `po` | Int64 | Putouts in the field. |
| `a` | Int64 | Assists in the field. |
| `e` | Int64 | Errors in the field. |
| `dp` | Int64 | Double plays taken part in. |
| `pb` | Int64 | Always 0 or null: a catcher's column. |
| `wp` | Int64 | Always null: the source has the column but no value. |
| `sb` | Int64 | Nearly always 0 or null: a catcher's column. |
| `cs` | Int64 | Always 0 or null: a catcher's column. |
| `zr` | Int64 | Always null: the source has the column but no value. |

```python
load_mlb_lahman_fielding_of_split()
```

## load_mlb_lahman_appearances

Release: [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/appearances.parquet`

:::caution[Coverage]
One season-less file: one row per player, season and team: games at each position. From the Lahman Baseball Database (https://sabr.org/lahman-database/), copyright SABR, CC BY-SA 3.0 (https://creativecommons.org/licenses/by-sa/3.0/): credit SABR, and share anything you adapt from the data under the same license.
:::

### Returns {#load_mlb_lahman_appearances-returns}

| col_name | type | description |
|---|---|---|
| `year_id` | Int64 | Season, as a year (yearID). |
| `team_id` | String | Lahman team id for that season (teamID), such as NYA. Join teams on year_id and team_id. |
| `lg_id` | String | League (lgID): AL, NL, earlier major leagues and Negro Leagues. NA is the National Association, not a missing value. |
| `player_id` | String | Lahman player id (playerID), such as ruthba01. Joins every Lahman player table; people has the ids of other sources. |
| `g_all` | Int64 | Total games played. |
| `gs` | Int64 | Games started at any position. |
| `g_batting` | Int64 | Games in which the player batted. |
| `g_defense` | Int64 | Games in which the player played in the field. |
| `g_p` | Int64 | Games as pitcher. |
| `g_c` | Int64 | Games as catcher. |
| `g_1b` | Int64 | Games as first baseman. |
| `g_2b` | Int64 | Games as second baseman. |
| `g_3b` | Int64 | Games as third baseman. |
| `g_ss` | Int64 | Games as shortstop. |
| `g_lf` | Int64 | Games as left fielder. |
| `g_cf` | Int64 | Games as center fielder. |
| `g_rf` | Int64 | Games as right fielder. |
| `g_of` | Int64 | Games as an outfielder; a game at two outfield positions counts once. |
| `g_dh` | Int64 | Games as designated hitter. |
| `g_ph` | Int64 | Games as pinch hitter. |
| `g_pr` | Int64 | Games as pinch runner. |

```python
load_mlb_lahman_appearances()
```

## load_mlb_lahman_managers

Release: [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/managers.parquet`

:::caution[Coverage]
One season-less file: one row per manager, team and season, in order of service. A few Negro League teams have no known manager. From the Lahman Baseball Database (https://sabr.org/lahman-database/), copyright SABR, CC BY-SA 3.0 (https://creativecommons.org/licenses/by-sa/3.0/): credit SABR, and share anything you adapt from the data under the same license.
:::

### Returns {#load_mlb_lahman_managers-returns}

| col_name | type | description |
|---|---|---|
| `player_id` | String | Lahman id (playerID) of the manager. Joins people. |
| `year_id` | Int64 | Season, as a year (yearID). |
| `team_id` | String | Lahman team id for that season (teamID), such as NYA. Join teams on year_id and team_id. |
| `lg_id` | String | League (lgID): AL, NL, earlier major leagues and Negro Leagues. NA is the National Association, not a missing value. |
| `inseason` | Int64 | Order of the managers within the team's season, from 1. |
| `g` | Int64 | Games managed with the team. |
| `w` | Int64 | Games won as manager. |
| `l` | Int64 | Games lost as manager. |
| `rank` | Int64 | Team's position in the final standings. |
| `plyr_mgr` | Boolean | True for a player-manager (plyrMgr); null for three managers. |

```python
load_mlb_lahman_managers()
```

## load_mlb_lahman_managers_half

Release: [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/managers_half.parquet`

:::caution[Coverage]
One season-less file: manager records by half for the split seasons, 1892 to 1981. From the Lahman Baseball Database (https://sabr.org/lahman-database/), copyright SABR, CC BY-SA 3.0 (https://creativecommons.org/licenses/by-sa/3.0/): credit SABR, and share anything you adapt from the data under the same license.
:::

### Returns {#load_mlb_lahman_managers_half-returns}

| col_name | type | description |
|---|---|---|
| `player_id` | String | Lahman id (playerID) of the manager. Joins people. |
| `year_id` | Int64 | Season, as a year (yearID). |
| `team_id` | String | Lahman team id for that season (teamID), such as NYA. Join teams on year_id and team_id. |
| `lg_id` | String | League (lgID): AL, NL, earlier major leagues and Negro Leagues. NA is the National Association, not a missing value. |
| `inseason` | Int64 | Order of the managers within the team's season, from 1. |
| `half` | Int64 | Half of the split season: 1 or 2. |
| `g` | Int64 | Games managed in the half. |
| `w` | Int64 | Games won in the half. |
| `l` | Int64 | Games lost in the half. |
| `rank` | Int64 | Team's position in the half's standings. |

```python
load_mlb_lahman_managers_half()
```

## load_mlb_lahman_batting_post

Release: [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/batting_post.parquet`

:::caution[Coverage]
One season-less file: postseason batting, one row per player, team and round, 1884 on. From the Lahman Baseball Database (https://sabr.org/lahman-database/), copyright SABR, CC BY-SA 3.0 (https://creativecommons.org/licenses/by-sa/3.0/): credit SABR, and share anything you adapt from the data under the same license.
:::

### Returns {#load_mlb_lahman_batting_post-returns}

| col_name | type | description |
|---|---|---|
| `year_id` | Int64 | Season, as a year (yearID). |
| `round` | String | Postseason round code: WS, ALCS, NLCS, ALDS1, NLWC and so on, with Negro League rounds such as NWS (Negro World Series). |
| `player_id` | String | Lahman player id (playerID), such as ruthba01. Joins every Lahman player table; people has the ids of other sources. |
| `team_id` | String | Lahman team id for that season (teamID), such as NYA. Join teams on year_id and team_id. |
| `lg_id` | String | League (lgID): AL, NL, earlier major leagues and Negro Leagues. NA is the National Association, not a missing value. |
| `g` | Int64 | Games played in the round. |
| `ab` | Int64 | Official at bats. |
| `r` | Int64 | Runs scored, not runs allowed. |
| `h` | Int64 | Hits by the batter. |
| `doubles` | Int64 | Doubles (2B in the source). |
| `triples` | Int64 | Triples (3B in the source). |
| `hr` | Int64 | Home runs by the batter. |
| `rbi` | Int64 | Runs batted in (RBI). |
| `sb` | Int64 | Bases stolen by the batter or team. |
| `cs` | Int64 | Times caught stealing. |
| `bb` | Int64 | Walks, intentional ones included. |
| `so` | Int64 | Strikeouts by the batter. |
| `ibb` | Int64 | Intentional walks received. |
| `hbp` | Int64 | Times hit by a pitch. |
| `sh` | Int64 | Sacrifice hits (bunts). |
| `sf` | Int64 | Sacrifice flies; null before the statistic was kept. |
| `gidp` | Int64 | Times grounded into a double play. |

```python
load_mlb_lahman_batting_post()
```

## load_mlb_lahman_pitching_post

Release: [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/pitching_post.parquet`

:::caution[Coverage]
One season-less file: postseason pitching, one row per pitcher, team and round, 1884 on. From the Lahman Baseball Database (https://sabr.org/lahman-database/), copyright SABR, CC BY-SA 3.0 (https://creativecommons.org/licenses/by-sa/3.0/): credit SABR, and share anything you adapt from the data under the same license.
:::

### Returns {#load_mlb_lahman_pitching_post-returns}

| col_name | type | description |
|---|---|---|
| `player_id` | String | Lahman player id (playerID), such as ruthba01. Joins every Lahman player table; people has the ids of other sources. |
| `year_id` | Int64 | Season, as a year (yearID). |
| `round` | String | Postseason round code: WS, ALCS, NLCS, ALDS1, NLWC and so on, with Negro League rounds such as NWS (Negro World Series). |
| `team_id` | String | Lahman team id for that season (teamID), such as NYA. Join teams on year_id and team_id. |
| `lg_id` | String | League (lgID): AL, NL, earlier major leagues and Negro Leagues. NA is the National Association, not a missing value. |
| `w` | Int64 | Wins credited to the pitcher. |
| `l` | Int64 | Losses charged to the pitcher. |
| `g` | Int64 | Games pitched in the round. |
| `gs` | Int64 | Games started as pitcher. |
| `cg` | Int64 | Complete games pitched. |
| `sho` | Int64 | Shutouts pitched. |
| `sv` | Int64 | Saves credited to the pitcher. |
| `ip_outs` | Int64 | Outs recorded, innings pitched times 3 (IPouts). |
| `h` | Int64 | Hits allowed by the pitcher. |
| `er` | Int64 | Earned runs allowed. |
| `hr` | Int64 | Home runs allowed. |
| `bb` | Int64 | Walks issued by the pitcher. |
| `so` | Int64 | Strikeouts by the pitcher. |
| `ba_opp` | Float64 | Opponents' batting average (BAOpp), as published. |
| `era` | Float64 | Earned run average, as published; null when no out was recorded. |
| `ibb` | Int64 | Intentional walks issued. |
| `wp` | Int64 | Wild pitches thrown. |
| `hbp` | Int64 | Batters hit by a pitch. |
| `bk` | Int64 | Balks committed. |
| `bfp` | Int64 | Batters faced by the pitcher (BFP). |
| `gf` | Int64 | Games finished in relief. |
| `r` | Int64 | Runs allowed, earned or not. |
| `sh` | Int64 | Sacrifice hits by opposing batters. |
| `sf` | Int64 | Sacrifice flies by opposing batters. |
| `gidp` | Int64 | Double plays grounded into by opposing batters. |

```python
load_mlb_lahman_pitching_post()
```

## load_mlb_lahman_fielding_post

Release: [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/fielding_post.parquet`

:::caution[Coverage]
One season-less file: postseason fielding, one row per player, team, round and position, 1903 on. From the Lahman Baseball Database (https://sabr.org/lahman-database/), copyright SABR, CC BY-SA 3.0 (https://creativecommons.org/licenses/by-sa/3.0/): credit SABR, and share anything you adapt from the data under the same license.
:::

### Returns {#load_mlb_lahman_fielding_post-returns}

| col_name | type | description |
|---|---|---|
| `player_id` | String | Lahman player id (playerID), such as ruthba01. Joins every Lahman player table; people has the ids of other sources. |
| `year_id` | Int64 | Season, as a year (yearID). |
| `team_id` | String | Lahman team id for that season (teamID), such as NYA. Join teams on year_id and team_id. |
| `lg_id` | String | League (lgID): AL, NL, earlier major leagues and Negro Leagues. NA is the National Association, not a missing value. |
| `round` | String | Postseason round code: WS, ALCS, NLCS, ALDS1, NLWC and so on, with Negro League rounds such as NWS (Negro World Series). |
| `pos` | String | Position: P, C, 1B, 2B, 3B, SS, LF, CF or RF. |
| `g` | Int64 | Games at the position. |
| `gs` | Int64 | Games started at the position. |
| `inn_outs` | Int64 | Time in the field as outs, innings times 3 (InnOuts). |
| `po` | Int64 | Putouts in the field. |
| `a` | Int64 | Assists in the field. |
| `e` | Int64 | Errors in the field. |
| `dp` | Int64 | Double plays taken part in. |
| `tp` | Int64 | Triple plays taken part in. |
| `pb` | Int64 | Passed balls, for catchers. |
| `sb` | Int64 | Bases stolen against the catcher. |
| `cs` | Int64 | Runners caught stealing by the catcher. |

```python
load_mlb_lahman_fielding_post()
```

## load_mlb_lahman_series_post

Release: [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/series_post.parquet`

:::caution[Coverage]
One season-less file: one row per postseason series, 1884 on. From the Lahman Baseball Database (https://sabr.org/lahman-database/), copyright SABR, CC BY-SA 3.0 (https://creativecommons.org/licenses/by-sa/3.0/): credit SABR, and share anything you adapt from the data under the same license.
:::

### Returns {#load_mlb_lahman_series_post-returns}

| col_name | type | description |
|---|---|---|
| `year_id` | Int64 | Season, as a year (yearID). |
| `round` | String | Postseason round code: WS, ALCS, NLCS, ALDS1, NLWC and so on, with Negro League rounds such as NWS (Negro World Series). |
| `team_id_winner` | String | Lahman team id of the series winner (teamIDwinner). |
| `lg_id_winner` | String | League of the series winner (lgIDwinner). |
| `team_id_loser` | String | Lahman team id of the series loser (teamIDloser). |
| `lg_id_loser` | String | League of the series loser (lgIDloser). |
| `wins` | Int64 | Games the series winner won. |
| `losses` | Int64 | Games the series winner lost. |
| `ties` | Int64 | Tied games in the series. |

```python
load_mlb_lahman_series_post()
```

## load_mlb_lahman_all_star

Release: [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/all_star.parquet`

:::caution[Coverage]
One season-less file: All-Star rosters, 1933 on, East-West and other Negro League All-Star games included. From the Lahman Baseball Database (https://sabr.org/lahman-database/), copyright SABR, CC BY-SA 3.0 (https://creativecommons.org/licenses/by-sa/3.0/): credit SABR, and share anything you adapt from the data under the same license.
:::

### Returns {#load_mlb_lahman_all_star-returns}

| col_name | type | description |
|---|---|---|
| `player_id` | String | Lahman player id (playerID), such as ruthba01. Joins every Lahman player table; people has the ids of other sources. |
| `year_id` | Int64 | Season of the All-Star game (yearID). |
| `game_num` | Int64 | Game number; 0 when one game was played that season, null in the Negro Leagues, whose rows sum the season's games. |
| `game_id` | String | Retrosheet game id, such as ALS195607100; null for the Negro League games and for 1945, when no game was played. |
| `team_id` | String | Lahman team id (teamID). Join teams on year_id and team_id; five rows of the 1937 and 1939 North-South games are not there. |
| `lg_id` | String | League the player represented, East, West, North and South sides included. |
| `gp` | Int64 | 1 when the player got into the game, 0 when not; up to 2 in a Negro League row, which sums the season's games. |
| `starting_pos` | String | Position number of a starter (1 pitcher to 9 right field, 10 for DH). Text, since a row can list several: one per game in the Negro Leagues, such as 8;8, and 1;10 for Ohtani in 2021. |

```python
load_mlb_lahman_all_star()
```

## load_mlb_lahman_awards_players

Release: [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/awards_players.parquet`

:::caution[Coverage]
One season-less file: awards won by players: MVP, Cy Young, Gold Glove, Silver Slugger, player of the week and many more. From the Lahman Baseball Database (https://sabr.org/lahman-database/), copyright SABR, CC BY-SA 3.0 (https://creativecommons.org/licenses/by-sa/3.0/): credit SABR, and share anything you adapt from the data under the same license.
:::

### Returns {#load_mlb_lahman_awards_players-returns}

| col_name | type | description |
|---|---|---|
| `player_id` | String | Lahman player id (playerID), such as ruthba01. Joins every Lahman player table; people has the ids of other sources. |
| `award_id` | String | Name of the award (awardID), such as Most Valuable Player. |
| `year_id` | Int64 | Season, as a year (yearID). |
| `lg_id` | String | League (lgID): AL or NL, ML for an award given across both, or AA for the American Association on two rows of the 1880s. |
| `tie` | Boolean | True when the award was shared; null otherwise. The source marks only ties. |
| `notes` | String | Position for a fielding or batting award given by position, or the month or week of a periodic one. |

```python
load_mlb_lahman_awards_players()
```

## load_mlb_lahman_awards_managers

Release: [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/awards_managers.parquet`

:::caution[Coverage]
One season-less file: awards won by managers. From the Lahman Baseball Database (https://sabr.org/lahman-database/), copyright SABR, CC BY-SA 3.0 (https://creativecommons.org/licenses/by-sa/3.0/): credit SABR, and share anything you adapt from the data under the same license.
:::

### Returns {#load_mlb_lahman_awards_managers-returns}

| col_name | type | description |
|---|---|---|
| `player_id` | String | Lahman id (playerID) of the manager. Joins people. |
| `award_id` | String | Name of the award (awardID), such as BBWAA Manager of the Year. |
| `year_id` | Int64 | Season, as a year (yearID). |
| `lg_id` | String | League (lgID): AL or NL, or ML for an award given across both. |
| `tie` | Boolean | True when the award was shared; null otherwise. The source marks only ties. |
| `notes` | String | Notes about the award. |

```python
load_mlb_lahman_awards_managers()
```

## load_mlb_lahman_awards_share_players

Release: [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/awards_share_players.parquet`

:::caution[Coverage]
One season-less file: voting results for player awards, one row per candidate. From the Lahman Baseball Database (https://sabr.org/lahman-database/), copyright SABR, CC BY-SA 3.0 (https://creativecommons.org/licenses/by-sa/3.0/): credit SABR, and share anything you adapt from the data under the same license.
:::

### Returns {#load_mlb_lahman_awards_share_players-returns}

| col_name | type | description |
|---|---|---|
| `award_id` | String | Name of the award (awardID), such as Most Valuable Player. |
| `year_id` | Int64 | Season, as a year (yearID). |
| `lg_id` | String | League (lgID): AL or NL, or ML for an award given across both. |
| `player_id` | String | Lahman player id (playerID) of the candidate. Joins people. |
| `points_won` | Int64 | Points received in the voting. |
| `points_max` | Int64 | Most points a candidate could receive. |
| `votes_first` | Int64 | First-place votes received. |

```python
load_mlb_lahman_awards_share_players()
```

## load_mlb_lahman_awards_share_managers

Release: [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/awards_share_managers.parquet`

:::caution[Coverage]
One season-less file: voting results for manager awards, one row per candidate. From the Lahman Baseball Database (https://sabr.org/lahman-database/), copyright SABR, CC BY-SA 3.0 (https://creativecommons.org/licenses/by-sa/3.0/): credit SABR, and share anything you adapt from the data under the same license.
:::

### Returns {#load_mlb_lahman_awards_share_managers-returns}

| col_name | type | description |
|---|---|---|
| `award_id` | String | Name of the award (awardID), such as BBWAA Manager of the Year. |
| `year_id` | Int64 | Season, as a year (yearID). |
| `lg_id` | String | League (lgID): AL or NL. |
| `player_id` | String | Lahman id (playerID) of the manager voted on. Joins people. |
| `points_won` | Int64 | Points received in the voting. |
| `points_max` | Int64 | Most points a candidate could receive. |
| `votes_first` | Int64 | First-place votes received. |

```python
load_mlb_lahman_awards_share_managers()
```

## load_mlb_lahman_hall_of_fame

Release: [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/hall_of_fame.parquet`

:::caution[Coverage]
One season-less file: Hall of Fame voting, one row per candidate and ballot, 1936 on. From the Lahman Baseball Database (https://sabr.org/lahman-database/), copyright SABR, CC BY-SA 3.0 (https://creativecommons.org/licenses/by-sa/3.0/): credit SABR, and share anything you adapt from the data under the same license.
:::

### Returns {#load_mlb_lahman_hall_of_fame-returns}

| col_name | type | description |
|---|---|---|
| `player_id` | String | Lahman player id (playerID) of the candidate. Joins people. |
| `year_id` | Int64 | Year of the ballot (yearid in the source). |
| `voted_by` | String | Body that voted, such as BBWAA or Veterans (votedBy). |
| `ballots` | Int64 | Ballots cast in that vote. |
| `needed` | Int64 | Votes needed for election. |
| `votes` | Int64 | Votes received by the candidate. |
| `inducted` | Boolean | True when that vote elected the candidate; null for the 14 candidates of the 2007 Veterans vote on contributors. |
| `category` | String | What the candidate was considered as, such as Player or Manager. |
| `needed_note` | String | Note about the threshold or the record in special votes. |

```python
load_mlb_lahman_hall_of_fame()
```

## load_mlb_lahman_college_playing

Release: [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/college_playing.parquet`

:::caution[Coverage]
One season-less file: the colleges players played for. Seasons end in 2014; colleges of Negro League players have no year. From the Lahman Baseball Database (https://sabr.org/lahman-database/), copyright SABR, CC BY-SA 3.0 (https://creativecommons.org/licenses/by-sa/3.0/): credit SABR, and share anything you adapt from the data under the same license.
:::

### Returns {#load_mlb_lahman_college_playing-returns}

| col_name | type | description |
|---|---|---|
| `player_id` | String | Lahman player id (playerID), such as ruthba01. Joins every Lahman player table; people has the ids of other sources. |
| `school_id` | String | School id (schoolID). Joins schools. |
| `year_id` | Int64 | Year the player played for the school; null when unknown, as for the Negro Leagues. |

```python
load_mlb_lahman_college_playing()
```

## load_mlb_lahman_schools

Release: [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/schools.parquet`

:::caution[Coverage]
One season-less file: one row per college. load_mlb_lahman_college_playing uses all but 165 of the 1,287. From the Lahman Baseball Database (https://sabr.org/lahman-database/), copyright SABR, CC BY-SA 3.0 (https://creativecommons.org/licenses/by-sa/3.0/): credit SABR, and share anything you adapt from the data under the same license.
:::

### Returns {#load_mlb_lahman_schools-returns}

| col_name | type | description |
|---|---|---|
| `school_id` | String | School id (schoolID). An older name of a school adds the first year it was used, such as illinoisst1857. |
| `name_full` | String | Full name of the school. |
| `city` | String | City the school is in. |
| `state` | String | State or province. |
| `country` | String | Country, as an abbreviation. |

```python
load_mlb_lahman_schools()
```

## load_mlb_lahman_salaries

Release: [mlb_lahman](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/mlb_lahman) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/mlb_lahman/salaries.parquet`

:::caution[Coverage]
One season-less file: player salaries by season, 1985 to 2016, where the source stopped. From the Lahman Baseball Database (https://sabr.org/lahman-database/), copyright SABR, CC BY-SA 3.0 (https://creativecommons.org/licenses/by-sa/3.0/): credit SABR, and share anything you adapt from the data under the same license.
:::

### Returns {#load_mlb_lahman_salaries-returns}

| col_name | type | description |
|---|---|---|
| `year_id` | Int64 | Season, as a year (yearID). |
| `team_id` | String | Lahman team id for that season (teamID), such as NYA. Join teams on year_id and team_id. |
| `lg_id` | String | League (lgID): AL or NL. |
| `player_id` | String | Lahman player id (playerID), such as ruthba01. Joins every Lahman player table; people has the ids of other sources. |
| `salary` | Int64 | Salary for the season in US dollars, not adjusted for inflation. |

```python
load_mlb_lahman_salaries()
```

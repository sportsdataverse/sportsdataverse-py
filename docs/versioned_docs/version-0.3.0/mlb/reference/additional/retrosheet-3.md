---
title: "MLB — additional Python functions — Retrosheet: transactions–win"
sidebar_label: "Retrosheet: transactions–win"
sidebar_position: 10
description: "MLB — additional Python functions — Retrosheet: transactions–win — function reference in sdv-py, the SportsDataverse Python package."
---
# MLB — additional Python functions — Retrosheet: transactions–win

### load_mlb_retrosheet_transactions {#load_mlb_retrosheet_transactions}

`load_mlb_retrosheet_transactions(return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Load Retrosheet's transactions: trades, signings, drafts, releases and the rest, from the 1870s to February 2022.

The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
may contact Retrosheet at "www.retrosheet.org".

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe, else polars (default). |

**Returns**

One row per player and step. Rows sharing a `transaction_id` are one deal. The dates are text (`YYYYMMDD`) because a day or month that is not known is `00`.

| col_name | type | description |
|---|---|---|
| `primary_date` | String | Date as YYYYMMDD text; 00 for a day not known, 0000 for a month and day not known, some time before the season began. |
| `time` | Int64 | Null before the day's games, 1 between two teams' games that day, 2 after them; in the off season it may order a player's moves. |
| `approximate` | String | @ where the date is a guess, else null. |
| `secondary_date` | String | Signing date of an amateur draft pick, as YYYYMMDD text. |
| `secondary_approximate` | String | @ where the secondary date is a guess, else null. |
| `transaction_id` | Int64 | Number shared by every row of one transaction. |
| `player` | String | Retrosheet id, or the name of a player who never reached the major leagues; null where nobody is named. |
| `type` | String | Kind of move: T trade, P purchase, F free agent signing, R release, W waivers, Da amateur draft, D rule 5 draft; Retrosheet's readme lists all. |
| `from_team` | String | Team left: a Retrosheet code or a minor-league club's name. |
| `from_league` | String | League left: a major-league code, or a minor league's name in parentheses. |
| `to_team` | String | Team joined: a Retrosheet code or a minor-league club's name. |
| `to_league` | String | League joined: a major-league code, or a minor league's name in parentheses. |
| `draft_type` | String | Amateur draft phase: S secondary, A secondary active, L American Legion, D Dominican; null for the regular draft. |
| `draft_round` | Int64 | Round of the amateur draft. |
| `pick_number` | Int64 | Pick within the draft. |
| `info` | String | Cash, conditions and other notes, as Retrosheet writes them. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | Retrosheet no longer has the file where it was (404), or its archive does not hold the table. |
| `AssetFetchError` | The file could not be fetched (429, 5xx, a dropped connection) or was not a zip archive. |

**Example**

```python
from sportsdataverse.mlb import load_mlb_retrosheet_transactions
transactions = load_mlb_retrosheet_transactions()

# Amateur draft picks

import polars as pl
transactions.filter(pl.col("type") == "Da")
```

### load_mlb_retrosheet_umpires {#load_mlb_retrosheet_umpires}

`load_mlb_retrosheet_umpires(return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Load Retrosheet's umpires, with their first and last games.

A game's own crew is in `load_mlb_retrosheet_games`, and changes during it in the umpire columns of
`load_mlb_retrosheet_plays`.

The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
may contact Retrosheet at "www.retrosheet.org".

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe, else polars (default). |

**Returns**

One row per umpire of 1895 on. Those who worked only from 1871 to 1894 are in `load_mlb_retrosheet_people` alone.

| col_name | type | description |
|---|---|---|
| `id` | String | Retrosheet person id (key_retro in the Chadwick register). |
| `lastname` | String | Umpire's last name. |
| `firstname` | String | Umpire's first name. |
| `first_g` | Date | Date of the first game umpired. |
| `last_g` | Date | Date of the last game umpired. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | Retrosheet no longer has the file where it was (404), or its archive does not hold the table. |
| `AssetFetchError` | The file could not be fetched (429, 5xx, a dropped connection) or was not a zip archive. |

**Example**

```python
from sportsdataverse.mlb import load_mlb_retrosheet_umpires
umpires = load_mlb_retrosheet_umpires()

# Games behind the plate

from sportsdataverse.mlb import load_mlb_retrosheet_games
games = load_mlb_retrosheet_games(2023)
games.join(umpires, left_on="umphome", right_on="id").group_by("lastname", "firstname").len()
```

### load_mlb_retrosheet_wpbl {#load_mlb_retrosheet_wpbl}

`load_mlb_retrosheet_wpbl(return_as_pandas: 'bool' = False) -> 'dict[str, pl.DataFrame | pd.DataFrame]'`

Load Retrosheet's Women's Pro Baseball League data, every table at once: the 2026 season, playoffs included.

The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
may contact Retrosheet at "www.retrosheet.org".

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `return_as_pandas` | `bool` | `False` | If True, returns pandas dataframes, else polars (default). |

**Returns**

`games`, `players`, `team_stats`, `batting`, `pitching`, `fielding` and `plays`, as in `load_mlb_retrosheet_games`, `load_mlb_retrosheet_plays` and the rest, but: the box scores give the result as `wl` and have no `vishome` or `pbp`, `players` has no `season`, and `season` elsewhere is the text `WPBL`. Then `schedule`, `ballparks`, `ejections`, `teams`, `people` and `coaches` (these two with columns of their own) and `events` (the event and box score files, as in `load_mlb_retrosheet_events`). The dates in `people` are text, because this file writes them year, day, month (`20260208` is 2 August 2026).

`games`:

| col_name | type | description |
|---|---|---|
| `gid` | String | Retrosheet game id: home team, date and game number (BOS202304010). Joins every table. |
| `visteam` | String | Retrosheet code of the visiting team. |
| `hometeam` | String | Retrosheet code of the home team. |
| `site` | String | Retrosheet ballpark id (parkid in load_mlb_retrosheet_ballparks). |
| `date` | Date | Date of the game. |
| `number` | Int64 | 0 for the day's only game; 1, 2 or 3 for a game of a doubleheader or tripleheader. |
| `starttime` | String | Local start time as Retrosheet writes it (7:05PM); 0:00PM where not known. |
| `daynight` | String | day or night, as the game is listed. |
| `innings` | Int64 | Scheduled innings where not nine (seven in the 2020 doubleheaders); null means nine. |
| `tiebreaker` | Int64 | Base a runner was placed on to start extra innings (2); null where none was. |
| `usedh` | Boolean | True if the game used a designated hitter. |
| `htbf` | Boolean | True if the home team batted first. |
| `timeofgame` | Int64 | Length of the game in minutes; null or 0 where not known. |
| `attendance` | Int64 | Paid attendance; null or 0 where not known. |
| `fieldcond` | String | Condition of the field (dry, wet, soaked, damp, unknown). |
| `precip` | String | Precipitation (none, drizzle, showers, rain, snow, unknown). |
| `sky` | String | Sky (sunny, cloudy, overcast, night, dome, unknown). |
| `temp` | Int64 | Temperature at game time in degrees Fahrenheit; 0 where not known. |
| `winddir` | String | Wind direction (tolf, fromcf, ltor and so on, or unknown). |
| `windspeed` | Int64 | Wind speed in miles per hour; null where not known. |
| `oscorer` | String | Retrosheet id of the official scorer. |
| `forfeit` | String | y where the game was forfeited (wteam has the winner), else null. |
| `suspend` | Date | Date a suspended game was finished; null where the game was not suspended. |
| `umphome` | String | Retrosheet id of the home plate umpire. |
| `ump1b` | String | Retrosheet id of the first base umpire. |
| `ump2b` | String | Retrosheet id of the second base umpire. |
| `ump3b` | String | Retrosheet id of the third base umpire. |
| `umplf` | String | Retrosheet id of the left field umpire. |
| `umprf` | String | Retrosheet id of the right field umpire. |
| `wp` | String | Retrosheet id of the winning pitcher. |
| `lp` | String | Retrosheet id of the losing pitcher. |
| `save` | String | Retrosheet id of the pitcher credited with the save. |
| `gametype` | String | Kind of game: regular, exhibition, allstar, playoff (a tiebreaker), wildcard, divisionseries, lcs, championship or worldseries. |
| `vruns` | Int64 | Runs scored by the visiting team. |
| `hruns` | Int64 | Runs scored by the home team. |
| `wteam` | String | Retrosheet code of the winning team; null for a tie. |
| `lteam` | String | Retrosheet code of the losing team; null for a tie. |
| `line` | String | y where the line score is known, else null. |
| `batteries` | String | Batteries known: p for the pitchers, both for pitchers and catchers, else null. |
| `lineups` | String | y where the lineups are known, else null. |
| `box` | String | y where Retrosheet has a box score of the game, else null. |
| `pbp` | String | Play-by-play held for the game: y for a full account, d for one deduced from newspaper accounts, else null. |
| `season` | String | Season the game belongs to. |

`players`:

| col_name | type | description |
|---|---|---|
| `id` | String | Retrosheet person id (key_retro in the Chadwick register). |
| `last` | String | Player's last name. |
| `first` | String | Player's first name. |
| `bat` | String | Bats: L, R, B for both, or ? where not known. |
| `throw` | String | Throws: L, R, B for both, or ? where not known. |
| `team` | String | Retrosheet team code (three characters). |
| `g` | Int64 | Games played for the team. |
| `g_p` | Int64 | Games as a pitcher. |
| `g_sp` | Int64 | Games as the starting pitcher. |
| `g_rp` | Int64 | Games as a relief pitcher. |
| `g_c` | Int64 | Games as a catcher. |
| `g_1b` | Int64 | Games as a first baseman. |
| `g_2b` | Int64 | Games as a second baseman. |
| `g_3b` | Int64 | Games as a third baseman. |
| `g_ss` | Int64 | Games as a shortstop. |
| `g_lf` | Int64 | Games as a left fielder. |
| `g_cf` | Int64 | Games as a center fielder. |
| `g_rf` | Int64 | Games as a right fielder. |
| `g_of` | Int64 | Games as an outfielder. |
| `g_dh` | Int64 | Games as a designated hitter. |
| `g_ph` | Int64 | Games as a pinch hitter. |
| `g_pr` | Int64 | Games as a pinch runner. |
| `first_g` | Date | First game for the team that season, of any kind; null where not known. |
| `last_g` | Date | Last game for the team that season, of any kind; null where not known. |

`team_stats`:

| col_name | type | description |
|---|---|---|
| `gid` | String | Retrosheet game id: home team, date and game number (BOS202304010). Joins every table. |
| `team` | String | Retrosheet team code (three characters). |
| `inn1` | Int64 | Runs in inning 1; null where it was not played. |
| `inn2` | Int64 | Runs in inning 2; null where it was not played. |
| `inn3` | Int64 | Runs in inning 3; null where it was not played. |
| `inn4` | Int64 | Runs in inning 4; null where it was not played. |
| `inn5` | Int64 | Runs in inning 5; null where it was not played. |
| `inn6` | Int64 | Runs in inning 6; null where it was not played. |
| `inn7` | Int64 | Runs in inning 7; null where it was not played. |
| `inn8` | Int64 | Runs in inning 8; null where it was not played. |
| `inn9` | Int64 | Runs in inning 9; null where it was not played. |
| `inn10` | Int64 | Runs in inning 10; null where it was not played. |
| `inn11` | Int64 | Runs in inning 11; null where it was not played. |
| `inn12` | Int64 | Runs in inning 12; null where it was not played. |
| `inn13` | Int64 | Runs in inning 13; null where it was not played. |
| `inn14` | Int64 | Runs in inning 14; null where it was not played. |
| `inn15` | Int64 | Runs in inning 15; null where it was not played. |
| `inn16` | Int64 | Runs in inning 16; null where it was not played. |
| `inn17` | Int64 | Runs in inning 17; null where it was not played. |
| `inn18` | Int64 | Runs in inning 18; null where it was not played. |
| `inn19` | Int64 | Runs in inning 19; null where it was not played. |
| `inn20` | Int64 | Runs in inning 20; null where it was not played. |
| `inn21` | Int64 | Runs in inning 21; null where it was not played. |
| `inn22` | Int64 | Runs in inning 22; null where it was not played. |
| `inn23` | Int64 | Runs in inning 23; null where it was not played. |
| `inn24` | Int64 | Runs in inning 24; null where it was not played. |
| `inn25` | Int64 | Runs in inning 25; null where it was not played. |
| `inn26` | Int64 | Runs in inning 26; null where it was not played. |
| `inn27` | Int64 | Runs in inning 27; null where it was not played. |
| `inn28` | Int64 | Runs in inning 28; null where it was not played. |
| `lob` | Int64 | Runners left on base. |
| `mgr` | String | Retrosheet id of the team's manager for the game; null for most Negro League games. |
| `stattype` | String | value for Retrosheet's own figures; official where the league's daily sheet differs; lower or upper for the bounds of an uncertain figure. |
| `b_pa` | Int64 | Plate appearances. |
| `b_ab` | Int64 | At bats by batters. |
| `b_r` | Int64 | Runs scored by batters. |
| `b_h` | Int64 | Hits by batters. |
| `b_d` | Int64 | Doubles by batters. |
| `b_t` | Int64 | Triples by batters. |
| `b_hr` | Int64 | Home runs by batters. |
| `b_rbi` | Int64 | Runs batted in. |
| `b_sh` | Int64 | Sacrifice hits (bunts). |
| `b_sf` | Int64 | Sacrifice flies by batters. |
| `b_hbp` | Int64 | Times hit by a pitch. |
| `b_w` | Int64 | Walks, intentional ones included. |
| `b_iw` | Int64 | Intentional walks by batters. |
| `b_k` | Int64 | Strikeouts by batters. |
| `b_sb` | Int64 | Stolen bases by batters. |
| `b_cs` | Int64 | Times caught stealing. |
| `b_gdp` | Int64 | Times grounded into a double play. |
| `b_xi` | Int64 | Times reached base on interference. |
| `b_roe` | Int64 | Times reached base on an error, counted more widely than roe in the plays: some fielder's choices are in it. |
| `p_ipouts` | Int64 | Outs recorded: innings pitched times three. |
| `p_noout` | Int64 | Batters faced in an inning in which no out was recorded. |
| `p_bfp` | Int64 | Batters faced by pitchers. |
| `p_h` | Int64 | Hits allowed by pitchers. |
| `p_d` | Int64 | Doubles allowed. |
| `p_t` | Int64 | Triples allowed. |
| `p_hr` | Int64 | Home runs allowed. |
| `p_r` | Int64 | Runs allowed, earned or not. |
| `p_er` | Int64 | Earned runs allowed. |
| `p_w` | Int64 | Walks allowed, intentional ones included. |
| `p_iw` | Int64 | Intentional walks allowed. |
| `p_k` | Int64 | Strikeouts by pitchers. |
| `p_hbp` | Int64 | Batters hit by a pitch. |
| `p_wp` | Int64 | Wild pitches thrown. |
| `p_bk` | Int64 | Balks committed. |
| `p_sh` | Int64 | Sacrifice hits allowed. |
| `p_sf` | Int64 | Sacrifice flies allowed. |
| `p_sb` | Int64 | Stolen bases allowed. |
| `p_cs` | Int64 | Runners caught stealing. |
| `p_pb` | Int64 | Passed balls while pitching. |
| `d_po` | Int64 | Putouts in the field. |
| `d_a` | Int64 | Assists in the field. |
| `d_e` | Int64 | Errors in the field. |
| `d_dp` | Int64 | Double plays turned. |
| `d_tp` | Int64 | Triple plays turned. |
| `d_pb` | Int64 | Passed balls by the team's catchers. |
| `d_wp` | Int64 | Wild pitches by the team's pitchers. |
| `d_sb` | Int64 | Stolen bases by the other team. |
| `d_cs` | Int64 | Opposing runners caught stealing. |
| `start_l1` | String | Retrosheet id of the first batter in the starting lineup. |
| `start_l2` | String | Retrosheet id of the second batter in the starting lineup. |
| `start_l3` | String | Retrosheet id of the third batter in the starting lineup. |
| `start_l4` | String | Retrosheet id of the fourth batter in the starting lineup. |
| `start_l5` | String | Retrosheet id of the fifth batter in the starting lineup. |
| `start_l6` | String | Retrosheet id of the sixth batter in the starting lineup. |
| `start_l7` | String | Retrosheet id of the seventh batter in the starting lineup. |
| `start_l8` | String | Retrosheet id of the eighth batter in the starting lineup. |
| `start_l9` | String | Retrosheet id of the ninth batter in the starting lineup. |
| `start_f1` | String | Retrosheet id of the starting pitcher. |
| `start_f2` | String | Retrosheet id of the starting catcher. |
| `start_f3` | String | Retrosheet id of the starting first baseman. |
| `start_f4` | String | Retrosheet id of the starting second baseman. |
| `start_f5` | String | Retrosheet id of the starting third baseman. |
| `start_f6` | String | Retrosheet id of the starting shortstop. |
| `start_f7` | String | Retrosheet id of the starting left fielder. |
| `start_f8` | String | Retrosheet id of the starting center fielder. |
| `start_f9` | String | Retrosheet id of the starting right fielder. |
| `start_f10` | String | Retrosheet id of the starting designated hitter. |
| `date` | Date | Date of the game. |
| `number` | Int64 | 0 for the day's only game; 1, 2 or 3 for a game of a doubleheader or tripleheader. |
| `site` | String | Retrosheet ballpark id (parkid in load_mlb_retrosheet_ballparks). |
| `opp` | String | Retrosheet code of the opposing team. |
| `wl` | String | w or l: whether the team won or lost the game. |
| `gametype` | String | Kind of game: regular, exhibition, allstar, playoff (a tiebreaker), wildcard, divisionseries, lcs, championship or worldseries. |
| `box` | String | y where Retrosheet has a box score of the game, else null. |

`batting`:

| col_name | type | description |
|---|---|---|
| `gid` | String | Retrosheet game id: home team, date and game number (BOS202304010). Joins every table. |
| `id` | String | Retrosheet person id (key_retro in the Chadwick register). |
| `team` | String | Retrosheet team code (three characters). |
| `b_lp` | Int64 | Place in the batting order, 1 to 9; null where not known. |
| `b_seq` | Int64 | Order of appearance at that place in the lineup; 1 is the starter. |
| `stattype` | String | value for Retrosheet's own figures; official where the league's daily sheet differs; lower or upper for the bounds of an uncertain figure. |
| `b_pa` | Int64 | Plate appearances. |
| `b_ab` | Int64 | At bats by batters. |
| `b_r` | Int64 | Runs scored by batters. |
| `b_h` | Int64 | Hits by batters. |
| `b_d` | Int64 | Doubles by batters. |
| `b_t` | Int64 | Triples by batters. |
| `b_hr` | Int64 | Home runs by batters. |
| `b_rbi` | Int64 | Runs batted in. |
| `b_sh` | Int64 | Sacrifice hits (bunts). |
| `b_sf` | Int64 | Sacrifice flies by batters. |
| `b_hbp` | Int64 | Times hit by a pitch. |
| `b_w` | Int64 | Walks, intentional ones included. |
| `b_iw` | Int64 | Intentional walks by batters. |
| `b_k` | Int64 | Strikeouts by batters. |
| `b_sb` | Int64 | Stolen bases by batters. |
| `b_cs` | Int64 | Times caught stealing. |
| `b_gdp` | Int64 | Times grounded into a double play. |
| `b_xi` | Int64 | Times reached base on interference. |
| `b_roe` | Int64 | Times reached base on an error, counted more widely than roe in the plays: some fielder's choices are in it. |
| `dh` | Int64 | 1 if the player was the designated hitter, else null. |
| `ph` | Int64 | 1 if the player pinch hit, else null. |
| `pr` | Int64 | 1 if the player pinch ran, else null. |
| `date` | Date | Date of the game. |
| `number` | Int64 | 0 for the day's only game; 1, 2 or 3 for a game of a doubleheader or tripleheader. |
| `site` | String | Retrosheet ballpark id (parkid in load_mlb_retrosheet_ballparks). |
| `opp` | String | Retrosheet code of the opposing team. |
| `wl` | String | w or l: whether the team won or lost the game. |
| `gametype` | String | Kind of game: regular, exhibition, allstar, playoff (a tiebreaker), wildcard, divisionseries, lcs, championship or worldseries. |
| `box` | String | y where Retrosheet has a box score of the game, else null. |

`pitching`:

| col_name | type | description |
|---|---|---|
| `gid` | String | Retrosheet game id: home team, date and game number (BOS202304010). Joins every table. |
| `id` | String | Retrosheet person id (key_retro in the Chadwick register). |
| `team` | String | Retrosheet team code (three characters). |
| `p_seq` | Int64 | Order of appearance among the team's pitchers; 1 is the starter. |
| `stattype` | String | value for Retrosheet's own figures; official where the league's daily sheet differs; lower or upper for the bounds of an uncertain figure. |
| `p_ipouts` | Int64 | Outs recorded: innings pitched times three. |
| `p_noout` | Int64 | Batters faced in an inning in which no out was recorded. |
| `p_bfp` | Int64 | Batters faced by pitchers. |
| `p_h` | Int64 | Hits allowed by pitchers. |
| `p_d` | Int64 | Doubles allowed. |
| `p_t` | Int64 | Triples allowed. |
| `p_hr` | Int64 | Home runs allowed. |
| `p_r` | Int64 | Runs allowed, earned or not. |
| `p_er` | Int64 | Earned runs allowed. |
| `p_w` | Int64 | Walks allowed, intentional ones included. |
| `p_iw` | Int64 | Intentional walks allowed. |
| `p_k` | Int64 | Strikeouts by pitchers. |
| `p_hbp` | Int64 | Batters hit by a pitch. |
| `p_wp` | Int64 | Wild pitches thrown. |
| `p_bk` | Int64 | Balks committed. |
| `p_sh` | Int64 | Sacrifice hits allowed. |
| `p_sf` | Int64 | Sacrifice flies allowed. |
| `p_sb` | Int64 | Stolen bases allowed. |
| `p_cs` | Int64 | Runners caught stealing. |
| `p_pb` | Int64 | Passed balls while pitching. |
| `wp` | Int64 | 1 for the winning pitcher, else null. |
| `lp` | Int64 | 1 for the losing pitcher, else null. |
| `save` | Int64 | 1 for the pitcher credited with the save, else null. |
| `p_gs` | Int64 | 1 if the pitcher started the game, else null. |
| `p_gf` | Int64 | 1 if the pitcher finished the game in relief, else null. |
| `p_cg` | Int64 | 1 if the pitcher threw a complete game, else null. |
| `date` | Date | Date of the game. |
| `number` | Int64 | 0 for the day's only game; 1, 2 or 3 for a game of a doubleheader or tripleheader. |
| `site` | String | Retrosheet ballpark id (parkid in load_mlb_retrosheet_ballparks). |
| `opp` | String | Retrosheet code of the opposing team. |
| `wl` | String | w or l: whether the team won or lost the game. |
| `gametype` | String | Kind of game: regular, exhibition, allstar, playoff (a tiebreaker), wildcard, divisionseries, lcs, championship or worldseries. |
| `box` | String | y where Retrosheet has a box score of the game, else null. |

`fielding`:

| col_name | type | description |
|---|---|---|
| `gid` | String | Retrosheet game id: home team, date and game number (BOS202304010). Joins every table. |
| `id` | String | Retrosheet person id (key_retro in the Chadwick register). |
| `team` | String | Retrosheet team code (three characters). |
| `d_seq` | Int64 | Order of the player's positions in the game; 1 is the first one played. |
| `d_pos` | Int64 | Position by scorer's number: 1 pitcher, 2 catcher, 3 to 6 infield (first, second, third, short), 7 to 9 outfield. |
| `stattype` | String | value for Retrosheet's own figures; official where the league's daily sheet differs; lower or upper for the bounds of an uncertain figure. |
| `d_ifouts` | Int64 | Outs the player was at the position for. |
| `d_po` | Int64 | Putouts in the field. |
| `d_a` | Int64 | Assists in the field. |
| `d_e` | Int64 | Errors in the field. |
| `d_dp` | Int64 | Double plays taken part in. |
| `d_tp` | Int64 | Triple plays taken part in. |
| `d_pb` | Int64 | Passed balls (catchers). |
| `d_wp` | Int64 | Wild pitches while catching. |
| `d_sb` | Int64 | Stolen bases allowed while catching. |
| `d_cs` | Int64 | Runners caught stealing while catching. |
| `d_gs` | Int64 | 1 if the player started the game at the position, else null. |
| `date` | Date | Date of the game. |
| `number` | Int64 | 0 for the day's only game; 1, 2 or 3 for a game of a doubleheader or tripleheader. |
| `site` | String | Retrosheet ballpark id (parkid in load_mlb_retrosheet_ballparks). |
| `opp` | String | Retrosheet code of the opposing team. |
| `wl` | String | w or l: whether the team won or lost the game. |
| `gametype` | String | Kind of game: regular, exhibition, allstar, playoff (a tiebreaker), wildcard, divisionseries, lcs, championship or worldseries. |
| `box` | String | y where Retrosheet has a box score of the game, else null. |

`plays`:

| col_name | type | description |
|---|---|---|
| `gid` | String | Retrosheet game id: home team, date and game number (BOS202304010). Joins every table. |
| `event` | String | The play as Retrosheet's event file writes it (S8/L78, K, 643/GDP). |
| `inning` | Int64 | Inning of the play. |
| `top_bot` | Int64 | 0 for the top of the inning, 1 for the bottom. |
| `vis_home` | Int64 | 0 if the visiting team is batting, 1 if the home team is. |
| `site` | String | Retrosheet ballpark id; it changes within a suspended game that was finished elsewhere. |
| `batteam` | String | Retrosheet code of the team batting. |
| `pitteam` | String | Retrosheet code of the team in the field. |
| `score_v` | Int64 | Visiting team's runs before the play. |
| `score_h` | Int64 | Home team's runs before the play. |
| `batter` | String | Retrosheet id of the batter. |
| `pitcher` | String | Retrosheet id of the pitcher. |
| `lp` | Int64 | Batter's place in the lineup. |
| `bat_f` | Int64 | Batter's fielding position by scorer's number (10 designated hitter, 11 pinch hitter, 12 pinch runner). |
| `bathand` | String | Side the batter hit from: L, R or B where not known for a switch hitter. |
| `pithand` | String | Hand the pitcher threw with: L or R. |
| `balls` | Int64 | Balls before the last pitch; null where not known. |
| `strikes` | Int64 | Strikes before the last pitch; null where not known. |
| `count` | String | Balls and strikes before the last pitch as text; ?? where not known. |
| `pitches` | String | Pitch sequence in Retrosheet's codes (B ball, C called strike, S swinging strike, F foul, X in play). |
| `nump` | Int64 | Pitches thrown to the batter; null where not known. |
| `pa` | Int64 | 1 if the play ended a plate appearance, else 0. |
| `ab` | Int64 | 1 if the play was an at bat, else 0. |
| `single` | Int64 | 1 for a single, else 0. |
| `double` | Int64 | 1 for a double, else 0. |
| `triple` | Int64 | 1 for a triple, else 0. |
| `hr` | Int64 | 1 for a home run, else 0. |
| `sh` | Int64 | 1 for a sacrifice hit, else 0. |
| `sf` | Int64 | 1 for a sacrifice fly, else 0. |
| `hbp` | Int64 | 1 for a hit batter, else 0. |
| `walk` | Int64 | 1 for a walk, intentional ones included, else 0. |
| `k` | Int64 | 1 for a strikeout, else 0. |
| `xi` | Int64 | 1 if the batter reached on interference or obstruction, else 0. |
| `roe` | Int64 | 1 if the batter reached on an error, else 0. |
| `fc` | Int64 | 1 if the batter reached on a fielder's choice, else 0. |
| `othout` | Int64 | 1 for a batting out of any other kind, else 0. |
| `noout` | Int64 | 1 for a plate appearance no other column covers, else 0. |
| `oth` | Int64 | Sum of othout and noout. |
| `bip` | Int64 | 1 for a ball in play, else 0. |
| `bunt` | Int64 | 1 for a bunt, else 0. |
| `ground` | Int64 | 1 for a ground ball, else 0. |
| `fly` | Int64 | 1 for a fly ball or pop up, else 0. |
| `line` | Int64 | 1 for a line drive, else 0. |
| `iw` | Int64 | 1 for an intentional walk, else 0. |
| `gdp` | Int64 | 1 if the batter grounded into a double play, else 0. |
| `othdp` | Int64 | 1 for a double play of any other kind, else 0. |
| `tp` | Int64 | 1 for a triple play, else 0. |
| `fle` | Int64 | 1 for an error on a foul ball that kept the batter at bat, else 0. |
| `wp` | Int64 | 1 for a wild pitch, else 0. |
| `pb` | Int64 | 1 for a passed ball, else 0. |
| `bk` | Int64 | 1 for a balk, else 0. |
| `oa` | Int64 | 1 for a runner out advancing or another advance no column covers, else 0. |
| `di` | Int64 | 1 for defensive indifference, else 0. |
| `sb2` | Int64 | 1 for a steal of second, else 0. |
| `sb3` | Int64 | 1 for a steal of third, else 0. |
| `sbh` | Int64 | 1 for a steal of home, else 0. |
| `cs2` | Int64 | 1 for a runner caught stealing second, else 0. |
| `cs3` | Int64 | 1 for a runner caught stealing third, else 0. |
| `csh` | Int64 | 1 for a runner caught stealing home, else 0. |
| `pko1` | Int64 | 1 for a pickoff at first, else 0. |
| `pko2` | Int64 | 1 for a pickoff at second, else 0. |
| `pko3` | Int64 | 1 for a pickoff at third, else 0. |
| `k_safe` | Int64 | 1 for a strikeout on which the batter reached base, else 0. |
| `e1` | Int64 | Errors on the play by the pitcher. |
| `e2` | Int64 | Errors on the play by the catcher. |
| `e3` | Int64 | Errors on the play by the first baseman. |
| `e4` | Int64 | Errors on the play by the second baseman. |
| `e5` | Int64 | Errors on the play by the third baseman. |
| `e6` | Int64 | Errors on the play by the shortstop. |
| `e7` | Int64 | Errors on the play by the left fielder. |
| `e8` | Int64 | Errors on the play by the center fielder. |
| `e9` | Int64 | Errors on the play by the right fielder. |
| `outs_pre` | Int64 | Outs before the play. |
| `outs_post` | Int64 | Outs after the play. |
| `br1_pre` | String | Retrosheet id of the runner on first before the play. |
| `br2_pre` | String | Retrosheet id of the runner on second before the play. |
| `br3_pre` | String | Retrosheet id of the runner on third before the play. |
| `br1_post` | String | Retrosheet id of the runner on first after the play. |
| `br2_post` | String | Retrosheet id of the runner on second after the play. |
| `br3_post` | String | Retrosheet id of the runner on third after the play. |
| `lob_id1` | String | Retrosheet id of a runner left on base at the end of the inning (first of three). |
| `lob_id2` | String | Retrosheet id of a runner left on base at the end of the inning (second of three). |
| `lob_id3` | String | Retrosheet id of a runner left on base at the end of the inning (third of three). |
| `pr1_pre` | String | Retrosheet id of the pitcher charged with the runner on first before the play. |
| `pr2_pre` | String | Retrosheet id of the pitcher charged with the runner on second before the play. |
| `pr3_pre` | String | Retrosheet id of the pitcher charged with the runner on third before the play. |
| `pr1_post` | String | Retrosheet id of the pitcher charged with the runner on first after the play. |
| `pr2_post` | String | Retrosheet id of the pitcher charged with the runner on second after the play. |
| `pr3_post` | String | Retrosheet id of the pitcher charged with the runner on third after the play. |
| `run_b` | String | Retrosheet id of the batter if that player scored on the play. |
| `run1` | String | Retrosheet id of the runner on first if that player scored on the play. |
| `run2` | String | Retrosheet id of the runner on second if that player scored on the play. |
| `run3` | String | Retrosheet id of the runner on third if that player scored on the play. |
| `prun_b` | String | Retrosheet id of the pitcher charged with the batter's run. |
| `prun1` | String | Retrosheet id of the pitcher charged with the runner on first's run. |
| `prun2` | String | Retrosheet id of the pitcher charged with the runner on second's run. |
| `prun3` | String | Retrosheet id of the pitcher charged with the runner on third's run. |
| `ur_b` | Int64 | 1 if the batter's run was unearned, else 0. |
| `ur1` | Int64 | 1 if the runner on first's run was unearned, else 0. |
| `ur2` | Int64 | 1 if the runner on second's run was unearned, else 0. |
| `ur3` | Int64 | 1 if the runner on third's run was unearned, else 0. |
| `rbi_b` | Int64 | 1 if the batter's run was batted in, else 0. |
| `rbi1` | Int64 | 1 if the runner on first's run was batted in, else 0. |
| `rbi2` | Int64 | 1 if the runner on second's run was batted in, else 0. |
| `rbi3` | Int64 | 1 if the runner on third's run was batted in, else 0. |
| `runs` | Int64 | Runs scored on the play. |
| `rbi` | Int64 | Runs batted in on the play. |
| `er` | Int64 | Earned runs scored on the play. |
| `tur` | Int64 | Runs on the play that are earned for the pitcher and unearned for the team. |
| `sb2_id` | String | Retrosheet id of the runner who stole second. |
| `sb3_id` | String | Retrosheet id of the runner who stole third. |
| `sbh_id` | String | Retrosheet id of the runner who stole home. |
| `cs2_id` | String | Retrosheet id of the runner caught stealing second. |
| `cs3_id` | String | Retrosheet id of the runner caught stealing third. |
| `csh_id` | String | Retrosheet id of the runner caught stealing home. |
| `l1` | String | Retrosheet id of the player batting first for the team at bat. |
| `l2` | String | Retrosheet id of the player batting second for the team at bat. |
| `l3` | String | Retrosheet id of the player batting third for the team at bat. |
| `l4` | String | Retrosheet id of the player batting fourth for the team at bat. |
| `l5` | String | Retrosheet id of the player batting fifth for the team at bat. |
| `l6` | String | Retrosheet id of the player batting sixth for the team at bat. |
| `l7` | String | Retrosheet id of the player batting seventh for the team at bat. |
| `l8` | String | Retrosheet id of the player batting eighth for the team at bat. |
| `l9` | String | Retrosheet id of the player batting ninth for the team at bat. |
| `lf1` | Int64 | Fielding position of the player batting first. |
| `lf2` | Int64 | Fielding position of the player batting second. |
| `lf3` | Int64 | Fielding position of the player batting third. |
| `lf4` | Int64 | Fielding position of the player batting fourth. |
| `lf5` | Int64 | Fielding position of the player batting fifth. |
| `lf6` | Int64 | Fielding position of the player batting sixth. |
| `lf7` | Int64 | Fielding position of the player batting seventh. |
| `lf8` | Int64 | Fielding position of the player batting eighth. |
| `lf9` | Int64 | Fielding position of the player batting ninth. |
| `f2` | String | Retrosheet id of the catcher. |
| `f3` | String | Retrosheet id of the first baseman. |
| `f4` | String | Retrosheet id of the second baseman. |
| `f5` | String | Retrosheet id of the third baseman. |
| `f6` | String | Retrosheet id of the shortstop. |
| `f7` | String | Retrosheet id of the left fielder. |
| `f8` | String | Retrosheet id of the center fielder. |
| `f9` | String | Retrosheet id of the right fielder. |
| `po0` | Int64 | Putouts on the play by a fielder not identified. |
| `po1` | Int64 | Putouts on the play by the pitcher. |
| `po2` | Int64 | Putouts on the play by the catcher. |
| `po3` | Int64 | Putouts on the play by the first baseman. |
| `po4` | Int64 | Putouts on the play by the second baseman. |
| `po5` | Int64 | Putouts on the play by the third baseman. |
| `po6` | Int64 | Putouts on the play by the shortstop. |
| `po7` | Int64 | Putouts on the play by the left fielder. |
| `po8` | Int64 | Putouts on the play by the center fielder. |
| `po9` | Int64 | Putouts on the play by the right fielder. |
| `a1` | Int64 | Assists on the play by the pitcher. |
| `a2` | Int64 | Assists on the play by the catcher. |
| `a3` | Int64 | Assists on the play by the first baseman. |
| `a4` | Int64 | Assists on the play by the second baseman. |
| `a5` | Int64 | Assists on the play by the third baseman. |
| `a6` | Int64 | Assists on the play by the shortstop. |
| `a7` | Int64 | Assists on the play by the left fielder. |
| `a8` | Int64 | Assists on the play by the center fielder. |
| `a9` | Int64 | Assists on the play by the right fielder. |
| `fseq` | String | Fielders on the out in order, by scorer's number (643); 0 is a fielder not known. |
| `batout1` | Int64 | Position of the fielder who began the first batting out. |
| `batout2` | Int64 | Position of the fielder who began the second batting out. |
| `batout3` | Int64 | Position of the fielder who began the third batting out. |
| `brout_b` | Int64 | Position of the fielder who began a baserunning out of the batter. |
| `brout1` | Int64 | Position of the fielder who began a baserunning out of the runner on first. |
| `brout2` | Int64 | Position of the fielder who began a baserunning out of the runner on second. |
| `brout3` | Int64 | Position of the fielder who began a baserunning out of the runner on third. |
| `firstf` | Int64 | Position of the first fielder to touch a ball in play; 0 where not known. |
| `loc` | String | Where the ball was hit, in Retrosheet's location codes; null where not known. |
| `hittype` | String | Kind of ball in play: G ground, F fly, L line, P pop up, and BG, BP or BL for bunts. |
| `dpopp` | Int64 | 1 with a runner on first and fewer than two outs, else 0. |
| `pivot` | Int64 | Position of the fielder who had the double play to turn; null where there was no chance. |
| `pn` | Int64 | Number of the play within the game. |
| `umphome` | String | Retrosheet id of the home plate umpire. |
| `ump1b` | String | Retrosheet id of the first base umpire. |
| `ump2b` | String | Retrosheet id of the second base umpire. |
| `ump3b` | String | Retrosheet id of the third base umpire. |
| `umplf` | String | Retrosheet id of the left field umpire. |
| `umprf` | String | Retrosheet id of the right field umpire. |
| `date` | Date | Date the play happened; it changes within a suspended game that was finished later. |
| `gametype` | String | Kind of game: regular, exhibition, allstar, playoff (a tiebreaker), wildcard, divisionseries, lcs, championship or worldseries. |
| `pbp` | String | full for a complete account, deduced for one worked out from newspaper accounts. |

`schedule`:

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season of the schedule. |
| `date` | Date | Date the game was scheduled for. |
| `number` | Int64 | 0 for the day's only game between the teams; 1 or 2 for a game of a doubleheader. |
| `day` | String | Day of the week (Sun, Mon and so on). |
| `visitor` | String | Retrosheet code of the visiting team. |
| `visitor_league` | String | League of the visiting team. |
| `visitor_game` | Int64 | Number of the game in the visiting team's schedule. |
| `home` | String | Retrosheet code of the home team. |
| `home_league` | String | League of the home team. |
| `home_game` | Int64 | Number of the game in the home team's schedule. |
| `day_night` | String | d for a day game, n for night, a for afternoon, e for evening (after 5 PM). |
| `location` | String | Retrosheet ballpark id, in the few seasons whose file gives it. |
| `postponed` | String | Why the game was moved or canceled, or where it was moved to; null where played as scheduled. |
| `makeup` | String | Date or dates it was made up, as text; null where it was not moved. |

`ballparks`:

| col_name | type | description |
|---|---|---|
| `parkid` | String | Retrosheet ballpark id (site in the game tables). |
| `name` | String | Name of the ballpark. |
| `aka` | String | Other names the ballpark has had. |
| `city` | String | City of the ballpark. |
| `state` | String | State, province or country code of the ballpark. |
| `start` | Date | Date of the park's first major-league game; null for most Negro League parks. |
| `end` | Date | Date of the park's last major-league game; null while in use and for most Negro League parks. |
| `league` | String | League the park was used by. |
| `notes` | String | Notes on the park and its use. |

`people`:

| col_name | type | description |
|---|---|---|
| `id` | String | Retrosheet person id (key_retro in the Chadwick register). |
| `lastname` | String | Family name of the person. |
| `usename` | String | First name or nickname the person went by. |
| `fullname` | String | Full name, middle names included. |
| `birthdate` | String | Date of birth as Retrosheet wrote it: year, day, month (20040305 is 3 May 2004). |
| `fromcity` | String | City the person is listed as being from. |
| `fromstate` | String | State or province the person is listed as being from. |
| `fromcountry` | String | Country the person is listed as being from. |
| `debut_p` | String | Date of the first league game as a player, as Retrosheet wrote it: year, day, month. |
| `last_p` | String | Date of the last league game as a player, as Retrosheet wrote it: year, day, month. |
| `debut_c` | String | Date of the first league game as a coach, as Retrosheet wrote it: year, day, month. |
| `last_c` | String | Date of the last league game as a coach, as Retrosheet wrote it: year, day, month. |
| `debut_m` | String | Date of the first league game as a manager, as Retrosheet wrote it: year, day, month. |
| `last_m` | String | Date of the last league game as a manager, as Retrosheet wrote it: year, day, month. |
| `debut_u` | String | Date of the first league game as an umpire, as Retrosheet wrote it: year, day, month. |
| `last_u` | String | Date of the last league game as an umpire, as Retrosheet wrote it: year, day, month. |
| `bats` | String | Bats: L, R or B for both. |
| `throws` | String | Throws: L, R or B for both. |
| `height` | Float64 | Height in inches. |

`coaches`:

| col_name | type | description |
|---|---|---|
| `id` | String | Retrosheet person id (key_retro in the Chadwick register). |
| `year` | Int64 | Season coached. |
| `team` | String | Retrosheet team code (three characters). |
| `role` | String | Job on the staff: Pitching, Hitting, 1B, 3B, Bench or Bullpen; null where not known. |
| `start` | Date | Date of the coach's first game in the role. |
| `end` | Date | Date of the coach's last game in the role. |

`ejections`:

| col_name | type | description |
|---|---|---|
| `gameid` | String | Retrosheet game id (gid in the game tables). |
| `date` | Date | Date of the game. |
| `dh` | Int64 | 1 or 2 for a game of a doubleheader, else null. |
| `ejectee` | String | Retrosheet id of the person ejected. |
| `ejecteename` | String | Name of the person ejected. |
| `team` | String | Retrosheet code of the ejected person's team. |
| `job` | String | P player, M manager, C coach, T trainer or N for anyone else. |
| `umpire` | String | Retrosheet id of the umpire. |
| `umpirename` | String | Name of the umpire. |
| `inning` | Int64 | Inning of the ejection; null where not known. |
| `reason` | String | Reason for the ejection. |

`teams`:

| col_name | type | description |
|---|---|---|
| `team` | String | Retrosheet team code (three characters). |
| `league` | String | League code (AL, NL, NN1, NAL and so on), several joined by semicolons; null for independent and all-star teams. |
| `city` | String | City, or the first part of the name. |
| `nickname` | String | Nickname the team used. |
| `first` | Int64 | First season of the team code. |
| `last` | Int64 | Last season of the team code. |

`events`:

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season of the file. |
| `file` | String | Name of the file the record is in (2023BOS.EVA): team, league, EV for events, ED for deduced events, EB for box scores. |
| `gid` | String | Retrosheet game id the record belongs to. |
| `sequence` | Int64 | Place of the record in its game, from 1. |
| `record_type` | String | First field of the record: id, version, info, start, sub, play, data, com, badj, padj, ladj, radj, presadj, line, stat or event. |
| `fields` | List(String) | The record's other fields in order, as text. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | The archive is gone, or no longer holds one of the tables. |
| `AssetFetchError` | The file could not be fetched (429, 5xx, a dropped connection) or was not a zip archive. |

**Example**

```python
from sportsdataverse.mlb import load_mlb_retrosheet_wpbl
wpbl = load_mlb_retrosheet_wpbl()
import polars as pl
wpbl["batting"].group_by("id").agg(pl.col("b_h").sum(), pl.col("b_ab").sum())

# With names

wpbl["batting"].join(wpbl["people"].select("id", "fullname"), on="id", how="left")
```

### mlb_retrosheet_base_out_states {#mlb_retrosheet_base_out_states}

`mlb_retrosheet_base_out_states(plays: 'pl.DataFrame', games: 'pl.DataFrame | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

One row per plate appearance (PA) from Retrosheet's plays: the situation before it and the runs after it.

The columns are those of `sportsdataverse.mlb.mlb_run_expectancy.pbp_base_out_states`, which reads MLB's own
play-by-play from 2000 on, so its output and this one go into the same models. A steal, wild pitch or pickoff
belongs to the PA it happened in, and a PA the inning ended on (a runner caught stealing) counts as one.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `plays` | `pl.DataFrame` |  | Output of `sportsdataverse.mlb.load_mlb_retrosheet_plays`. |
| `games` | `pl.DataFrame \| None` | `None` | Output of `sportsdataverse.mlb.load_mlb_retrosheet_games`, for the games not scheduled for 9 innings (the 7-inning doubleheaders of 2020 and 2021). Without it every game is taken as 9. |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe, else polars (default). |

**Returns**

One row per PA, in game order within `game_id`.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Retrosheet game id (BOS197510210). |
| `season` | Int64 | Season of the game. |
| `inning` | Int64 | Inning the PA was in. |
| `half` | String | `top` or `bottom`: the team that bats first, or the one that bats last. |
| `at_bat_index` | Int64 | The PA's place in the game, from 0. |
| `base_state` | String | Bases taken before the PA (`1_3` is runners on first and third). |
| `outs_start` | Int64 | Outs before the PA. |
| `runs_on_play` | Int64 | Runs scored during the PA. |
| `runs_rest_of_inning` | Int64 | Runs scored from the PA to the end of the half-inning. |
| `score_diff` | Int64 | Score before the PA: the team that bats last, less the team that bats first. |
| `scheduled_innings` | Int64 | Innings the game was scheduled for. |
| `batter` | String | Retrosheet id of the last batter of the PA. |
| `pitcher` | String | Retrosheet id of the last pitcher of the PA. |

**Example**

```python
from sportsdataverse.mlb import load_mlb_retrosheet_plays, mlb_retrosheet_base_out_states
states = mlb_retrosheet_base_out_states(load_mlb_retrosheet_plays(1975))

# With the scheduled length of each game

from sportsdataverse.mlb import load_mlb_retrosheet_games
states = mlb_retrosheet_base_out_states(load_mlb_retrosheet_plays(2021), load_mlb_retrosheet_games(2021))
```

### mlb_retrosheet_elo {#mlb_retrosheet_elo}

`mlb_retrosheet_elo(games: 'pl.DataFrame | None' = None, game_logs: 'pl.DataFrame | None' = None, franchises: 'pl.DataFrame | None' = None, *, config: 'EloConfig' = EloConfig(k=4.0, z=400.0, hfa=65.0, init=1500.0, carryover=0.67, mov_mult=True, season_start_group=None, min_group_size=7, fallback_group=None), return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Elo rating of both teams before and after every major-league game since 1871.

Every regular-season and postseason game counts, Negro League games included. A rating never uses a later result:
it is what the games before that one say. A club keeps its rating when it changes city, and goes a third of the way
back to 1500 between one season it plays and the next. A win by more runs counts for more, and home-field advantage
is set by the home teams' record in the ten seasons before. A forfeited game changes nobody's rating.

Ratings compare teams that share opponents. The American and National Leagues met only in the World Series before
1997, and the Negro Leagues' games against them are exhibitions, which are left out: a 1550 there and a 1550 here
are each that far above their own league's average, not equals. Every team starts at 1500, so a new league (1884,
1901, 1914) starts out rated as if it were average.

The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
may contact Retrosheet at "www.retrosheet.org". Show that notice (`RETROSHEET_NOTICE`) with anything you publish
from this data.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `games` | `pl.DataFrame \| None` | `None` | Output of `sportsdataverse.mlb.load_mlb_retrosheet_games`. By default every season is fetched; with fewer seasons the ratings start from the first one given. |
| `game_logs` | `pl.DataFrame \| None` | `None` | Output of `sportsdataverse.mlb.load_mlb_retrosheet_game_logs` for the seasons `games` does not have (1876 to 1894). By default those are fetched, unless `games` is given. |
| `franchises` | `pl.DataFrame \| None` | `None` | Output of `sportsdataverse.mlb.load_mlb_retrosheet_franchises`, fetched by default. |
| `config` | `EloConfig` | `EloConfig(k=4.0, z=400.0, hfa=65.0, init=1500.0, carryover=0.67, mov_mult=True, season_start_group=None, min_group_size=7, fallback_group=None)` | Settings of the rating. `hfa` is not used. |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe, else polars (default). |

**Returns**

One row per game, in the order played. A suspended game stands at the date it began.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Retrosheet game id (home team, date, game of the day). |
| `season` | Int64 | Season of the game. |
| `date` | Date | Date of the game. |
| `game_type` | String | Retrosheet's kind of game (regular, playoff, worldseries ...). |
| `home_team` | String | Retrosheet code of the home team that season. |
| `away_team` | String | Retrosheet code of the visitors that season. |
| `home_franchise` | String | Code the home team's club has today, or its own code if it is gone. |
| `away_franchise` | String | The same for the visitors. |
| `home_runs` | Int64 | Runs of the home team. |
| `away_runs` | Int64 | Runs of the visitors. |
| `home_elo_pre` | Float64 | Rating of the home team before the game. |
| `away_elo_pre` | Float64 | Rating of the visitors before the game. |
| `home_win_prob` | Float64 | Chance of a home win those ratings and home-field advantage give. |
| `home_elo_post` | Float64 | Rating of the home team after the game. |
| `away_elo_post` | Float64 | Rating of the visitors after the game. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | Retrosheet no longer has a file where it was (404). |
| `AssetFetchError` | A file could not be fetched (429, 5xx, a dropped connection). |

**Example**

```python
from sportsdataverse.mlb import mlb_retrosheet_elo
elo = mlb_retrosheet_elo()

# The best teams at the end of a season

import polars as pl
sides = [
    elo.select("season", "date", team=f"{s}_team", rating=f"{s}_elo_post") for s in ("home", "away")
]
last = pl.concat(sides).sort("date").group_by("season", "team", maintain_order=True).last()
last.sort("rating", descending=True).head(10)
```

### mlb_retrosheet_play_values {#mlb_retrosheet_play_values}

`mlb_retrosheet_play_values(plays: 'pl.DataFrame', games: 'pl.DataFrame | None' = None, eras: 'Eras | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Runs and win probability each plate appearance (PA) added, against the run environment of its own era.

`re24` is the runs scored in the PA plus the change in run expectancy; `bat_wpa` is the change in the chance of
winning, for the team at bat. Both use the era tables of `mlb_retrosheet_run_expectancy` and
`mlb_retrosheet_win_expectancy`, so an average home run of 1968 adds more win probability than one of 2000,
though not more runs.

The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
may contact Retrosheet at "www.retrosheet.org". Show that notice (`RETROSHEET_NOTICE`) with anything you publish
from this data.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `plays` | `pl.DataFrame` |  | Output of `sportsdataverse.mlb.load_mlb_retrosheet_plays`. The PAs are valued with the tables in the package, so one game is enough. |
| `games` | `pl.DataFrame \| None` | `None` | Output of `sportsdataverse.mlb.load_mlb_retrosheet_games`, for the games not scheduled for 9 innings. Without it every game is taken as 9. |
| `eras` | `Mapping[str, tuple[int, int]] \| None` | `None` | First and last season of each era, by name. Default `MLB_RUN_ERAS`. A PA outside every era has null values. |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe, else polars (default). |

**Returns**

One row per PA, in game order within `game_id`: the columns of `mlb_retrosheet_base_out_states`, and these.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Retrosheet game id (BOS197510210). |
| `season` | Int64 | Season of the game. |
| `inning` | Int64 | Inning the PA was in. |
| `half` | String | `top` or `bottom`: the team that bats first, or the one that bats last. |
| `at_bat_index` | Int64 | The PA's place in the game, from 0. |
| `base_state` | String | Bases taken before the PA (`1_3` is runners on first and third). |
| `outs_start` | Int64 | Outs before the PA. |
| `runs_on_play` | Int64 | Runs scored during the PA. |
| `runs_rest_of_inning` | Int64 | Runs scored from the PA to the end of the half-inning. |
| `score_diff` | Int64 | Score before the PA: the team that bats last, less the team that bats first. |
| `scheduled_innings` | Int64 | Innings the game was scheduled for. |
| `batter` | String | Retrosheet id of the last batter of the PA. |
| `pitcher` | String | Retrosheet id of the last pitcher of the PA. |
| `era` | String | Era whose tables value the PA. |
| `re_start` | Float64 | Run expectancy before the PA. |
| `re_end` | Float64 | Run expectancy after it: 0 when it ends the half-inning. |
| `re24` | Float64 | `runs_on_play + re_end - re_start`. |
| `home_win_exp` | Float64 | Chance, before the PA, that the team that bats last wins. |
| `delta_home_win_exp` | Float64 | How much the PA changed it. A game's rows add up to its result less 0.5. |
| `bat_wpa` | Float64 | The same change for the team at bat. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `eras` is empty, or has an era that ends before it starts or overlaps another. |

**Example**

```python
from sportsdataverse.mlb import load_mlb_retrosheet_plays, mlb_retrosheet_play_values
values = mlb_retrosheet_play_values(load_mlb_retrosheet_plays(1975))

# The biggest swings of the 1975 World Series' sixth game

import polars as pl
values.filter(pl.col("game_id") == "BOS197510210").sort("bat_wpa", descending=True).head()
```

### mlb_retrosheet_run_expectancy {#mlb_retrosheet_run_expectancy}

`mlb_retrosheet_run_expectancy(eras: 'Eras | None' = None, *, states: 'pl.DataFrame | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Runs a team still scores in the half-inning from each of the 24 base-out states, in each era since 1907.

This is the matrix of `sportsdataverse.mlb.mlb_run_expectancy.mlb_run_expectancy_matrix` for any span of
seasons, with no download: the package carries the count of every regular-season plate appearance (PA) in
Retrosheet's play-by-play, by season. The bottom of the last scheduled inning and of every extra one is left out,
because a walk-off cuts it short.

The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
may contact Retrosheet at "www.retrosheet.org". Show that notice (`RETROSHEET_NOTICE`) with anything you publish
from this data.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `eras` | `Mapping[str, tuple[int, int]] \| None` | `None` | First and last season of each era, by name, such as `{"deadball": (1907, 1919)}`. One season is `{"1968": (1968, 1968)}`. Eras can't overlap, and the seasons between them are left out. Default `MLB_RUN_ERAS`. |
| `states` | `pl.DataFrame \| None` | `None` | Output of `mlb_retrosheet_base_out_states`, to count those PAs instead of the ones in the package (one league, say, or the postseason). |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe, else polars (default). |

**Returns**

One row per era, base state and number of outs seen. An era with no PAs has no rows.

| col_name | type | description |
|---|---|---|
| `era` | String | Name of the era. |
| `first_season` | Int64 | First season of the era. |
| `last_season` | Int64 | Last season of the era. |
| `base_state` | String | Bases taken before the PA (`1_3` is runners on first and third). |
| `outs` | Int64 | Outs before the PA. |
| `re` | Float64 | Mean runs scored from there to the end of the half-inning. |
| `n` | Int64 | Number of PAs counted. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `eras` is empty, or has an era that ends before it starts or overlaps another. |

**Example**

```python
from sportsdataverse.mlb import mlb_retrosheet_run_expectancy
table = mlb_retrosheet_run_expectancy()

# The year of the pitcher against the steroid era

two = mlb_retrosheet_run_expectancy({"1968": (1968, 1968), "2000": (2000, 2000)})
two.pivot("era", index=["base_state", "outs"], values="re")
```

### mlb_retrosheet_win_expectancy {#mlb_retrosheet_win_expectancy}

`mlb_retrosheet_win_expectancy(eras: 'Eras | None' = None, *, states: 'pl.DataFrame | None' = None, scheduled_innings: 'int' = 9, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Chance of winning from every inning, score, base state and number of outs, in each era since 1907.

The same lead is safer in a low-scoring era. As in
`sportsdataverse.mlb.mlb_win_expectancy.mlb_win_expectancy`, the two teams are equal: the runs each
half-inning still yields follow the era's own distribution, and the rest of the game is played out from there.
Home-field advantage is left out, so a game starts at 0.5. The counts ship with the package, so there is no
download.

The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
may contact Retrosheet at "www.retrosheet.org". Show that notice (`RETROSHEET_NOTICE`) with anything you publish
from this data.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `eras` | `Mapping[str, tuple[int, int]] \| None` | `None` | First and last season of each era, by name. Default `MLB_RUN_ERAS`. A single season works, but leans on all eras together in its rarest states. |
| `states` | `pl.DataFrame \| None` | `None` | Output of `mlb_retrosheet_base_out_states`, to count those plate appearances instead of the ones in the package. |
| `scheduled_innings` | `int` | `9` | Length of the game: 9, or 7 for a doubleheader of 2020 or 2021. |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe, else polars (default). |

**Returns**

One row per era and situation, for leads of up to 10 runs.

| col_name | type | description |
|---|---|---|
| `era` | String | Name of the era. |
| `inning` | Int64 | Inning; one more than `scheduled_innings` stands for every extra inning. |
| `half` | String | `top` or `bottom`. |
| `automatic_runner` | Boolean | Extra innings only: whether each half opens with a runner on second (from 2020). |
| `base_state` | String | Bases taken (`1_3` is runners on first and third). |
| `outs` | Int64 | Outs in the half-inning. |
| `score_diff` | Int64 | Score: the team that bats last, less the team that bats first. |
| `home_win_exp` | Float64 | Chance that the team that bats last wins. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `eras` is empty, or has an era that ends before it starts or overlaps another, or `scheduled_innings` is below 1. |

**Example**

```python
from sportsdataverse.mlb import mlb_retrosheet_win_expectancy
table = mlb_retrosheet_win_expectancy()

# A two-run lead going to the bottom of the ninth, era by era

import polars as pl
table.filter(
    pl.col("inning") == 9, pl.col("half") == "bottom", pl.col("base_state") == "___",
    pl.col("outs") == 0, pl.col("score_diff") == -2,
)
```

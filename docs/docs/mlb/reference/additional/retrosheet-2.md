---
title: "MLB — additional Python functions — Retrosheet: plays–teams"
sidebar_label: "Retrosheet: plays–teams"
sidebar_position: 8
description: "MLB — additional Python functions — Retrosheet: plays–teams — function reference in sdv-py, the SportsDataverse Python package."
---
# MLB — additional Python functions — Retrosheet: plays–teams

### load_mlb_retrosheet_plays {#load_mlb_retrosheet_plays}

`load_mlb_retrosheet_plays(seasons: 'Seasons', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Load Retrosheet's parsed play-by-play: one row per play, back to 1903 (and the 1900 postseason).

Each play carries Retrosheet's own event string and everything read from it: the batter, pitcher and all nine
fielders, the runners before and after, outs, runs, who fielded the ball, and the pitch sequence where known.

Each season asked for is read from the `mlb_retrosheet` data release, whose README dates it, and from
retrosheet.org where the release does not have the season.

The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
may contact Retrosheet at "www.retrosheet.org". Show that notice (`RETROSHEET_NOTICE`) with anything you publish
from this data.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| Iterable[int]` |  | Season or seasons: 1900, 1903 and 1905 on. A recent season is about 200,000 rows and 175 MB in memory, and all of them are 17 million rows, so load long spans a few seasons at a time. |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe, else polars (default). |

**Returns**

One row per play, in game order within `gid`. Counting columns (`pa`, `hr`, `runs` ...) are 0 or 1 (or a count) and add up to the box score. `pbp` is `deduced` where the plays were worked out from newspaper box scores and stories, and `full` where a full account survives. `gid` and `pn` are unique together: Retrosheet's files hold two games twice (NYA190810020, ANA201904040), returned once here. `load_field_descriptions(function="load_mlb_retrosheet_plays")` describes every column.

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

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | No season, a season that is not a whole year, or HTTP 400 / 422. |
| `NoDataError` | A file is no longer where it was (404), or its archive does not hold the table. |
| `AssetFetchError` | A file could not be fetched (429, 5xx, a dropped connection) or was not a zip archive. |

**Example**

```python
from sportsdataverse.mlb import load_mlb_retrosheet_plays
plays = load_mlb_retrosheet_plays(2023)

# Home runs by batter

import polars as pl
plays.group_by("batter").agg(pl.col("hr").sum()).sort("hr", descending=True).head()
```

### load_mlb_retrosheet_relatives {#load_mlb_retrosheet_relatives}

`load_mlb_retrosheet_relatives(return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Load Retrosheet's family ties between people in the biographical file.

The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
may contact Retrosheet at "www.retrosheet.org".

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe, else polars (default). |

**Returns**

One row per tie: `id1` is the `relation` of `id2`.

| col_name | type | description |
|---|---|---|
| `id1` | String | Retrosheet id of the person who is the relation. |
| `relation` | String | What id1 is to id2: Brother, Father, Grandfather, Uncle and so on. |
| `id2` | String | Retrosheet id of the person id1 is related to. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | Retrosheet no longer has the file where it was (404), or its archive does not hold the table. |
| `AssetFetchError` | The file could not be fetched (429, 5xx, a dropped connection) or was not a zip archive. |

**Example**

```python
from sportsdataverse.mlb import load_mlb_retrosheet_relatives
relatives = load_mlb_retrosheet_relatives()

# Brothers

import polars as pl
relatives.filter(pl.col("relation") == "Brother")
```

### load_mlb_retrosheet_rosters {#load_mlb_retrosheet_rosters}

`load_mlb_retrosheet_rosters(seasons: 'Seasons | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Load Retrosheet's rosters: every player on every team, by season, from 1871.

The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
may contact Retrosheet at "www.retrosheet.org".

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| Iterable[int] \| None` | `None` | Season or seasons. None (default) for all (about 140,000 rows). |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe, else polars (default). |

**Returns**

One row per player on a roster. An All-Star roster (`roster` `ALS` or `NLS`) lists players again: leave those two rosters out to count each team's players once.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season of the roster. |
| `roster` | String | Team whose roster it is: a Retrosheet team code, or ALS and NLS for the All-Star teams. |
| `id` | String | Retrosheet person id (key_retro in the Chadwick register). |
| `last` | String | Player's last name. |
| `first` | String | Player's first name. |
| `bats` | String | Bats: L, R, B for both, or ? where not known. |
| `throws` | String | Throws: L, R, B for both, or ? where not known. |
| `team` | String | Retrosheet code of the player's team. |
| `position` | String | Main position: P, C, 1B, 2B, 3B, SS, CF, OF, DH, PH, PR, or X, B or null where not known. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | A season that is not a whole year, or HTTP 400 / 422. |
| `NoDataError` | Retrosheet no longer has the file where it was (404). |
| `AssetFetchError` | The file could not be fetched (429, 5xx, a dropped connection) or was not a zip archive. |

**Example**

```python
from sportsdataverse.mlb import load_mlb_retrosheet_rosters
rosters = load_mlb_retrosheet_rosters(2023)

# One club

import polars as pl
rosters.filter(pl.col("roster") == "ATL")
```

### load_mlb_retrosheet_schedules {#load_mlb_retrosheet_schedules}

`load_mlb_retrosheet_schedules(seasons: 'Seasons | None' = None, original_2020: 'bool' = False, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Load the regular season as it was scheduled before it began, from 1877, with postponements and makeup dates.

The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
may contact Retrosheet at "www.retrosheet.org".

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| Iterable[int] \| None` | `None` | Season or seasons. None (default) for all (about 236,000 rows). |
| `original_2020` | `bool` | `False` | 2020 only: the 162-game schedule drawn up before the pandemic, in place of the 60-game one that was played. |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe, else polars (default). |

**Returns**

One row per scheduled game. These are plans, not results: a game that was moved keeps its first date and gives the reason in `postponed` and the new date in `makeup`.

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

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | A season that is not a whole year, or HTTP 400 / 422. |
| `NoDataError` | Retrosheet no longer has the file (404), or it no longer holds the original 2020 schedule. |
| `AssetFetchError` | The file could not be fetched (429, 5xx, a dropped connection) or was not a zip archive. |

**Example**

```python
from sportsdataverse.mlb import load_mlb_retrosheet_schedules
schedule = load_mlb_retrosheet_schedules(2023)

# Games that were postponed

import polars as pl
schedule.filter(pl.col("postponed").is_not_null())
```

### load_mlb_retrosheet_subset {#load_mlb_retrosheet_subset}

`load_mlb_retrosheet_subset(subset: 'str', return_as_pandas: 'bool' = False) -> 'dict[str, pl.DataFrame | pd.DataFrame]'`

Load one of Retrosheet's special sets of games, every table at once.

The sets are the games of a kind Retrosheet has picked out of all its seasons:

* `postseason`, `allstar`, `tiebreakers`: games outside the regular season.
* `negroleagues`, `federal`, `natlassn`: the Negro leagues, the Federal League of 1914-15 and the National
  Association of 1871-75.
* `interracial`: games between teams of white and Black players.
* `nohitters`, `cycles`, `tripleplays`, `3HR` (three home runs by a player), `15K` (15 strikeouts by a
  pitcher), `20innings`, `20runs` (by a team).

The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
may contact Retrosheet at "www.retrosheet.org".

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `subset` | `str` |  | One of the names above, in any case. |
| `return_as_pandas` | `bool` | `False` | If True, returns pandas dataframes, else polars (default). |

**Returns**

`games`, `players`, `team_stats`, `batting`, `pitching`, `fielding` and `plays`, with the columns of `load_mlb_retrosheet_games`, `load_mlb_retrosheet_plays` and the rest. A table the set does not have is left out (`natlassn` has no `plays`).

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
| `season` | Int64 | Season the game belongs to. |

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
| `season` | Int64 | Season the row is for. |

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
| `vishome` | String | v for the visiting team, h for the home team. |
| `opp` | String | Retrosheet code of the opposing team. |
| `win` | Int64 | 1 if the team won, else 0. |
| `loss` | Int64 | 1 if the team lost, else 0. |
| `tie` | Int64 | 1 if the game was a tie, else 0. |
| `gametype` | String | Kind of game: regular, exhibition, allstar, playoff (a tiebreaker), wildcard, divisionseries, lcs, championship or worldseries. |
| `box` | String | y where Retrosheet has a box score of the game, else null. |
| `pbp` | String | Play-by-play held for the game: y for a full account, d for one deduced from newspaper accounts, else null. |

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
| `vishome` | String | v for the visiting team, h for the home team. |
| `opp` | String | Retrosheet code of the opposing team. |
| `win` | Int64 | 1 if the team won, else 0. |
| `loss` | Int64 | 1 if the team lost, else 0. |
| `tie` | Int64 | 1 if the game was a tie, else 0. |
| `gametype` | String | Kind of game: regular, exhibition, allstar, playoff (a tiebreaker), wildcard, divisionseries, lcs, championship or worldseries. |
| `box` | String | y where Retrosheet has a box score of the game, else null. |
| `pbp` | String | Play-by-play held for the game: y for a full account, d for one deduced from newspaper accounts, else null. |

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
| `vishome` | String | v for the visiting team, h for the home team. |
| `opp` | String | Retrosheet code of the opposing team. |
| `win` | Int64 | 1 if the team won, else 0. |
| `loss` | Int64 | 1 if the team lost, else 0. |
| `tie` | Int64 | 1 if the game was a tie, else 0. |
| `gametype` | String | Kind of game: regular, exhibition, allstar, playoff (a tiebreaker), wildcard, divisionseries, lcs, championship or worldseries. |
| `box` | String | y where Retrosheet has a box score of the game, else null. |
| `pbp` | String | Play-by-play held for the game: y for a full account, d for one deduced from newspaper accounts, else null. |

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
| `vishome` | String | v for the visiting team, h for the home team. |
| `opp` | String | Retrosheet code of the opposing team. |
| `win` | Int64 | 1 if the team won, else 0. |
| `loss` | Int64 | 1 if the team lost, else 0. |
| `tie` | Int64 | 1 if the game was a tie, else 0. |
| `gametype` | String | Kind of game: regular, exhibition, allstar, playoff (a tiebreaker), wildcard, divisionseries, lcs, championship or worldseries. |
| `box` | String | y where Retrosheet has a box score of the game, else null. |
| `pbp` | String | Play-by-play held for the game: y for a full account, d for one deduced from newspaper accounts, else null. |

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

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `subset` is not one of the names above. |
| `NoDataError` | A file is no longer where it was (404), or its archive does not hold the table. |
| `AssetFetchError` | A file could not be fetched (429, 5xx, a dropped connection) or was not a zip archive. |

**Example**

```python
from sportsdataverse.mlb import load_mlb_retrosheet_subset
postseason = load_mlb_retrosheet_subset("postseason")
postseason["games"].group_by("gametype").len()

# Players who hit for the cycle

import polars as pl
cycles = load_mlb_retrosheet_subset("cycles")["batting"]
cycles.filter((pl.col("b_d") > 0) & (pl.col("b_t") > 0) & (pl.col("b_hr") > 0))
```

### load_mlb_retrosheet_team_stats {#load_mlb_retrosheet_team_stats}

`load_mlb_retrosheet_team_stats(seasons: 'Seasons | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Load Retrosheet's team box scores: one row per team and game and account.

Runs by inning, team batting, pitching and fielding totals, the manager, the starting lineup and the starting
fielders.

Each season asked for is read from the `mlb_retrosheet` data release, whose README dates it, and from
retrosheet.org where the release does not have the season.

The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
may contact Retrosheet at "www.retrosheet.org".

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| Iterable[int] \| None` | `None` | Season or seasons, 1871 to 1875 and 1895 on. None (default) for all of them (0.5 million rows). |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe, else polars (default). |

**Returns**

Keep `stattype == "value"` for one row per team and game. The other rows are a second account of the same game: `official` where the league's daily sheet disagrees, `lower` and `upper` where only a range is known. A null count is unknown, not zero. An inning not played (the home ninth of a game already won) is null. `load_field_descriptions(function="load_mlb_retrosheet_team_stats")` describes every column.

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
| `vishome` | String | v for the visiting team, h for the home team. |
| `opp` | String | Retrosheet code of the opposing team. |
| `win` | Int64 | 1 if the team won, else 0. |
| `loss` | Int64 | 1 if the team lost, else 0. |
| `tie` | Int64 | 1 if the game was a tie, else 0. |
| `gametype` | String | Kind of game: regular, exhibition, allstar, playoff (a tiebreaker), wildcard, divisionseries, lcs, championship or worldseries. |
| `box` | String | y where Retrosheet has a box score of the game, else null. |
| `pbp` | String | Play-by-play held for the game: y for a full account, d for one deduced from newspaper accounts, else null. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | A season that is not a whole year, or HTTP 400 / 422. |
| `NoDataError` | A file is no longer where it was (404), or its archive does not hold the table. |
| `AssetFetchError` | A file could not be fetched (429, 5xx, a dropped connection) or was not a zip archive. |

**Example**

```python
from sportsdataverse.mlb import load_mlb_retrosheet_team_stats
teams = load_mlb_retrosheet_team_stats(2023)

# Runs scored by team

import polars as pl
regular = teams.filter((pl.col("stattype") == "value") & (pl.col("gametype") == "regular"))
regular.group_by("team").agg(pl.col("b_r").sum()).sort("b_r", descending=True)
```

### load_mlb_retrosheet_teams {#load_mlb_retrosheet_teams}

`load_mlb_retrosheet_teams(return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Load Retrosheet's team codes, with each team's league, city, nickname, first season and last.

The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
may contact Retrosheet at "www.retrosheet.org".

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe, else polars (default). |

**Returns**

One row per team code, as used in every Retrosheet table.

| col_name | type | description |
|---|---|---|
| `team` | String | Retrosheet team code (three characters). |
| `league` | String | League code (AL, NL, NN1, NAL and so on), several joined by semicolons; null for independent and all-star teams. |
| `city` | String | City, or the first part of the name. |
| `nickname` | String | Nickname the team used. |
| `first` | Int64 | First season of the team code. |
| `last` | Int64 | Last season of the team code. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | Retrosheet no longer has the file where it was (404), or its archive does not hold the table. |
| `AssetFetchError` | The file could not be fetched (429, 5xx, a dropped connection) or was not a zip archive. |

**Example**

```python
from sportsdataverse.mlb import load_mlb_retrosheet_teams
teams = load_mlb_retrosheet_teams()

# Clubs of the first Negro National League, some of which joined other leagues

import polars as pl
teams.filter(pl.col("league").str.contains("NN1"))
```

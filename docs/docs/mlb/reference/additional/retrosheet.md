---
title: "MLB — additional Python functions — Retrosheet: ballparks–relatives"
sidebar_label: "Retrosheet: ballparks–relatives"
sidebar_position: 6
description: "MLB — additional Python functions — Retrosheet: ballparks–relatives — function reference in sdv-py, the SportsDataverse Python package."
---
# MLB — additional Python functions — Retrosheet: ballparks–relatives

### load_mlb_retrosheet_ballparks {#load_mlb_retrosheet_ballparks}

`load_mlb_retrosheet_ballparks(return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Load Retrosheet's ballparks.

The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
may contact Retrosheet at "www.retrosheet.org".

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe, else polars (default). |

**Returns**

One row per park; `parkid` is `site` in the game tables.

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

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | Retrosheet no longer has the file where it was (404), or its archive does not hold the table. |
| `AssetFetchError` | The file could not be fetched (429, 5xx, a dropped connection) or was not a zip archive. |

**Example**

```python
from sportsdataverse.mlb import load_mlb_retrosheet_ballparks
ballparks = load_mlb_retrosheet_ballparks()

# Parks still in use

import polars as pl
ballparks.filter(pl.col("start").is_not_null() & pl.col("end").is_null())
```

### load_mlb_retrosheet_batting {#load_mlb_retrosheet_batting}

`load_mlb_retrosheet_batting(seasons: 'Seasons | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Load Retrosheet's batting box scores: one row per player, game and lineup turn and account.

Every batting line of every game with a box score, with the lineup spot, pinch-hit and pinch-run flags, the
opponent and the result.

Each season asked for is read from the `mlb_retrosheet` data release, whose README dates it, and from
retrosheet.org where the release does not have the season.

The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
may contact Retrosheet at "www.retrosheet.org".

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| Iterable[int] \| None` | `None` | Season or seasons, 1871 to 1875 and 1895 on. None (default) for all of them (5.9 million rows). |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe, else polars (default). |

**Returns**

Keep `stattype == "value"` for one row per player, game and lineup turn. The other rows are a second account of the same game: `official` where the league's daily sheet disagrees, `lower` and `upper` where only a range is known. A null count is unknown, not zero.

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

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | A season that is not a whole year, or HTTP 400 / 422. |
| `NoDataError` | A file is no longer where it was (404), or its archive does not hold the table. |
| `AssetFetchError` | A file could not be fetched (429, 5xx, a dropped connection) or was not a zip archive. |

**Example**

```python
from sportsdataverse.mlb import load_mlb_retrosheet_batting
batting = load_mlb_retrosheet_batting(2023)

# Season home runs

import polars as pl
regular = batting.filter((pl.col("stattype") == "value") & (pl.col("gametype") == "regular"))
regular.group_by("id").agg(pl.col("b_hr").sum()).sort("b_hr", descending=True).head()
```

### load_mlb_retrosheet_coaches {#load_mlb_retrosheet_coaches}

`load_mlb_retrosheet_coaches(return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Load Retrosheet's coaches by team and season.

The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
may contact Retrosheet at "www.retrosheet.org".

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe, else polars (default). |

**Returns**

One row per coach, team, season, role and stint.

| col_name | type | description |
|---|---|---|
| `id` | String | Retrosheet person id (key_retro in the Chadwick register). |
| `year` | Int64 | Season coached. |
| `team` | String | Retrosheet team code (three characters). |
| `role` | String | Job on the staff: Pitching, Hitting, 1B, 3B, Bench or Bullpen; null where not known. |
| `first_g` | Date | Date of the coach's first game in the role. |
| `last_g` | Date | Date of the coach's last game in the role. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | Retrosheet no longer has the file where it was (404), or its archive does not hold the table. |
| `AssetFetchError` | The file could not be fetched (429, 5xx, a dropped connection) or was not a zip archive. |

**Example**

```python
from sportsdataverse.mlb import load_mlb_retrosheet_coaches
coaches = load_mlb_retrosheet_coaches()

# One club's staff

import polars as pl
coaches.filter((pl.col("team") == "ATL") & (pl.col("year") == 1995))
```

### load_mlb_retrosheet_discrepancies {#load_mlb_retrosheet_discrepancies}

`load_mlb_retrosheet_discrepancies(return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Load Retrosheet's list of where its totals and the official ones disagree, 1895 to 1988.

The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
may contact Retrosheet at "www.retrosheet.org".

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe, else polars (default). |

**Returns**

One row per statistic of a player's game or season that Retrosheet and the league's official sheets count differently.

| col_name | type | description |
|---|---|---|
| `id` | String | Retrosheet's number for the discrepancy (1895N0001). |
| `player` | String | Retrosheet id of the player. |
| `year` | Int64 | Season of the discrepancy. |
| `team` | String | Retrosheet team code (three characters). |
| `type` | String | O offense, P pitching or D defense. |
| `pos` | String | Fielding position, for defense. |
| `cat` | String | Statistic in question (AB, H, RBI, ER, IP and so on). |
| `game` | String | Date and number of the game in question; null for a season total. |
| `retro` | String | Retrosheet's figure, as text (an innings figure ends .1 or .2). |
| `official` | String | The official figure, as text. |
| `cross` | String | Id of the discrepancy this one is tied to. |
| `code` | String | Retrosheet's code for the kind of discrepancy (SWAP, DUP, OPP, PAA, ADD); several are joined by semicolons. |
| `x` | String | Further mark or note on the discrepancy. |
| `notes` | String | Explanation of the difference. |
| `accepted` | String | Y where Retrosheet's figure has been accepted; a few rows have a note here instead. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | Retrosheet no longer has the file where it was (404), or its archive does not hold the table. |
| `AssetFetchError` | The file could not be fetched (429, 5xx, a dropped connection) or was not a zip archive. |

**Example**

```python
from sportsdataverse.mlb import load_mlb_retrosheet_discrepancies
discrepancies = load_mlb_retrosheet_discrepancies()

# Home runs in dispute

import polars as pl
discrepancies.filter((pl.col("cat") == "HR") & (pl.col("type") == "O"))
```

### load_mlb_retrosheet_ejections {#load_mlb_retrosheet_ejections}

`load_mlb_retrosheet_ejections(return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Load Retrosheet's ejections since 1889.

The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
may contact Retrosheet at "www.retrosheet.org".

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe, else polars (default). |

**Returns**

One row per person ejected from a game.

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

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | Retrosheet no longer has the file where it was (404), or its archive does not hold the table. |
| `AssetFetchError` | The file could not be fetched (429, 5xx, a dropped connection) or was not a zip archive. |

**Example**

```python
from sportsdataverse.mlb import load_mlb_retrosheet_ejections
ejections = load_mlb_retrosheet_ejections()

# By umpire

ejections.group_by("umpirename").len().sort("len", descending=True).head()
```

### load_mlb_retrosheet_events {#load_mlb_retrosheet_events}

`load_mlb_retrosheet_events(seasons: 'Seasons', kind: 'str' = 'regular', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Load Retrosheet's event files and box score files as they are written, one row per record.

These are the files everything else Retrosheet publishes is made from, for work the parsed tables do not cover:
comments, substitutions in the order they were made, batter and pitcher handedness adjustments, box score notes.
For the plays themselves, `load_mlb_retrosheet_plays` has them already parsed.

The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
may contact Retrosheet at "www.retrosheet.org".

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| Iterable[int]` |  | Season or seasons. A recent regular season is about 400,000 records. |
| `kind` | `str` | `'regular'` | `regular` (default, 1907 on, plays deduced from newspaper accounts included), `box` (every game as a box score, 1871 to 1875 and 1895 on), `all_star` (1933 on), `postseason` (1900, 1903 and 1905 on), `postseason_box`, `negro_leagues` or `negro_leagues_box`. |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe, else polars (default). |

**Returns**

One row per record, in file order.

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
| `ValueError` | An unknown `kind`, no season, a season that is not a whole year, or HTTP 400 / 422. |
| `NoDataError` | The one archive of `postseason_box` or the Negro leagues is no longer where it was (404), or an archive no longer holds its files. |
| `AssetFetchError` | A file could not be fetched (429, 5xx, a dropped connection) or was not a zip archive. |

**Example**

```python
from sportsdataverse.mlb import load_mlb_retrosheet_events
records = load_mlb_retrosheet_events(1925)

# Every scorer's comment

import polars as pl
comments = records.filter(pl.col("record_type") == "com")
comments.select("gid", pl.col("fields").list.first().alias("comment"))
```

### load_mlb_retrosheet_fielding {#load_mlb_retrosheet_fielding}

`load_mlb_retrosheet_fielding(seasons: 'Seasons | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Load Retrosheet's fielding box scores: one row per player, game and position and account.

Every fielding line of every game with a box score: outs played, putouts, assists, errors and double plays at each
position (`d_pos`), and passed balls and steals against for catchers.

Each season asked for is read from the `mlb_retrosheet` data release, whose README dates it, and from
retrosheet.org where the release does not have the season.

The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
may contact Retrosheet at "www.retrosheet.org".

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| Iterable[int] \| None` | `None` | Season or seasons, 1871 to 1875 and 1895 on. None (default) for all of them (5.4 million rows). |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe, else polars (default). |

**Returns**

Keep `stattype == "value"` for one row per player, game and position. The other rows are a second account of the same game: `official` where the league's daily sheet disagrees, `lower` and `upper` where only a range is known. A null count is unknown, not zero.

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

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | A season that is not a whole year, or HTTP 400 / 422. |
| `NoDataError` | A file is no longer where it was (404), or its archive does not hold the table. |
| `AssetFetchError` | A file could not be fetched (429, 5xx, a dropped connection) or was not a zip archive. |

**Example**

```python
from sportsdataverse.mlb import load_mlb_retrosheet_fielding
fielding = load_mlb_retrosheet_fielding(2023)

# Outs played at shortstop

import polars as pl
regular = fielding.filter((pl.col("stattype") == "value") & (pl.col("gametype") == "regular"))
regular.filter(pl.col("d_pos") == 6).group_by("id").agg(pl.col("d_ifouts").sum())
```

### load_mlb_retrosheet_game_logs {#load_mlb_retrosheet_game_logs}

`load_mlb_retrosheet_game_logs(seasons: 'Seasons | None' = None, kind: 'str' = 'regular', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Load Retrosheet's game logs: 161 fields per major-league game since 1871, with both starting lineups.

The logs are the only Retrosheet table with the results of games from 1876 to 1894. They are read from the Chadwick
Baseball Bureau's copy of Retrosheet's files. A season's log holds its regular season; `kind` has the rest.

The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
may contact Retrosheet at "www.retrosheet.org".

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| Iterable[int] \| None` | `None` | Season or seasons, 1871 on. Required for `kind="regular"`, where each season is a download of its own; for the other kinds None (default) is every season. |
| `kind` | `str` | `'regular'` | `regular` (default), `all_star`, `wild_card`, `division_series`, `lcs`, `world_series` or `chronicle_telegraph_cup` (1900). |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe, else polars (default). |

**Returns**

One row per game. A statistic nobody recorded is null. `load_field_descriptions(function="load_mlb_retrosheet_game_logs")` describes every column.

| col_name | type | description |
|---|---|---|
| `date` | Date | Date of the game. |
| `number` | String | 0 for the day's only game, 1 or 2 for a doubleheader, 3 for a third game, A or B where a team played two clubs in a day. |
| `day` | String | Day of the week (Sun, Mon and so on). |
| `visitor` | String | Retrosheet code of the visiting team. |
| `visitor_league` | String | League of the visiting team. |
| `visitor_game` | Int64 | Number of the game in the visiting team's season. |
| `home` | String | Retrosheet code of the home team. |
| `home_league` | String | League of the home team. |
| `home_game` | Int64 | Number of the game in the home team's season. |
| `visitor_score` | Int64 | Runs scored by the visiting team. |
| `home_score` | Int64 | Runs scored by the home team. |
| `length_outs` | Int64 | Length of the game in outs (54 for nine full innings, 51 where the home team did not bat in the ninth). |
| `day_night` | String | d for a day game, n for a night game. |
| `completion` | String | For a suspended game, the date, park and score it was finished with, as text. |
| `forfeit` | String | V or H for a forfeit to the visitor or home team, T for no decision. |
| `protest` | String | P, V, H, X or Y for a game played under protest, by who protested and the outcome. |
| `park_id` | String | Retrosheet ballpark id (parkid in load_mlb_retrosheet_ballparks). |
| `attendance` | Int64 | Attendance; null or 0 where not known. |
| `duration` | Int64 | Length of the game in minutes; null where not known. |
| `visitor_line_score` | String | Visiting team's runs by inning, two digits in parentheses (010(10)0000x). |
| `home_line_score` | String | Home team's runs by inning, two digits in parentheses; x where it did not bat. |
| `visitor_ab` | Int64 | Visiting team's at bats. |
| `visitor_h` | Int64 | Visiting team's hits. |
| `visitor_2b` | Int64 | Visiting team's doubles. |
| `visitor_3b` | Int64 | Visiting team's triples. |
| `visitor_hr` | Int64 | Visiting team's home runs. |
| `visitor_rbi` | Int64 | Visiting team's runs batted in. |
| `visitor_sh` | Int64 | Visiting team's sacrifice hits. |
| `visitor_sf` | Int64 | Visiting team's sacrifice flies. |
| `visitor_hbp` | Int64 | Visiting team's batters hit by a pitch. |
| `visitor_bb` | Int64 | Visiting team's walks. |
| `visitor_ibb` | Int64 | Visiting team's intentional walks. |
| `visitor_k` | Int64 | Visiting team's strikeouts as batters. |
| `visitor_sb` | Int64 | Visiting team's stolen bases. |
| `visitor_cs` | Int64 | Visiting team's runners caught stealing. |
| `visitor_gidp` | Int64 | Visiting team's double plays grounded into. |
| `visitor_ci` | Int64 | Visiting team's times awarded first on catcher's interference. |
| `visitor_lob` | Int64 | Visiting team's runners left on base. |
| `visitor_pitchers_used` | Int64 | Visiting team's number of pitchers used. |
| `visitor_individual_er` | Int64 | Visiting team's earned runs charged to its pitchers. |
| `visitor_team_er` | Int64 | Visiting team's earned runs charged to the team. |
| `visitor_wp` | Int64 | Visiting team's wild pitches. |
| `visitor_bk` | Int64 | Visiting team's balks. |
| `visitor_po` | Int64 | Visiting team's putouts. |
| `visitor_a` | Int64 | Visiting team's assists. |
| `visitor_e` | Int64 | Visiting team's errors. |
| `visitor_pb` | Int64 | Visiting team's passed balls. |
| `visitor_dp` | Int64 | Visiting team's double plays turned. |
| `visitor_tp` | Int64 | Visiting team's triple plays turned. |
| `home_ab` | Int64 | Home team's at bats. |
| `home_h` | Int64 | Home team's hits. |
| `home_2b` | Int64 | Home team's doubles. |
| `home_3b` | Int64 | Home team's triples. |
| `home_hr` | Int64 | Home team's home runs. |
| `home_rbi` | Int64 | Home team's runs batted in. |
| `home_sh` | Int64 | Home team's sacrifice hits. |
| `home_sf` | Int64 | Home team's sacrifice flies. |
| `home_hbp` | Int64 | Home team's batters hit by a pitch. |
| `home_bb` | Int64 | Home team's walks. |
| `home_ibb` | Int64 | Home team's intentional walks. |
| `home_k` | Int64 | Home team's strikeouts as batters. |
| `home_sb` | Int64 | Home team's stolen bases. |
| `home_cs` | Int64 | Home team's runners caught stealing. |
| `home_gidp` | Int64 | Home team's double plays grounded into. |
| `home_ci` | Int64 | Home team's times awarded first on catcher's interference. |
| `home_lob` | Int64 | Home team's runners left on base. |
| `home_pitchers_used` | Int64 | Home team's number of pitchers used. |
| `home_individual_er` | Int64 | Home team's earned runs charged to its pitchers. |
| `home_team_er` | Int64 | Home team's earned runs charged to the team. |
| `home_wp` | Int64 | Home team's wild pitches. |
| `home_bk` | Int64 | Home team's balks. |
| `home_po` | Int64 | Home team's putouts. |
| `home_a` | Int64 | Home team's assists. |
| `home_e` | Int64 | Home team's errors. |
| `home_pb` | Int64 | Home team's passed balls. |
| `home_dp` | Int64 | Home team's double plays turned. |
| `home_tp` | Int64 | Home team's triple plays turned. |
| `umpire_hp_id` | String | Retrosheet id of the home plate umpire. |
| `umpire_hp_name` | String | Name of the home plate umpire. |
| `umpire_1b_id` | String | Retrosheet id of the first base umpire. |
| `umpire_1b_name` | String | Name of the first base umpire. |
| `umpire_2b_id` | String | Retrosheet id of the second base umpire. |
| `umpire_2b_name` | String | Name of the second base umpire. |
| `umpire_3b_id` | String | Retrosheet id of the third base umpire. |
| `umpire_3b_name` | String | Name of the third base umpire. |
| `umpire_lf_id` | String | Retrosheet id of the left field umpire. |
| `umpire_lf_name` | String | Name of the left field umpire. |
| `umpire_rf_id` | String | Retrosheet id of the right field umpire. |
| `umpire_rf_name` | String | Name of the right field umpire. |
| `visitor_manager_id` | String | Retrosheet id of the visiting team's manager. |
| `visitor_manager_name` | String | Name of the visiting team's manager. |
| `home_manager_id` | String | Retrosheet id of the home team's manager. |
| `home_manager_name` | String | Name of the home team's manager. |
| `winning_pitcher_id` | String | Retrosheet id of the winning pitcher. |
| `winning_pitcher_name` | String | Name of the winning pitcher. |
| `losing_pitcher_id` | String | Retrosheet id of the losing pitcher. |
| `losing_pitcher_name` | String | Name of the losing pitcher. |
| `saving_pitcher_id` | String | Retrosheet id of the pitcher credited with the save. |
| `saving_pitcher_name` | String | Name of the pitcher credited with the save. |
| `game_winning_rbi_id` | String | Retrosheet id of the batter credited with the game-winning run batted in. |
| `game_winning_rbi_name` | String | Name of the batter credited with the game-winning run batted in. |
| `visitor_starting_pitcher_id` | String | Retrosheet id of the visiting team's starting pitcher. |
| `visitor_starting_pitcher_name` | String | Name of the visiting team's starting pitcher. |
| `home_starting_pitcher_id` | String | Retrosheet id of the home team's starting pitcher. |
| `home_starting_pitcher_name` | String | Name of the home team's starting pitcher. |
| `visitor_1_id` | String | Retrosheet id of the visiting team's first batter in the starting lineup. |
| `visitor_1_name` | String | Name of the visiting team's first batter in the starting lineup. |
| `visitor_1_position` | Int64 | Fielding position by number of the visiting team's first batter in the starting lineup. |
| `visitor_2_id` | String | Retrosheet id of the visiting team's second batter in the starting lineup. |
| `visitor_2_name` | String | Name of the visiting team's second batter in the starting lineup. |
| `visitor_2_position` | Int64 | Fielding position by number of the visiting team's second batter in the starting lineup. |
| `visitor_3_id` | String | Retrosheet id of the visiting team's third batter in the starting lineup. |
| `visitor_3_name` | String | Name of the visiting team's third batter in the starting lineup. |
| `visitor_3_position` | Int64 | Fielding position by number of the visiting team's third batter in the starting lineup. |
| `visitor_4_id` | String | Retrosheet id of the visiting team's fourth batter in the starting lineup. |
| `visitor_4_name` | String | Name of the visiting team's fourth batter in the starting lineup. |
| `visitor_4_position` | Int64 | Fielding position by number of the visiting team's fourth batter in the starting lineup. |
| `visitor_5_id` | String | Retrosheet id of the visiting team's fifth batter in the starting lineup. |
| `visitor_5_name` | String | Name of the visiting team's fifth batter in the starting lineup. |
| `visitor_5_position` | Int64 | Fielding position by number of the visiting team's fifth batter in the starting lineup. |
| `visitor_6_id` | String | Retrosheet id of the visiting team's sixth batter in the starting lineup. |
| `visitor_6_name` | String | Name of the visiting team's sixth batter in the starting lineup. |
| `visitor_6_position` | Int64 | Fielding position by number of the visiting team's sixth batter in the starting lineup. |
| `visitor_7_id` | String | Retrosheet id of the visiting team's seventh batter in the starting lineup. |
| `visitor_7_name` | String | Name of the visiting team's seventh batter in the starting lineup. |
| `visitor_7_position` | Int64 | Fielding position by number of the visiting team's seventh batter in the starting lineup. |
| `visitor_8_id` | String | Retrosheet id of the visiting team's eighth batter in the starting lineup. |
| `visitor_8_name` | String | Name of the visiting team's eighth batter in the starting lineup. |
| `visitor_8_position` | Int64 | Fielding position by number of the visiting team's eighth batter in the starting lineup. |
| `visitor_9_id` | String | Retrosheet id of the visiting team's ninth batter in the starting lineup. |
| `visitor_9_name` | String | Name of the visiting team's ninth batter in the starting lineup. |
| `visitor_9_position` | Int64 | Fielding position by number of the visiting team's ninth batter in the starting lineup. |
| `home_1_id` | String | Retrosheet id of the home team's first batter in the starting lineup. |
| `home_1_name` | String | Name of the home team's first batter in the starting lineup. |
| `home_1_position` | Int64 | Fielding position by number of the home team's first batter in the starting lineup. |
| `home_2_id` | String | Retrosheet id of the home team's second batter in the starting lineup. |
| `home_2_name` | String | Name of the home team's second batter in the starting lineup. |
| `home_2_position` | Int64 | Fielding position by number of the home team's second batter in the starting lineup. |
| `home_3_id` | String | Retrosheet id of the home team's third batter in the starting lineup. |
| `home_3_name` | String | Name of the home team's third batter in the starting lineup. |
| `home_3_position` | Int64 | Fielding position by number of the home team's third batter in the starting lineup. |
| `home_4_id` | String | Retrosheet id of the home team's fourth batter in the starting lineup. |
| `home_4_name` | String | Name of the home team's fourth batter in the starting lineup. |
| `home_4_position` | Int64 | Fielding position by number of the home team's fourth batter in the starting lineup. |
| `home_5_id` | String | Retrosheet id of the home team's fifth batter in the starting lineup. |
| `home_5_name` | String | Name of the home team's fifth batter in the starting lineup. |
| `home_5_position` | Int64 | Fielding position by number of the home team's fifth batter in the starting lineup. |
| `home_6_id` | String | Retrosheet id of the home team's sixth batter in the starting lineup. |
| `home_6_name` | String | Name of the home team's sixth batter in the starting lineup. |
| `home_6_position` | Int64 | Fielding position by number of the home team's sixth batter in the starting lineup. |
| `home_7_id` | String | Retrosheet id of the home team's seventh batter in the starting lineup. |
| `home_7_name` | String | Name of the home team's seventh batter in the starting lineup. |
| `home_7_position` | Int64 | Fielding position by number of the home team's seventh batter in the starting lineup. |
| `home_8_id` | String | Retrosheet id of the home team's eighth batter in the starting lineup. |
| `home_8_name` | String | Name of the home team's eighth batter in the starting lineup. |
| `home_8_position` | Int64 | Fielding position by number of the home team's eighth batter in the starting lineup. |
| `home_9_id` | String | Retrosheet id of the home team's ninth batter in the starting lineup. |
| `home_9_name` | String | Name of the home team's ninth batter in the starting lineup. |
| `home_9_position` | Int64 | Fielding position by number of the home team's ninth batter in the starting lineup. |
| `additional_info` | String | Other notes on the game, as Retrosheet writes them. |
| `acquisition_info` | String | What Retrosheet holds: Y complete game, N none, D deduced, P portions. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | An unknown `kind`, no season for `regular`, a season that is not a whole year, or HTTP 400 / 422. |
| `NoDataError` | The one file of a `kind` other than `regular` is no longer where it was (404). |
| `AssetFetchError` | A file could not be fetched (429, 5xx, a dropped connection), or a web page came back. |

**Example**

```python
from sportsdataverse.mlb import load_mlb_retrosheet_game_logs
logs = load_mlb_retrosheet_game_logs(1884)

# Every World Series game

series = load_mlb_retrosheet_game_logs(kind="world_series")
series.group_by(series["date"].dt.year()).len()
```

### load_mlb_retrosheet_games {#load_mlb_retrosheet_games}

`load_mlb_retrosheet_games(seasons: 'Seasons | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Load Retrosheet's game information: one row per major-league game, 1871 to 1875 and 1895 on.

Teams, park, date, start time, attendance, weather, umpires, score, pitchers of record, and which kinds of account
Retrosheet holds for the game. The regular season, postseason, All-Star games, Negro leagues and exhibitions between
major-league teams are all here; `gametype` tells them apart. For 1876 to 1894 the results are in
`load_mlb_retrosheet_game_logs`.

The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
may contact Retrosheet at "www.retrosheet.org". Show that notice (`RETROSHEET_NOTICE`) with anything you publish
from this data.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| Iterable[int] \| None` | `None` | Season or seasons, 1871 to 1875 and 1895 on. None (default) for all. |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe, else polars (default). |

**Returns**

One row per game; `gid` is unique and joins every other Retrosheet table. `season` differs from the year of `date` in a few winter games. A number Retrosheet does not have is null or 0.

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

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | A season that is not a whole year, or HTTP 400 / 422. |
| `NoDataError` | A file is no longer where it was (404), or its archive does not hold the table. |
| `AssetFetchError` | A file could not be fetched (429, 5xx, a dropped connection) or was not a zip archive. |

**Example**

```python
from sportsdataverse.mlb import load_mlb_retrosheet_games
games = load_mlb_retrosheet_games(2023)

# Regular season games since 1901, home team record

import polars as pl
games = load_mlb_retrosheet_games(range(1901, 2027))
regular = games.filter(pl.col("gametype") == "regular")
regular.group_by("season").agg((pl.col("hruns") > pl.col("vruns")).mean().alias("home_win_pct"))
```

### load_mlb_retrosheet_managers {#load_mlb_retrosheet_managers}

`load_mlb_retrosheet_managers(return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Load Retrosheet's managers, with their first and last games.

The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
may contact Retrosheet at "www.retrosheet.org".

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe, else polars (default). |

**Returns**

One row per manager of 1895 on, with dates from the box scores; `debut_m` and `last_m` in `load_mlb_retrosheet_people` cover a whole career.

| col_name | type | description |
|---|---|---|
| `id` | String | Retrosheet person id (key_retro in the Chadwick register). |
| `lastname` | String | Manager's last name. |
| `firstname` | String | Manager's first name. |
| `first_g` | Date | Date of the first game managed. |
| `last_g` | Date | Date of the last game managed. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | Retrosheet no longer has the file where it was (404), or its archive does not hold the table. |
| `AssetFetchError` | The file could not be fetched (429, 5xx, a dropped connection) or was not a zip archive. |

**Example**

```python
from sportsdataverse.mlb import load_mlb_retrosheet_managers
managers = load_mlb_retrosheet_managers()

# A manager's games

import polars as pl
from sportsdataverse.mlb import load_mlb_retrosheet_team_stats
teams = load_mlb_retrosheet_team_stats(1995).filter(pl.col("stattype") == "value")
teams.join(managers, left_on="mgr", right_on="id").group_by("lastname").agg(pl.col("win").sum())
```

### load_mlb_retrosheet_people {#load_mlb_retrosheet_people}

`load_mlb_retrosheet_people(return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Load Retrosheet's biographical file: every player, manager, coach and umpire.

Names, birth and death, burial, first and last games in each role, bats, throws, height and weight.

The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
may contact Retrosheet at "www.retrosheet.org".

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe, else polars (default). |

**Returns**

One row per person; `id` is `key_retro` in `load_mlb_chadwick_register`.

| col_name | type | description |
|---|---|---|
| `id` | String | Retrosheet person id (key_retro in the Chadwick register). |
| `lastname` | String | Family name of the person. |
| `usename` | String | First name or nickname the person went by. |
| `fullname` | String | Full name, middle names included. |
| `birthdate` | String | Birth date as YYYYMMDD text; 00 for a month or day not known. |
| `birthcity` | String | City where the person was born. |
| `birthstate` | String | State or province of birth. |
| `birthcountry` | String | Country of birth. |
| `deathdate` | String | Death date as YYYYMMDD text; 00 for a month or day not known. |
| `deathcity` | String | City where the person died. |
| `deathstate` | String | State or province of death. |
| `deathcountry` | String | Country of death. |
| `cemetery` | String | Cemetery, or what was done with the remains. |
| `cem_city` | String | City of the cemetery. |
| `cem_state` | String | State or province of the cemetery. |
| `cem_ctry` | String | Country of the cemetery. |
| `cem_note` | String | Note on the burial. |
| `birthname` | String | Name at birth, where it was different. |
| `altname` | String | Other name used, with the dates it was used. |
| `debut_p` | Date | Date of the first major-league game as a player. |
| `last_p` | Date | Date of the last major-league game as a player. |
| `debut_c` | Date | Date of the first major-league game as a coach. |
| `last_c` | Date | Date of the last major-league game as a coach. |
| `debut_m` | Date | Date of the first major-league game as a manager. |
| `last_m` | Date | Date of the last major-league game as a manager. |
| `debut_u` | Date | Date of the first major-league game as an umpire. |
| `last_u` | Date | Date of the last major-league game as an umpire. |
| `bats` | String | Bats: L, R or B for both. |
| `throws` | String | Throws: L, R or B for both. |
| `height` | Float64 | Height in inches. |
| `weight` | Float64 | Weight in pounds. |
| `hof` | String | HOF for a member of the Hall of Fame, else null. |

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | Retrosheet no longer has the file where it was (404), or its archive does not hold the table. |
| `AssetFetchError` | The file could not be fetched (429, 5xx, a dropped connection) or was not a zip archive. |

**Example**

```python
from sportsdataverse.mlb import load_mlb_retrosheet_people
people = load_mlb_retrosheet_people()

# Hall of Famers

import polars as pl
people.filter(pl.col("hof") == "HOF").select("id", "fullname", "debut_p", "last_p")
```

### load_mlb_retrosheet_pitching {#load_mlb_retrosheet_pitching}

`load_mlb_retrosheet_pitching(seasons: 'Seasons | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Load Retrosheet's pitching box scores: one row per pitcher and game and account.

Every pitching line of every game with a box score, with starts, finishes, decisions and saves. Innings are in
outs (`p_ipouts`).

Each season asked for is read from the `mlb_retrosheet` data release, whose README dates it, and from
retrosheet.org where the release does not have the season.

The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
may contact Retrosheet at "www.retrosheet.org".

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| Iterable[int] \| None` | `None` | Season or seasons, 1871 to 1875 and 1895 on. None (default) for all of them (1.3 million rows). |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe, else polars (default). |

**Returns**

Keep `stattype == "value"` for one row per pitcher and game. The other rows are a second account of the same game: `official` where the league's daily sheet disagrees, `lower` and `upper` where only a range is known. A null count is unknown, not zero.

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

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | A season that is not a whole year, or HTTP 400 / 422. |
| `NoDataError` | A file is no longer where it was (404), or its archive does not hold the table. |
| `AssetFetchError` | A file could not be fetched (429, 5xx, a dropped connection) or was not a zip archive. |

**Example**

```python
from sportsdataverse.mlb import load_mlb_retrosheet_pitching
pitching = load_mlb_retrosheet_pitching(2023)

# Season strikeouts

import polars as pl
regular = pitching.filter((pl.col("stattype") == "value") & (pl.col("gametype") == "regular"))
regular.group_by("id").agg(pl.col("p_k").sum()).sort("p_k", descending=True).head()
```

### load_mlb_retrosheet_players {#load_mlb_retrosheet_players}

`load_mlb_retrosheet_players(seasons: 'Seasons | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Load Retrosheet's players by team and season: games at each position, bats, throws, first and last game.

The information used here was obtained free of charge from and is copyrighted by Retrosheet.  Interested parties
may contact Retrosheet at "www.retrosheet.org".

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| Iterable[int] \| None` | `None` | Season or seasons, 1871 to 1875 and 1895 on. None (default) for all. |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe, else polars (default). |

**Returns**

One row per player, team and season (three players of 1933 and 1934 are listed twice). `id` is the Retrosheet player id, which is `key_retro` in `load_mlb_chadwick_register` (that table gives the MLBAM, FanGraphs and Baseball-Reference ids).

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

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | A season that is not a whole year, or HTTP 400 / 422. |
| `NoDataError` | A file is no longer where it was (404), or its archive does not hold the table. |
| `AssetFetchError` | A file could not be fetched (429, 5xx, a dropped connection) or was not a zip archive. |

**Example**

```python
from sportsdataverse.mlb import load_mlb_retrosheet_players
players = load_mlb_retrosheet_players(2023)

# With MLB's own player ids

from sportsdataverse.mlb import load_mlb_chadwick_register
ids = load_mlb_chadwick_register().select("key_retro", "key_mlbam")
players.join(ids, left_on="id", right_on="key_retro", how="left")
```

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

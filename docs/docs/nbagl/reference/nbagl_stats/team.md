---
title: "NBA G League — G League Stats API (stats.nba.com, LeagueID=20) — Team"
sidebar_label: "Team"
sidebar_position: 18
description: "NBA G League — G League Stats API (stats.nba.com, LeagueID=20) — Team — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NBA G League — G League Stats API (stats.nba.com, LeagueID=20) — Team

## nbagl_stats_teamdetails

Team details.

**Endpoint URL:** `GET https://stats.nba.com/stats/teamdetails`

**Valid URL:** [https://stats.nba.com/stats/teamdetails?TeamID=1612709914](https://stats.nba.com/stats/teamdetails?TeamID=1612709914)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `TeamID` | `team_id` |  |  | `Y` |  |

### Returns {#nbagl_stats_teamdetails-returns}

**`return_parsed=True`** (default) — A dict of DataFrames keyed by result-set name (`TeamBackground`, `TeamHistory`, `TeamSocialSites`, `TeamAwardsChampionships`, `TeamAwardsConf`, `TeamAwardsDiv`, `TeamHof`, `TeamRetired`, `TeamAwardsCommCup`) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**TeamBackground**

| col_name | type | description |
|---|---|---|
| `team_id` | Int64 | NBA Stats id of the team. |
| `abbreviation` | String | Team's three-letter abbreviation, such as LAL. |
| `nickname` | String | Team's name without the city, such as Lakers. |
| `yearfounded` | Int64 | Year the franchise was founded. |
| `city` | String | City name the team plays under, such as Los Angeles. |
| `arena` | String | Name of the team's home arena, such as Crypto.com Arena. |
| `arenacapacity` | String | Seating capacity of the team's home arena. |
| `owner` | String | Name of the team's owner or ownership group. |
| `generalmanager` | String | Name of the team's general manager. |
| `headcoach` | String | Name of the team's head coach. |
| `dleagueaffiliation` | String | Name of the team's G League (formerly D-League) affiliate. |

**TeamHistory**

| col_name | type | description |
|---|---|---|
| `team_id` | Int64 | NBA Stats id of the team. |
| `city` | String | City the franchise played under during the years covered by the row, such as Minneapolis. |
| `nickname` | String | Team's name without the city, such as Lakers. |
| `yearfounded` | Int64 | Year the franchise was founded. |
| `yearactivetill` | Int64 | Last year the franchise played under this city and nickname. For the current name it is the latest season on record (e.g., 2023), not an end date. |

**TeamSocialSites**

| col_name | type | description |
|---|---|---|
| `accounttype` | String | Platform of the team's official social media or web account (e.g., "Facebook"). |
| `website_link` | String | URL of the team's account on that platform (e.g., "https://www.facebook.com/losangeleslakers"). |

**TeamAwardsChampionships**

| col_name | type | description |
|---|---|---|
| `yearawarded` | Int64 | Year in which the team won the championship, as a four-digit year such as 1949. |
| `oppositeteam` | String | Name of the opponent the team beat in the championship final, with the current nickname in parentheses in cases such as Syracuse Nationals (76ers). |

**TeamAwardsConf**

| col_name | type | description |
|---|---|---|
| `yearawarded` | Int64 | Year for which the team is credited with the conference title, as a four-digit year such as 1972. |
| `oppositeteam` | String |  |

**TeamAwardsDiv**

| col_name | type | description |
|---|---|---|
| `yearawarded` | Int64 | Year the team won the division title, as a four-digit year such as 1950. |
| `oppositeteam` | String |  |

**TeamHof**

| col_name | type | description |
|---|---|---|
| `playerid` | Int64 | Unique player identifier issued by NBA Stats (stats.nba.com). |
| `player` | String | Player's full name. |
| `position` | String | Player's position abbreviation, such as F for forward or C for center. |
| `jersey` | String | Player's jersey number, stored as text, with multiple numbers separated by commas. |
| `seasonswithteam` | String | Seasons the player spent with the team, given as four-digit years and separated by commas when there is more than one. |
| `year` | Int64 | Year the player was inducted into the Hall of Fame, as a four-digit year. |

**TeamRetired**

| col_name | type | description |
|---|---|---|
| `playerid` | Int64 | NBA Stats player id of the person whose number or honor the team retired. |
| `player` | String | Player's full name. |
| `position` | String | Playing position abbreviation, such as F-C, or a non-playing role, such as Broadcaster. |
| `jersey` | String | Jersey number the team retired for the person, with multiple numbers separated by commas, such as 8,24. |
| `seasonswithteam` | String | Span of years the person spent with the team, written as start and end years, such as 2007-2014. |
| `year` | Int64 | Year the team retired the person's jersey or otherwise honored them in its retired list, such as 2017. |

**TeamAwardsCommCup**

| col_name | type | description |
|---|---|---|
| `yearawarded` | Int64 |  |
| `oppositeteam` | String |  |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nbagl_stats_teamdetails-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nbagl_stats_teamdetails-example}

```python
nbagl_stats_teamdetails()
```

## nbagl_stats_teamestimatedmetrics

Team estimated metrics.

**Endpoint URL:** `GET https://stats.nba.com/stats/teamestimatedmetrics`

**Valid URL:** [https://stats.nba.com/stats/teamestimatedmetrics?LeagueID=20&Season=2024-25&SeasonType=Regular+Season](https://stats.nba.com/stats/teamestimatedmetrics?LeagueID=20&Season=2024-25&SeasonType=Regular+Season)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `LeagueID` | `league_id` |  |  | `Y` |  |
| `Season` | `season` |  |  | `Y` | Season label, e.g. ``2024-25``. Defaults at call time by a calendar cutoff, the month after a season's first games, so it can lag the newest rows by a few weeks. A G League regular season starts in late December and becomes the default in January (``2025-26`` from January 2026); a draft combine (May) in June. With season type ``Playoffs`` (or ``commonplayoffseries``) it rolls over in May, after the late-March playoffs start; the G League has no All-Star rows. A month table cannot follow a lockout or pandemic calendar: pass a season then. Without one stats.nba.com answers an empty HTTP 500 or every season summed. |
| `SeasonType` | `season_type` |  |  | `Y` | Season type, a label: ``Regular Season``, ``Pre Season`` or ``Playoffs`` (each endpoint takes a subset; the G League has no ``All Star`` rows). Not ESPN's numeric code: ``3`` is HTTP 400. A default season follows it: ``Playoffs`` rolls over in May. |

### Returns {#nbagl_stats_teamestimatedmetrics-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `team_name` | String | Team's full name, city included, such as College Park Skyhawks. |
| `team_id` | Int64 | NBA Stats id of the team. |
| `gp` | Int64 | Games played over the span the row covers. |
| `w` | Int64 | Games won, out of the games the row covers. |
| `l` | Int64 | Games lost, out of the games the row covers. |
| `w_pct` | Float64 | Share of the row's games won, 0 to 1. |
| `min` | Float64 | Minutes played. |
| `e_off_rating` | Float64 | Estimated offensive rating for the requested NBA or WNBA Stats split. |
| `e_def_rating` | Float64 | Estimated defensive rating for the requested NBA or WNBA Stats split. |
| `e_net_rating` | Float64 | Estimated net rating for the requested NBA or WNBA Stats split. |
| `e_pace` | Float64 | Estimated pace for the requested NBA or WNBA Stats split. |
| `e_ast_ratio` | Float64 | Estimated assist ratio for the requested NBA or WNBA Stats split. |
| `e_oreb_pct` | Float64 | Estimated offensive rebound percentage for the requested NBA or WNBA Stats split. |
| `e_dreb_pct` | Float64 | Estimated defensive rebound percentage for the requested NBA or WNBA Stats split. |
| `e_reb_pct` | Float64 | Estimated rebound percentage for the requested NBA or WNBA Stats split. |
| `e_tm_tov_pct` | Float64 | Estimated team turnover percentage for the requested NBA or WNBA Stats split. |
| `gp_rank` | Int64 | Rank for games played within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `w_rank` | Int64 | Rank for wins within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `l_rank` | Int64 | Rank for losses within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `w_pct_rank` | Int64 | Rank for winning percentage within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `min_rank` | Int64 | Rank for minutes played within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `e_off_rating_rank` | Int64 | Rank for e offensive rating within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `e_def_rating_rank` | Int64 | Rank for e defensive rating within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `e_net_rating_rank` | Int64 | Rank for e net rating within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `e_ast_ratio_rank` | Int64 | Rank for e assists ratio within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `e_oreb_pct_rank` | Int64 | Rank for e offensive rebounds percentage within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `e_dreb_pct_rank` | Int64 | Rank for e defensive rebounds percentage within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `e_reb_pct_rank` | Int64 | Rank for e rebounds percentage within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `e_tm_tov_pct_rank` | Int64 | Rank for e team turnovers percentage within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `e_pace_rank` | Int64 | Rank for e pace within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nbagl_stats_teamestimatedmetrics-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nbagl_stats_teamestimatedmetrics-example}

```python
nbagl_stats_teamestimatedmetrics(league_id='20', season='2024-25')
```

## nbagl_stats_teamgamelog

Team game log.

**Endpoint URL:** `GET https://stats.nba.com/stats/teamgamelog`

**Valid URL:** [https://stats.nba.com/stats/teamgamelog?DateFrom=&DateTo=&LeagueID=20&Season=2024-25&SeasonType=Regular+Season&TeamID=1612709914](https://stats.nba.com/stats/teamgamelog?DateFrom=&DateTo=&LeagueID=20&Season=2024-25&SeasonType=Regular+Season&TeamID=1612709914)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `DateFrom` | `date_from_nullable` |  |  | `Y` |  |
| `DateTo` | `date_to_nullable` |  |  | `Y` |  |
| `LeagueID` | `league_id` |  |  | `Y` |  |
| `Season` | `season` |  |  | `Y` | Season label, e.g. ``2024-25``. Defaults at call time by a calendar cutoff, the month after a season's first games, so it can lag the newest rows by a few weeks. A G League regular season starts in late December and becomes the default in January (``2025-26`` from January 2026); a draft combine (May) in June. With season type ``Playoffs`` (or ``commonplayoffseries``) it rolls over in May, after the late-March playoffs start; the G League has no All-Star rows. A month table cannot follow a lockout or pandemic calendar: pass a season then. Without one stats.nba.com answers an empty HTTP 500 or every season summed. |
| `SeasonType` | `season_type_all_star` |  |  | `Y` | Season type, a label: ``Regular Season``, ``Pre Season`` or ``Playoffs`` (each endpoint takes a subset; the G League has no ``All Star`` rows). Not ESPN's numeric code: ``3`` is HTTP 400. A default season follows it: ``Playoffs`` rolls over in May. |
| `TeamID` | `team_id` |  |  | `Y` |  |

### Returns {#nbagl_stats_teamgamelog-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `team_id` | Int64 | NBA Stats id of the team. |
| `game_id` | String | NBA Stats game id: ten digits as text, leading zeros kept; G League ids start with 20. |
| `game_date` | String | Date the game was played, as text with an upper-case month abbreviation, day and year, such as MAR 30, 2024. |
| `matchup` | String | Matchup as text with the abbreviations of the two teams, where @ means the first team was the visitor, such as STO @ SXF. |
| `wl` | String | Result of the game for the team: W for a win, L for a loss. |
| `w` | Int64 | Team's wins in the season so far, this game included. |
| `l` | Int64 | Team's losses in the season so far, this game included. |
| `w_pct` | Float64 | Team's winning share in the season so far, this game included, 0 to 1. |
| `min` | Int64 | Minutes played in the game. |
| `fgm` | Int64 | Field goals made in the game. |
| `fga` | Int64 | Field goals attempted in the game. |
| `fg_pct` | Float64 | Share of field goals made, 0 to 1. |
| `fg3_m` | Int64 | Three-point field goals made. |
| `fg3_a` | Int64 | Three-point field goal attempts. |
| `fg3_pct` | Float64 | Share of three-point field goals made, 0 to 1. |
| `ftm` | Int64 | Free throws made in the game. |
| `fta` | Int64 | Free throws attempted in the game. |
| `ft_pct` | Float64 | Share of free throws made, 0 to 1. |
| `oreb` | Int64 | Offensive rebounds in the game. |
| `dreb` | Int64 | Defensive rebounds in the game. |
| `reb` | Int64 | Total rebounds in the game. |
| `ast` | Int64 | Assists in the game. |
| `stl` | Int64 | Steals in the game. |
| `blk` | Int64 | Blocked shots in the game. |
| `tov` | Int64 | Turnovers in the game. |
| `pf` | Int64 | Personal fouls committed in the game. |
| `pts` | Int64 | Points scored in the game. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nbagl_stats_teamgamelog-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nbagl_stats_teamgamelog-example}

```python
nbagl_stats_teamgamelog(league_id='20', season='2024-25')
```

## nbagl_stats_teamgamelogs

Team game logs.

**Endpoint URL:** `GET https://stats.nba.com/stats/teamgamelogs`

**Valid URL:** [https://stats.nba.com/stats/teamgamelogs?DateFrom=&DateTo=&GameSegment=&LastNGames=0&LeagueID=20&Location=&MeasureType=Base&Month=0&OpponentTeamID=0&Outcome=&PORound=&PerMode=Totals&Period=0&PlayerID=&Season=2024-25&SeasonSegment=&SeasonType=Regular+Season&TeamID=0&VsConference=&VsDivision=](https://stats.nba.com/stats/teamgamelogs?DateFrom=&DateTo=&GameSegment=&LastNGames=0&LeagueID=20&Location=&MeasureType=Base&Month=0&OpponentTeamID=0&Outcome=&PORound=&PerMode=Totals&Period=0&PlayerID=&Season=2024-25&SeasonSegment=&SeasonType=Regular+Season&TeamID=0&VsConference=&VsDivision=)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `DateFrom` | `date_from_nullable` |  |  | `Y` |  |
| `DateTo` | `date_to_nullable` |  |  | `Y` |  |
| `GameSegment` | `game_segment_nullable` |  |  | `Y` |  |
| `LastNGames` | `last_n_games_nullable` |  |  | `Y` |  |
| `LeagueID` | `league_id` |  |  | `Y` |  |
| `Location` | `location_nullable` |  |  | `Y` |  |
| `MeasureType` | `measure_type_player_game_logs_nullable` |  |  | `Y` |  |
| `Month` | `month_nullable` |  |  | `Y` |  |
| `OpponentTeamID` | `opp_team_id_nullable` |  |  | `Y` |  |
| `Outcome` | `outcome_nullable` |  |  | `Y` |  |
| `PORound` | `po_round_nullable` |  |  | `Y` |  |
| `PerMode` | `per_mode_simple_nullable` |  |  | `Y` |  |
| `Period` | `period_nullable` |  |  | `Y` |  |
| `PlayerID` | `player_id_nullable` |  |  | `Y` |  |
| `Season` | `season_nullable` |  |  | `Y` | Season label, e.g. ``2024-25``. Defaults at call time by a calendar cutoff, the month after a season's first games, so it can lag the newest rows by a few weeks. A G League regular season starts in late December and becomes the default in January (``2025-26`` from January 2026); a draft combine (May) in June. With season type ``Playoffs`` (or ``commonplayoffseries``) it rolls over in May, after the late-March playoffs start; the G League has no All-Star rows. A month table cannot follow a lockout or pandemic calendar: pass a season then. Without one stats.nba.com answers an empty HTTP 500 or every season summed. |
| `SeasonSegment` | `season_segment_nullable` |  |  | `Y` |  |
| `SeasonType` | `season_type_nullable` |  |  | `Y` | Season type, a label: ``Regular Season``, ``Pre Season`` or ``Playoffs`` (each endpoint takes a subset; the G League has no ``All Star`` rows). Not ESPN's numeric code: ``3`` is HTTP 400. A default season follows it: ``Playoffs`` rolls over in May. |
| `ShotClockRange` | `shot_clock_range_nullable` |  |  | `Y` |  |
| `TeamID` | `team_id_nullable` |  |  | `Y` |  |
| `VsConference` | `vs_conference_nullable` |  |  | `Y` |  |
| `VsDivision` | `vs_division_nullable` |  |  | `Y` |  |

### Returns {#nbagl_stats_teamgamelogs-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season_year` | String | Season as start year and two-digit end year, such as 2024-25. |
| `team_id` | Int64 | NBA Stats id of the team. |
| `team_abbreviation` | String | Team's three-letter abbreviation, such as OSC. |
| `team_name` | String | Team's full name, city included, such as College Park Skyhawks. |
| `game_id` | String | NBA Stats game id: ten digits as text, leading zeros kept; G League ids start with 20. |
| `game_date` | String | Date of the game as ISO 8601 date-time text with the time part at midnight, such as 2024-03-30T00:00:00. |
| `matchup` | String | Matchup as team abbreviations with the row's team first, where @ means that team was the away side, such as CCG @ GRG. |
| `wl` | String | Result of the game for the row's team, where W is a win and L is a loss. |
| `min` | Float64 | Minutes played, in the unit `per_mode_simple_nullable` selects. |
| `fgm` | Float64 | Field goals made, in the unit `per_mode_simple_nullable` selects. |
| `fga` | Float64 | Field goals attempted, in the unit `per_mode_simple_nullable` selects. |
| `fg_pct` | Float64 | Share of field goals made, 0 to 1. |
| `fg3_m` | Float64 | Three-point field goals made. |
| `fg3_a` | Float64 | Three-point field goal attempts. |
| `fg3_pct` | Float64 | Share of three-point field goals made, 0 to 1. |
| `ftm` | Float64 | Free throws made, in the unit `per_mode_simple_nullable` selects. |
| `fta` | Float64 | Free throws attempted, in the unit `per_mode_simple_nullable` selects. |
| `ft_pct` | Float64 | Share of free throws made, 0 to 1. |
| `oreb` | Float64 | Offensive rebounds, in the unit `per_mode_simple_nullable` selects. |
| `dreb` | Float64 | Defensive rebounds, in the unit `per_mode_simple_nullable` selects. |
| `reb` | Float64 | Total rebounds, in the unit `per_mode_simple_nullable` selects. |
| `ast` | Float64 | Assists, in the unit `per_mode_simple_nullable` selects. |
| `tov` | Float64 | Turnovers, in the unit `per_mode_simple_nullable` selects. |
| `stl` | Float64 | Steals, in the unit `per_mode_simple_nullable` selects. |
| `blk` | Float64 | Blocked shots, in the unit `per_mode_simple_nullable` selects. |
| `blka` | Float64 | Blocked field-goal attempts against for the requested NBA or WNBA Stats split. |
| `pf` | Float64 | Personal fouls committed, in the unit `per_mode_simple_nullable` selects. |
| `pfd` | Float64 | Personal fouls drawn for the requested NBA or WNBA Stats split. |
| `pts` | Float64 | Points scored, in the unit `per_mode_simple_nullable` selects. |
| `plus_minus` | Float64 | Points scored minus points allowed over the minutes the row covers, in the unit `per_mode_simple_nullable` selects. |
| `gp_rank` | Int64 | Rank for games played within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `w_rank` | Int64 | Rank for wins within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `l_rank` | Int64 | Rank for losses within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `w_pct_rank` | Int64 | Rank for winning percentage within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `min_rank` | Int64 | Rank for minutes played within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `fgm_rank` | Int64 | Rank for field goals made within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `fga_rank` | Int64 | Rank for field goals attempted within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `fg_pct_rank` | Int64 | Rank for field-goal percentage within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `fg3_m_rank` | Int64 | Rank for three-point field goals made within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `fg3_a_rank` | Int64 | Rank for three-point field goals attempted within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `fg3_pct_rank` | Int64 | Rank for three-point field-goal percentage within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `ftm_rank` | Int64 | Rank for free throws made within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `fta_rank` | Int64 | Rank for free throws attempted within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `ft_pct_rank` | Int64 | Rank for free-throw percentage within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `oreb_rank` | Int64 | Rank for offensive rebounds within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `dreb_rank` | Int64 | Rank for defensive rebounds within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `reb_rank` | Int64 | Rank for total rebounds within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `ast_rank` | Int64 | Rank for assists within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `tov_rank` | Int64 | Rank for turnovers within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `stl_rank` | Int64 | Rank for steals within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `blk_rank` | Int64 | Rank for blocks within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `blka_rank` | Int64 | Rank for blocked field-goal attempts against within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `pf_rank` | Int64 | Rank for personal fouls within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `pfd_rank` | Int64 | Rank for personal fouls drawn within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `pts_rank` | Int64 | Rank for points within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `plus_minus_rank` | Int64 | Rank for plus-minus within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `available_flag` | Int64 | Flag indicating whether the requested NBA or WNBA Stats video or data asset is available. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nbagl_stats_teamgamelogs-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nbagl_stats_teamgamelogs-example}

```python
nbagl_stats_teamgamelogs(league_id='20', season_nullable='2024-25')
```

## nbagl_stats_teaminfocommon

Team info common.

**Endpoint URL:** `GET https://stats.nba.com/stats/teaminfocommon`

**Valid URL:** [https://stats.nba.com/stats/teaminfocommon?LeagueID=20&Season=2024-25&SeasonType=Regular+Season&TeamID=1612709914](https://stats.nba.com/stats/teaminfocommon?LeagueID=20&Season=2024-25&SeasonType=Regular+Season&TeamID=1612709914)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `LeagueID` | `league_id` |  |  | `Y` |  |
| `Season` | `season_nullable` |  |  | `Y` | Season label, e.g. ``2024-25``. Defaults at call time by a calendar cutoff, the month after a season's first games, so it can lag the newest rows by a few weeks. A G League regular season starts in late December and becomes the default in January (``2025-26`` from January 2026); a draft combine (May) in June. With season type ``Playoffs`` (or ``commonplayoffseries``) it rolls over in May, after the late-March playoffs start; the G League has no All-Star rows. A month table cannot follow a lockout or pandemic calendar: pass a season then. Without one stats.nba.com answers an empty HTTP 500 or every season summed. |
| `SeasonType` | `season_type_nullable` |  |  | `Y` | Season type, a label: ``Regular Season``, ``Pre Season`` or ``Playoffs`` (each endpoint takes a subset; the G League has no ``All Star`` rows). Not ESPN's numeric code: ``3`` is HTTP 400. A default season follows it: ``Playoffs`` rolls over in May. |
| `TeamID` | `team_id` |  |  | `Y` |  |

### Returns {#nbagl_stats_teaminfocommon-returns}

**`return_parsed=True`** (default) — A dict of DataFrames keyed by result-set name (`TeamInfoCommon`, `TeamSeasonRanks`, `AvailableSeasons`) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**TeamInfoCommon**

| col_name | type | description |
|---|---|---|
| `team_id` | Int64 | NBA Stats id of the team. |
| `season_year` | String | Season as start year and two-digit end year, such as 2024-25. |
| `team_city` | String | City or region in the team's name, such as College Park. |
| `team_name` | String | Team's name without the city, such as Skyhawks. |
| `team_abbreviation` | String | Team's three-letter abbreviation, such as OSC. |
| `team_conference` | String | Conference the team belongs to. |
| `team_division` | String | Division the team belongs to. |
| `team_code` | String | Lowercase slug of the team used in stats.nba.com URLs (e.g. 'lakers'). |
| `team_slug` | String | Lowercase slug of the team's name without the city, such as kings. |
| `w` | Int64 | Games won, out of the games the row covers. |
| `l` | Int64 | Games lost, out of the games the row covers. |
| `pct` | Float64 | Share of games won, from 0 to 1, out of the games the row covers. |
| `conf_rank` | Int64 | Team's current rank within its conference. |
| `div_rank` | Int64 | Team's current rank within its division. |
| `min_year` | String | First season the provider lists for the team, as the season's four-digit start year, such as 2008. |
| `max_year` | String | Most recent season the provider lists for the team, as the season's four-digit start year, such as 2025. |

**TeamSeasonRanks**

| col_name | type | description |
|---|---|---|
| `league_id` | String | League id; 20 is the G League. |
| `season_id` | String | Season id: one digit for the season type, then the start year; 22024 is the 2024-25 regular season. |
| `team_id` | Int64 | NBA Stats id of the team. |
| `pts_rank` | Int64 | Team's league rank in points scored per game for the season. |
| `pts_pg` | Float64 | Points the team scored per game over the season (e.g., 115.4). |
| `reb_rank` | Int64 | Team's league rank in rebounds per game for the season. |
| `reb_pg` | Float64 | Rebounds the team averaged per game over the season (e.g., 43.8). |
| `ast_rank` | Int64 | Team's league rank in assists per game for the season. |
| `ast_pg` | Float64 | Assists the team averaged per game over the season (e.g., 26.4). |
| `opp_pts_rank` | Int64 | Team's league rank in opponent points allowed per game for the season. |
| `opp_pts_pg` | Float64 | Points the team's opponents scored per game against it over the season (e.g., 112.3). |

**AvailableSeasons**

| col_name | type | description |
|---|---|---|
| `season_id` | String | Season id: one digit for the season type, then the start year; 22024 is the 2024-25 regular season. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nbagl_stats_teaminfocommon-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nbagl_stats_teaminfocommon-example}

```python
nbagl_stats_teaminfocommon(league_id='20', season_nullable='2024-25')
```

## nbagl_stats_teamvsplayer

Team vs player.

**Endpoint URL:** `GET https://stats.nba.com/stats/teamvsplayer`

**Valid URL:** [https://stats.nba.com/stats/teamvsplayer?DateFrom=&DateTo=&GameSegment=&LastNGames=0&LeagueID=20&Location=&MeasureType=Base&Month=0&OpponentTeamID=0&Outcome=&PaceAdjust=N&PerMode=Totals&Period=0&PlayerID=&PlusMinus=N&Rank=N&Season=2024-25&SeasonSegment=&SeasonType=Regular+Season&TeamID=1612709914&VsConference=&VsDivision=&VsPlayerID=1631457](https://stats.nba.com/stats/teamvsplayer?DateFrom=&DateTo=&GameSegment=&LastNGames=0&LeagueID=20&Location=&MeasureType=Base&Month=0&OpponentTeamID=0&Outcome=&PaceAdjust=N&PerMode=Totals&Period=0&PlayerID=&PlusMinus=N&Rank=N&Season=2024-25&SeasonSegment=&SeasonType=Regular+Season&TeamID=1612709914&VsConference=&VsDivision=&VsPlayerID=1631457)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `DateFrom` | `date_from_nullable` |  |  | `Y` |  |
| `DateTo` | `date_to_nullable` |  |  | `Y` |  |
| `GameSegment` | `game_segment_nullable` |  |  | `Y` |  |
| `LastNGames` | `last_n_games` |  |  | `Y` |  |
| `LeagueID` | `league_id` |  |  | `Y` |  |
| `Location` | `location_nullable` |  |  | `Y` |  |
| `MeasureType` | `measure_type_detailed_defense` |  |  | `Y` |  |
| `Month` | `month` |  |  | `Y` |  |
| `OpponentTeamID` | `opponent_team_id` |  |  | `Y` |  |
| `Outcome` | `outcome_nullable` |  |  | `Y` |  |
| `PaceAdjust` | `pace_adjust` |  |  | `Y` |  |
| `PerMode` | `per_mode_detailed` |  |  | `Y` |  |
| `Period` | `period` |  |  | `Y` |  |
| `PlayerID` | `player_id_nullable` |  |  | `Y` |  |
| `PlusMinus` | `plus_minus` |  |  | `Y` |  |
| `Rank` | `rank` |  |  | `Y` |  |
| `Season` | `season` |  |  | `Y` | Season label, e.g. ``2024-25``. Defaults at call time by a calendar cutoff, the month after a season's first games, so it can lag the newest rows by a few weeks. A G League regular season starts in late December and becomes the default in January (``2025-26`` from January 2026); a draft combine (May) in June. With season type ``Playoffs`` (or ``commonplayoffseries``) it rolls over in May, after the late-March playoffs start; the G League has no All-Star rows. A month table cannot follow a lockout or pandemic calendar: pass a season then. Without one stats.nba.com answers an empty HTTP 500 or every season summed. |
| `SeasonSegment` | `season_segment_nullable` |  |  | `Y` |  |
| `SeasonType` | `season_type_playoffs` |  |  | `Y` | Season type, a label: ``Regular Season``, ``Pre Season`` or ``Playoffs`` (each endpoint takes a subset; the G League has no ``All Star`` rows). Not ESPN's numeric code: ``3`` is HTTP 400. A default season follows it: ``Playoffs`` rolls over in May. |
| `TeamID` | `team_id` |  |  | `Y` |  |
| `VsConference` | `vs_conference_nullable` |  |  | `Y` |  |
| `VsDivision` | `vs_division_nullable` |  |  | `Y` |  |
| `VsPlayerID` | `vs_player_id` |  |  | `Y` |  |

### Returns {#nbagl_stats_teamvsplayer-returns}

**`return_parsed=True`** (default) — A dict of DataFrames keyed by result-set name (`Overall`, `vsPlayerOverall`, `OnOffCourt`, `ShotDistanceOverall`, `ShotDistanceOnCourt`, `ShotDistanceOffCourt`, `ShotAreaOverall`, `ShotAreaOnCourt`, `ShotAreaOffCourt`) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**Overall**

| col_name | type | description |
|---|---|---|
| `group_set` | String | Name of the split group the row belongs to (e.g. Overall, By Opponent, By Month). |
| `group_value` | String | Value of the split within the group (e.g. a specific opponent, month, or result). |
| `team_id` | Int64 | NBA Stats id of the team. |
| `team_abbreviation` | String | Team's three-letter abbreviation, such as OSC. |
| `gp` | Int64 | Games played over the span the row covers. |
| `w` | Int64 | Games won, out of the games the row covers. |
| `l` | Int64 | Games lost, out of the games the row covers. |
| `w_pct` | Float64 | Share of the row's games won, 0 to 1. |
| `min` | Float64 | Minutes played, in the unit `per_mode_detailed` selects. |
| `fgm` | Float64 | Field goals made, in the unit `per_mode_detailed` selects. |
| `fga` | Float64 | Field goals attempted, in the unit `per_mode_detailed` selects. |
| `fg_pct` | Float64 | Share of field goals made, 0 to 1. |
| `fg3_m` | Float64 | Three-point field goals made. |
| `fg3_a` | Float64 | Three-point field goal attempts. |
| `fg3_pct` | Float64 | Share of three-point field goals made, 0 to 1. |
| `ftm` | Float64 | Free throws made, in the unit `per_mode_detailed` selects. |
| `fta` | Float64 | Free throws attempted, in the unit `per_mode_detailed` selects. |
| `ft_pct` | Float64 | Share of free throws made, 0 to 1. |
| `oreb` | Float64 | Offensive rebounds, in the unit `per_mode_detailed` selects. |
| `dreb` | Float64 | Defensive rebounds, in the unit `per_mode_detailed` selects. |
| `reb` | Float64 | Total rebounds, in the unit `per_mode_detailed` selects. |
| `ast` | Float64 | Assists, in the unit `per_mode_detailed` selects. |
| `tov` | Float64 | Turnovers, in the unit `per_mode_detailed` selects. |
| `stl` | Float64 | Steals, in the unit `per_mode_detailed` selects. |
| `blk` | Float64 | Blocked shots, in the unit `per_mode_detailed` selects. |
| `blka` | Float64 | Shot attempts blocked by opponents (blocks against). |
| `pf` | Float64 | Personal fouls committed, in the unit `per_mode_detailed` selects. |
| `pfd` | Float64 | Personal fouls drawn. |
| `pts` | Float64 | Points scored, in the unit `per_mode_detailed` selects. |
| `plus_minus` | Float64 | Points scored minus points allowed over the minutes the row covers, in the unit `per_mode_detailed` selects. |
| `gp_rank` | Int64 | League rank of the row's games played for the season and split. |
| `w_rank` | Int64 | League rank of the row's wins for the season and split. |
| `l_rank` | Int64 | League rank of the row's losses for the season and split. |
| `w_pct_rank` | Int64 | League rank of the row's win percentage for the season and split. |
| `min_rank` | Int64 | League rank of the row's minutes played for the season and split. |
| `fgm_rank` | Int64 | League rank of the row's field goals made for the season and split. |
| `fga_rank` | Int64 | League rank of the row's field goals attempted for the season and split. |
| `fg_pct_rank` | Int64 | League rank of the row's field goal percentage for the season and split. |
| `fg3_m_rank` | Int64 | League rank of the row's three-point field goals made for the season and split. |
| `fg3_a_rank` | Int64 | League rank of the row's three-point field goals attempted for the season and split. |
| `fg3_pct_rank` | Int64 | League rank of the row's three-point field goal percentage for the season and split. |
| `ftm_rank` | Int64 | League rank of the row's free throws made for the season and split. |
| `fta_rank` | Int64 | League rank of the row's free throws attempted for the season and split. |
| `ft_pct_rank` | Int64 | League rank of the row's free throw percentage for the season and split. |
| `oreb_rank` | Int64 | League rank of the row's offensive rebounds for the season and split. |
| `dreb_rank` | Int64 | League rank of the row's defensive rebounds for the season and split. |
| `reb_rank` | Int64 | League rank of the row's total rebounds for the season and split. |
| `ast_rank` | Int64 | League rank of the row's assists for the season and split. |
| `tov_rank` | Int64 | League rank of the row's turnovers for the season and split. |
| `stl_rank` | Int64 | League rank of the row's steals for the season and split. |
| `blk_rank` | Int64 | League rank of the row's blocked shots for the season and split. |
| `blka_rank` | Int64 | League rank of the row's shot attempts blocked by opponents (blocks against) for the season and split. |
| `pf_rank` | Int64 | League rank of the row's personal fouls committed for the season and split. |
| `pfd_rank` | Int64 | League rank of the row's personal fouls drawn for the season and split. |
| `pts_rank` | Int64 | League rank of the row's points scored for the season and split. |
| `plus_minus_rank` | Int64 | League rank of the row's plus-minus point differential while on the floor for the season and split. |

**vsPlayerOverall**

| col_name | type | description |
|---|---|---|
| `group_set` | String | Name of the split group the row belongs to (e.g. Overall, By Opponent, By Month). |
| `group_value` | String | Value of the split within the group (e.g. a specific opponent, month, or result). |
| `player_id` | Int64 | NBA Stats id of the player. |
| `gp` | Int64 | Games played over the span the row covers. |
| `w` | Int64 | Games won, out of the games the row covers. |
| `l` | Int64 | Games lost, out of the games the row covers. |
| `w_pct` | Float64 | Share of the row's games won, 0 to 1. |
| `min` | Float64 | Minutes played, in the unit `per_mode_detailed` selects. |
| `fgm` | Float64 | Field goals made, in the unit `per_mode_detailed` selects. |
| `fga` | Float64 | Field goals attempted, in the unit `per_mode_detailed` selects. |
| `fg_pct` | Float64 | Share of field goals made, 0 to 1. |
| `fg3_m` | Float64 | Three-point field goals made. |
| `fg3_a` | Float64 | Three-point field goal attempts. |
| `fg3_pct` | Float64 | Share of three-point field goals made, 0 to 1. |
| `ftm` | Float64 | Free throws made, in the unit `per_mode_detailed` selects. |
| `fta` | Float64 | Free throws attempted, in the unit `per_mode_detailed` selects. |
| `ft_pct` | Float64 | Share of free throws made, 0 to 1. |
| `oreb` | Float64 | Offensive rebounds, in the unit `per_mode_detailed` selects. |
| `dreb` | Float64 | Defensive rebounds, in the unit `per_mode_detailed` selects. |
| `reb` | Float64 | Total rebounds, in the unit `per_mode_detailed` selects. |
| `ast` | Float64 | Assists, in the unit `per_mode_detailed` selects. |
| `tov` | Float64 | Turnovers, in the unit `per_mode_detailed` selects. |
| `stl` | Float64 | Steals, in the unit `per_mode_detailed` selects. |
| `blk` | Float64 | Blocked shots, in the unit `per_mode_detailed` selects. |
| `blka` | Float64 | Shot attempts blocked by opponents (blocks against). |
| `pf` | Float64 | Personal fouls committed, in the unit `per_mode_detailed` selects. |
| `pfd` | Float64 | Personal fouls drawn. |
| `pts` | Float64 | Points scored, in the unit `per_mode_detailed` selects. |
| `plus_minus` | Float64 | Points scored minus points allowed over the minutes the row covers, in the unit `per_mode_detailed` selects. |
| `nba_fantasy_pts` | Float64 | Fantasy points under the NBA's fantasy scoring formula. |
| `dd2` | Int64 | Double-doubles recorded over the split. |
| `td3` | Int64 | Triple-doubles recorded over the split. |
| `wnba_fantasy_pts` | Float64 | Fantasy points under the WNBA's fantasy scoring formula. |
| `gp_rank` | Int64 | League rank of the row's games played for the season and split. |
| `w_rank` | Int64 | League rank of the row's wins for the season and split. |
| `l_rank` | Int64 | League rank of the row's losses for the season and split. |
| `w_pct_rank` | Int64 | League rank of the row's win percentage for the season and split. |
| `min_rank` | Int64 | League rank of the row's minutes played for the season and split. |
| `fgm_rank` | Int64 | League rank of the row's field goals made for the season and split. |
| `fga_rank` | Int64 | League rank of the row's field goals attempted for the season and split. |
| `fg_pct_rank` | Int64 | League rank of the row's field goal percentage for the season and split. |
| `fg3_m_rank` | Int64 | League rank of the row's three-point field goals made for the season and split. |
| `fg3_a_rank` | Int64 | League rank of the row's three-point field goals attempted for the season and split. |
| `fg3_pct_rank` | Int64 | League rank of the row's three-point field goal percentage for the season and split. |
| `ftm_rank` | Int64 | League rank of the row's free throws made for the season and split. |
| `fta_rank` | Int64 | League rank of the row's free throws attempted for the season and split. |
| `ft_pct_rank` | Int64 | League rank of the row's free throw percentage for the season and split. |
| `oreb_rank` | Int64 | League rank of the row's offensive rebounds for the season and split. |
| `dreb_rank` | Int64 | League rank of the row's defensive rebounds for the season and split. |
| `reb_rank` | Int64 | League rank of the row's total rebounds for the season and split. |
| `ast_rank` | Int64 | League rank of the row's assists for the season and split. |
| `tov_rank` | Int64 | League rank of the row's turnovers for the season and split. |
| `stl_rank` | Int64 | League rank of the row's steals for the season and split. |
| `blk_rank` | Int64 | League rank of the row's blocked shots for the season and split. |
| `blka_rank` | Int64 | League rank of the row's shot attempts blocked by opponents (blocks against) for the season and split. |
| `pf_rank` | Int64 | League rank of the row's personal fouls committed for the season and split. |
| `pfd_rank` | Int64 | League rank of the row's personal fouls drawn for the season and split. |
| `pts_rank` | Int64 | League rank of the row's points scored for the season and split. |
| `plus_minus_rank` | Int64 | League rank of the row's plus-minus point differential while on the floor for the season and split. |
| `nba_fantasy_pts_rank` | Int64 | League rank of the row's NBA fantasy points (league scoring formula) for the season and split. |
| `dd2_rank` | Int64 | League rank of the row's double-doubles for the season and split. |
| `td3_rank` | Int64 | League rank of the row's triple-doubles for the season and split. |
| `wnba_fantasy_pts_rank` | Int64 | League rank of the row's WNBA fantasy points (league scoring formula) for the season and split. |
| `team_count` | Int64 | Number of distinct teams aggregated into the split row. |

**OnOffCourt**

| col_name | type | description |
|---|---|---|
| `group_set` | String | Name of the split group the row belongs to (e.g. Overall, By Opponent, By Month). |
| `team_id` | String | NBA Stats id of the team. |
| `team_abbreviation` | String | Team's three-letter abbreviation, such as OSC. |
| `team_name` | String | Name of the team the row belongs to. |
| `vs_player_id` | String | NBA Stats id of the player whose on-court or off-court status splits the team's stats. |
| `vs_player_name` | String | Name of the player whose on-court or off-court status splits the team's stats, written last name first with a comma. |
| `court_status` | String | Court status of the player in `vs_player_id` for the team stats in the row: on or off the court. |
| `gp` | String | Games played over the span the row covers. |
| `w` | String | Games won, out of the games the row covers. |
| `l` | String | Games lost, out of the games the row covers. |
| `w_pct` | String | Share of the row's games won, 0 to 1. |
| `min` | String | Minutes played, in the unit `per_mode_detailed` selects. |
| `fgm` | String | Field goals made, in the unit `per_mode_detailed` selects. |
| `fga` | String | Field goals attempted, in the unit `per_mode_detailed` selects. |
| `fg_pct` | String | Share of field goals made, 0 to 1. |
| `fg3_m` | String | Three-point field goals made. |
| `fg3_a` | String | Three-point field goal attempts. |
| `fg3_pct` | String | Share of three-point field goals made, 0 to 1. |
| `ftm` | String | Free throws made, in the unit `per_mode_detailed` selects. |
| `fta` | String | Free throws attempted, in the unit `per_mode_detailed` selects. |
| `ft_pct` | String | Share of free throws made, 0 to 1. |
| `oreb` | String | Offensive rebounds, in the unit `per_mode_detailed` selects. |
| `dreb` | String | Defensive rebounds, in the unit `per_mode_detailed` selects. |
| `reb` | String | Total rebounds, in the unit `per_mode_detailed` selects. |
| `ast` | String | Assists, in the unit `per_mode_detailed` selects. |
| `tov` | String | Turnovers, in the unit `per_mode_detailed` selects. |
| `stl` | String | Steals, in the unit `per_mode_detailed` selects. |
| `blk` | String | Blocked shots, in the unit `per_mode_detailed` selects. |
| `blka` | String | Shot attempts blocked by opponents (blocks against). |
| `pf` | String | Personal fouls committed, in the unit `per_mode_detailed` selects. |
| `pfd` | String | Personal fouls drawn. |
| `pts` | String | Points scored, in the unit `per_mode_detailed` selects. |
| `plus_minus` | String | Points scored minus points allowed over the minutes the row covers, in the unit `per_mode_detailed` selects. |
| `gp_rank` | String | League rank of the row's games played for the season and split. |
| `w_rank` | String | League rank of the row's wins for the season and split. |
| `l_rank` | String | League rank of the row's losses for the season and split. |
| `w_pct_rank` | String | League rank of the row's win percentage for the season and split. |
| `min_rank` | String | League rank of the row's minutes played for the season and split. |
| `fgm_rank` | String | League rank of the row's field goals made for the season and split. |
| `fga_rank` | String | League rank of the row's field goals attempted for the season and split. |
| `fg_pct_rank` | String | League rank of the row's field goal percentage for the season and split. |
| `fg3_m_rank` | String | League rank of the row's three-point field goals made for the season and split. |
| `fg3_a_rank` | String | League rank of the row's three-point field goals attempted for the season and split. |
| `fg3_pct_rank` | String | League rank of the row's three-point field goal percentage for the season and split. |
| `ftm_rank` | String | League rank of the row's free throws made for the season and split. |
| `fta_rank` | String | League rank of the row's free throws attempted for the season and split. |
| `ft_pct_rank` | String | League rank of the row's free throw percentage for the season and split. |
| `oreb_rank` | String | League rank of the row's offensive rebounds for the season and split. |
| `dreb_rank` | String | League rank of the row's defensive rebounds for the season and split. |
| `reb_rank` | String | League rank of the row's total rebounds for the season and split. |
| `ast_rank` | String | League rank of the row's assists for the season and split. |
| `tov_rank` | String | League rank of the row's turnovers for the season and split. |
| `stl_rank` | String | League rank of the row's steals for the season and split. |
| `blk_rank` | String | League rank of the row's blocked shots for the season and split. |
| `blka_rank` | String | League rank of the row's shot attempts blocked by opponents (blocks against) for the season and split. |
| `pf_rank` | String | League rank of the row's personal fouls committed for the season and split. |
| `pfd_rank` | String | League rank of the row's personal fouls drawn for the season and split. |
| `pts_rank` | String | League rank of the row's points scored for the season and split. |
| `plus_minus_rank` | String | League rank of the row's plus-minus point differential while on the floor for the season and split. |

**ShotDistanceOverall**

| col_name | type | description |
|---|---|---|
| `group_set` | String | Name of the split group the row belongs to (e.g. Overall, By Opponent, By Month). |
| `group_value` | String | Value of the split within the group (e.g. a specific opponent, month, or result). |
| `team_id` | Int64 | NBA Stats id of the team. |
| `team_abbreviation` | String | Team's three-letter abbreviation, such as OSC. |
| `team_name` | String | Team's full name, city included, such as College Park Skyhawks. |
| `fgm` | Float64 | Field goals made, in the unit `per_mode_detailed` selects. |
| `fga` | Float64 | Field goals attempted, in the unit `per_mode_detailed` selects. |
| `fg_pct` | Float64 | Share of field goals made, 0 to 1. |

**ShotDistanceOnCourt**

| col_name | type | description |
|---|---|---|
| `group_set` | String | Name of the split group the row belongs to (e.g. Overall, By Opponent, By Month). |
| `team_id` | String | NBA Stats id of the team. |
| `team_abbreviation` | String | Team's three-letter abbreviation, such as OSC. |
| `team_name` | String | Name of the team the row belongs to. |
| `vs_player_id` | String | NBA Stats id of the player whose on-court status the team's shooting numbers are split by. |
| `vs_player_name` | String | Name of the player whose on-court status the team's shooting numbers are split by, in last name, first name order. |
| `court_status` | String | Court status of the player in `vs_player_id` for the team stats in the row: on or off the court. |
| `group_value` | String | Value of the split within the group (e.g. a specific opponent, month, or result). |
| `fgm` | String | Field goals made, in the unit `per_mode_detailed` selects. |
| `fga` | String | Field goals attempted, in the unit `per_mode_detailed` selects. |
| `fg_pct` | String | Share of field goals made, 0 to 1. |

**ShotDistanceOffCourt**

| col_name | type | description |
|---|---|---|
| `group_set` | String | Name of the split group the row belongs to (e.g. Overall, By Opponent, By Month). |
| `team_id` | String | NBA Stats id of the team. |
| `team_abbreviation` | String | Team's three-letter abbreviation, such as OSC. |
| `team_name` | String | Name of the team the row belongs to. |
| `vs_player_id` | String | NBA Stats id of the player whose on-court or off-court status the row's team shooting is split by. |
| `vs_player_name` | String | Name of the player whose on-court or off-court status the row's team shooting is split by, written last name first with a comma. |
| `court_status` | String | Court status of the player in `vs_player_id` for the team stats in the row: on or off the court. |
| `group_value` | String | Value of the split within the group (e.g. a specific opponent, month, or result). |
| `fgm` | String | Field goals made, in the unit `per_mode_detailed` selects. |
| `fga` | String | Field goals attempted, in the unit `per_mode_detailed` selects. |
| `fg_pct` | String | Share of field goals made, 0 to 1. |

**ShotAreaOverall**

| col_name | type | description |
|---|---|---|
| `group_set` | String | Name of the split group the row belongs to (e.g. Overall, By Opponent, By Month). |
| `group_value` | String | Value of the split within the group (e.g. a specific opponent, month, or result). |
| `team_id` | Int64 | NBA Stats id of the team. |
| `team_abbreviation` | String | Team's three-letter abbreviation, such as OSC. |
| `team_name` | String | Team's full name, city included, such as College Park Skyhawks. |
| `fgm` | Float64 | Field goals made, in the unit `per_mode_detailed` selects. |
| `fga` | Float64 | Field goals attempted, in the unit `per_mode_detailed` selects. |
| `fg_pct` | Float64 | Share of field goals made, 0 to 1. |

**ShotAreaOnCourt**

| col_name | type | description |
|---|---|---|
| `group_set` | String | Name of the split group the row belongs to (e.g. Overall, By Opponent, By Month). |
| `team_id` | String | NBA Stats id of the team. |
| `team_abbreviation` | String | Team's three-letter abbreviation, such as OSC. |
| `team_name` | String | Name of the team the row belongs to. |
| `vs_player_id` | String | NBA Stats id of the player whose on-court status the row's team shooting stats are split by. |
| `vs_player_name` | String | Name of the player in `vs_player_id`, written last name first with a comma before the first name. |
| `court_status` | String | Court status of the player in `vs_player_id` for the team stats in the row: on or off the court. |
| `group_value` | String | Value of the split within the group (e.g. a specific opponent, month, or result). |
| `fgm` | String | Field goals made, in the unit `per_mode_detailed` selects. |
| `fga` | String | Field goals attempted, in the unit `per_mode_detailed` selects. |
| `fg_pct` | String | Share of field goals made, 0 to 1. |

**ShotAreaOffCourt**

| col_name | type | description |
|---|---|---|
| `group_set` | String | Name of the split group the row belongs to (e.g. Overall, By Opponent, By Month). |
| `team_id` | String | NBA Stats id of the team. |
| `team_abbreviation` | String | Team's three-letter abbreviation, such as OSC. |
| `team_name` | String | Name of the team the row belongs to. |
| `vs_player_id` | String | NBA Stats id of the player whose on-court or off-court status the row is split by. |
| `vs_player_name` | String | Name of the player whose on-court or off-court status the row is split by, written last name first with a comma. |
| `court_status` | String | Court status of the player in `vs_player_id` for the team stats in the row: on or off the court. |
| `group_value` | String | Value of the split within the group (e.g. a specific opponent, month, or result). |
| `fgm` | String | Field goals made, in the unit `per_mode_detailed` selects. |
| `fga` | String | Field goals attempted, in the unit `per_mode_detailed` selects. |
| `fg_pct` | String | Share of field goals made, 0 to 1. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nbagl_stats_teamvsplayer-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nbagl_stats_teamvsplayer-example}

```python
nbagl_stats_teamvsplayer(league_id='20', season='2024-25')
```

## nbagl_stats_teamyearbyyearstats

Team year by year stats.

**Endpoint URL:** `GET https://stats.nba.com/stats/teamyearbyyearstats`

**Valid URL:** [https://stats.nba.com/stats/teamyearbyyearstats?LeagueID=20&PerMode=Totals&SeasonType=Regular+Season&TeamID=1612709914](https://stats.nba.com/stats/teamyearbyyearstats?LeagueID=20&PerMode=Totals&SeasonType=Regular+Season&TeamID=1612709914)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `LeagueID` | `league_id` |  |  | `Y` |  |
| `PerMode` | `per_mode_simple` |  |  | `Y` |  |
| `SeasonType` | `season_type_all_star` |  |  | `Y` | Season type, a label: ``Regular Season``, ``Pre Season`` or ``Playoffs`` (each endpoint takes a subset; the G League has no ``All Star`` rows). Not ESPN's numeric code: ``3`` is HTTP 400. A default season follows it: ``Playoffs`` rolls over in May. |
| `TeamID` | `team_id` |  |  | `Y` |  |

### Returns {#nbagl_stats_teamyearbyyearstats-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `team_id` | Int64 | NBA Stats id of the team. |
| `team_city` | String | City or region in the team's name, such as College Park. |
| `team_name` | String | Team's name without the city, such as Skyhawks. |
| `year` | String | Season the row covers, written as the start year and two-digit end year, such as 2008-09. |
| `gp` | Int64 | Games played over the span the row covers. |
| `wins` | Int64 | Games the team won that season, not counting playoff wins, which are in `po_wins`. |
| `losses` | Int64 | Games the team lost that season, not counting playoff losses, which are in `po_losses`. |
| `win_pct` | Float64 | Share of games the team won that season, 0 to 1. |
| `conf_rank` | Int64 | Team's final rank within its conference for the season. |
| `div_rank` | Int64 | Team's final rank within its division for the season. |
| `po_wins` | Int64 | Playoff wins recorded by the team that season. |
| `po_losses` | Int64 | Playoff losses recorded by the team that season. |
| `conf_count` | Int64 | Number of teams in the team's conference that season. |
| `div_count` | Int64 | Number of teams in the team's division that season. |
| `nba_finals_appearance` | String | Whether the team reached the league finals that season (e.g. "FINALS APPEARANCE" or "N/A"). |
| `fgm` | Float64 | Field goals made, in the unit `per_mode_simple` selects. |
| `fga` | Float64 | Field goals attempted, in the unit `per_mode_simple` selects. |
| `fg_pct` | Float64 | Share of field goals made, 0 to 1. |
| `fg3_m` | Float64 | Three-point field goals made. |
| `fg3_a` | Float64 | Three-point field goal attempts. |
| `fg3_pct` | Float64 | Share of three-point field goals made, 0 to 1. |
| `ftm` | Float64 | Free throws made, in the unit `per_mode_simple` selects. |
| `fta` | Float64 | Free throws attempted, in the unit `per_mode_simple` selects. |
| `ft_pct` | Float64 | Share of free throws made, 0 to 1. |
| `oreb` | Float64 | Offensive rebounds, in the unit `per_mode_simple` selects. |
| `dreb` | Float64 | Defensive rebounds, in the unit `per_mode_simple` selects. |
| `reb` | Float64 | Total rebounds, in the unit `per_mode_simple` selects. |
| `ast` | Float64 | Assists, in the unit `per_mode_simple` selects. |
| `pf` | Float64 | Personal fouls committed, in the unit `per_mode_simple` selects. |
| `stl` | Float64 | Steals, in the unit `per_mode_simple` selects. |
| `tov` | Float64 | Turnovers, in the unit `per_mode_simple` selects. |
| `blk` | Float64 | Blocked shots, in the unit `per_mode_simple` selects. |
| `pts` | Float64 | Points scored, in the unit `per_mode_simple` selects. |
| `pts_rank` | Int64 | League rank of the team's points scored for the season. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nbagl_stats_teamyearbyyearstats-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nbagl_stats_teamyearbyyearstats-example}

```python
nbagl_stats_teamyearbyyearstats(league_id='20')
```

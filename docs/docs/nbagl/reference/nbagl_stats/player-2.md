---
title: "NBA G League — G League Stats API (stats.nba.com, LeagueID=20) — Player: playerindex–playervsplayer"
sidebar_label: "Player: playerindex–playervsplayer"
sidebar_position: 9
description: "NBA G League — G League Stats API (stats.nba.com, LeagueID=20) — Player: playerindex–playervsplayer — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NBA G League — G League Stats API (stats.nba.com, LeagueID=20) — Player: playerindex–playervsplayer

## nbagl_stats_playerindex

Player index.

**Endpoint URL:** `GET https://stats.nba.com/stats/playerindex`

**Valid URL:** [https://stats.nba.com/stats/playerindex?College=&Country=&DraftPick=&DraftRound=&DraftYear=&Height=&Historical=1&LeagueID=20&Season=2024-25&TeamID=0&Weight=](https://stats.nba.com/stats/playerindex?College=&Country=&DraftPick=&DraftRound=&DraftYear=&Height=&Historical=1&LeagueID=20&Season=2024-25&TeamID=0&Weight=)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `Active` | `active_nullable` |  |  | `Y` |  |
| `AllStar` | `allstar_nullable` |  |  | `Y` |  |
| `College` | `college_nullable` |  |  | `Y` |  |
| `Country` | `country_nullable` |  |  | `Y` |  |
| `DraftPick` | `draft_pick_nullable` |  |  | `Y` |  |
| `DraftRound` | `draft_round_nullable` |  |  | `Y` |  |
| `DraftYear` | `draft_year_nullable` |  |  | `Y` |  |
| `Height` | `height_nullable` |  |  | `Y` |  |
| `Historical` | `historical_nullable` |  |  | `Y` |  |
| `LeagueID` | `league_id` |  |  | `Y` |  |
| `Season` | `season` |  |  | `Y` | Season label, e.g. ``2024-25``. Defaults at call time by a calendar cutoff, the month after a season's first games, so it can lag the newest rows by a few weeks. A G League regular season starts in late December and becomes the default in January (``2025-26`` from January 2026); a draft combine (May) in June. With season type ``Playoffs`` (or ``commonplayoffseries``) it rolls over in May, after the late-March playoffs start; the G League has no All-Star rows. A month table cannot follow a lockout or pandemic calendar: pass a season then. Without one stats.nba.com answers an empty HTTP 500 or every season summed. |
| `TeamID` | `team_id_nullable` |  |  | `Y` |  |
| `Weight` | `weight_nullable` |  |  | `Y` |  |

### Returns {#nbagl_stats_playerindex-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `person_id` | Int64 | NBA Stats id of the player. |
| `player_last_name` | String | Player's last name. |
| `player_first_name` | String | Player's first name. |
| `player_slug` | String | Player's name in lowercase, hyphenated URL form, such as joshua-alexander. |
| `team_id` | Int64 | NBA Stats id of the team. |
| `team_slug` | String | Team's name without the city in lowercase URL form, such as swarm. |
| `team_city` | String | City or region in the team's name, such as College Park. |
| `team_name` | String | Team's name without the city, such as Skyhawks. |
| `team_abbreviation` | String | Team's three-letter abbreviation, such as OSC. |
| `jersey_number` | String | Player's jersey number, stored as a string. |
| `position` | String | Player's listed position as a letter code, with G for guard, F for forward and C for center, and hyphenated combinations such as C-F. |
| `height` | String | Player's height in feet and inches, written as feet-inches, such as 6-8. |
| `weight` | String | Player's weight in pounds, stored as a string. |
| `college` | String | College or university listed for the player, such as Eastern Washington. |
| `country` | String | Country listed for the player, such as Nigeria. |
| `draft_year` | Int64 | Year the player was drafted. |
| `draft_round` | Int64 | Round of the draft in which the player was selected. |
| `draft_number` | Int64 | Overall pick the player was selected with, as a string; 'Undrafted' when never drafted. |
| `roster_status` | Float64 | Roster status flag: 1 when the player is on a current roster, 0 otherwise. |
| `from_year` | String | Player's first season in the source's listing, by its starting year, as text (e.g., "2021"). |
| `to_year` | String | Player's latest season in the source's listing, by its starting year, as text (e.g., "2023"). |
| `pts` | Float64 | Points scored per game. |
| `reb` | Float64 | Total rebounds per game. |
| `ast` | Float64 | Assists per game. |
| `stats_timeframe` | String | Time value for stats timeframe in the NBA or WNBA Stats result set. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nbagl_stats_playerindex-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nbagl_stats_playerindex-example}

```python
nbagl_stats_playerindex(league_id='20', season='2024-25')
```

## nbagl_stats_playerprofilev2

Player profile v2.

**Endpoint URL:** `GET https://stats.nba.com/stats/playerprofilev2`

**Valid URL:** [https://stats.nba.com/stats/playerprofilev2?LeagueID=20&PerMode=Totals&PlayerID=1642443](https://stats.nba.com/stats/playerprofilev2?LeagueID=20&PerMode=Totals&PlayerID=1642443)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `LeagueID` | `league_id` |  |  | `Y` |  |
| `PerMode` | `per_mode36` |  |  | `Y` |  |
| `PlayerID` | `player_id` |  |  | `Y` |  |

### Returns {#nbagl_stats_playerprofilev2-returns}

**`return_parsed=True`** (default) — A dict of DataFrames keyed by result-set name (`SeasonTotalsRegularSeason`, `CareerTotalsRegularSeason`, `SeasonTotalsPostSeason`, `CareerTotalsPostSeason`, `SeasonTotalsAllStarSeason`, `CareerTotalsAllStarSeason`, `SeasonTotalsCollegeSeason`, `CareerTotalsCollegeSeason`, `SeasonTotalsPreseason`, `CareerTotalsPreseason`, `SeasonRankingsRegularSeason`, `SeasonRankingsPostSeason`, `SeasonHighs`, `CareerHighs`, `NextGame`) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**SeasonTotalsRegularSeason**

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA Stats id of the player. |
| `season_id` | String | Season as start year and two-digit end year, such as 2024-25. |
| `league_id` | String | League id; 20 is the G League. |
| `team_id` | Int64 | NBA Stats id of the team. |
| `team_abbreviation` | String | Team's three-letter abbreviation, such as OSC. |
| `player_age` | Float64 | NBA or WNBA Stats value for player age in the playerprofilev2 result set. |
| `gp` | Int64 | Games played over the span the row covers. |
| `gs` | Int64 | Games started over the span the row covers. |
| `min` | Float64 | Minutes played, in the unit `per_mode36` selects. |
| `fgm` | Float64 | Field goals made, in the unit `per_mode36` selects. |
| `fga` | Float64 | Field goals attempted, in the unit `per_mode36` selects. |
| `fg_pct` | Float64 | Share of field goals made, 0 to 1. |
| `fg3_m` | Float64 | Three-point field goals made. |
| `fg3_a` | Float64 | Three-point field goal attempts. |
| `fg3_pct` | Float64 | Share of three-point field goals made, 0 to 1. |
| `ftm` | Float64 | Free throws made, in the unit `per_mode36` selects. |
| `fta` | Float64 | Free throws attempted, in the unit `per_mode36` selects. |
| `ft_pct` | Float64 | Share of free throws made, 0 to 1. |
| `oreb` | Float64 | Offensive rebounds, in the unit `per_mode36` selects. |
| `dreb` | Float64 | Defensive rebounds, in the unit `per_mode36` selects. |
| `reb` | Float64 | Total rebounds, in the unit `per_mode36` selects. |
| `ast` | Float64 | Assists, in the unit `per_mode36` selects. |
| `stl` | Float64 | Steals, in the unit `per_mode36` selects. |
| `blk` | Float64 | Blocked shots, in the unit `per_mode36` selects. |
| `tov` | Float64 | Turnovers, in the unit `per_mode36` selects. |
| `pf` | Float64 | Personal fouls committed, in the unit `per_mode36` selects. |
| `pts` | Float64 | Points scored, in the unit `per_mode36` selects. |

**CareerTotalsRegularSeason**

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA Stats id of the player. |
| `league_id` | String | League id; 20 is the G League. |
| `team_id` | Int64 | NBA Stats id of the team. |
| `gp` | Int64 | Games played over the span the row covers. |
| `gs` | Int64 | Games started over the span the row covers. |
| `min` | Float64 | Minutes played, in the unit `per_mode36` selects. |
| `fgm` | Float64 | Field goals made, in the unit `per_mode36` selects. |
| `fga` | Float64 | Field goals attempted, in the unit `per_mode36` selects. |
| `fg_pct` | Float64 | Share of field goals made, 0 to 1. |
| `fg3_m` | Float64 | Three-point field goals made. |
| `fg3_a` | Float64 | Three-point field goal attempts. |
| `fg3_pct` | Float64 | Share of three-point field goals made, 0 to 1. |
| `ftm` | Float64 | Free throws made, in the unit `per_mode36` selects. |
| `fta` | Float64 | Free throws attempted, in the unit `per_mode36` selects. |
| `ft_pct` | Float64 | Share of free throws made, 0 to 1. |
| `oreb` | Float64 | Offensive rebounds, in the unit `per_mode36` selects. |
| `dreb` | Float64 | Defensive rebounds, in the unit `per_mode36` selects. |
| `reb` | Float64 | Total rebounds, in the unit `per_mode36` selects. |
| `ast` | Float64 | Assists, in the unit `per_mode36` selects. |
| `stl` | Float64 | Steals, in the unit `per_mode36` selects. |
| `blk` | Float64 | Blocked shots, in the unit `per_mode36` selects. |
| `tov` | Float64 | Turnovers, in the unit `per_mode36` selects. |
| `pf` | Float64 | Personal fouls committed, in the unit `per_mode36` selects. |
| `pts` | Float64 | Points scored, in the unit `per_mode36` selects. |

**SeasonTotalsPostSeason**

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA Stats id of the player. |
| `season_id` | String | Season as start year and two-digit end year, such as 2024-25. |
| `league_id` | String | League id; 20 is the G League. |
| `team_id` | Int64 | NBA Stats id of the team. |
| `team_abbreviation` | String | Team's three-letter abbreviation, such as OSC. |
| `player_age` | Float64 | NBA or WNBA Stats value for player age in the playerprofilev2 result set. |
| `gp` | Int64 | Games played over the span the row covers. |
| `gs` | Int64 | Games started over the span the row covers. |
| `min` | Float64 | Minutes played, in the unit `per_mode36` selects. |
| `fgm` | Float64 | Field goals made, in the unit `per_mode36` selects. |
| `fga` | Float64 | Field goals attempted, in the unit `per_mode36` selects. |
| `fg_pct` | Float64 | Share of field goals made, 0 to 1. |
| `fg3_m` | Float64 | Three-point field goals made. |
| `fg3_a` | Float64 | Three-point field goal attempts. |
| `fg3_pct` | Float64 | Share of three-point field goals made, 0 to 1. |
| `ftm` | Float64 | Free throws made, in the unit `per_mode36` selects. |
| `fta` | Float64 | Free throws attempted, in the unit `per_mode36` selects. |
| `ft_pct` | Float64 | Share of free throws made, 0 to 1. |
| `oreb` | Float64 | Offensive rebounds, in the unit `per_mode36` selects. |
| `dreb` | Float64 | Defensive rebounds, in the unit `per_mode36` selects. |
| `reb` | Float64 | Total rebounds, in the unit `per_mode36` selects. |
| `ast` | Float64 | Assists, in the unit `per_mode36` selects. |
| `stl` | Float64 | Steals, in the unit `per_mode36` selects. |
| `blk` | Float64 | Blocked shots, in the unit `per_mode36` selects. |
| `tov` | Float64 | Turnovers, in the unit `per_mode36` selects. |
| `pf` | Float64 | Personal fouls committed, in the unit `per_mode36` selects. |
| `pts` | Float64 | Points scored, in the unit `per_mode36` selects. |

**CareerTotalsPostSeason**

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA Stats id of the player. |
| `league_id` | String | League id; 20 is the G League. |
| `team_id` | Int64 | NBA Stats id of the team. |
| `gp` | Int64 | Games played over the span the row covers. |
| `gs` | Int64 | Games started over the span the row covers. |
| `min` | Float64 | Minutes played, in the unit `per_mode36` selects. |
| `fgm` | Float64 | Field goals made, in the unit `per_mode36` selects. |
| `fga` | Float64 | Field goals attempted, in the unit `per_mode36` selects. |
| `fg_pct` | Float64 | Share of field goals made, 0 to 1. |
| `fg3_m` | Float64 | Three-point field goals made. |
| `fg3_a` | Float64 | Three-point field goal attempts. |
| `fg3_pct` | Float64 | Share of three-point field goals made, 0 to 1. |
| `ftm` | Float64 | Free throws made, in the unit `per_mode36` selects. |
| `fta` | Float64 | Free throws attempted, in the unit `per_mode36` selects. |
| `ft_pct` | Float64 | Share of free throws made, 0 to 1. |
| `oreb` | Float64 | Offensive rebounds, in the unit `per_mode36` selects. |
| `dreb` | Float64 | Defensive rebounds, in the unit `per_mode36` selects. |
| `reb` | Float64 | Total rebounds, in the unit `per_mode36` selects. |
| `ast` | Float64 | Assists, in the unit `per_mode36` selects. |
| `stl` | Float64 | Steals, in the unit `per_mode36` selects. |
| `blk` | Float64 | Blocked shots, in the unit `per_mode36` selects. |
| `tov` | Float64 | Turnovers, in the unit `per_mode36` selects. |
| `pf` | Float64 | Personal fouls committed, in the unit `per_mode36` selects. |
| `pts` | Float64 | Points scored, in the unit `per_mode36` selects. |

**SeasonTotalsAllStarSeason**

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA Stats id of the player. |
| `season_id` | String | Season as start year and two-digit end year, such as 2024-25. |
| `league_id` | String | League id; 20 is the G League. |
| `team_id` | Int64 | NBA Stats id of the team. |
| `team_abbreviation` | String | Team's three-letter abbreviation, such as OSC. |
| `player_age` | Float64 | NBA or WNBA Stats value for player age in the playerprofilev2 result set. |
| `gp` | Int64 | Games played over the span the row covers. |
| `gs` | Int64 | Games started over the span the row covers. |
| `min` | Float64 | Minutes played, in the unit `per_mode36` selects. |
| `fgm` | Float64 | Field goals made, in the unit `per_mode36` selects. |
| `fga` | Float64 | Field goals attempted, in the unit `per_mode36` selects. |
| `fg_pct` | Float64 | Share of field goals made, 0 to 1. |
| `fg3_m` | Float64 | Three-point field goals made. |
| `fg3_a` | Float64 | Three-point field goal attempts. |
| `fg3_pct` | Float64 | Share of three-point field goals made, 0 to 1. |
| `ftm` | Float64 | Free throws made, in the unit `per_mode36` selects. |
| `fta` | Float64 | Free throws attempted, in the unit `per_mode36` selects. |
| `ft_pct` | Float64 | Share of free throws made, 0 to 1. |
| `oreb` | Float64 | Offensive rebounds, in the unit `per_mode36` selects. |
| `dreb` | Float64 | Defensive rebounds, in the unit `per_mode36` selects. |
| `reb` | Float64 | Total rebounds, in the unit `per_mode36` selects. |
| `ast` | Float64 | Assists, in the unit `per_mode36` selects. |
| `stl` | Float64 | Steals, in the unit `per_mode36` selects. |
| `blk` | Float64 | Blocked shots, in the unit `per_mode36` selects. |
| `tov` | Float64 | Turnovers, in the unit `per_mode36` selects. |
| `pf` | Float64 | Personal fouls committed, in the unit `per_mode36` selects. |
| `pts` | Float64 | Points scored, in the unit `per_mode36` selects. |

**CareerTotalsAllStarSeason**

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA Stats id of the player. |
| `league_id` | String | League id; 20 is the G League. |
| `team_id` | Int64 | NBA Stats id of the team. |
| `gp` | Int64 | Games played over the span the row covers. |
| `gs` | Int64 | Games started over the span the row covers. |
| `min` | Float64 | Minutes played, in the unit `per_mode36` selects. |
| `fgm` | Float64 | Field goals made, in the unit `per_mode36` selects. |
| `fga` | Float64 | Field goals attempted, in the unit `per_mode36` selects. |
| `fg_pct` | Float64 | Share of field goals made, 0 to 1. |
| `fg3_m` | Float64 | Three-point field goals made. |
| `fg3_a` | Float64 | Three-point field goal attempts. |
| `fg3_pct` | Float64 | Share of three-point field goals made, 0 to 1. |
| `ftm` | Float64 | Free throws made, in the unit `per_mode36` selects. |
| `fta` | Float64 | Free throws attempted, in the unit `per_mode36` selects. |
| `ft_pct` | Float64 | Share of free throws made, 0 to 1. |
| `oreb` | Float64 | Offensive rebounds, in the unit `per_mode36` selects. |
| `dreb` | Float64 | Defensive rebounds, in the unit `per_mode36` selects. |
| `reb` | Float64 | Total rebounds, in the unit `per_mode36` selects. |
| `ast` | Float64 | Assists, in the unit `per_mode36` selects. |
| `stl` | Float64 | Steals, in the unit `per_mode36` selects. |
| `blk` | Float64 | Blocked shots, in the unit `per_mode36` selects. |
| `tov` | Float64 | Turnovers, in the unit `per_mode36` selects. |
| `pf` | Float64 | Personal fouls committed, in the unit `per_mode36` selects. |
| `pts` | Float64 | Points scored, in the unit `per_mode36` selects. |

**SeasonTotalsCollegeSeason**

| col_name | type | description |
|---|---|---|
| `player_id` | String | NBA Stats id of the player. |
| `season_id` | String | Season as start year and two-digit end year, such as 2024-25. |
| `league_id` | String | League id; 20 is the G League. |
| `organization_id` | String |  |
| `school_name` | String | College or school of the season row (SeasonTotalsCollegeSeason set). |
| `player_age` | String | NBA or WNBA Stats value for player age in the playerprofilev2 result set. |
| `gp` | String | Games played over the span the row covers. |
| `gs` | String | Games started over the span the row covers. |
| `min` | String | Minutes played, in the unit `per_mode36` selects. |
| `fgm` | String | Field goals made, in the unit `per_mode36` selects. |
| `fga` | String | Field goals attempted, in the unit `per_mode36` selects. |
| `fg_pct` | String | Share of field goals made, 0 to 1. |
| `fg3_m` | String | Three-point field goals made. |
| `fg3_a` | String | Three-point field goal attempts. |
| `fg3_pct` | String | Share of three-point field goals made, 0 to 1. |
| `ftm` | String | Free throws made, in the unit `per_mode36` selects. |
| `fta` | String | Free throws attempted, in the unit `per_mode36` selects. |
| `ft_pct` | String | Share of free throws made, 0 to 1. |
| `oreb` | String | Offensive rebounds, in the unit `per_mode36` selects. |
| `dreb` | String | Defensive rebounds, in the unit `per_mode36` selects. |
| `reb` | String | Total rebounds, in the unit `per_mode36` selects. |
| `ast` | String | Assists, in the unit `per_mode36` selects. |
| `stl` | String | Steals, in the unit `per_mode36` selects. |
| `blk` | String | Blocked shots, in the unit `per_mode36` selects. |
| `tov` | String | Turnovers, in the unit `per_mode36` selects. |
| `pf` | String | Personal fouls committed, in the unit `per_mode36` selects. |
| `pts` | String | Points scored, in the unit `per_mode36` selects. |

**CareerTotalsCollegeSeason**

| col_name | type | description |
|---|---|---|
| `player_id` | String | NBA Stats id of the player. |
| `league_id` | String | League id; 20 is the G League. |
| `organization_id` | String |  |
| `gp` | String | Games played over the span the row covers. |
| `gs` | String | Games started over the span the row covers. |
| `min` | String | Minutes played, in the unit `per_mode36` selects. |
| `fgm` | String | Field goals made, in the unit `per_mode36` selects. |
| `fga` | String | Field goals attempted, in the unit `per_mode36` selects. |
| `fg_pct` | String | Share of field goals made, 0 to 1. |
| `fg3_m` | String | Three-point field goals made. |
| `fg3_a` | String | Three-point field goal attempts. |
| `fg3_pct` | String | Share of three-point field goals made, 0 to 1. |
| `ftm` | String | Free throws made, in the unit `per_mode36` selects. |
| `fta` | String | Free throws attempted, in the unit `per_mode36` selects. |
| `ft_pct` | String | Share of free throws made, 0 to 1. |
| `oreb` | String | Offensive rebounds, in the unit `per_mode36` selects. |
| `dreb` | String | Defensive rebounds, in the unit `per_mode36` selects. |
| `reb` | String | Total rebounds, in the unit `per_mode36` selects. |
| `ast` | String | Assists, in the unit `per_mode36` selects. |
| `stl` | String | Steals, in the unit `per_mode36` selects. |
| `blk` | String | Blocked shots, in the unit `per_mode36` selects. |
| `tov` | String | Turnovers, in the unit `per_mode36` selects. |
| `pf` | String | Personal fouls committed, in the unit `per_mode36` selects. |
| `pts` | String | Points scored, in the unit `per_mode36` selects. |

**SeasonTotalsPreseason**

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA Stats id of the player. |
| `season_id` | String | Season as start year and two-digit end year, such as 2024-25. |
| `league_id` | String | League id; 20 is the G League. |
| `team_id` | Int64 | NBA Stats id of the team. |
| `team_abbreviation` | String | Team's three-letter abbreviation, such as OSC. |
| `player_age` | Float64 | NBA or WNBA Stats value for player age in the playerprofilev2 result set. |
| `gp` | Int64 | Games played over the span the row covers. |
| `gs` | Int64 | Games started over the span the row covers. |
| `min` | Float64 | Minutes played, in the unit `per_mode36` selects. |
| `fgm` | Float64 | Field goals made, in the unit `per_mode36` selects. |
| `fga` | Float64 | Field goals attempted, in the unit `per_mode36` selects. |
| `fg_pct` | Float64 | Share of field goals made, 0 to 1. |
| `fg3_m` | Float64 | Three-point field goals made. |
| `fg3_a` | Float64 | Three-point field goal attempts. |
| `fg3_pct` | Float64 | Share of three-point field goals made, 0 to 1. |
| `ftm` | Float64 | Free throws made, in the unit `per_mode36` selects. |
| `fta` | Float64 | Free throws attempted, in the unit `per_mode36` selects. |
| `ft_pct` | Float64 | Share of free throws made, 0 to 1. |
| `oreb` | Float64 | Offensive rebounds, in the unit `per_mode36` selects. |
| `dreb` | Float64 | Defensive rebounds, in the unit `per_mode36` selects. |
| `reb` | Float64 | Total rebounds, in the unit `per_mode36` selects. |
| `ast` | Float64 | Assists, in the unit `per_mode36` selects. |
| `stl` | Float64 | Steals, in the unit `per_mode36` selects. |
| `blk` | Float64 | Blocked shots, in the unit `per_mode36` selects. |
| `tov` | Float64 | Turnovers, in the unit `per_mode36` selects. |
| `pf` | Float64 | Personal fouls committed, in the unit `per_mode36` selects. |
| `pts` | Float64 | Points scored, in the unit `per_mode36` selects. |

**CareerTotalsPreseason**

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA Stats id of the player. |
| `league_id` | String | League id; 20 is the G League. |
| `team_id` | Int64 | NBA Stats id of the team. |
| `gp` | Int64 | Games played over the span the row covers. |
| `gs` | Int64 | Games started over the span the row covers. |
| `min` | Float64 | Minutes played, in the unit `per_mode36` selects. |
| `fgm` | Float64 | Field goals made, in the unit `per_mode36` selects. |
| `fga` | Float64 | Field goals attempted, in the unit `per_mode36` selects. |
| `fg_pct` | Float64 | Share of field goals made, 0 to 1. |
| `fg3_m` | Float64 | Three-point field goals made. |
| `fg3_a` | Float64 | Three-point field goal attempts. |
| `fg3_pct` | Float64 | Share of three-point field goals made, 0 to 1. |
| `ftm` | Float64 | Free throws made, in the unit `per_mode36` selects. |
| `fta` | Float64 | Free throws attempted, in the unit `per_mode36` selects. |
| `ft_pct` | Float64 | Share of free throws made, 0 to 1. |
| `oreb` | Float64 | Offensive rebounds, in the unit `per_mode36` selects. |
| `dreb` | Float64 | Defensive rebounds, in the unit `per_mode36` selects. |
| `reb` | Float64 | Total rebounds, in the unit `per_mode36` selects. |
| `ast` | Float64 | Assists, in the unit `per_mode36` selects. |
| `stl` | Float64 | Steals, in the unit `per_mode36` selects. |
| `blk` | Float64 | Blocked shots, in the unit `per_mode36` selects. |
| `tov` | Float64 | Turnovers, in the unit `per_mode36` selects. |
| `pf` | Float64 | Personal fouls committed, in the unit `per_mode36` selects. |
| `pts` | Float64 | Points scored, in the unit `per_mode36` selects. |

**SeasonRankingsRegularSeason**

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA Stats id of the player. |
| `season_id` | String | Season as start year and two-digit end year, such as 2024-25. |
| `league_id` | String | League id; 20 is the G League. |
| `team_id` | Int64 | NBA Stats id of the team. |
| `team_abbreviation` | String | Team's three-letter abbreviation, such as OSC. |
| `player_age` | String | NBA or WNBA Stats value for player age in the playerprofilev2 result set. |
| `gp` | String | Games played over the span the row covers, as text; NR where the source gives no count. |
| `gs` | String | Games started over the span the row covers, as text; NR where the source gives no count. |
| `rank_pg_min` | Int64 | Player's league rank in minutes per game for the regular season, where 1 is the most. |
| `rank_pg_fgm` | Int64 | Player's league rank in field goals made per game for the regular season, where 1 is the most. |
| `rank_pg_fga` | Int64 | Player's league rank in field goals attempted per game for the regular season, where 1 is the most. |
| `rank_fg_pct` | Int64 | Player's league rank in field goal percentage for the regular season, where 1 is the highest. |
| `rank_pg_fg3_m` | Int64 | Player's league rank in three-point field goals made per game for the regular season, where 1 is the most. |
| `rank_pg_fg3_a` | Int64 | Player's league rank in three-point field goals attempted per game for the regular season, where 1 is the most. |
| `rank_fg3_pct` | Int64 | Player's league rank in three-point field goal percentage for the regular season, where 1 is the highest. |
| `rank_pg_ftm` | Int64 | Player's league rank in free throws made per game for the regular season, where 1 is the most. |
| `rank_pg_fta` | Int64 | Player's league rank in free throws attempted per game for the regular season, where 1 is the most. |
| `rank_ft_pct` | Int64 | Player's league rank in free throw percentage for the regular season, where 1 is the highest. |
| `rank_pg_oreb` | Int64 | Player's league rank in offensive rebounds per game for the regular season, where 1 is the most. |
| `rank_pg_dreb` | Int64 | Player's league rank in defensive rebounds per game for the regular season, where 1 is the most. |
| `rank_pg_reb` | Int64 | Player's league rank in total rebounds per game for the regular season, where 1 is the most. |
| `rank_pg_ast` | Int64 | Player's league rank in assists per game for the regular season, where 1 is the most. |
| `rank_pg_stl` | Int64 | Player's league rank in steals per game for the regular season, where 1 is the most. |
| `rank_pg_blk` | Int64 | Player's league rank in blocks per game for the regular season, where 1 is the most. |
| `rank_pg_tov` | Int64 | Player's league rank in turnovers per game for the regular season. |
| `rank_pg_pts` | Int64 | Player's league rank in points per game for the regular season, where 1 is the most. |
| `rank_pg_eff` | Int64 | Player's league rank in efficiency per game for the regular season, where 1 is the highest. |

**SeasonRankingsPostSeason**

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA Stats id of the player. |
| `season_id` | String | Season as start year and two-digit end year, such as 2024-25. |
| `league_id` | String | League id; 20 is the G League. |
| `team_id` | Int64 | NBA Stats id of the team. |
| `team_abbreviation` | String | Team's three-letter abbreviation, such as OSC. |
| `player_age` | String | NBA or WNBA Stats value for player age in the playerprofilev2 result set. |
| `gp` | String | Games played over the span the row covers, as text; NR where the source gives no count. |
| `gs` | String | Games started over the span the row covers, as text; NR where the source gives no count. |
| `rank_pg_min` | Int64 | Player's rank in minutes per game for that postseason. |
| `rank_pg_fgm` | Int64 | Player's rank in field goals made per game for that postseason. |
| `rank_pg_fga` | Int64 | Player's rank in field goal attempts per game for that postseason. |
| `rank_fg_pct` | Int64 | Player's rank in field goal percentage for that postseason. |
| `rank_pg_fg3_m` | Int64 | Player's rank in three-point field goals made per game for that postseason. |
| `rank_pg_fg3_a` | Int64 | Player's rank in three-point field goal attempts per game for that postseason. |
| `rank_fg3_pct` | Int64 | Player's rank in three-point field goal percentage for that postseason. |
| `rank_pg_ftm` | Int64 | Player's rank in free throws made per game for that postseason. |
| `rank_pg_fta` | Int64 | Player's rank in free throw attempts per game for that postseason. |
| `rank_ft_pct` | Int64 | Player's rank in free throw percentage for that postseason. |
| `rank_pg_oreb` | Int64 | Player's rank in offensive rebounds per game for that postseason. |
| `rank_pg_dreb` | Int64 | Player's rank in defensive rebounds per game for that postseason. |
| `rank_pg_reb` | Int64 | Player's rank in total rebounds per game for that postseason. |
| `rank_pg_ast` | Int64 | Player's rank in assists per game for that postseason. |
| `rank_pg_stl` | Int64 | Player's rank in steals per game for that postseason. |
| `rank_pg_blk` | Int64 | Player's rank in blocks per game for that postseason. |
| `rank_pg_tov` | Int64 | Player's rank in turnovers per game for that postseason. |
| `rank_pg_pts` | Int64 | Player's rank in points per game for that postseason. |
| `rank_pg_eff` | Int64 | Player's rank in efficiency rating per game for that postseason. |

**SeasonHighs**

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA Stats id of the player. |
| `game_date` | String |  |
| `vs_team_id` | Int64 | NBA Stats id of the opposing team in the game where the season high was set. |
| `vs_team_city` | String |  |
| `vs_team_name` | String |  |
| `vs_team_abbreviation` | String |  |
| `stat` | String |  |
| `stat_value` | Int64 | Player's season-high value for the statistic named in `stat`. |
| `stat_order` | Int64 |  |
| `date_est` | String |  |

**CareerHighs**

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA Stats id of the player. |
| `game_date` | String |  |
| `vs_team_id` | Int64 | NBA Stats id of the opposing team in the game where the player set the career high. |
| `vs_team_city` | String |  |
| `vs_team_name` | String |  |
| `vs_team_abbreviation` | String |  |
| `stat` | String |  |
| `stat_value` | Int64 | Player's career-high value for the statistic named in `stat`. |
| `stat_order` | Int64 |  |
| `date_est` | String |  |

**NextGame**

| col_name | type | description |
|---|---|---|
| `game_id` | String | NBA Stats game id: ten digits as text, leading zeros kept; G League ids start with 20. |
| `game_date` | String | Date of the player's next game, as text with an upper-case three-letter month, two-digit day and four-digit year. |
| `game_time` | String | Scheduled start time of the player's next game, as 12-hour clock text with AM or PM and no time zone given. |
| `location` | String | Location of the next game for the player's team, with `H` for home. |
| `player_team_id` | Int64 | Team id of the player's current team in the NextGame set. |
| `player_team_city` | String | City of the player's current team in the NextGame set. |
| `player_team_nickname` | String | Nickname of the player's current team in the NextGame set, without the city. |
| `player_team_abbreviation` | String | Three-letter abbreviation of the player's current team in the NextGame set. |
| `vs_team_id` | Int64 | NBA Stats team id of the opponent in the player's next game. |
| `vs_team_city` | String | City of the opponent in the player's next game. |
| `vs_team_nickname` | String | Nickname of the opponent in the player's next game, without the city. |
| `vs_team_abbreviation` | String | Three-letter abbreviation of the opponent in the player's next game. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nbagl_stats_playerprofilev2-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nbagl_stats_playerprofilev2-example}

```python
nbagl_stats_playerprofilev2(league_id='20')
```

## nbagl_stats_playervsplayer

Player vs player.

**Endpoint URL:** `GET https://stats.nba.com/stats/playervsplayer`

**Valid URL:** [https://stats.nba.com/stats/playervsplayer?DateFrom=&DateTo=&GameSegment=&LastNGames=0&LeagueID=20&Location=&MeasureType=Base&Month=0&OpponentTeamID=0&Outcome=&PaceAdjust=N&PerMode=Totals&Period=0&PlayerID=1642443&PlusMinus=N&Rank=N&Season=2024-25&SeasonSegment=&SeasonType=Regular+Season&VsConference=&VsDivision=&VsPlayerID=1631457](https://stats.nba.com/stats/playervsplayer?DateFrom=&DateTo=&GameSegment=&LastNGames=0&LeagueID=20&Location=&MeasureType=Base&Month=0&OpponentTeamID=0&Outcome=&PaceAdjust=N&PerMode=Totals&Period=0&PlayerID=1642443&PlusMinus=N&Rank=N&Season=2024-25&SeasonSegment=&SeasonType=Regular+Season&VsConference=&VsDivision=&VsPlayerID=1631457)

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
| `PlayerID` | `player_id` |  |  | `Y` |  |
| `PlusMinus` | `plus_minus` |  |  | `Y` |  |
| `Rank` | `rank` |  |  | `Y` |  |
| `Season` | `season` |  |  | `Y` | Season label, e.g. ``2024-25``. Defaults at call time by a calendar cutoff, the month after a season's first games, so it can lag the newest rows by a few weeks. A G League regular season starts in late December and becomes the default in January (``2025-26`` from January 2026); a draft combine (May) in June. With season type ``Playoffs`` (or ``commonplayoffseries``) it rolls over in May, after the late-March playoffs start; the G League has no All-Star rows. A month table cannot follow a lockout or pandemic calendar: pass a season then. Without one stats.nba.com answers an empty HTTP 500 or every season summed. |
| `SeasonSegment` | `season_segment_nullable` |  |  | `Y` |  |
| `SeasonType` | `season_type_playoffs` |  |  | `Y` | Season type, a label: ``Regular Season``, ``Pre Season`` or ``Playoffs`` (each endpoint takes a subset; the G League has no ``All Star`` rows). Not ESPN's numeric code: ``3`` is HTTP 400. A default season follows it: ``Playoffs`` rolls over in May. |
| `VsConference` | `vs_conference_nullable` |  |  | `Y` |  |
| `VsDivision` | `vs_division_nullable` |  |  | `Y` |  |
| `VsPlayerID` | `vs_player_id` |  |  | `Y` |  |

### Returns {#nbagl_stats_playervsplayer-returns}

**`return_parsed=True`** (default) — A dict of DataFrames keyed by result-set name (`Overall`, `OnOffCourt`, `ShotDistanceOverall`, `ShotDistanceOnCourt`, `ShotDistanceOffCourt`, `ShotAreaOverall`, `ShotAreaOnCourt`, `ShotAreaOffCourt`, `PlayerInfo`, `VsPlayerInfo`) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**Overall**

| col_name | type | description |
|---|---|---|
| `group_set` | String | Name of the split group the row belongs to (e.g. Overall, By Opponent, By Month). |
| `group_value` | String | Value of the split the row covers, which in the Overall group is the player's full name. |
| `player_id` | Int64 | NBA Stats id of the player. |
| `player_name` | String | Player's full name. |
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

**OnOffCourt**

| col_name | type | description |
|---|---|---|
| `group_set` | String | Name of the split group the row belongs to (e.g. Overall, By Opponent, By Month). |
| `player_id` | Int64 | NBA Stats id of the player. |
| `player_name` | String | Player's full name. |
| `vs_player_id` | Int64 | Stats API player id of the comparison (vs.) player. |
| `vs_player_name` | String | Name of the comparison (vs.) player. |
| `court_status` | String | Whether the split covers minutes with the vs. player on or off the court. |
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

**ShotDistanceOverall**

| col_name | type | description |
|---|---|---|
| `group_set` | String | Name of the split group the row belongs to (e.g. Overall, By Opponent, By Month). |
| `group_value` | String | Label of the specific split within `group_set` that the row's shooting figures cover. |
| `player_id` | Int64 | NBA Stats id of the player. |
| `player_name` | String | Player's full name. |
| `fgm` | Float64 | Field goals made, in the unit `per_mode_detailed` selects. |
| `fga` | Float64 | Field goals attempted, in the unit `per_mode_detailed` selects. |
| `fg_pct` | Float64 | Share of field goals made, 0 to 1. |

**ShotDistanceOnCourt**

| col_name | type | description |
|---|---|---|
| `group_set` | String | Name of the split group the row belongs to (e.g. Overall, By Opponent, By Month). |
| `player_id` | Int64 | NBA Stats id of the player. |
| `player_name` | String | Player's full name. |
| `vs_player_id` | Int64 | Stats API player id of the comparison (vs.) player. |
| `vs_player_name` | String | Name of the comparison (vs.) player. |
| `court_status` | String | Whether the split covers minutes with the vs. player on or off the court. |
| `group_value` | String | Shot distance range the row covers, as a text label in feet. |
| `fgm` | Float64 | Field goals made, in the unit `per_mode_detailed` selects. |
| `fga` | Float64 | Field goals attempted, in the unit `per_mode_detailed` selects. |
| `fg_pct` | Float64 | Share of field goals made, 0 to 1. |

**ShotDistanceOffCourt**

| col_name | type | description |
|---|---|---|
| `group_set` | String | Name of the split group the row belongs to (e.g. Overall, By Opponent, By Month). |
| `player_id` | Int64 | NBA Stats id of the player. |
| `player_name` | String | Player's full name. |
| `vs_player_id` | Int64 | Stats API player id of the comparison (vs.) player. |
| `vs_player_name` | String | Name of the comparison (vs.) player. |
| `court_status` | String | Whether the split covers minutes with the vs. player on or off the court. |
| `group_value` | String | Shot distance range the row covers, as a text label in feet. |
| `fgm` | Float64 | Field goals made, in the unit `per_mode_detailed` selects. |
| `fga` | Float64 | Field goals attempted, in the unit `per_mode_detailed` selects. |
| `fg_pct` | Float64 | Share of field goals made, 0 to 1. |

**ShotAreaOverall**

| col_name | type | description |
|---|---|---|
| `group_set` | String | Name of the split group the row belongs to (e.g. Overall, By Opponent, By Month). |
| `group_value` | String | Label of the specific group within the `group_set` split that the row's shooting figures cover. |
| `player_id` | Int64 | NBA Stats id of the player. |
| `player_name` | String | Player's full name. |
| `fgm` | Float64 | Field goals made, in the unit `per_mode_detailed` selects. |
| `fga` | Float64 | Field goals attempted, in the unit `per_mode_detailed` selects. |
| `fg_pct` | Float64 | Share of field goals made, 0 to 1. |

**ShotAreaOnCourt**

| col_name | type | description |
|---|---|---|
| `group_set` | String | Name of the split group the row belongs to (e.g. Overall, By Opponent, By Month). |
| `player_id` | Int64 | NBA Stats id of the player. |
| `player_name` | String | Player's full name. |
| `vs_player_id` | Int64 | Stats API player id of the comparison (vs.) player. |
| `vs_player_name` | String | Name of the comparison (vs.) player. |
| `court_status` | String | Whether the split covers minutes with the vs. player on or off the court. |
| `group_value` | String | Shot area the row's field goal figures cover, within the split named in `group_set`. |
| `fgm` | Float64 | Field goals made, in the unit `per_mode_detailed` selects. |
| `fga` | Float64 | Field goals attempted, in the unit `per_mode_detailed` selects. |
| `fg_pct` | Float64 | Share of field goals made, 0 to 1. |

**ShotAreaOffCourt**

| col_name | type | description |
|---|---|---|
| `group_set` | String | Name of the split group the row belongs to (e.g. Overall, By Opponent, By Month). |
| `player_id` | Int64 | NBA Stats id of the player. |
| `player_name` | String | Player's full name. |
| `vs_player_id` | Int64 | Stats API player id of the comparison (vs.) player. |
| `vs_player_name` | String | Name of the comparison (vs.) player. |
| `court_status` | String | Whether the split covers minutes with the vs. player on or off the court. |
| `group_value` | String | Shot area that the row's field goal figures cover, as a text label. |
| `fgm` | Float64 | Field goals made, in the unit `per_mode_detailed` selects. |
| `fga` | Float64 | Field goals attempted, in the unit `per_mode_detailed` selects. |
| `fg_pct` | Float64 | Share of field goals made, 0 to 1. |

**PlayerInfo**

| col_name | type | description |
|---|---|---|
| `person_id` | Int64 | NBA Stats id of the player. |
| `first_name` | String | Player's first name. |
| `last_name` | String | Player's last name. |
| `display_first_last` | String | Player's full name written first name then last name, such as Jahmir Young. |
| `display_last_comma_first` | String | Player's full name written last name, comma, first name, such as Young, Jahmir. |
| `display_fi_last` | String | Player's name written as first initial, period and last name, such as J. Young. |
| `birthdate` | String | Date of birth as an ISO timestamp string (e.g. '1984-12-30T00:00:00'). |
| `school` | String | School the player attended, such as Maryland. |
| `country` | String | Country the player is from, as listed (e.g., "USA"). |
| `last_affiliation` | String | Player's last affiliation before the pros, written as school and country separated by a slash, such as Maryland/USA. |

**VsPlayerInfo**

| col_name | type | description |
|---|---|---|
| `person_id` | Int64 | NBA Stats id of the player. |
| `first_name` | String | Player's first name. |
| `last_name` | String | Player's last name. |
| `display_first_last` | String | Player's full name in first-name last-name order, such as Stephen Curry. |
| `display_last_comma_first` | String | Player's full name with the last name first, separated by a comma, such as Curry, Stephen. |
| `display_fi_last` | String | Player's first initial and last name, such as S. Curry. |
| `birthdate` | String | Date of birth as an ISO timestamp string (e.g. '1984-12-30T00:00:00'). |
| `school` | String | School associated with the player, such as Davidson. |
| `country` | String | Country associated with the player, such as USA. |
| `last_affiliation` | String | Player's school or pre-draft team and country, joined by a slash, such as Davidson/USA. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nbagl_stats_playervsplayer-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nbagl_stats_playervsplayer-example}

```python
nbagl_stats_playervsplayer(league_id='20', season='2024-25')
```

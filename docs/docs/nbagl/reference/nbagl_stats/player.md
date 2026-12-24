---
title: "NBA G League — G League Stats API (stats.nba.com, LeagueID=20) — Player: playercareerstats–playergamelogs"
sidebar_label: "Player: playercareerstats–playergamelogs"
sidebar_position: 8
description: "NBA G League — G League Stats API (stats.nba.com, LeagueID=20) — Player: playercareerstats–playergamelogs — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NBA G League — G League Stats API (stats.nba.com, LeagueID=20) — Player: playercareerstats–playergamelogs

## nbagl_stats_playercareerstats

Player career stats.

**Endpoint URL:** `GET https://stats.nba.com/stats/playercareerstats`

**Valid URL:** [https://stats.nba.com/stats/playercareerstats?LeagueID=20&PerMode=Totals&PlayerID=1642443](https://stats.nba.com/stats/playercareerstats?LeagueID=20&PerMode=Totals&PlayerID=1642443)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `LeagueID` | `league_id` |  |  | `Y` |  |
| `PerMode` | `per_mode36` |  |  | `Y` |  |
| `PlayerID` | `player_id` |  |  | `Y` |  |

### Returns {#nbagl_stats_playercareerstats-returns}

**`return_parsed=True`** (default) — A dict of DataFrames keyed by result-set name (`SeasonTotalsRegularSeason`, `CareerTotalsRegularSeason`, `SeasonTotalsPostSeason`, `CareerTotalsPostSeason`, `SeasonTotalsAllStarSeason`, `CareerTotalsAllStarSeason`, `SeasonTotalsCollegeSeason`, `CareerTotalsCollegeSeason`, `SeasonTotalsShowcaseSeason`, `CareerTotalsShowcaseSeason`, `SeasonRankingsRegularSeason`, `SeasonRankingsPostSeason`, `SeasonHighs`, `CareerHighs`) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**SeasonTotalsRegularSeason**

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA Stats id of the player. |
| `season_id` | String | Season as start year and two-digit end year, such as 2024-25. |
| `league_id` | String | League id; 20 is the G League. |
| `team_id` | Int64 | NBA Stats id of the team. |
| `team_abbreviation` | String | Team's three-letter abbreviation, such as OSC. |
| `player_age` | Float64 | NBA or WNBA Stats value for player age in the playercareerstats result set. |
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
| `team_id` | Int64 | Always 0: a career row is not tied to one team. |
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
| `player_age` | Float64 | NBA or WNBA Stats value for player age in the playercareerstats result set. |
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
| `player_age` | Float64 | NBA or WNBA Stats value for player age in the playercareerstats result set. |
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
| `team_id` | Int64 | Always 0: a career row is not tied to one team. |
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
| `player_age` | String | NBA or WNBA Stats value for player age in the playercareerstats result set. |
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

**SeasonTotalsShowcaseSeason**

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA Stats id of the player. |
| `season_id` | String | Season as start year and two-digit end year, such as 2024-25. |
| `league_id` | String | League id; 20 is the G League. |
| `team_id` | Int64 | NBA Stats id of the team. |
| `team_abbreviation` | String | Team's three-letter abbreviation, such as OSC. |
| `player_age` | Float64 | NBA or WNBA Stats value for player age in the playercareerstats result set. |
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

**CareerTotalsShowcaseSeason**

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA Stats id of the player. |
| `league_id` | String | League id; 20 is the G League. |
| `team_id` | Int64 | Always 0: a career row is not tied to one team. |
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
| `player_age` | String | NBA or WNBA Stats value for player age in the playercareerstats result set. |
| `gp` | String | Games played over the span the row covers, as text; NR where the source gives no count. |
| `gs` | String | Games started over the span the row covers, as text; NR where the source gives no count. |
| `rank_pg_min` | Int64 | Player's G League rank for the regular season in minutes per game, where 1 is the highest average. |
| `rank_pg_fgm` | Int64 | Player's G League rank for the regular season in field goals made per game, where 1 is the highest average. |
| `rank_pg_fga` | Int64 | Player's G League rank for the regular season in field goals attempted per game, where 1 is the highest average. |
| `rank_fg_pct` | Int64 | Player's G League rank for the regular season in field goal percentage, where 1 is the highest percentage. |
| `rank_pg_fg3_m` | Int64 | Player's G League rank for the regular season in three-pointers made per game, where 1 is the highest average. |
| `rank_pg_fg3_a` | Int64 | Player's G League rank for the regular season in three-pointers attempted per game, where 1 is the highest average. |
| `rank_fg3_pct` | Int64 | Player's G League rank for the regular season in three-point percentage, where 1 is the highest percentage. |
| `rank_pg_ftm` | Int64 | Player's G League rank for the regular season in free throws made per game, where 1 is the highest average. |
| `rank_pg_fta` | Int64 | Player's G League rank for the regular season in free throws attempted per game, where 1 is the highest average. |
| `rank_ft_pct` | Int64 | Player's G League rank for the regular season in free throw percentage, where 1 is the highest percentage. |
| `rank_pg_oreb` | Int64 | Player's G League rank for the regular season in offensive rebounds per game, where 1 is the highest average. |
| `rank_pg_dreb` | Int64 | Player's G League rank for the regular season in defensive rebounds per game, where 1 is the highest average. |
| `rank_pg_reb` | Int64 | Player's G League rank for the regular season in total rebounds per game, where 1 is the highest average. |
| `rank_pg_ast` | Int64 | Player's G League rank for the regular season in assists per game, where 1 is the highest average. |
| `rank_pg_stl` | Int64 | Player's G League rank for the regular season in steals per game, where 1 is the highest average. |
| `rank_pg_blk` | Int64 | Player's G League rank for the regular season in blocks per game, where 1 is the highest average. |
| `rank_pg_tov` | Int64 | Player's G League rank for the regular season in turnovers per game. |
| `rank_pg_pts` | Int64 | Player's G League rank for the regular season in points per game, where 1 is the highest average. |
| `rank_pg_eff` | Int64 | Player's G League rank for the regular season in efficiency (EFF) per game, where 1 is the highest average. |

**SeasonRankingsPostSeason**

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA Stats id of the player. |
| `season_id` | String | Season as start year and two-digit end year, such as 2024-25. |
| `league_id` | String | League id; 20 is the G League. |
| `team_id` | Int64 | NBA Stats id of the team. |
| `team_abbreviation` | String | Team's three-letter abbreviation, such as OSC. |
| `player_age` | String | NBA or WNBA Stats value for player age in the playercareerstats result set. |
| `gp` | String | Games played over the span the row covers, as text; NR where the source gives no count. |
| `gs` | String | Games started over the span the row covers, as text; NR where the source gives no count. |
| `rank_pg_min` | Int64 | Player's rank in minutes per game for the season's playoffs. |
| `rank_pg_fgm` | Int64 | Player's rank in field goals made per game for the season's playoffs. |
| `rank_pg_fga` | Int64 | Player's rank in field goal attempts per game for the season's playoffs. |
| `rank_fg_pct` | Int64 | Player's rank in field goal percentage for the season's playoffs. |
| `rank_pg_fg3_m` | Int64 | Player's rank in three-point field goals made per game for the season's playoffs. |
| `rank_pg_fg3_a` | Int64 | Player's rank in three-point field goal attempts per game for the season's playoffs. |
| `rank_fg3_pct` | String | Player's rank in three-point field goal percentage for the season's playoffs. |
| `rank_pg_ftm` | Int64 | Player's rank in free throws made per game for the season's playoffs. |
| `rank_pg_fta` | Int64 | Player's rank in free throw attempts per game for the season's playoffs. |
| `rank_ft_pct` | Int64 | Player's rank in free throw percentage for the season's playoffs. |
| `rank_pg_oreb` | Int64 | Player's rank in offensive rebounds per game for the season's playoffs. |
| `rank_pg_dreb` | Int64 | Player's rank in defensive rebounds per game for the season's playoffs. |
| `rank_pg_reb` | Int64 | Player's rank in total rebounds per game for the season's playoffs. |
| `rank_pg_ast` | Int64 | Player's rank in assists per game for the season's playoffs. |
| `rank_pg_stl` | Int64 | Player's rank in steals per game for the season's playoffs. |
| `rank_pg_blk` | Int64 | Player's rank in blocks per game for the season's playoffs. |
| `rank_pg_tov` | Int64 | Player's rank in turnovers per game for the season's playoffs. |
| `rank_pg_pts` | Int64 | Player's rank in points per game for the season's playoffs. |
| `rank_pg_eff` | Int64 | Player's rank in efficiency per game for the season's playoffs. |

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
| `vs_team_id` | Int64 | NBA Stats id of the opposing team in the game where the career high was set. |
| `vs_team_city` | String |  |
| `vs_team_name` | String |  |
| `vs_team_abbreviation` | String |  |
| `stat` | String |  |
| `stat_value` | Int64 | Player's career-high value for the statistic named in `stat`. |
| `stat_order` | Int64 |  |
| `date_est` | String |  |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nbagl_stats_playercareerstats-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nbagl_stats_playercareerstats-example}

```python
nbagl_stats_playercareerstats(league_id='20')
```

## nbagl_stats_playerestimatedmetrics

Player estimated metrics.

**Endpoint URL:** `GET https://stats.nba.com/stats/playerestimatedmetrics`

**Valid URL:** [https://stats.nba.com/stats/playerestimatedmetrics?LeagueID=20&Season=2024-25&SeasonType=Regular+Season](https://stats.nba.com/stats/playerestimatedmetrics?LeagueID=20&Season=2024-25&SeasonType=Regular+Season)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `LeagueID` | `league_id` |  |  | `Y` |  |
| `Season` | `season` |  |  | `Y` | Season label, e.g. ``2024-25``. Defaults at call time by a calendar cutoff, the month after a season's first games, so it can lag the newest rows by a few weeks. A G League regular season starts in late December and becomes the default in January (``2025-26`` from January 2026); a draft combine (May) in June. With season type ``Playoffs`` (or ``commonplayoffseries``) it rolls over in May, after the late-March playoffs start; the G League has no All-Star rows. A month table cannot follow a lockout or pandemic calendar: pass a season then. Without one stats.nba.com answers an empty HTTP 500 or every season summed. |
| `SeasonType` | `season_type` |  |  | `Y` | Season type, a label: ``Regular Season``, ``Pre Season`` or ``Playoffs`` (each endpoint takes a subset; the G League has no ``All Star`` rows). Not ESPN's numeric code: ``3`` is HTTP 400. A default season follows it: ``Playoffs`` rolls over in May. |

### Returns {#nbagl_stats_playerestimatedmetrics-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA Stats id of the player. |
| `player_name` | String | Player's full name. |
| `gp` | Int64 | Games played over the span the row covers. |
| `w` | Int64 | Games won, out of the games the row covers. |
| `l` | Int64 | Games lost, out of the games the row covers. |
| `w_pct` | Float64 | Share of the row's games won, 0 to 1. |
| `min` | Float64 | Minutes played per game. |
| `e_off_rating` | Float64 | Estimated offensive rating for the requested NBA or WNBA Stats split. |
| `e_def_rating` | Float64 | Estimated defensive rating for the requested NBA or WNBA Stats split. |
| `e_net_rating` | Float64 | Estimated net rating for the requested NBA or WNBA Stats split. |
| `e_ast_ratio` | Float64 | Estimated assist ratio for the requested NBA or WNBA Stats split. |
| `e_oreb_pct` | Float64 | Estimated offensive rebound percentage for the requested NBA or WNBA Stats split. |
| `e_dreb_pct` | Float64 | Estimated defensive rebound percentage for the requested NBA or WNBA Stats split. |
| `e_reb_pct` | Float64 | Estimated rebound percentage for the requested NBA or WNBA Stats split. |
| `e_tov_pct` | Float64 | Estimated turnovers percentage for the requested NBA or WNBA Stats split. |
| `e_usg_pct` | Float64 | Estimated usage percentage for the requested NBA or WNBA Stats split. |
| `e_pace` | Float64 | Estimated pace for the requested NBA or WNBA Stats split. |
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
| `e_tov_pct_rank` | Int64 | Rank for e turnovers percentage within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `e_usg_pct_rank` | Int64 | Rank for e usage percentage within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `e_pace_rank` | Int64 | Rank for e pace within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nbagl_stats_playerestimatedmetrics-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nbagl_stats_playerestimatedmetrics-example}

```python
nbagl_stats_playerestimatedmetrics(league_id='20', season='2024-25')
```

## nbagl_stats_playerfantasyprofile

Player fantasy profile.

**Endpoint URL:** `GET https://stats.nba.com/stats/playerfantasyprofile`

**Valid URL:** [https://stats.nba.com/stats/playerfantasyprofile?LeagueID=20&MeasureType=Base&PaceAdjust=N&PerMode=Totals&PlayerID=1642443&PlusMinus=N&Rank=N&Season=2024-25&SeasonType=Regular+Season](https://stats.nba.com/stats/playerfantasyprofile?LeagueID=20&MeasureType=Base&PaceAdjust=N&PerMode=Totals&PlayerID=1642443&PlusMinus=N&Rank=N&Season=2024-25&SeasonType=Regular+Season)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `LeagueID` | `league_id` |  |  | `Y` |  |
| `MeasureType` | `measure_type` |  |  | `Y` |  |
| `PaceAdjust` | `pace_adjust` |  |  | `Y` |  |
| `PerMode` | `per_mode` |  |  | `Y` |  |
| `PlayerID` | `player_id` |  |  | `Y` |  |
| `PlusMinus` | `plus_minus` |  |  | `Y` |  |
| `Rank` | `rank` |  |  | `Y` |  |
| `Season` | `season` |  |  | `Y` | Season label, e.g. ``2024-25``. Defaults at call time by a calendar cutoff, the month after a season's first games, so it can lag the newest rows by a few weeks. A G League regular season starts in late December and becomes the default in January (``2025-26`` from January 2026); a draft combine (May) in June. With season type ``Playoffs`` (or ``commonplayoffseries``) it rolls over in May, after the late-March playoffs start; the G League has no All-Star rows. A month table cannot follow a lockout or pandemic calendar: pass a season then. Without one stats.nba.com answers an empty HTTP 500 or every season summed. |
| `SeasonType` | `season_type` |  |  | `Y` | Season type, a label: ``Regular Season``, ``Pre Season`` or ``Playoffs`` (each endpoint takes a subset; the G League has no ``All Star`` rows). Not ESPN's numeric code: ``3`` is HTTP 400. A default season follows it: ``Playoffs`` rolls over in May. |

### Returns {#nbagl_stats_playerfantasyprofile-returns}

**`return_parsed=True`** (default) — A dict of DataFrames keyed by result-set name (`Overall`, `Location`, `LastNGames`, `DaysRestModified`, `Opponent`) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**Overall**

| col_name | type | description |
|---|---|---|
| `group_set` | String | Name of the split group the row belongs to (e.g. Overall, By Opponent, By Month). |
| `group_value` | String | Value of the split within the group (e.g. a specific opponent, month, or result). |
| `gp` | Int64 | Games played over the span the row covers. |
| `w` | Int64 | Games won, out of the games the row covers. |
| `l` | Int64 | Games lost, out of the games the row covers. |
| `w_pct` | Float64 | Share of the row's games won, 0 to 1. |
| `min` | Float64 | Minutes played, in the unit `per_mode` selects. |
| `fgm` | Float64 | Field goals made, in the unit `per_mode` selects. |
| `fga` | Float64 | Field goals attempted, in the unit `per_mode` selects. |
| `fg_pct` | Float64 | Share of field goals made, 0 to 1. |
| `fg3_m` | Float64 | Three-point field goals made. |
| `fg3_a` | Float64 | Three-point field goal attempts. |
| `fg3_pct` | Float64 | Share of three-point field goals made, 0 to 1. |
| `ftm` | Float64 | Free throws made, in the unit `per_mode` selects. |
| `fta` | Float64 | Free throws attempted, in the unit `per_mode` selects. |
| `ft_pct` | Float64 | Share of free throws made, 0 to 1. |
| `oreb` | Float64 | Offensive rebounds, in the unit `per_mode` selects. |
| `dreb` | Float64 | Defensive rebounds, in the unit `per_mode` selects. |
| `reb` | Float64 | Total rebounds, in the unit `per_mode` selects. |
| `ast` | Float64 | Assists, in the unit `per_mode` selects. |
| `tov` | Float64 | Turnovers, in the unit `per_mode` selects. |
| `stl` | Float64 | Steals, in the unit `per_mode` selects. |
| `blk` | Float64 | Blocked shots, in the unit `per_mode` selects. |
| `blka` | Float64 | Shot attempts blocked by opponents (blocks against). |
| `pf` | Float64 | Personal fouls committed, in the unit `per_mode` selects. |
| `pfd` | Float64 | Personal fouls drawn. |
| `pts` | Float64 | Points scored, in the unit `per_mode` selects. |
| `plus_minus` | Float64 | Points scored minus points allowed over the minutes the row covers, in the unit `per_mode` selects. |
| `dd2` | Int64 | Double-doubles recorded over the split. |
| `td3` | Int64 | Triple-doubles recorded over the split. |
| `fan_duel_pts` | Float64 | Fantasy points under FanDuel's scoring formula. |
| `nba_fantasy_pts` | Float64 | Fantasy points under the NBA's fantasy scoring formula. |

**Location**

| col_name | type | description |
|---|---|---|
| `group_set` | String | Name of the split group the row belongs to (e.g. Overall, By Opponent, By Month). |
| `group_value` | String | Value of the split within the group (e.g. a specific opponent, month, or result). |
| `gp` | Int64 | Games played over the span the row covers. |
| `w` | Int64 | Games won, out of the games the row covers. |
| `l` | Int64 | Games lost, out of the games the row covers. |
| `w_pct` | Float64 | Share of the row's games won, 0 to 1. |
| `min` | Float64 | Minutes played, in the unit `per_mode` selects. |
| `fgm` | Float64 | Field goals made, in the unit `per_mode` selects. |
| `fga` | Float64 | Field goals attempted, in the unit `per_mode` selects. |
| `fg_pct` | Float64 | Share of field goals made, 0 to 1. |
| `fg3_m` | Float64 | Three-point field goals made. |
| `fg3_a` | Float64 | Three-point field goal attempts. |
| `fg3_pct` | Float64 | Share of three-point field goals made, 0 to 1. |
| `ftm` | Float64 | Free throws made, in the unit `per_mode` selects. |
| `fta` | Float64 | Free throws attempted, in the unit `per_mode` selects. |
| `ft_pct` | Float64 | Share of free throws made, 0 to 1. |
| `oreb` | Float64 | Offensive rebounds, in the unit `per_mode` selects. |
| `dreb` | Float64 | Defensive rebounds, in the unit `per_mode` selects. |
| `reb` | Float64 | Total rebounds, in the unit `per_mode` selects. |
| `ast` | Float64 | Assists, in the unit `per_mode` selects. |
| `tov` | Float64 | Turnovers, in the unit `per_mode` selects. |
| `stl` | Float64 | Steals, in the unit `per_mode` selects. |
| `blk` | Float64 | Blocked shots, in the unit `per_mode` selects. |
| `blka` | Float64 | Shot attempts blocked by opponents (blocks against). |
| `pf` | Float64 | Personal fouls committed, in the unit `per_mode` selects. |
| `pfd` | Float64 | Personal fouls drawn. |
| `pts` | Float64 | Points scored, in the unit `per_mode` selects. |
| `plus_minus` | Float64 | Points scored minus points allowed over the minutes the row covers, in the unit `per_mode` selects. |
| `dd2` | Int64 | Double-doubles recorded over the split. |
| `td3` | Int64 | Triple-doubles recorded over the split. |
| `fan_duel_pts` | Float64 | Fantasy points under FanDuel's scoring formula. |
| `nba_fantasy_pts` | Float64 | Fantasy points under the NBA's fantasy scoring formula. |

**LastNGames**

| col_name | type | description |
|---|---|---|
| `group_set` | String | Name of the split group the row belongs to (e.g. Overall, By Opponent, By Month). |
| `group_value` | String | Value of the split within the group (e.g. a specific opponent, month, or result). |
| `gp` | Int64 | Games played over the span the row covers. |
| `w` | Int64 | Games won, out of the games the row covers. |
| `l` | Int64 | Games lost, out of the games the row covers. |
| `w_pct` | Float64 | Share of the row's games won, 0 to 1. |
| `min` | Float64 | Minutes played, in the unit `per_mode` selects. |
| `fgm` | Float64 | Field goals made, in the unit `per_mode` selects. |
| `fga` | Float64 | Field goals attempted, in the unit `per_mode` selects. |
| `fg_pct` | Float64 | Share of field goals made, 0 to 1. |
| `fg3_m` | Float64 | Three-point field goals made. |
| `fg3_a` | Float64 | Three-point field goal attempts. |
| `fg3_pct` | Float64 | Share of three-point field goals made, 0 to 1. |
| `ftm` | Float64 | Free throws made, in the unit `per_mode` selects. |
| `fta` | Float64 | Free throws attempted, in the unit `per_mode` selects. |
| `ft_pct` | Float64 | Share of free throws made, 0 to 1. |
| `oreb` | Float64 | Offensive rebounds, in the unit `per_mode` selects. |
| `dreb` | Float64 | Defensive rebounds, in the unit `per_mode` selects. |
| `reb` | Float64 | Total rebounds, in the unit `per_mode` selects. |
| `ast` | Float64 | Assists, in the unit `per_mode` selects. |
| `tov` | Float64 | Turnovers, in the unit `per_mode` selects. |
| `stl` | Float64 | Steals, in the unit `per_mode` selects. |
| `blk` | Float64 | Blocked shots, in the unit `per_mode` selects. |
| `blka` | Float64 | Shot attempts blocked by opponents (blocks against). |
| `pf` | Float64 | Personal fouls committed, in the unit `per_mode` selects. |
| `pfd` | Float64 | Personal fouls drawn. |
| `pts` | Float64 | Points scored, in the unit `per_mode` selects. |
| `plus_minus` | Float64 | Points scored minus points allowed over the minutes the row covers, in the unit `per_mode` selects. |
| `dd2` | Int64 | Double-doubles recorded over the split. |
| `td3` | Int64 | Triple-doubles recorded over the split. |
| `fan_duel_pts` | Float64 | Fantasy points under FanDuel's scoring formula. |
| `nba_fantasy_pts` | Float64 | Fantasy points under the NBA's fantasy scoring formula. |

**DaysRestModified**

| col_name | type | description |
|---|---|---|
| `group_set` | String | Name of the split group the row belongs to (e.g. Overall, By Opponent, By Month). |
| `group_value` | String | Value of the split within the group (e.g. a specific opponent, month, or result). |
| `season_year` | String | Season as start year and two-digit end year, such as 2024-25. |
| `gp` | Int64 | Games played over the span the row covers. |
| `w` | Int64 | Games won, out of the games the row covers. |
| `l` | Int64 | Games lost, out of the games the row covers. |
| `w_pct` | Float64 | Share of the row's games won, 0 to 1. |
| `min` | Float64 | Minutes played, in the unit `per_mode` selects. |
| `fgm` | Float64 | Field goals made, in the unit `per_mode` selects. |
| `fga` | Float64 | Field goals attempted, in the unit `per_mode` selects. |
| `fg_pct` | Float64 | Share of field goals made, 0 to 1. |
| `fg3_m` | Float64 | Three-point field goals made. |
| `fg3_a` | Float64 | Three-point field goal attempts. |
| `fg3_pct` | Float64 | Share of three-point field goals made, 0 to 1. |
| `ftm` | Float64 | Free throws made, in the unit `per_mode` selects. |
| `fta` | Float64 | Free throws attempted, in the unit `per_mode` selects. |
| `ft_pct` | Float64 | Share of free throws made, 0 to 1. |
| `oreb` | Float64 | Offensive rebounds, in the unit `per_mode` selects. |
| `dreb` | Float64 | Defensive rebounds, in the unit `per_mode` selects. |
| `reb` | Float64 | Total rebounds, in the unit `per_mode` selects. |
| `ast` | Float64 | Assists, in the unit `per_mode` selects. |
| `tov` | Float64 | Turnovers, in the unit `per_mode` selects. |
| `stl` | Float64 | Steals, in the unit `per_mode` selects. |
| `blk` | Float64 | Blocked shots, in the unit `per_mode` selects. |
| `blka` | Float64 | Shot attempts blocked by opponents (blocks against). |
| `pf` | Float64 | Personal fouls committed, in the unit `per_mode` selects. |
| `pfd` | Float64 | Personal fouls drawn. |
| `pts` | Float64 | Points scored, in the unit `per_mode` selects. |
| `plus_minus` | Float64 | Points scored minus points allowed over the minutes the row covers, in the unit `per_mode` selects. |
| `dd2` | Int64 | Double-doubles recorded over the split. |
| `td3` | Int64 | Triple-doubles recorded over the split. |
| `fan_duel_pts` | Float64 | Fantasy points under FanDuel's scoring formula. |
| `nba_fantasy_pts` | Float64 | Fantasy points under the NBA's fantasy scoring formula. |

**Opponent**

| col_name | type | description |
|---|---|---|
| `group_set` | String | Name of the split group the row belongs to (e.g. Overall, By Opponent, By Month). |
| `group_value` | String | Value of the split within the group (e.g. a specific opponent, month, or result). |
| `gp` | Int64 | Games played over the span the row covers. |
| `w` | Int64 | Games won, out of the games the row covers. |
| `l` | Int64 | Games lost, out of the games the row covers. |
| `w_pct` | Float64 | Share of the row's games won, 0 to 1. |
| `min` | Float64 | Minutes played, in the unit `per_mode` selects. |
| `fgm` | Float64 | Field goals made, in the unit `per_mode` selects. |
| `fga` | Float64 | Field goals attempted, in the unit `per_mode` selects. |
| `fg_pct` | Float64 | Share of field goals made, 0 to 1. |
| `fg3_m` | Float64 | Three-point field goals made. |
| `fg3_a` | Float64 | Three-point field goal attempts. |
| `fg3_pct` | Float64 | Share of three-point field goals made, 0 to 1. |
| `ftm` | Float64 | Free throws made, in the unit `per_mode` selects. |
| `fta` | Float64 | Free throws attempted, in the unit `per_mode` selects. |
| `ft_pct` | Float64 | Share of free throws made, 0 to 1. |
| `oreb` | Float64 | Offensive rebounds, in the unit `per_mode` selects. |
| `dreb` | Float64 | Defensive rebounds, in the unit `per_mode` selects. |
| `reb` | Float64 | Total rebounds, in the unit `per_mode` selects. |
| `ast` | Float64 | Assists, in the unit `per_mode` selects. |
| `tov` | Float64 | Turnovers, in the unit `per_mode` selects. |
| `stl` | Float64 | Steals, in the unit `per_mode` selects. |
| `blk` | Float64 | Blocked shots, in the unit `per_mode` selects. |
| `blka` | Float64 | Shot attempts blocked by opponents (blocks against). |
| `pf` | Float64 | Personal fouls committed, in the unit `per_mode` selects. |
| `pfd` | Float64 | Personal fouls drawn. |
| `pts` | Float64 | Points scored, in the unit `per_mode` selects. |
| `plus_minus` | Float64 | Points scored minus points allowed over the minutes the row covers, in the unit `per_mode` selects. |
| `dd2` | Int64 | Double-doubles recorded over the split. |
| `td3` | Int64 | Triple-doubles recorded over the split. |
| `fan_duel_pts` | Float64 | Fantasy points under FanDuel's scoring formula. |
| `nba_fantasy_pts` | Float64 | Fantasy points under the NBA's fantasy scoring formula. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nbagl_stats_playerfantasyprofile-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nbagl_stats_playerfantasyprofile-example}

```python
nbagl_stats_playerfantasyprofile(league_id='20', season='2024-25')
```

## nbagl_stats_playerfantasyprofilebargraph

Player fantasy profile bar graph.

**Endpoint URL:** `GET https://stats.nba.com/stats/playerfantasyprofilebargraph`

**Valid URL:** [https://stats.nba.com/stats/playerfantasyprofilebargraph?LeagueID=20&PlayerID=1642443&Season=2024-25&SeasonType=Regular+Season](https://stats.nba.com/stats/playerfantasyprofilebargraph?LeagueID=20&PlayerID=1642443&Season=2024-25&SeasonType=Regular+Season)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `LeagueID` | `league_id` |  |  | `Y` |  |
| `PlayerID` | `player_id` |  |  | `Y` |  |
| `Season` | `season` |  |  | `Y` | Season label, e.g. ``2024-25``. Defaults at call time by a calendar cutoff, the month after a season's first games, so it can lag the newest rows by a few weeks. A G League regular season starts in late December and becomes the default in January (``2025-26`` from January 2026); a draft combine (May) in June. With season type ``Playoffs`` (or ``commonplayoffseries``) it rolls over in May, after the late-March playoffs start; the G League has no All-Star rows. A month table cannot follow a lockout or pandemic calendar: pass a season then. Without one stats.nba.com answers an empty HTTP 500 or every season summed. |
| `SeasonType` | `season_type_all_star_nullable` |  |  | `Y` | Season type, a label: ``Regular Season``, ``Pre Season`` or ``Playoffs`` (each endpoint takes a subset; the G League has no ``All Star`` rows). Not ESPN's numeric code: ``3`` is HTTP 400. A default season follows it: ``Playoffs`` rolls over in May. |

### Returns {#nbagl_stats_playerfantasyprofilebargraph-returns}

**`return_parsed=True`** (default) — A dict of DataFrames keyed by result-set name (`SeasonAvg`, `LastFiveGamesAvg`) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**SeasonAvg**

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA Stats id of the player. |
| `player_name` | String | Player's full name. |
| `team_id` | Int64 | NBA Stats id of the team. |
| `team_abbreviation` | String | Team's three-letter abbreviation, such as OSC. |
| `fan_duel_pts` | Float64 | Scoring or score-margin metric for fan duel points in the requested NBA or WNBA Stats split. |
| `nba_fantasy_pts` | Float64 | Nba fantasy points for the requested NBA or WNBA Stats split. |
| `pts` | Float64 | Points scored per game. |
| `reb` | Float64 | Total rebounds per game. |
| `ast` | Float64 | Assists per game. |
| `fg3_m` | Float64 | Three-point field goals made. |
| `ft_pct` | Float64 | Share of free throws made, 0 to 1. |
| `stl` | Float64 | Steals per game. |
| `blk` | Float64 | Blocked shots per game. |
| `tov` | Float64 | Turnovers per game. |
| `fg_pct` | Float64 | Share of field goals made, 0 to 1. |

**LastFiveGamesAvg**

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA Stats id of the player. |
| `player_name` | String | Player's full name. |
| `team_id` | Int64 | NBA Stats id of the team. |
| `team_abbreviation` | String | Team's three-letter abbreviation, such as OSC. |
| `fan_duel_pts` | Float64 | Scoring or score-margin metric for fan duel points in the requested NBA or WNBA Stats split. |
| `nba_fantasy_pts` | Float64 | Nba fantasy points for the requested NBA or WNBA Stats split. |
| `pts` | Float64 | Points scored per game. |
| `reb` | Float64 | Total rebounds per game. |
| `ast` | Float64 | Assists per game. |
| `fg3_m` | Float64 | Three-point field goals made. |
| `ft_pct` | Float64 | Share of free throws made, 0 to 1. |
| `stl` | Float64 | Steals per game. |
| `blk` | Float64 | Blocked shots per game. |
| `tov` | Float64 | Turnovers per game. |
| `fg_pct` | Float64 | Share of field goals made, 0 to 1. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nbagl_stats_playerfantasyprofilebargraph-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nbagl_stats_playerfantasyprofilebargraph-example}

```python
nbagl_stats_playerfantasyprofilebargraph(league_id='20', season='2024-25')
```

## nbagl_stats_playergamelog

Player game log.

**Endpoint URL:** `GET https://stats.nba.com/stats/playergamelog`

**Valid URL:** [https://stats.nba.com/stats/playergamelog?DateFrom=&DateTo=&LeagueID=20&PlayerID=1642443&Season=2024-25&SeasonType=Regular+Season](https://stats.nba.com/stats/playergamelog?DateFrom=&DateTo=&LeagueID=20&PlayerID=1642443&Season=2024-25&SeasonType=Regular+Season)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `DateFrom` | `date_from_nullable` |  |  | `Y` |  |
| `DateTo` | `date_to_nullable` |  |  | `Y` |  |
| `LeagueID` | `league_id` |  |  | `Y` |  |
| `PlayerID` | `player_id` |  |  | `Y` |  |
| `Season` | `season` |  |  | `Y` | Season label, e.g. ``2024-25``. Defaults at call time by a calendar cutoff, the month after a season's first games, so it can lag the newest rows by a few weeks. A G League regular season starts in late December and becomes the default in January (``2025-26`` from January 2026); a draft combine (May) in June. With season type ``Playoffs`` (or ``commonplayoffseries``) it rolls over in May, after the late-March playoffs start; the G League has no All-Star rows. A month table cannot follow a lockout or pandemic calendar: pass a season then. Without one stats.nba.com answers an empty HTTP 500 or every season summed. |
| `SeasonType` | `season_type_all_star` |  |  | `Y` | Season type, a label: ``Regular Season``, ``Pre Season`` or ``Playoffs`` (each endpoint takes a subset; the G League has no ``All Star`` rows). Not ESPN's numeric code: ``3`` is HTTP 400. A default season follows it: ``Playoffs`` rolls over in May. |

### Returns {#nbagl_stats_playergamelog-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season_id` | String | Season id: one digit for the season type, then the start year; 22024 is the 2024-25 regular season. |
| `player_id` | Int64 | NBA Stats id of the player. |
| `game_id` | String | NBA Stats game id: ten digits as text, leading zeros kept; G League ids start with 20. |
| `game_date` | String | Date the game was played, as text with an abbreviated month, day and year, such as Mar 29, 2025. |
| `matchup` | String | Team abbreviations for the game, the player's team first, with @ for a road game and vs. for a home game, such as WCB @ MCC. |
| `wl` | String | Result of the game for the player's team: W for a win, L for a loss. |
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
| `plus_minus` | Int64 | Points scored minus points allowed over the minutes the row covers. |
| `video_available` | Int64 |  |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nbagl_stats_playergamelog-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nbagl_stats_playergamelog-example}

```python
nbagl_stats_playergamelog(league_id='20', season='2024-25')
```

## nbagl_stats_playergamelogs

Player game logs.

**Endpoint URL:** `GET https://stats.nba.com/stats/playergamelogs`

**Valid URL:** [https://stats.nba.com/stats/playergamelogs?DateFrom=&DateTo=&GameSegment=&LastNGames=0&LeagueID=20&Location=&MeasureType=Base&Month=0&Outcome=&PORound=&PerMode=Totals&Period=0&PlayerID=&Season=2024-25&SeasonSegment=&SeasonType=Regular+Season&TeamID=0&VsConference=&VsDivision=](https://stats.nba.com/stats/playergamelogs?DateFrom=&DateTo=&GameSegment=&LastNGames=0&LeagueID=20&Location=&MeasureType=Base&Month=0&Outcome=&PORound=&PerMode=Totals&Period=0&PlayerID=&Season=2024-25&SeasonSegment=&SeasonType=Regular+Season&TeamID=0&VsConference=&VsDivision=)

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
| `OpponentTeamID` | `oppteamid` |  |  | `Y` |  |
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

### Returns {#nbagl_stats_playergamelogs-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season_year` | String | Season as start year and two-digit end year, such as 2024-25. |
| `player_id` | Int64 | NBA Stats id of the player. |
| `player_name` | String | Player's full name. |
| `nickname` | String | First name the player goes by, such as AJ. |
| `team_id` | Int64 | NBA Stats id of the team. |
| `team_abbreviation` | String | Team's three-letter abbreviation, such as OSC. |
| `team_name` | String | Team's full name, city included, such as College Park Skyhawks. |
| `game_id` | String | NBA Stats game id: ten digits as text, leading zeros kept; G League ids start with 20. |
| `game_date` | String | Date of the game as ISO 8601 text with the time part at midnight, such as 2025-03-29T00:00:00. |
| `matchup` | String | Matchup text with the player's team abbreviation first, then `vs.` for a home game or `@` for an away game, then the opponent, such as WCB @ MCC. |
| `wl` | String | Result of the game for the player's team: W for a win, L for a loss. |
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
| `nba_fantasy_pts` | Float64 | Nba fantasy points for the requested NBA or WNBA Stats split. |
| `dd2` | Int64 | Double-doubles for the requested NBA or WNBA Stats split. |
| `td3` | Int64 | Triple-doubles for the requested NBA or WNBA Stats split. |
| `wnba_fantasy_pts` | Float64 | Wnba fantasy points for the requested NBA or WNBA Stats split. |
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
| `nba_fantasy_pts_rank` | Int64 | Rank for NBA fantasy points within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `dd2_rank` | Int64 | Rank for double-doubles within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `td3_rank` | Int64 | Rank for triple-doubles within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `wnba_fantasy_pts_rank` | Int64 | Rank for WNBA fantasy points within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `available_flag` | Int64 | Flag indicating whether the requested NBA or WNBA Stats video or data asset is available. |
| `min_sec` | String | Minutes and seconds played, formatted as a game-clock duration string. |
| `team_count` | Int64 | NBA or WNBA Stats value for team count in the playergamelogs result set. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nbagl_stats_playergamelogs-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nbagl_stats_playergamelogs-example}

```python
nbagl_stats_playergamelogs(league_id='20', season_nullable='2024-25')
```

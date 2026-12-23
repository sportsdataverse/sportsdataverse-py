---
title: "NBA G League — G League Stats API (stats.nba.com, LeagueID=20) — Player: playerprofilev2–playervsplayer"
sidebar_label: "Player: playerprofilev2–playervsplayer"
sidebar_position: 9
description: "NBA G League — G League Stats API (stats.nba.com, LeagueID=20) — Player: playerprofilev2–playervsplayer — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NBA G League — G League Stats API (stats.nba.com, LeagueID=20) — Player: playerprofilev2–playervsplayer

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
| `rank_pg_min` | Int64 |  |
| `rank_pg_fgm` | Int64 |  |
| `rank_pg_fga` | Int64 |  |
| `rank_fg_pct` | Int64 |  |
| `rank_pg_fg3_m` | Int64 |  |
| `rank_pg_fg3_a` | Int64 |  |
| `rank_fg3_pct` | Int64 |  |
| `rank_pg_ftm` | Int64 |  |
| `rank_pg_fta` | Int64 |  |
| `rank_ft_pct` | Int64 |  |
| `rank_pg_oreb` | Int64 |  |
| `rank_pg_dreb` | Int64 |  |
| `rank_pg_reb` | Int64 |  |
| `rank_pg_ast` | Int64 |  |
| `rank_pg_stl` | Int64 |  |
| `rank_pg_blk` | Int64 |  |
| `rank_pg_tov` | Int64 |  |
| `rank_pg_pts` | Int64 |  |
| `rank_pg_eff` | Int64 |  |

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
| `rank_pg_min` | Int64 |  |
| `rank_pg_fgm` | Int64 |  |
| `rank_pg_fga` | Int64 |  |
| `rank_fg_pct` | Int64 |  |
| `rank_pg_fg3_m` | Int64 |  |
| `rank_pg_fg3_a` | Int64 |  |
| `rank_fg3_pct` | Int64 |  |
| `rank_pg_ftm` | Int64 |  |
| `rank_pg_fta` | Int64 |  |
| `rank_ft_pct` | Int64 |  |
| `rank_pg_oreb` | Int64 |  |
| `rank_pg_dreb` | Int64 |  |
| `rank_pg_reb` | Int64 |  |
| `rank_pg_ast` | Int64 |  |
| `rank_pg_stl` | Int64 |  |
| `rank_pg_blk` | Int64 |  |
| `rank_pg_tov` | Int64 |  |
| `rank_pg_pts` | Int64 |  |
| `rank_pg_eff` | Int64 |  |

**SeasonHighs**

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA Stats id of the player. |
| `game_date` | String |  |
| `vs_team_id` | Int64 |  |
| `vs_team_city` | String |  |
| `vs_team_name` | String |  |
| `vs_team_abbreviation` | String |  |
| `stat` | String |  |
| `stat_value` | Int64 |  |
| `stat_order` | Int64 |  |
| `date_est` | String |  |

**CareerHighs**

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | NBA Stats id of the player. |
| `game_date` | String |  |
| `vs_team_id` | Int64 |  |
| `vs_team_city` | String |  |
| `vs_team_name` | String |  |
| `vs_team_abbreviation` | String |  |
| `stat` | String |  |
| `stat_value` | Int64 |  |
| `stat_order` | Int64 |  |
| `date_est` | String |  |

**NextGame**

| col_name | type | description |
|---|---|---|
| `game_id` | String | NBA Stats game id: ten digits as text, leading zeros kept; G League ids start with 20. |
| `game_date` | String |  |
| `game_time` | String |  |
| `location` | String |  |
| `player_team_id` | Int64 | Team id of the player's current team in the NextGame set. |
| `player_team_city` | String |  |
| `player_team_nickname` | String |  |
| `player_team_abbreviation` | String |  |
| `vs_team_id` | Int64 |  |
| `vs_team_city` | String |  |
| `vs_team_nickname` | String |  |
| `vs_team_abbreviation` | String |  |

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
| `group_value` | String |  |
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
| `group_value` | String |  |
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
| `group_value` | String |  |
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
| `group_value` | String |  |
| `fgm` | Float64 | Field goals made, in the unit `per_mode_detailed` selects. |
| `fga` | Float64 | Field goals attempted, in the unit `per_mode_detailed` selects. |
| `fg_pct` | Float64 | Share of field goals made, 0 to 1. |

**ShotAreaOverall**

| col_name | type | description |
|---|---|---|
| `group_set` | String | Name of the split group the row belongs to (e.g. Overall, By Opponent, By Month). |
| `group_value` | String |  |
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
| `group_value` | String |  |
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
| `group_value` | String |  |
| `fgm` | Float64 | Field goals made, in the unit `per_mode_detailed` selects. |
| `fga` | Float64 | Field goals attempted, in the unit `per_mode_detailed` selects. |
| `fg_pct` | Float64 | Share of field goals made, 0 to 1. |

**PlayerInfo**

| col_name | type | description |
|---|---|---|
| `person_id` | Int64 | NBA Stats id of the player. |
| `first_name` | String | Player's first name. |
| `last_name` | String | Player's last name. |
| `display_first_last` | String |  |
| `display_last_comma_first` | String |  |
| `display_fi_last` | String |  |
| `birthdate` | String | Date of birth as an ISO timestamp string (e.g. '1984-12-30T00:00:00'). |
| `school` | String |  |
| `country` | String |  |
| `last_affiliation` | String |  |

**VsPlayerInfo**

| col_name | type | description |
|---|---|---|
| `person_id` | Int64 | NBA Stats id of the player. |
| `first_name` | String | Player's first name. |
| `last_name` | String | Player's last name. |
| `display_first_last` | String |  |
| `display_last_comma_first` | String |  |
| `display_fi_last` | String |  |
| `birthdate` | String | Date of birth as an ISO timestamp string (e.g. '1984-12-30T00:00:00'). |
| `school` | String |  |
| `country` | String |  |
| `last_affiliation` | String |  |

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

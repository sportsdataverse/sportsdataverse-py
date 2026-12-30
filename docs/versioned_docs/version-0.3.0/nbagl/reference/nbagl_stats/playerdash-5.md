---
title: "NBA G League — G League Stats API (stats.nba.com, LeagueID=20) — Player dashboards: playerdashboardbyopponent–playerdashboardbyshootingsplits"
sidebar_label: "Player dashboards: playerdashboardbyopponent–playerdashboardbyshootingsplits"
sidebar_position: 14
description: "NBA G League — G League Stats API (stats.nba.com, LeagueID=20) — Player dashboards: playerdashboardbyopponent–playerdashboardbyshootingsplits — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NBA G League — G League Stats API (stats.nba.com, LeagueID=20) — Player dashboards: playerdashboardbyopponent–playerdashboardbyshootingsplits

## nbagl_stats_playerdashboardbyopponent

Player dashboard by opponent.

**Endpoint URL:** `GET https://stats.nba.com/stats/playerdashboardbyopponent`

**Valid URL:** [https://stats.nba.com/stats/playerdashboardbyopponent?DateFrom=&DateTo=&GameSegment=&LastNGames=0&LeagueID=20&Location=&MeasureType=Base&Month=0&OpponentTeamID=0&Outcome=&PORound=&PaceAdjust=N&PerMode=Totals&Period=0&PlayerID=1642443&PlusMinus=N&Rank=N&Season=2024-25&SeasonSegment=&SeasonType=Regular+Season&ShotClockRange=&VsConference=&VsDivision=](https://stats.nba.com/stats/playerdashboardbyopponent?DateFrom=&DateTo=&GameSegment=&LastNGames=0&LeagueID=20&Location=&MeasureType=Base&Month=0&OpponentTeamID=0&Outcome=&PORound=&PaceAdjust=N&PerMode=Totals&Period=0&PlayerID=1642443&PlusMinus=N&Rank=N&Season=2024-25&SeasonSegment=&SeasonType=Regular+Season&ShotClockRange=&VsConference=&VsDivision=)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `DateFrom` | `date_from` |  |  | `Y` |  |
| `DateTo` | `date_to` |  |  | `Y` |  |
| `GameSegment` | `game_segment` |  |  | `Y` |  |
| `LastNGames` | `last_n_games` |  |  | `Y` |  |
| `LeagueID` | `league_id` |  |  | `Y` |  |
| `Location` | `location` |  |  | `Y` |  |
| `MeasureType` | `measure_type` |  |  | `Y` |  |
| `Month` | `month` |  |  | `Y` |  |
| `OpponentTeamID` | `opponent_team_id` |  |  | `Y` |  |
| `Outcome` | `outcome` |  |  | `Y` |  |
| `PORound` | `po_round` |  |  | `Y` |  |
| `PaceAdjust` | `pace_adjust` |  |  | `Y` |  |
| `PerMode` | `per_mode` |  |  | `Y` |  |
| `Period` | `period` |  |  | `Y` |  |
| `PlayerID` | `player_id` |  |  | `Y` |  |
| `PlusMinus` | `plus_minus` |  |  | `Y` |  |
| `Rank` | `rank` |  |  | `Y` |  |
| `Season` | `season` |  |  | `Y` | Season label, e.g. ``2024-25``. Defaults at call time by a calendar cutoff, the month after a season's first games, so it can lag the newest rows by a few weeks. A G League regular season starts in late December and becomes the default in January (``2025-26`` from January 2026); a draft combine (May) in June. With season type ``Playoffs`` (or ``commonplayoffseries``) it rolls over in May, after the late-March playoffs start; the G League has no All-Star rows. A month table cannot follow a lockout or pandemic calendar: pass a season then. Without one stats.nba.com answers an empty HTTP 500 or every season summed. |
| `SeasonSegment` | `season_segment` |  |  | `Y` |  |
| `SeasonType` | `season_type` |  |  | `Y` | Season type, a label: ``Regular Season``, ``Pre Season`` or ``Playoffs`` (each endpoint takes a subset; the G League has no ``All Star`` rows). Not ESPN's numeric code: ``3`` is HTTP 400. A default season follows it: ``Playoffs`` rolls over in May. |
| `ShotClockRange` | `shot_clock_range` |  |  | `Y` |  |
| `VsConference` | `vs_conference` |  |  | `Y` |  |
| `VsDivision` | `vs_division` |  |  | `Y` |  |

### Returns {#nbagl_stats_playerdashboardbyopponent-returns}

**`return_parsed=True`** (default) — A dict of DataFrames keyed by result-set name (`OverallPlayerDashboard`, `ConferencePlayerDashboard`, `DivisionPlayerDashboard`, `OpponentPlayerDashboard`) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**OverallPlayerDashboard**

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

**ConferencePlayerDashboard**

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

**DivisionPlayerDashboard**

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

**OpponentPlayerDashboard**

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

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nbagl_stats_playerdashboardbyopponent-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nbagl_stats_playerdashboardbyopponent-example}

```python
nbagl_stats_playerdashboardbyopponent(league_id='20', season='2024-25')
```

## nbagl_stats_playerdashboardbyshootingsplits

Player dashboard by shooting splits.

**Endpoint URL:** `GET https://stats.nba.com/stats/playerdashboardbyshootingsplits`

**Valid URL:** [https://stats.nba.com/stats/playerdashboardbyshootingsplits?DateFrom=&DateTo=&GameSegment=&LastNGames=0&LeagueID=20&Location=&MeasureType=Base&Month=0&OpponentTeamID=0&Outcome=&PORound=&PaceAdjust=N&PerMode=Totals&Period=0&PlayerID=1642443&PlusMinus=N&Rank=N&Season=2024-25&SeasonSegment=&SeasonType=Regular+Season&ShotClockRange=&VsConference=&VsDivision=](https://stats.nba.com/stats/playerdashboardbyshootingsplits?DateFrom=&DateTo=&GameSegment=&LastNGames=0&LeagueID=20&Location=&MeasureType=Base&Month=0&OpponentTeamID=0&Outcome=&PORound=&PaceAdjust=N&PerMode=Totals&Period=0&PlayerID=1642443&PlusMinus=N&Rank=N&Season=2024-25&SeasonSegment=&SeasonType=Regular+Season&ShotClockRange=&VsConference=&VsDivision=)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `DateFrom` | `date_from_nullable` |  |  | `Y` |  |
| `DateTo` | `date_to_nullable` |  |  | `Y` |  |
| `GameSegment` | `game_segment_nullable` |  |  | `Y` |  |
| `LastNGames` | `last_n_games` |  |  | `Y` |  |
| `LeagueID` | `league_id` |  |  | `Y` |  |
| `Location` | `location_nullable` |  |  | `Y` |  |
| `MeasureType` | `measure_type_detailed` |  |  | `Y` |  |
| `Month` | `month` |  |  | `Y` |  |
| `OpponentTeamID` | `opponent_team_id` |  |  | `Y` |  |
| `Outcome` | `outcome_nullable` |  |  | `Y` |  |
| `PORound` | `po_round_nullable` |  |  | `Y` |  |
| `PaceAdjust` | `pace_adjust` |  |  | `Y` |  |
| `PerMode` | `per_mode_detailed` |  |  | `Y` |  |
| `Period` | `period` |  |  | `Y` |  |
| `PlayerID` | `player_id` |  |  | `Y` |  |
| `PlusMinus` | `plus_minus` |  |  | `Y` |  |
| `Rank` | `rank` |  |  | `Y` |  |
| `Season` | `season` |  |  | `Y` | Season label, e.g. ``2024-25``. Defaults at call time by a calendar cutoff, the month after a season's first games, so it can lag the newest rows by a few weeks. A G League regular season starts in late December and becomes the default in January (``2025-26`` from January 2026); a draft combine (May) in June. With season type ``Playoffs`` (or ``commonplayoffseries``) it rolls over in May, after the late-March playoffs start; the G League has no All-Star rows. A month table cannot follow a lockout or pandemic calendar: pass a season then. Without one stats.nba.com answers an empty HTTP 500 or every season summed. |
| `SeasonSegment` | `season_segment_nullable` |  |  | `Y` |  |
| `SeasonType` | `season_type_playoffs` |  |  | `Y` | Season type, a label: ``Regular Season``, ``Pre Season`` or ``Playoffs`` (each endpoint takes a subset; the G League has no ``All Star`` rows). Not ESPN's numeric code: ``3`` is HTTP 400. A default season follows it: ``Playoffs`` rolls over in May. |
| `ShotClockRange` | `shot_clock_range_nullable` |  |  | `Y` |  |
| `VsConference` | `vs_conference_nullable` |  |  | `Y` |  |
| `VsDivision` | `vs_division_nullable` |  |  | `Y` |  |

### Returns {#nbagl_stats_playerdashboardbyshootingsplits-returns}

**`return_parsed=True`** (default) — A dict of DataFrames keyed by result-set name (`OverallPlayerDashboard`, `Shot5FTPlayerDashboard`, `Shot8FTPlayerDashboard`, `ShotAreaPlayerDashboard`, `AssitedShotPlayerDashboard`, `ShotTypeSummaryPlayerDashboard`, `ShotTypePlayerDashboard`, `AssistedBy`) (one table per documented key below); pass `return_as_pandas=True` for a dict of `pandas.DataFrame`s (same keys).

**OverallPlayerDashboard**

| col_name | type | description |
|---|---|---|
| `group_set` | String | Name of the grouping family used for this dashboard or split row. |
| `group_value` | String | Label of the split bucket this row covers within its grouping family, such as a shot-distance band (e.g., "Less Than 5 ft.") or the season on the overall row (e.g., "2024-25", or a single year such as "2023" for the WNBA). |
| `fgm` | Int64 | Field goals made, in the unit `per_mode_detailed` selects. |
| `fga` | Int64 | Field goals attempted, in the unit `per_mode_detailed` selects. |
| `fg_pct` | Float64 | Share of field goals made, 0 to 1. |
| `fg3_m` | Int64 | Three-point field goals made. |
| `fg3_a` | Int64 | Three-point field goal attempts. |
| `fg3_pct` | Float64 | Share of three-point field goals made, 0 to 1. |
| `efg_pct` | Float64 | Percentage or rate for efg percentage in the requested NBA or WNBA Stats split. |
| `blka` | Int64 | Blocked field-goal attempts against for the requested NBA or WNBA Stats split. |
| `pct_ast_2_pm` | Float64 | Percentage share of assists 2pm for the requested NBA or WNBA Stats split. |
| `pct_uast_2_pm` | Float64 | Percentage share of uast 2pm for the requested NBA or WNBA Stats split. |
| `pct_ast_3_pm` | Float64 | Percentage share of assists 3pm for the requested NBA or WNBA Stats split. |
| `pct_uast_3_pm` | Float64 | Percentage share of uast 3pm for the requested NBA or WNBA Stats split. |
| `pct_ast_fgm` | Float64 | Percentage share of assists fgm for the requested NBA or WNBA Stats split. |
| `pct_uast_fgm` | Float64 | Percentage share of uast fgm for the requested NBA or WNBA Stats split. |
| `fgm_rank` | Int64 | Rank for field goals made within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `fga_rank` | Int64 | Rank for field goals attempted within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `fg_pct_rank` | Int64 | Rank for field-goal percentage within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `fg3_m_rank` | Int64 | Rank for three-point field goals made within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `fg3_a_rank` | Int64 | Rank for three-point field goals attempted within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `fg3_pct_rank` | Int64 | Rank for three-point field-goal percentage within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `efg_pct_rank` | Int64 | Rank for effective field-goal percentage within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `blka_rank` | Int64 | Rank for blocked field-goal attempts against within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `pct_ast_2_pm_rank` | Int64 | Rank for percentage assists 2pm within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `pct_uast_2_pm_rank` | Int64 | Rank for percentage uast 2pm within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `pct_ast_3_pm_rank` | Int64 | Rank for percentage assists 3pm within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `pct_uast_3_pm_rank` | Int64 | Rank for percentage uast 3pm within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `pct_ast_fgm_rank` | Int64 | Rank for percentage assists fgm within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `pct_uast_fgm_rank` | Int64 | Rank for percentage uast fgm within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |

**Shot5FTPlayerDashboard**

| col_name | type | description |
|---|---|---|
| `group_set` | String | Name of the grouping family used for this dashboard or split row. |
| `group_value` | String | Label of the split bucket this row covers within its grouping family, such as a shot-distance band (e.g., "Less Than 5 ft.") or the season on the overall row (e.g., "2024-25", or a single year such as "2023" for the WNBA). |
| `fgm` | Int64 | Field goals made, in the unit `per_mode_detailed` selects. |
| `fga` | Int64 | Field goals attempted, in the unit `per_mode_detailed` selects. |
| `fg_pct` | Float64 | Share of field goals made, 0 to 1. |
| `fg3_m` | Int64 | Three-point field goals made. |
| `fg3_a` | Int64 | Three-point field goal attempts. |
| `fg3_pct` | Float64 | Share of three-point field goals made, 0 to 1. |
| `efg_pct` | Float64 | Percentage or rate for efg percentage in the requested NBA or WNBA Stats split. |
| `blka` | Int64 | Blocked field-goal attempts against for the requested NBA or WNBA Stats split. |
| `pct_ast_2_pm` | Float64 | Percentage share of assists 2pm for the requested NBA or WNBA Stats split. |
| `pct_uast_2_pm` | Float64 | Percentage share of uast 2pm for the requested NBA or WNBA Stats split. |
| `pct_ast_3_pm` | Float64 | Percentage share of assists 3pm for the requested NBA or WNBA Stats split. |
| `pct_uast_3_pm` | Float64 | Percentage share of uast 3pm for the requested NBA or WNBA Stats split. |
| `pct_ast_fgm` | Float64 | Percentage share of assists fgm for the requested NBA or WNBA Stats split. |
| `pct_uast_fgm` | Float64 | Percentage share of uast fgm for the requested NBA or WNBA Stats split. |
| `fgm_rank` | Int64 | Rank for field goals made within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `fga_rank` | Int64 | Rank for field goals attempted within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `fg_pct_rank` | Int64 | Rank for field-goal percentage within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `fg3_m_rank` | Int64 | Rank for three-point field goals made within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `fg3_a_rank` | Int64 | Rank for three-point field goals attempted within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `fg3_pct_rank` | Int64 | Rank for three-point field-goal percentage within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `efg_pct_rank` | Int64 | Rank for effective field-goal percentage within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `blka_rank` | Int64 | Rank for blocked field-goal attempts against within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `pct_ast_2_pm_rank` | Int64 | Rank for percentage assists 2pm within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `pct_uast_2_pm_rank` | Int64 | Rank for percentage uast 2pm within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `pct_ast_3_pm_rank` | Int64 | Rank for percentage assists 3pm within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `pct_uast_3_pm_rank` | Int64 | Rank for percentage uast 3pm within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `pct_ast_fgm_rank` | Int64 | Rank for percentage assists fgm within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `pct_uast_fgm_rank` | Int64 | Rank for percentage uast fgm within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |

**Shot8FTPlayerDashboard**

| col_name | type | description |
|---|---|---|
| `group_set` | String | Name of the grouping family used for this dashboard or split row. |
| `group_value` | String | Label of the split bucket this row covers within its grouping family, such as a shot-distance band (e.g., "Less Than 5 ft.") or the season on the overall row (e.g., "2024-25", or a single year such as "2023" for the WNBA). |
| `fgm` | Int64 | Field goals made, in the unit `per_mode_detailed` selects. |
| `fga` | Int64 | Field goals attempted, in the unit `per_mode_detailed` selects. |
| `fg_pct` | Float64 | Share of field goals made, 0 to 1. |
| `fg3_m` | Int64 | Three-point field goals made. |
| `fg3_a` | Int64 | Three-point field goal attempts. |
| `fg3_pct` | Float64 | Share of three-point field goals made, 0 to 1. |
| `efg_pct` | Float64 | Percentage or rate for efg percentage in the requested NBA or WNBA Stats split. |
| `blka` | Int64 | Blocked field-goal attempts against for the requested NBA or WNBA Stats split. |
| `pct_ast_2_pm` | Float64 | Percentage share of assists 2pm for the requested NBA or WNBA Stats split. |
| `pct_uast_2_pm` | Float64 | Percentage share of uast 2pm for the requested NBA or WNBA Stats split. |
| `pct_ast_3_pm` | Float64 | Percentage share of assists 3pm for the requested NBA or WNBA Stats split. |
| `pct_uast_3_pm` | Float64 | Percentage share of uast 3pm for the requested NBA or WNBA Stats split. |
| `pct_ast_fgm` | Float64 | Percentage share of assists fgm for the requested NBA or WNBA Stats split. |
| `pct_uast_fgm` | Float64 | Percentage share of uast fgm for the requested NBA or WNBA Stats split. |
| `fgm_rank` | Int64 | Rank for field goals made within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `fga_rank` | Int64 | Rank for field goals attempted within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `fg_pct_rank` | Int64 | Rank for field-goal percentage within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `fg3_m_rank` | Int64 | Rank for three-point field goals made within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `fg3_a_rank` | Int64 | Rank for three-point field goals attempted within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `fg3_pct_rank` | Int64 | Rank for three-point field-goal percentage within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `efg_pct_rank` | Int64 | Rank for effective field-goal percentage within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `blka_rank` | Int64 | Rank for blocked field-goal attempts against within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `pct_ast_2_pm_rank` | Int64 | Rank for percentage assists 2pm within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `pct_uast_2_pm_rank` | Int64 | Rank for percentage uast 2pm within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `pct_ast_3_pm_rank` | Int64 | Rank for percentage assists 3pm within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `pct_uast_3_pm_rank` | Int64 | Rank for percentage uast 3pm within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `pct_ast_fgm_rank` | Int64 | Rank for percentage assists fgm within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `pct_uast_fgm_rank` | Int64 | Rank for percentage uast fgm within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |

**ShotAreaPlayerDashboard**

| col_name | type | description |
|---|---|---|
| `group_set` | String | Name of the grouping family used for this dashboard or split row. |
| `group_value` | String | Label of the split bucket this row covers within its grouping family, such as a shot-distance band (e.g., "Less Than 5 ft.") or the season on the overall row (e.g., "2024-25", or a single year such as "2023" for the WNBA). |
| `fgm` | Int64 | Field goals made, in the unit `per_mode_detailed` selects. |
| `fga` | Int64 | Field goals attempted, in the unit `per_mode_detailed` selects. |
| `fg_pct` | Float64 | Share of field goals made, 0 to 1. |
| `fg3_m` | Int64 | Three-point field goals made. |
| `fg3_a` | Int64 | Three-point field goal attempts. |
| `fg3_pct` | Float64 | Share of three-point field goals made, 0 to 1. |
| `efg_pct` | Float64 | Percentage or rate for efg percentage in the requested NBA or WNBA Stats split. |
| `blka` | Int64 | Blocked field-goal attempts against for the requested NBA or WNBA Stats split. |
| `pct_ast_2_pm` | Float64 | Percentage share of assists 2pm for the requested NBA or WNBA Stats split. |
| `pct_uast_2_pm` | Float64 | Percentage share of uast 2pm for the requested NBA or WNBA Stats split. |
| `pct_ast_3_pm` | Float64 | Percentage share of assists 3pm for the requested NBA or WNBA Stats split. |
| `pct_uast_3_pm` | Float64 | Percentage share of uast 3pm for the requested NBA or WNBA Stats split. |
| `pct_ast_fgm` | Float64 | Percentage share of assists fgm for the requested NBA or WNBA Stats split. |
| `pct_uast_fgm` | Float64 | Percentage share of uast fgm for the requested NBA or WNBA Stats split. |
| `fgm_rank` | Int64 | Rank for field goals made within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `fga_rank` | Int64 | Rank for field goals attempted within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `fg_pct_rank` | Int64 | Rank for field-goal percentage within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `fg3_m_rank` | Int64 | Rank for three-point field goals made within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `fg3_a_rank` | Int64 | Rank for three-point field goals attempted within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `fg3_pct_rank` | Int64 | Rank for three-point field-goal percentage within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `efg_pct_rank` | Int64 | Rank for effective field-goal percentage within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `blka_rank` | Int64 | Rank for blocked field-goal attempts against within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `pct_ast_2_pm_rank` | Int64 | Rank for percentage assists 2pm within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `pct_uast_2_pm_rank` | Int64 | Rank for percentage uast 2pm within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `pct_ast_3_pm_rank` | Int64 | Rank for percentage assists 3pm within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `pct_uast_3_pm_rank` | Int64 | Rank for percentage uast 3pm within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `pct_ast_fgm_rank` | Int64 | Rank for percentage assists fgm within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `pct_uast_fgm_rank` | Int64 | Rank for percentage uast fgm within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |

**AssitedShotPlayerDashboard**

| col_name | type | description |
|---|---|---|
| `group_set` | String | Name of the grouping family used for this dashboard or split row. |
| `group_value` | String | Label of the split bucket this row covers within its grouping family, such as a shot-distance band (e.g., "Less Than 5 ft.") or the season on the overall row (e.g., "2024-25", or a single year such as "2023" for the WNBA). |
| `fgm` | Int64 | Field goals made, in the unit `per_mode_detailed` selects. |
| `fga` | Int64 | Field goals attempted, in the unit `per_mode_detailed` selects. |
| `fg_pct` | Float64 | Share of field goals made, 0 to 1. |
| `fg3_m` | Int64 | Three-point field goals made. |
| `fg3_a` | Int64 | Three-point field goal attempts. |
| `fg3_pct` | Float64 | Share of three-point field goals made, 0 to 1. |
| `efg_pct` | Float64 | Percentage or rate for efg percentage in the requested NBA or WNBA Stats split. |
| `blka` | Int64 | Blocked field-goal attempts against for the requested NBA or WNBA Stats split. |
| `pct_ast_2_pm` | Float64 | Percentage share of assists 2pm for the requested NBA or WNBA Stats split. |
| `pct_uast_2_pm` | Float64 | Percentage share of uast 2pm for the requested NBA or WNBA Stats split. |
| `pct_ast_3_pm` | Float64 | Percentage share of assists 3pm for the requested NBA or WNBA Stats split. |
| `pct_uast_3_pm` | Float64 | Percentage share of uast 3pm for the requested NBA or WNBA Stats split. |
| `pct_ast_fgm` | Float64 | Percentage share of assists fgm for the requested NBA or WNBA Stats split. |
| `pct_uast_fgm` | Float64 | Percentage share of uast fgm for the requested NBA or WNBA Stats split. |
| `fgm_rank` | Int64 | Rank for field goals made within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `fga_rank` | Int64 | Rank for field goals attempted within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `fg_pct_rank` | Int64 | Rank for field-goal percentage within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `fg3_m_rank` | Int64 | Rank for three-point field goals made within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `fg3_a_rank` | Int64 | Rank for three-point field goals attempted within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `fg3_pct_rank` | Int64 | Rank for three-point field-goal percentage within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `efg_pct_rank` | Int64 | Rank for effective field-goal percentage within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `blka_rank` | Int64 | Rank for blocked field-goal attempts against within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `pct_ast_2_pm_rank` | Int64 | Rank for percentage assists 2pm within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `pct_uast_2_pm_rank` | Int64 | Rank for percentage uast 2pm within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `pct_ast_3_pm_rank` | Int64 | Rank for percentage assists 3pm within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `pct_uast_3_pm_rank` | Int64 | Rank for percentage uast 3pm within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `pct_ast_fgm_rank` | Int64 | Rank for percentage assists fgm within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `pct_uast_fgm_rank` | Int64 | Rank for percentage uast fgm within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |

**ShotTypeSummaryPlayerDashboard**

| col_name | type | description |
|---|---|---|
| `group_set` | String | Name of the grouping family used for this dashboard or split row. |
| `group_value` | String | Label of the split bucket this row covers within its grouping family, such as a shot-distance band (e.g., "Less Than 5 ft.") or the season on the overall row (e.g., "2024-25", or a single year such as "2023" for the WNBA). |
| `fgm` | Int64 | Field goals made, in the unit `per_mode_detailed` selects. |
| `fga` | Int64 | Field goals attempted, in the unit `per_mode_detailed` selects. |
| `fg_pct` | Float64 | Share of field goals made, 0 to 1. |
| `fg3_m` | Int64 | Three-point field goals made. |
| `fg3_a` | Int64 | Three-point field goal attempts. |
| `fg3_pct` | Float64 | Share of three-point field goals made, 0 to 1. |
| `efg_pct` | Float64 | Percentage or rate for efg percentage in the requested NBA or WNBA Stats split. |
| `blka` | Int64 | Blocked field-goal attempts against for the requested NBA or WNBA Stats split. |
| `pct_ast_2_pm` | Float64 | Percentage share of assists 2pm for the requested NBA or WNBA Stats split. |
| `pct_uast_2_pm` | Float64 | Percentage share of uast 2pm for the requested NBA or WNBA Stats split. |
| `pct_ast_3_pm` | Float64 | Percentage share of assists 3pm for the requested NBA or WNBA Stats split. |
| `pct_uast_3_pm` | Float64 | Percentage share of uast 3pm for the requested NBA or WNBA Stats split. |
| `pct_ast_fgm` | Float64 | Percentage share of assists fgm for the requested NBA or WNBA Stats split. |
| `pct_uast_fgm` | Float64 | Percentage share of uast fgm for the requested NBA or WNBA Stats split. |

**ShotTypePlayerDashboard**

| col_name | type | description |
|---|---|---|
| `group_set` | String | Name of the grouping family used for this dashboard or split row. |
| `group_value` | String | Label of the split bucket this row covers within its grouping family, such as a shot-distance band (e.g., "Less Than 5 ft.") or the season on the overall row (e.g., "2024-25", or a single year such as "2023" for the WNBA). |
| `fgm` | Int64 | Field goals made, in the unit `per_mode_detailed` selects. |
| `fga` | Int64 | Field goals attempted, in the unit `per_mode_detailed` selects. |
| `fg_pct` | Float64 | Share of field goals made, 0 to 1. |
| `fg3_m` | Int64 | Three-point field goals made. |
| `fg3_a` | Int64 | Three-point field goal attempts. |
| `fg3_pct` | Float64 | Share of three-point field goals made, 0 to 1. |
| `efg_pct` | Float64 | Percentage or rate for efg percentage in the requested NBA or WNBA Stats split. |
| `blka` | Int64 | Blocked field-goal attempts against for the requested NBA or WNBA Stats split. |
| `pct_ast_2_pm` | Float64 | Percentage share of assists 2pm for the requested NBA or WNBA Stats split. |
| `pct_uast_2_pm` | Float64 | Percentage share of uast 2pm for the requested NBA or WNBA Stats split. |
| `pct_ast_3_pm` | Float64 | Percentage share of assists 3pm for the requested NBA or WNBA Stats split. |
| `pct_uast_3_pm` | Float64 | Percentage share of uast 3pm for the requested NBA or WNBA Stats split. |
| `pct_ast_fgm` | Float64 | Percentage share of assists fgm for the requested NBA or WNBA Stats split. |
| `pct_uast_fgm` | Float64 | Percentage share of uast fgm for the requested NBA or WNBA Stats split. |
| `fgm_rank` | Int64 | Rank for field goals made within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `fga_rank` | Int64 | Rank for field goals attempted within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `fg_pct_rank` | Int64 | Rank for field-goal percentage within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `fg3_m_rank` | Int64 | Rank for three-point field goals made within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `fg3_a_rank` | Int64 | Rank for three-point field goals attempted within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `fg3_pct_rank` | Int64 | Rank for three-point field-goal percentage within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `efg_pct_rank` | Int64 | Rank for effective field-goal percentage within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `blka_rank` | Int64 | Rank for blocked field-goal attempts against within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `pct_ast_2_pm_rank` | Int64 | Rank for percentage assists 2pm within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `pct_uast_2_pm_rank` | Int64 | Rank for percentage uast 2pm within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `pct_ast_3_pm_rank` | Int64 | Rank for percentage assists 3pm within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `pct_uast_3_pm_rank` | Int64 | Rank for percentage uast 3pm within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `pct_ast_fgm_rank` | Int64 | Rank for percentage assists fgm within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `pct_uast_fgm_rank` | Int64 | Rank for percentage uast fgm within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |

**AssistedBy**

| col_name | type | description |
|---|---|---|
| `group_set` | String | Name of the grouping family used for this dashboard or split row. |
| `player_id` | Int64 | NBA Stats id of the player. |
| `player_name` | String | Player's full name. |
| `fgm` | Int64 | Field goals made, in the unit `per_mode_detailed` selects. |
| `fga` | Int64 | Field goals attempted, in the unit `per_mode_detailed` selects. |
| `fg_pct` | Float64 | Share of field goals made, 0 to 1. |
| `fg3_m` | Int64 | Three-point field goals made. |
| `fg3_a` | Int64 | Three-point field goal attempts. |
| `fg3_pct` | Float64 | Share of three-point field goals made, 0 to 1. |
| `efg_pct` | Float64 | Percentage or rate for efg percentage in the requested NBA or WNBA Stats split. |
| `blka` | Int64 | Blocked field-goal attempts against for the requested NBA or WNBA Stats split. |
| `pct_ast_2_pm` | Float64 | Percentage share of assists 2pm for the requested NBA or WNBA Stats split. |
| `pct_uast_2_pm` | Float64 | Percentage share of uast 2pm for the requested NBA or WNBA Stats split. |
| `pct_ast_3_pm` | Float64 | Percentage share of assists 3pm for the requested NBA or WNBA Stats split. |
| `pct_uast_3_pm` | Float64 | Percentage share of uast 3pm for the requested NBA or WNBA Stats split. |
| `pct_ast_fgm` | Float64 | Percentage share of assists fgm for the requested NBA or WNBA Stats split. |
| `pct_uast_fgm` | Float64 | Percentage share of uast fgm for the requested NBA or WNBA Stats split. |
| `fgm_rank` | Int64 | Rank for field goals made within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `fga_rank` | Int64 | Rank for field goals attempted within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `fg_pct_rank` | Int64 | Rank for field-goal percentage within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `fg3_m_rank` | Int64 | Rank for three-point field goals made within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `fg3_a_rank` | Int64 | Rank for three-point field goals attempted within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `fg3_pct_rank` | Int64 | Rank for three-point field-goal percentage within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `efg_pct_rank` | Int64 | Rank for effective field-goal percentage within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `blka_rank` | Int64 | Rank for blocked field-goal attempts against within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `pct_ast_2_pm_rank` | Int64 | Rank for percentage assists 2pm within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `pct_uast_2_pm_rank` | Int64 | Rank for percentage uast 2pm within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `pct_ast_3_pm_rank` | Int64 | Rank for percentage assists 3pm within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `pct_uast_3_pm_rank` | Int64 | Rank for percentage uast 3pm within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `pct_ast_fgm_rank` | Int64 | Rank for percentage assists fgm within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |
| `pct_uast_fgm_rank` | Int64 | Rank for percentage uast fgm within the requested NBA or WNBA Stats leaderboard or split, where 1 is the leader. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#nbagl_stats_playerdashboardbyshootingsplits-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. |
| `ImportError` | `curl_cffi` is not installed -- stats.nba.com / stats.wnba.com block plain `requests`, so the transport needs it (`pip install curl_cffi` or `sportsdataverse[all]`). |

### Example {#nbagl_stats_playerdashboardbyshootingsplits-example}

```python
nbagl_stats_playerdashboardbyshootingsplits(league_id='20', season='2024-25')
```

---
title: "NBA dataset loaders — Stats: schedules–injury"
sidebar_label: "Stats: schedules–injury"
sidebar_position: 6
description: "NBA dataset loaders — Stats: schedules–injury — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NBA dataset loaders — Stats: schedules–injury

## load_nba_stats_schedules

Release: [nba_stats_schedules](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_schedules) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_schedules/nba_schedule_{season + 1}.parquet`
### Returns {#load_nba_stats_schedules-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `season` | Int64 | Season year. |
| `season_type` | String | Season type (1=pre-season, 2=regular season, 3=postseason, 4=off-season for ESPN; or string label for WNBA Stats). |
| `game_date` | String | Game date (YYYY-MM-DD). |
| `matchup` | String | Matchup. |
| `home_team_id` | Int64 | Unique identifier for the home team. |
| `home_team_abbreviation` | String | Three-letter abbreviation of the home team (e.g., "LAL"). |
| `home_team_name` | String | Home team name. |
| `home_pts` | Int64 | Final points scored by the home team. |
| `home_wl` | String | Home team's result for the game (W or L). |
| `away_team_id` | Int64 | Unique identifier for the away team. |
| `away_team_abbreviation` | String | Three-letter abbreviation of the away team (e.g., "PHX"). |
| `away_team_name` | String | Away team name. |
| `away_pts` | Int64 | Final points scored by the away team. |
| `away_wl` | String | Away team's result for the game (W or L). |

```python
load_nba_stats_schedules(seasons=2025)
```

## load_nba_stats_coaches

Release: [nba_stats_coaches](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_coaches) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_coaches/coaches_{season + 1}.parquet`

:::caution[Coverage]
Each file is the staff list stats.nba.com gave when the season was captured. For a finished season that is usually after it ended, so the list can hold the next season's hires and leave out a coach replaced during the season: ``load_nba_stats_coaches(2020)`` lists Ime Udoka at Boston, who took over for 2021-22. Don't use it to say who coached a season's games; ``nba_coach_seasons`` works that out.
:::

### Returns {#load_nba_stats_coaches-returns}

| col_name | type | description |
|---|---|---|
| `team_id` | Int64 | Unique team identifier. |
| `season` | Int32 | Season year. |
| `coach_id` | Int64 | ESPN coach id. |
| `first_name` | String | Player's first name. |
| `last_name` | String | Player's last name. |
| `coach_name` | String | Coach's full name. |
| `is_assistant` | Int64 | Staff-role code, not a yes/no flag: 1 head coach, 2 assistant coach (0 in the 1996-97 to 1998-99 files). Higher codes include other coaches (15 interim head coach, 9 associate head coach) and trainers, so filter on coach_type, which names the role. |
| `coach_type` | String | Coach role description (e.g. "Head Coach", "Assistant Coach"). |
| `sort_sequence` | Int64 | Sort order of the coach within the team's staff listing. |
| `sub_sort_sequence` | Int64 | Secondary sort order within the coach type. |
| `season_type` | String | Season type (1=pre-season, 2=regular season, 3=postseason, 4=off-season for ESPN; or string label for WNBA Stats). |

```python
load_nba_stats_coaches(seasons=2025)
```

## load_nba_stats_draft

Release: [nba_stats_draft](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_draft) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_draft/draft_{season + 1}.parquet`

:::caution[Coverage]
``seasons`` is the draft year: ``load_nba_stats_draft(2025)`` returns the June 2025 draft, read from ``draft_2026.parquet``, whose rows carry ``season`` 2026 (the END year of the 2025-26 season the picks enter). ``season`` is Int32 in this asset, not the Int64 of the other nba_stats loaders.
:::

### Returns {#load_nba_stats_draft-returns}

| col_name | type | description |
|---|---|---|
| `person_id` | Int64 | stats.nba.com player identifier (PERSON_ID) of the pick; Int64, joins to `player_id` elsewhere. |
| `player_name` | String | Drafted player's name. |
| `season` | Int32 | END year of the season the draft class enters (2026 = the June 2025 draft) -- one more than the `seasons` argument, which is the draft year. Int32 in this asset. |
| `round_number` | Int64 | Draft round (1 or 2). |
| `round_pick` | Int64 | Pick number within the round. |
| `overall_pick` | Int64 | Overall pick number. |
| `draft_type` | String | Selection type as stats.nba.com reports it (e.g. 'Draft'). |
| `team_id` | Int64 | stats.nba.com identifier of the team that made the pick; Int64. |
| `team_city` | String | City of the team that made the pick. |
| `team_name` | String | Nickname of the team that made the pick. |
| `team_abbreviation` | String | Tricode of the team that made the pick. |
| `organization` | String | School, club or team the player was drafted from. |
| `organization_type` | String | Kind of organization drafted from (e.g. 'College/University', 'Other Team/Club'). |
| `player_profile_flag` | Int64 | 1 when stats.nba.com has a player profile page for the pick, else 0. |

```python
load_nba_stats_draft(seasons=2025)
```

## load_nba_stats_game_rosters

Release: [nba_stats_game_rosters](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_game_rosters) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_game_rosters/game_rosters_{season + 1}.parquet`
### Returns {#load_nba_stats_game_rosters-returns}

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `first_name` | String | Player's first name. |
| `last_name` | String | Player's last name. |
| `jersey_num` | String | Jersey number worn by the player. |
| `team_id` | Int64 | Unique team identifier. |
| `team_city` | String | Team city or region (e.g. 'Las Vegas'). |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `season` | Int32 | Season year. |
| `game_id` | String | Unique game identifier. |
| `season_type_id` | String | Season-type digit: the 3rd character of game_id (and the leading digit of season_id). 1 = preseason, 2 = regular season, 3 = All-Star, 4 = playoffs, 5 = play-in, 6 = NBA Cup final, 9 = international. |

```python
load_nba_stats_game_rosters(seasons=2025)
```

## load_nba_stats_lineups

Release: [nba_stats_lineups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_lineups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_lineups/lineups_{season + 1}.parquet`
### Returns {#load_nba_stats_lineups-returns}

| col_name | type | description |
|---|---|---|
| `group_set` | String | Lineup grouping label from the NBA Stats API (e.g. "Lineups"). |
| `group_id` | String | ESPN group id. |
| `group_name` | String | Display label for the lineup: the players' abbreviated names (first initial and surname) joined by " - " (e.g., "K. Towns - O. Anunoby - J. Hart - M. Bridges - J. Brunson"). |
| `team_id` | Int64 | Unique team identifier. |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `gp` | Int64 | Games played. |
| `w` | Int64 | Wins. |
| `l` | Int64 | Losses. |
| `w_pct` | Float64 | Wins percentage (0-1 decimal). |
| `min` | Float64 | Minutes played. |
| `e_off_rating` | Float64 | Estimated offensive rating (NBA Stats estimated-metrics family) over the split. |
| `off_rating` | Float64 | Offensive rating (points scored per 100 possessions) over the split. |
| `e_def_rating` | Float64 | Estimated defensive rating (NBA Stats estimated-metrics family) over the split. |
| `def_rating` | Float64 | Defensive rating (points allowed per 100 possessions) over the split. |
| `e_net_rating` | Float64 | Estimated net rating (NBA Stats estimated-metrics family) over the split. |
| `net_rating` | Float64 | Net rating (off rating - def rating). |
| `ast_pct` | Float64 | Assist percentage. |
| `ast_to` | Float64 | Assist-to-turnover ratio over the split. |
| `ast_ratio` | Float64 | Assist ratio (assists per 100 possessions used) over the split. |
| `oreb_pct` | Float64 | Offensive rebound percentage over the split, as a decimal. |
| `dreb_pct` | Float64 | Defensive rebound percentage over the split, as a decimal. |
| `reb_pct` | Float64 | Total rebound percentage over the split, as a decimal. |
| `tm_tov_pct` | Float64 | Team turnover percentage (turnovers per 100 possessions) over the split, as a decimal. |
| `efg_pct` | Float64 | Effective field goal percentage over the split, as a decimal. |
| `ts_pct` | Float64 | True shooting percentage (0-1). |
| `e_pace` | Float64 | Estimated pace (NBA Stats estimated-metrics family) over the split. |
| `pace` | Float64 | Possessions per 48 minutes. |
| `pace_per40` | Float64 | Pace per40. |
| `poss` | Int64 | Poss. |
| `pie` | Float64 | Player Impact Estimate (0-1). |
| `gp_rank` | Int64 | League rank of the row's games played for the season and split. |
| `w_rank` | Int64 | League rank of the row's wins for the season and split. |
| `l_rank` | Int64 | League rank of the row's losses for the season and split. |
| `w_pct_rank` | Int64 | League rank of the row's win percentage for the season and split. |
| `min_rank` | Int64 | League rank of the row's minutes played for the season and split. |
| `off_rating_rank` | Int64 | League rank of the row's offensive rating (points scored per 100 possessions) for the season and split. |
| `def_rating_rank` | Int64 | League rank of the row's defensive rating (points allowed per 100 possessions) for the season and split. |
| `net_rating_rank` | Int64 | League rank of the row's net rating (offensive minus defensive rating) for the season and split. |
| `ast_pct_rank` | Int64 | League rank of the row's assist percentage (share of teammate field goals assisted while on the floor) for the season and split. |
| `ast_to_rank` | Int64 | League rank of the row's assist-to-turnover ratio for the season and split. |
| `ast_ratio_rank` | Int64 | League rank of the row's assist ratio (assists per 100 possessions used) for the season and split. |
| `oreb_pct_rank` | Int64 | League rank of the row's offensive rebound percentage for the season and split. |
| `dreb_pct_rank` | Int64 | League rank of the row's defensive rebound percentage for the season and split. |
| `reb_pct_rank` | Int64 | League rank of the row's total rebound percentage for the season and split. |
| `tm_tov_pct_rank` | Int64 | League rank of the row's team turnover percentage (turnovers per 100 possessions) for the season and split. |
| `efg_pct_rank` | Int64 | League rank of the row's effective field goal percentage for the season and split. |
| `ts_pct_rank` | Int64 | League rank of the row's true shooting percentage for the season and split. |
| `pace_rank` | Int64 | League rank of the row's pace (possessions per 48 minutes) for the season and split. |
| `pie_rank` | Int64 | League rank of the row's Player Impact Estimate (PIE, the NBA Stats catch-all impact metric) for the season and split. |
| `sum_time_played` | Int64 | Total time the five-man lineup was on the floor across the split. |
| `season` | Int32 | Season year. |
| `season_type` | String | Season type (1=pre-season, 2=regular season, 3=postseason, 4=off-season for ESPN; or string label for WNBA Stats). |
| `measure_type` | String | NBA Stats measure type the row was pulled from (e.g. Base, Advanced, Misc, Scoring, Opponent, Usage, Defense). |
| `per_mode` | String | NBA Stats per-mode of the row values (e.g. Totals, PerGame, Per100Possessions). |
| `fgm` | Float64 | Field goals made. |
| `fga` | Float64 | Field goal attempts. |
| `fg_pct` | Float64 | Field goal percentage (0-1). |
| `fg3m` | Float64 | Three-point field goals made. |
| `fg3a` | Float64 | Three-point field goal attempts. |
| `fg3_pct` | Float64 | Three-point field goal percentage (0-1). |
| `ftm` | Float64 | Free throws made. |
| `fta` | Float64 | Free throw attempts. |
| `ft_pct` | Float64 | Free throw percentage (0-1). |
| `oreb` | Float64 | Offensive rebounds. |
| `dreb` | Float64 | Defensive rebounds. |
| `reb` | Float64 | Rebounds per game. |
| `ast` | Float64 | Assists. |
| `tov` | Float64 | Turnovers. |
| `stl` | Float64 | Steals. |
| `blk` | Float64 | Blocks. |
| `blka` | Float64 | Shot attempts blocked by opponents (blocks against). |
| `pf` | Float64 | Personal fouls. |
| `pfd` | Float64 | Personal fouls drawn. |
| `pts` | Float64 | Points scored. |
| `plus_minus` | Float64 | Plus/minus point differential while on court. |
| `fgm_rank` | Int64 | League rank of the row's field goals made for the season and split. |
| `fga_rank` | Int64 | League rank of the row's field goals attempted for the season and split. |
| `fg_pct_rank` | Int64 | League rank of the row's field goal percentage for the season and split. |
| `fg3m_rank` | Int64 | League rank of the row's three-point field goals made for the season and split. |
| `fg3a_rank` | Int64 | League rank of the row's three-point field goals attempted for the season and split. |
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
| `fta_rate` | Float64 | The lineup's free-throw attempts per field-goal attempt, as a decimal. Filled on measure_type "four-factors" rows only, from the 2026-27 file on. |
| `opp_efg_pct` | Float64 | Opponents' effective field-goal percentage while the lineup is on the court, as a decimal (made threes count one and a half times). Filled on measure_type "four-factors" rows only, from the 2026-27 file on. |
| `opp_fta_rate` | Float64 | Opponents' free-throw attempts per field-goal attempt while the lineup is on the court, as a decimal. Filled on measure_type "four-factors" rows only, from the 2026-27 file on. |
| `opp_tov_pct` | Float64 | Opponents' turnovers per possession while the lineup is on the court, as a decimal. Filled on measure_type "four-factors" rows only, from the 2026-27 file on. |
| `opp_oreb_pct` | Float64 | Share of available offensive rebounds the opponents get while the lineup is on the court, as a decimal. Filled on measure_type "four-factors" rows only, from the 2026-27 file on. |
| `fta_rate_rank` | Int64 | League rank of the row's fta_rate; 1 is the highest. Filled on measure_type "four-factors" rows only, from the 2026-27 file on. |
| `opp_efg_pct_rank` | Int64 | League rank of the row's opp_efg_pct; 1 is the lowest. Filled on measure_type "four-factors" rows only, from the 2026-27 file on. |
| `opp_fta_rate_rank` | Int64 | League rank of the row's opp_fta_rate; 1 is the lowest. Filled on measure_type "four-factors" rows only, from the 2026-27 file on. |
| `opp_tov_pct_rank` | Int64 | League rank of the row's opp_tov_pct; 1 is the highest. Filled on measure_type "four-factors" rows only, from the 2026-27 file on. |
| `opp_oreb_pct_rank` | Int64 | League rank of the row's opp_oreb_pct; 1 is the lowest. Filled on measure_type "four-factors" rows only, from the 2026-27 file on. |
| `pts_off_tov` | Float64 | Points scored off opponent turnovers over the split. |
| `pts_2nd_chance` | Float64 | Second-chance points over the split. |
| `pts_fb` | Float64 | Fast-break points over the split. |
| `pts_paint` | Float64 | Points in the paint over the split. |
| `opp_pts_off_tov` | Float64 | Opponent points scored off opponent turnovers allowed over the split. |
| `opp_pts_2nd_chance` | Float64 | Opponent second-chance points allowed over the split. |
| `opp_pts_fb` | Float64 | Opponent fast-break points allowed over the split. |
| `opp_pts_paint` | Float64 | Opponent points in the paint allowed over the split. |
| `pts_off_tov_rank` | Int64 | League rank of the row's points scored off opponent turnovers for the season and split. |
| `pts_2nd_chance_rank` | Int64 | League rank of the row's second-chance points for the season and split. |
| `pts_fb_rank` | Int64 | League rank of the row's fast-break points for the season and split. |
| `pts_paint_rank` | Int64 | League rank of the row's points in the paint for the season and split. |
| `opp_pts_off_tov_rank` | Int64 | League rank of the row's opponent points scored off opponent turnovers for the season and split. |
| `opp_pts_2nd_chance_rank` | Int64 | League rank of the row's opponent second-chance points for the season and split. |
| `opp_pts_fb_rank` | Int64 | League rank of the row's opponent fast-break points for the season and split. |
| `opp_pts_paint_rank` | Int64 | League rank of the row's opponent points in the paint for the season and split. |
| `opp_fgm` | Float64 | Opponent field goals made allowed over the split. |
| `opp_fga` | Float64 | Opponent field goals attempted allowed over the split. |
| `opp_fg_pct` | Float64 | Opponent field goal percentage allowed over the split. |
| `opp_fg3m` | Float64 | Opponent three-point field goals made allowed over the split. |
| `opp_fg3a` | Float64 | Opponent three-point field goals attempted allowed over the split. |
| `opp_fg3_pct` | Float64 | Opponent three-point field goal percentage allowed over the split. |
| `opp_ftm` | Float64 | Opponent free throws made allowed over the split. |
| `opp_fta` | Float64 | Opponent free throws attempted allowed over the split. |
| `opp_ft_pct` | Float64 | Opponent free throw percentage allowed over the split. |
| `opp_oreb` | Float64 | Opponent offensive rebounds allowed over the split. |
| `opp_dreb` | Float64 | Opponent defensive rebounds allowed over the split. |
| `opp_reb` | Float64 | Opponent total rebounds allowed over the split. |
| `opp_ast` | Float64 | Opponent assists allowed over the split. |
| `opp_tov` | Float64 | Opponent turnovers allowed over the split. |
| `opp_stl` | Float64 | Opponent steals allowed over the split. |
| `opp_blk` | Float64 | Opponent blocked shots allowed over the split. |
| `opp_blka` | Float64 | Opponent shot attempts blocked by opponents (blocks against) allowed over the split. |
| `opp_pf` | Float64 | Opponent personal fouls committed allowed over the split. |
| `opp_pfd` | Float64 | Opponent personal fouls drawn allowed over the split. |
| `opp_pts` | Float64 | Opponent points. |
| `opp_fgm_rank` | Int64 | League rank of the row's opponent field goals made for the season and split. |
| `opp_fga_rank` | Int64 | League rank of the row's opponent field goals attempted for the season and split. |
| `opp_fg_pct_rank` | Int64 | League rank of the row's opponent field goal percentage for the season and split. |
| `opp_fg3m_rank` | Int64 | League rank of the row's opponent three-point field goals made for the season and split. |
| `opp_fg3a_rank` | Int64 | League rank of the row's opponent three-point field goals attempted for the season and split. |
| `opp_fg3_pct_rank` | Int64 | League rank of the row's opponent three-point field goal percentage for the season and split. |
| `opp_ftm_rank` | Int64 | League rank of the row's opponent free throws made for the season and split. |
| `opp_fta_rank` | Int64 | League rank of the row's opponent free throws attempted for the season and split. |
| `opp_ft_pct_rank` | Int64 | League rank of the row's opponent free throw percentage for the season and split. |
| `opp_oreb_rank` | Int64 | League rank of the row's opponent offensive rebounds for the season and split. |
| `opp_dreb_rank` | Int64 | League rank of the row's opponent defensive rebounds for the season and split. |
| `opp_reb_rank` | Int64 | League rank of the row's opponent total rebounds for the season and split. |
| `opp_ast_rank` | Int64 | League rank of the row's opponent assists for the season and split. |
| `opp_tov_rank` | Int64 | League rank of the row's opponent turnovers for the season and split. |
| `opp_stl_rank` | Int64 | League rank of the row's opponent steals for the season and split. |
| `opp_blk_rank` | Int64 | League rank of the row's opponent blocked shots for the season and split. |
| `opp_blka_rank` | Int64 | League rank of the row's opponent shot attempts blocked by opponents (blocks against) for the season and split. |
| `opp_pf_rank` | Int64 | League rank of the row's opponent personal fouls committed for the season and split. |
| `opp_pfd_rank` | Int64 | League rank of the row's opponent personal fouls drawn for the season and split. |
| `opp_pts_rank` | Int64 | League rank of the row's opponent points scored for the season and split. |
| `pct_fga_2pt` | Float64 | Share of field goal attempts taken as two-pointers, as a decimal. |
| `pct_fga_3pt` | Float64 | Share of field goal attempts taken as three-pointers, as a decimal. |
| `pct_pts_2pt` | Float64 | Share of points scored on two-point field goals, as a decimal. |
| `pct_pts_2pt_mr` | Float64 | Share of points scored on mid-range two-pointers, as a decimal. |
| `pct_pts_3pt` | Float64 | Share of points scored on three-pointers, as a decimal. |
| `pct_pts_fb` | Float64 | Share of points scored on fast breaks, as a decimal. |
| `pct_pts_ft` | Float64 | Share of points scored at the free throw line, as a decimal. |
| `pct_pts_off_tov` | Float64 | Share of points scored off opponent turnovers, as a decimal. |
| `pct_pts_paint` | Float64 | Share of points scored in the paint, as a decimal. |
| `pct_ast_2pm` | Float64 | Percentage of made two-pointers that were assisted, as a decimal. |
| `pct_uast_2pm` | Float64 | Percentage of made two-pointers that were unassisted, as a decimal. |
| `pct_ast_3pm` | Float64 | Percentage of made three-pointers that were assisted, as a decimal. |
| `pct_uast_3pm` | Float64 | Percentage of made three-pointers that were unassisted, as a decimal. |
| `pct_ast_fgm` | Float64 | Percentage of made field goals that were assisted, as a decimal. |
| `pct_uast_fgm` | Float64 | Percentage of made field goals that were unassisted, as a decimal. |
| `pct_fga_2pt_rank` | Int64 | League rank of the row's share of field goal attempts taken as two-pointers for the season and split. |
| `pct_fga_3pt_rank` | Int64 | League rank of the row's share of field goal attempts taken as three-pointers for the season and split. |
| `pct_pts_2pt_rank` | Int64 | League rank of the row's share of points scored on two-point field goals for the season and split. |
| `pct_pts_2pt_mr_rank` | Int64 | League rank of the row's share of points scored on mid-range two-pointers for the season and split. |
| `pct_pts_3pt_rank` | Int64 | League rank of the row's share of points scored on three-pointers for the season and split. |
| `pct_pts_fb_rank` | Int64 | League rank of the row's share of points scored on fast breaks for the season and split. |
| `pct_pts_ft_rank` | Int64 | League rank of the row's share of points scored at the free throw line for the season and split. |
| `pct_pts_off_tov_rank` | Int64 | League rank of the row's share of points scored off opponent turnovers for the season and split. |
| `pct_pts_paint_rank` | Int64 | League rank of the row's share of points scored in the paint for the season and split. |
| `pct_ast_2pm_rank` | Int64 | League rank of the row's percentage of made two-pointers that were assisted for the season and split. |
| `pct_uast_2pm_rank` | Int64 | League rank of the row's percentage of made two-pointers that were unassisted for the season and split. |
| `pct_ast_3pm_rank` | Int64 | League rank of the row's percentage of made three-pointers that were assisted for the season and split. |
| `pct_uast_3pm_rank` | Int64 | League rank of the row's percentage of made three-pointers that were unassisted for the season and split. |
| `pct_ast_fgm_rank` | Int64 | League rank of the row's percentage of made field goals that were assisted for the season and split. |
| `pct_uast_fgm_rank` | Int64 | League rank of the row's percentage of made field goals that were unassisted for the season and split. |

```python
load_nba_stats_lineups(seasons=2025)
```

## load_nba_stats_lineups_v3

Release: [nba_stats_game_lineups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_game_lineups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_game_lineups/nba_lineups_{season + 1}.parquet`
### Returns {#load_nba_stats_lineups_v3-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `action_number` | Int64 | Sequential action number within a game (V3 PBP). |
| `order_index` | Int64 | The pbp row's own event order within the game (absent from releases built before the lineups carried it; null where the pbp had no usable row key). One row per pbp row; action_number repeats on paired events (block + miss, steal + turnover), so join the pbp on (game_id, order_index) when both releases come from the same build. |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `home_player_1` | Int64 | NBA Stats player id of the home on-court player 1 of 5 for the row. |
| `home_player_2` | Int64 | NBA Stats player id of the home on-court player 2 of 5 for the row. |
| `home_player_3` | Int64 | NBA Stats player id of the home on-court player 3 of 5 for the row. |
| `home_player_4` | Int64 | NBA Stats player id of the home on-court player 4 of 5 for the row. |
| `home_player_5` | Int64 | NBA Stats player id of the home on-court player 5 of 5 for the row. |
| `away_player_1` | Int64 | NBA Stats player id of the away on-court player 1 of 5 for the row. |
| `away_player_2` | Int64 | NBA Stats player id of the away on-court player 2 of 5 for the row. |
| `away_player_3` | Int64 | NBA Stats player id of the away on-court player 3 of 5 for the row. |
| `away_player_4` | Int64 | NBA Stats player id of the away on-court player 4 of 5 for the row. |
| `away_player_5` | Int64 | NBA Stats player id of the away on-court player 5 of 5 for the row. |
| `season` | Int64 | Season year. |

```python
load_nba_stats_lineups_v3(seasons=2025)
```

## load_nba_stats_metric_curves

Release: [nba_stats_metric_curves](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_metric_curves) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_metric_curves/metric_curves_{season + 1}.parquet`

:::caution[Coverage]
One row per (entity, metric, shot-distance bucket): the fg_pct_by_shot_distance curve, at league, team and player level, that sportsdataverse.analytics.metric_curves.metric_curves builds from the NBA Stats shots. entity_id and team_id are the NBA Stats team / person ids, cast to Int64: a player row's entity_id joins person_id in load_nba_stats_shots and player_id in load_nba_stats_rosters, and team_id joins their team_id.
:::

### Returns {#load_nba_stats_metric_curves-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season the curve covers, the ENDING year as the nba_stats assets key it (1997 = 1996-97); WNBA rows carry the calendar year. |
| `entity_type` | String | Aggregation level of the row: "league" (every shot), "team" or "player". |
| `entity_id` | Int64 | Id of the entity the row describes, Int64 - the stats team_id on team rows and the person_id on player rows; null on league rows. |
| `entity_name` | String | Display name of the player or team as the stats shots carry it; null on league rows. |
| `team_id` | Int64 | On player rows, the stats team_id of most of the player's shots that season (Int64); null on league and team rows. |
| `id_source` | String | Id system of entity_id / team_id, 'nba_stats' (NBA) or 'wnba_stats' (WNBA). |
| `metric` | String | Curve name; every row is 'fg_pct_by_shot_distance'. |
| `down` | Int64 | Not used for shots (a football axis of the shared schema); always null. |
| `x_lo` | Float64 | Inclusive lower edge of the shot-distance bucket, in feet (edges fixed in metric_curves.BUCKET_EDGES). |
| `x_hi` | Float64 | Exclusive upper edge of the shot-distance bucket, in feet; a shot at exactly x_hi belongs to the next bucket up. |
| `attempts` | Int64 | Field-goal attempts in the bucket; always positive, since an empty bucket has no row. |
| `successes` | Int64 | Made field goals in the bucket. |
| `rate` | Float64 | successes divided by attempts (field-goal percentage), computed exactly with no smoothing. |
| `epa_per_att` | Float64 | Not used for shots; always null. |

```python
load_nba_stats_metric_curves(seasons=2025)
```

## load_nba_stats_officials

Release: [nba_stats_officials](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_officials) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_officials/officials_{season + 1}.parquet`
### Returns {#load_nba_stats_officials-returns}

| col_name | type | description |
|---|---|---|
| `official_id` | Int64 | Unique official / referee identifier. |
| `first_name` | String | Player's first name. |
| `last_name` | String | Player's last name. |
| `jersey_num` | String | Jersey number worn by the player. |
| `season` | Int32 | Season year. |
| `game_id` | String | Unique game identifier. |
| `season_type_id` | String | Season-type digit: the 3rd character of game_id (and the leading digit of season_id). 1 = preseason, 2 = regular season, 3 = All-Star, 4 = playoffs, 5 = play-in, 6 = NBA Cup final, 9 = international. |

```python
load_nba_stats_officials(seasons=2025)
```

## load_nba_stats_pbp

Release: [nba_stats_pbp](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_pbp) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_pbp/nba_play_by_play_{season + 1}.parquet`
### Returns {#load_nba_stats_pbp-returns}

| col_name | type | description |
|---|---|---|
| `order_index` | Int64 | Stable within-game ordering index for events after pbpstats-style reordering of the raw feed. |
| `action_number` | Int64 | Sequential action number within a game (V3 PBP). |
| `clock` | String | Game clock value. |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `team_id` | Int64 | Unique team identifier. |
| `team_tricode` | String | Three-letter team code (e.g. 'LAS' / 'NYL'). |
| `person_id` | Int64 | Unique player identifier (V3 endpoints). |
| `player_name` | String | Player name. |
| `player_name_i` | String | Player name i. |
| `x_legacy` | Int64 | V2-format X coordinate (preserved for V3-to-V2 compatibility). |
| `y_legacy` | Int64 | V2-format Y coordinate (preserved for V3-to-V2 compatibility). |
| `shot_distance` | Int64 | Shot distance from the basket, in feet. |
| `shot_result` | String | Shot result ('Made' / 'Missed'). |
| `is_field_goal` | Int64 | 1 if the action was a field goal; 0 otherwise. |
| `score_home` | String | Score home. |
| `score_away` | String | Score away. |
| `points_total` | Int64 | Running total of points scored. |
| `location` | String | Location. |
| `description` | String | Long-form description text. |
| `action_type` | String | Action type label (e.g. 'Made Shot', 'Substitution'). |
| `sub_type` | String | Action sub-type label. |
| `video_available` | Int64 | Video available. |
| `shot_value` | Int64 | Point value of the shot (2 or 3). |
| `action_id` | Int64 | Unique action identifier within a game (V3 PBP). |
| `game_id` | String | Unique game identifier. |
| `seconds_remaining` | Float64 | Seconds remaining in the period. |
| `event_type` | String | Event / play type code (V2 PBP). |
| `is_made_shot` | Boolean | Whether the event is a made field goal. |
| `is_missed_shot` | Boolean | Whether the event is a missed field goal. |
| `is_free_throw` | Boolean | Whether the event is a free throw attempt. |
| `is_rebound` | Boolean | Whether the event is a rebound. |
| `is_turnover` | Boolean | Whether the event is a turnover. |
| `is_foul` | Boolean | Whether the event is a foul. |
| `is_substitution` | Boolean | Whether the event is a substitution. |
| `is_jump_ball` | Boolean | Whether the event is a jump ball. |
| `is_timeout` | Boolean | Whether the event is a timeout. |
| `is_period` | Boolean | Whether the event is a period start or end marker. |
| `order_repair` | String | The event-order repair that moved this row, when one did: sub_before_last_ft, putback_reb_before_make, reb_after_its_miss, replay_at_typed_position, period_row_at_typed_position, ft_in_typed_order, ft_in_trip_order or own_sub_after_own_events; null on a row left in its period, clock and action_id order. |
| `is_steal` | Boolean | True on a v3 steal row (an empty action_type, X STEAL (n STL)); the turnover just before it is is_live_ball_turnover. False otherwise. |
| `is_block` | Boolean | True on a v3 block row (an empty action_type, X BLOCK (n BLK)); the miss just before it is is_blocked. False otherwise. |
| `shot_family` | String | Family of the field-goal attempt from sub_type, first match wins: heave, dunk, tip, hook, layup (a finger roll too), else jump_shot; the ESPN vocabulary. Null off field goals. |
| `is_driving` | Boolean | True when the field-goal attempt's sub_type says driving (Driving Layup Shot); False otherwise, and off field goals. |
| `is_pullup` | Boolean | True when the field-goal attempt's sub_type says pull-up (Pullup Jump Shot); False otherwise, and off field goals. |
| `is_step_back` | Boolean | True when the field-goal attempt's sub_type says step-back (Step Back Jump Shot); False otherwise, and off field goals. |
| `is_floater` | Boolean | True when the field-goal attempt's sub_type says floater (Floating Jump Shot); False otherwise, and off field goals. |
| `is_turnaround` | Boolean | True when the field-goal attempt's sub_type says turnaround (Turnaround Jump Shot); False otherwise, and off field goals. |
| `is_fadeaway` | Boolean | True when the field-goal attempt's sub_type says fadeaway (Fade Away Jump Shot); False otherwise, and off field goals. |
| `is_running` | Boolean | True when the field-goal attempt's sub_type says running (Running Layup Shot); False otherwise, and off field goals. |
| `is_cutting` | Boolean | True when the field-goal attempt's sub_type says cutting (Cutting Dunk Shot); False otherwise, and off field goals. |
| `is_alley_oop` | Boolean | True when the field-goal attempt's sub_type says alley-oop (Alley Oop Dunk Shot); False otherwise, and off field goals. |
| `is_putback_type` | Boolean | True when the field-goal attempt's sub_type says putback (Putback Layup Shot; the shot's type, not is_putback's timing); False otherwise, and off field goals. |
| `is_tip` | Boolean | True when the field-goal attempt's sub_type says tip (tip, tip-in, tipped) (Tip Dunk Shot); False otherwise, and off field goals. |
| `is_bank` | Boolean | True when the field-goal attempt's sub_type says bank (Driving Floating Bank Jump Shot); False otherwise, and off field goals. |
| `is_reverse` | Boolean | True when the field-goal attempt's sub_type says reverse (Reverse Layup Shot); False otherwise, and off field goals. |
| `is_finger_roll` | Boolean | True when the field-goal attempt's sub_type says finger roll (Finger Roll Layup Shot); False otherwise, and off field goals. |
| `is_assisted` | Boolean | True on a made field goal whose description credits an assist ((X n AST)); False otherwise. |
| `is_blocked` | Boolean | True on a missed field goal whose next row in the event order is a block row; False otherwise. |
| `ft_number` | Int32 | Which free throw of the trip this attempt is (the 1 of Free Throw 1 of 2; 1 on the G League's one-shot Free Throw 2PT); null on technical and other free throws without an n of m, and off free throws. |
| `ft_attempts` | Int32 | Free throws in the trip (the 2 of Free Throw 1 of 2; 1 on the G League's one-shot Free Throw 2PT); null where ft_number is. |
| `ft_kind` | String | Kind of free throw from sub_type: technical, flagrant or regular; null off free throws and on a free throw with no sub_type. |
| `foul_class` | String | Foul class from sub_type, first match wins, the ESPN and NCAA vocabulary: double_technical, defensive_three_seconds, flagrant_2, flagrant_1, transition_take, take, shooting_block, blocking, technical, shooting, charge, offensive, loose_ball, away_from_play, clear_path, double_personal, inbound or personal. Null on non-foul rows and on a foul whose sub_type is blank or names no class. |
| `is_shooting_foul` | Boolean | True on a shooting foul (foul_class shooting or shooting_block); False otherwise, a foul with no class included. |
| `is_offensive_foul` | Boolean | True on an offensive foul or charge; False otherwise, a foul with no class included. |
| `is_flagrant` | Boolean | True on a flagrant 1 or 2 foul; False otherwise, a foul with no class included. |
| `is_technical` | Boolean | True on a technical foul (technical, double technical or defensive three seconds); False otherwise, a foul with no class included. |
| `is_take_foul` | Boolean | True on a take or transition-take foul; False otherwise, a foul with no class included. |
| `is_looseball_foul` | Boolean | True on a loose-ball foul; False otherwise, a foul with no class included. |
| `turnover_type_std` | String | Canonical turnover type from sub_type, the ESPN vocabulary (bad_pass, lost_ball, traveling, shot_clock, offensive_foul, also for a bare Foul, out_of_bounds_bad_pass, out_of_bounds_lost_ball, out_of_bounds_step, backcourt, three_seconds, five_seconds, eight_seconds, ten_seconds, palming, double_dribble, discontinued_dribble, kicked_ball, inbound, lane_violation, jump_ball_violation, illegal_assist, illegal_screen, basket_from_below, too_many_players, excess_timeout, offensive_goaltending or out_of_bounds); unspecified when it names none; null off turnovers. |
| `is_live_ball_turnover` | Boolean | True on a turnover whose next row in the event order is a steal row; False otherwise. |
| `is_team_turnover` | Boolean | True on a turnover charged to the team: a person_id set and either equal to team_id or with team_id 0 (the team's id is in person_id); False otherwise. |
| `violation_type` | String | Violation kind on a Violation row from sub_type: kicked_ball, delay_of_game, defensive_goaltending, lane, double_lane or jump_ball; null on other rows and on a kind not mapped. |
| `timeout_type` | String | Timeout kind: full (Regular), short, official (Official and Official TV) or challenge. Null on other rows and on a kind not mapped (the WNBA's Reset, blank). |
| `challenge_outcome` | String | Ruling of an Instant Replay row from sub_type: overturned (Overturn, the G League's Changed), stands or supported; null off replay rows and on one that names no ruling. |
| `is_ref_review` | Boolean | True on an Instant Replay row that is not a coach's challenge (the referees' own review); False otherwise. |
| `challenge_timeout_retained` | Boolean | False except on a coach's challenge, where it is null: v3 does not say whether the challenger kept its timeout. |
| `is_offensive_rebound` | Boolean | True on a rebound by the team of the last missed shot or free throw in the event order, team rebounds included; False otherwise. Independent of is_deadball_rebound: the dead-ball board after a shooter's non-final miss is their team's, so offensive too. |
| `is_deadball_rebound` | Boolean | True on a rebound after a missed free throw that is not the trip's last (its ft_number below ft_attempts); False otherwise. |
| `is_team_play` | Boolean | True on a rebound, turnover, field goal or free throw credited to the team: a person_id set and either equal to team_id or with team_id 0; False otherwise. |
| `player_fouls` | Int32 | On a foul row, the fouler's personal fouls so far, this one included, from the description's (P4.T3) (the 4); null on other rows and on a foul whose description carries no counter. |
| `team_fouls_period` | Int32 | On a foul row, the fouling team's fouls in the period from the description's (P4.T3) (the 3); null on other rows, on a foul in the penalty ((P2.PN), no count) and on one that ships (P2) only. |
| `in_penalty` | Boolean | On a foul row with a team counter, True when it reads PN ((P2.PN): the fouling team is in the penalty) and False when it reads a count ((P4.T3)); null on other rows and on a foul with no team counter ((P2) only, or none). |
| `official_name` | String | Name of the official stats.nba.com lists on the row, first initial and last name (e.g. J.Goble), read from the end of the description; null when none is named. |
| `assist_player_name` | String | On a made field goal, the assister's name from the description's (Miller 3 AST); null elsewhere and on an unassisted make. |
| `timeouts_remaining_full` | Int32 | On a timeout row, the team's full timeouts left from the description's (Full 6 Short 0) / (Reg.5 Short 0) (the 6 / 5); null elsewhere and when the description carries no counter. |
| `timeouts_remaining_short` | Int32 | On a timeout row, the team's short timeouts left from the description's (Full 6 Short 0) (the 0); null elsewhere and when the description carries no counter. |
| `jump_ball_recoverer_name` | String | On a jump-ball row, the player who gained the tip, from the description's Tip to X; null elsewhere and when none is named. |
| `possession_number` | Int64 | Possession number. |
| `off_player_1` | Int64 | NBA Stats player id of offensive on-court player 1 of 5 during the event. |
| `off_player_2` | Int64 | NBA Stats player id of offensive on-court player 2 of 5 during the event. |
| `off_player_3` | Int64 | NBA Stats player id of offensive on-court player 3 of 5 during the event. |
| `off_player_4` | Int64 | NBA Stats player id of offensive on-court player 4 of 5 during the event. |
| `off_player_5` | Int64 | NBA Stats player id of offensive on-court player 5 of 5 during the event. |
| `def_player_1` | Int64 | NBA Stats player id of defensive on-court player 1 of 5 during the event. |
| `def_player_2` | Int64 | NBA Stats player id of defensive on-court player 2 of 5 during the event. |
| `def_player_3` | Int64 | NBA Stats player id of defensive on-court player 3 of 5 during the event. |
| `def_player_4` | Int64 | NBA Stats player id of defensive on-court player 4 of 5 during the event. |
| `def_player_5` | Int64 | NBA Stats player id of defensive on-court player 5 of 5 during the event. |
| `possession_start_type` | String | How the row's possession began: period_start for a period's first possession; otherwise the last hand-over since the previous possession began: after_made_fg, after_made_ft (not a technical or flagrant free throw, after which the ball stays), after_live_ball_turnover, after_dead_ball_turnover, after_jump_ball, or after_def_rebound for a miss that a player rebounded; after_other_dead_ball when a team rebound won the miss (out of bounds, an inbound) or no hand-over came. A held ball that opens the possession on a team rebound, or with no hand-over, makes it after_jump_ball. Null on a row outside every possession (period rows and the opening jump ball). |
| `is_ato` | Boolean | True on every row of a possession that begins after a team timeout (not an official one) called between the hand-over and the possession's first field-goal attempt, free throw or turnover; False otherwise. Null on a row outside every possession (period rows and the opening jump ball). |
| `seconds_into_possession` | Float64 | Game-clock seconds since the possession began: since the hand-over, the start of the period for period_start, or the rebound or held ball when the possession's first row is one; never negative. Null on a row outside every possession (period rows and the opening jump ball). |
| `is_putback` | Boolean | True on an unassisted field-goal attempt whose previous attempt, rebound, free throw or timeout is a live (not dead-ball) offensive rebound in the same possession at most 3 seconds earlier; False otherwise. |
| `is_and_one` | Boolean | True on a made field goal with a foul by the other team at its clock whose team then shoots the next free throw alone and regular (1 of 1) within 5 seconds, or listed that lone free throw just before the make at the same clock; False when that free throw is a technical or flagrant one, and on other rows. |
| `ft_trip_id` | Int64 | On free-throw rows, the trip, numbered 1, 2, ... in the game by its first row: one team's free throws, each within 5 seconds of the last, split by kind and length, so a technical taken inside a trip is its own trip. Null off free throws. |
| `ft_trip_kind` | String | The trip's kind, on its free-throw rows: technical or flagrant (the free throw says so), and_one, away_from_play, shooting (the other team's foul at that clock is a shooting foul) or bonus (a classed non-shooting foul); null off free throws and when no foul tells the kind. |
| `is_end_period_heave` | Boolean | True on a field-goal attempt with 4 seconds or less left in the period that is typed a heave or comes from 40 feet or more; False on other attempts and off field goals; null on an attempt with no period clock. |
| `is_clutch` | Boolean | True in the last 5:00 of the fourth quarter or of an overtime, with the score within 5 points before the play; False otherwise. |
| `is_foul_to_give` | Boolean | True on a non-shooting defensive foul (personal, take, loose ball, blocking or inbound; never a transition take or clear-path foul) that leaves the fouling team short of the penalty, with 24 seconds or less left in the period; False otherwise. Null on a row with no clock. |
| `is_intentional_foul` | Boolean | True on a non-shooting defensive foul by the trailing team, down 1 to 10 points before the play, in the last 60 seconds of the fourth quarter or of an overtime: the foul to stop the clock, not a call by the officials. False otherwise. Null on a row with no clock. |
| `season` | Int64 | Season year. |

```python
load_nba_stats_pbp(seasons=2025)
```

## load_nba_stats_possessions

Release: [nba_stats_possessions](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_possessions) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_possessions/nba_possessions_{season + 1}.parquet`

:::caution[Coverage]
Read possessions from here, not from the hoopR-nba-stats-data repository: the files committed there are older than this release.
:::

### Returns {#load_nba_stats_possessions-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `possession_number` | Int64 | Possession number. |
| `offense_team_id` | Int64 | Unique identifier for offense team. |
| `defense_team_id` | Int64 | NBA Stats team id of the defending team for the possession. |
| `start_order_index` | Int64 | order_index of the play-by-play event that starts the possession. |
| `end_order_index` | Int64 | order_index of the play-by-play event that ends the possession. |
| `start_seconds_remaining` | Float64 | Seconds remaining in the period when the possession started. |
| `end_seconds_remaining` | Float64 | Seconds remaining in the period when the possession ended. |
| `points` | Int64 | Points the offense scored in the possession (its score step), plus any score it made while on defense since its previous possession (a technical free throw, say), credited here with its shots. |
| `is_second_chance` | Boolean | Whether the row is a second-chance continuation following an offensive rebound. |
| `number_in_period` | Int64 | Sequential possession number for the offense within the period. |
| `possession_start_type` | String | How the possession began (e.g. off a made shot, defensive rebound, turnover, or period start). |
| `count_as_possession` | Boolean | Whether the row counts as a true possession for per-possession rate stats. |
| `fg2a` | Int64 | Two-point field goal attempts during the possession. |
| `fg2m` | Int64 | Two-point field goals made during the possession. |
| `fg3a` | Int64 | Three-point field goal attempts. |
| `fg3m` | Int64 | Three-point field goals made. |
| `fta` | Int64 | Free throw attempts. |
| `ftm` | Int64 | Free throws made. |
| `oreb` | Int64 | Offensive rebounds. |
| `dreb` | Int64 | Defensive rebounds. |
| `tov` | Int64 | Turnovers. |
| `off_player_1` | Int64 | NBA Stats player id of offensive on-court player 1 of 5 for the possession. |
| `off_player_2` | Int64 | NBA Stats player id of offensive on-court player 2 of 5 for the possession. |
| `off_player_3` | Int64 | NBA Stats player id of offensive on-court player 3 of 5 for the possession. |
| `off_player_4` | Int64 | NBA Stats player id of offensive on-court player 4 of 5 for the possession. |
| `off_player_5` | Int64 | NBA Stats player id of offensive on-court player 5 of 5 for the possession. |
| `def_player_1` | Int64 | NBA Stats player id of defensive on-court player 1 of 5 for the possession. |
| `def_player_2` | Int64 | NBA Stats player id of defensive on-court player 2 of 5 for the possession. |
| `def_player_3` | Int64 | NBA Stats player id of defensive on-court player 3 of 5 for the possession. |
| `def_player_4` | Int64 | NBA Stats player id of defensive on-court player 4 of 5 for the possession. |
| `def_player_5` | Int64 | NBA Stats player id of defensive on-court player 5 of 5 for the possession. |
| `lineup_source` | String | Provenance of the on-court lineup identification for the row (how the five-man units were resolved). |
| `season` | Int64 | Season year. |
| `seconds_to_first_shot` | Float64 | Seconds from the change of possession (change_clock) to the possession's first field-goal attempt; null when it has none. |
| `is_transition` | Boolean | True when the possession starts off a made shot, a missed shot or a live-ball turnover, is not its period's first, and gets its first field-goal attempt within 8 seconds. |
| `is_garbage_time` | Boolean | True from the possession where the game goes out of reach to its end: a lead of 25 or more with 10:00 or less left in regulation, 20 with 5:00, or 15 with 2:00 or in overtime, and at most 3 of the 10 starters on the floor. |
| `change_clock` | Float64 | Seconds left in the period at the change of possession (the previous possession's last event; a period's first possession uses its own first event), the moment seconds_to_first_shot counts from. Set on every possession. |
| `first_shot_clock` | Float64 | Seconds left in the period at the possession's first field-goal attempt (change_clock minus seconds_to_first_shot); null when it has no field-goal attempt. |
| `two_for_one` | String | The 2-for-1 choice, null outside the window, a change_clock above 33 and up to 46 seconds. went when the first shot leaves at least 27 seconds, held when not and the possession ends with 24 or fewer left (the opponent can hold for the last shot), other otherwise (an early turnover or foul trip, or an end between 24 and 27). |
| `extra_possession` | Boolean | In the two_for_one window, whether the offense has the ball again after the defense has had it, in the same period, on a possession whose change clock is above 0 (a last-second heave counts; keeping the ball does not); null outside it. |
| `sequence_points` | Int64 | In the two_for_one window, the offense's points on this possession and its later ones in the period; null outside it. |
| `sequence_points_allowed` | Int64 | In the two_for_one window, the defense's points on its possessions after this one in the period; null outside it. |
| `sequence_net` | Int64 | sequence_points minus sequence_points_allowed; null outside the window. |
| `margin_at_change` | Int64 | The offense's score minus the defense's at the change of possession, from the play-by-play running score. Set on every possession, except null for a game whose home side the score cannot tell. |

```python
load_nba_stats_possessions(seasons=2025)
```

## load_nba_stats_game_lineups

Release: [nba_stats_game_lineups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_game_lineups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_game_lineups/nba_lineups_{season + 1}.parquet`
### Returns {#load_nba_stats_game_lineups-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `action_number` | Int64 | Sequential action number within a game (V3 PBP). |
| `order_index` | Int64 | The pbp row's own event order within the game (absent from releases built before the lineups carried it; null where the pbp had no usable row key). One row per pbp row; action_number repeats on paired events (block + miss, steal + turnover), so join the pbp on (game_id, order_index) when both releases come from the same build. |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `home_player_1` | Int64 | NBA Stats player id of the home on-court player 1 of 5 for the row. |
| `home_player_2` | Int64 | NBA Stats player id of the home on-court player 2 of 5 for the row. |
| `home_player_3` | Int64 | NBA Stats player id of the home on-court player 3 of 5 for the row. |
| `home_player_4` | Int64 | NBA Stats player id of the home on-court player 4 of 5 for the row. |
| `home_player_5` | Int64 | NBA Stats player id of the home on-court player 5 of 5 for the row. |
| `away_player_1` | Int64 | NBA Stats player id of the away on-court player 1 of 5 for the row. |
| `away_player_2` | Int64 | NBA Stats player id of the away on-court player 2 of 5 for the row. |
| `away_player_3` | Int64 | NBA Stats player id of the away on-court player 3 of 5 for the row. |
| `away_player_4` | Int64 | NBA Stats player id of the away on-court player 4 of 5 for the row. |
| `away_player_5` | Int64 | NBA Stats player id of the away on-court player 5 of 5 for the row. |
| `season` | Int64 | Season year. |

```python
load_nba_stats_game_lineups(seasons=2025)
```

## load_nba_stats_game_matchups

Release: [nba_stats_game_matchups](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_game_matchups) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_game_matchups/game_matchups_{season + 1}.parquet`
### Returns {#load_nba_stats_game_matchups-returns}

| col_name | type | description |
|---|---|---|
| `off_team_id` | Int64 | Team id of the offensive player. Taken from the payload's team block. |
| `off_team_city` | String | City/market of the offensive player's team ("Indiana"). |
| `off_team_name` | String | Nickname of the offensive player's team ("Pacers") -- pair with `off_team_city` for the full club name. |
| `off_team_tricode` | String | Three-letter abbreviation of the offensive player's team ("IND"). |
| `off_team_slug` | String | URL slug of the offensive player's team ("pacers"). |
| `def_team_id` | Int64 | Team id of the defender, read from the game envelope's homeTeamId/awayTeamId rather than the nested team object, which is 0 on uncovered captures. |
| `side` | String | Which side of the game the row's team was on: "home" or "away". In `game_matchups`, where a row carries two teams, it is the OFFENSIVE player's team (`off_team_id`) -- the defender is always the other side. |
| `off_person_id` | Int64 | stats.nba.com person id of the offensive player -- the one being guarded. |
| `off_first_name` | String | First name of the offensive player. |
| `off_family_name` | String | Family name of the offensive player. |
| `off_name_i` | String | Offensive player's abbreviated display name ("B. Mathurin"). |
| `off_player_slug` | String | URL slug of the offensive player ("bennedict-mathurin"). |
| `off_position` | String | Starting position of the offensive player as the payload reports it; empty for players who did not start. |
| `off_comment` | String | Availability note on the offensive player (DNP reason); empty when they played. |
| `off_jersey_num` | String | Jersey number of the offensive player, as a string (it can carry a leading zero, e.g. "00"). |
| `def_person_id` | Int64 | stats.nba.com person id of the defender guarding the offensive player. |
| `def_first_name` | String | First name of the defender. |
| `def_family_name` | String | Family name of the defender. |
| `def_name_i` | String | Defender's abbreviated display name ("J. Allen"). |
| `def_player_slug` | String | URL slug of the defender ("jarrett-allen"). |
| `def_jersey_num` | String | Jersey number of the defender, as a string (it can carry a leading zero). |
| `matchup_minutes` | String | Time the pair were matched up, as the payload's MM:SS string; use `matchup_minutes_sort` for arithmetic. |
| `matchup_minutes_sort` | Float64 | The same matchup time in seconds, as a float -- the sortable/summable form. |
| `partial_possessions` | Float64 | Possessions credited to the matchup. Fractional because a possession is split across every defender who guarded the ball-handler during it, which is why matchup counting stats do not sum exactly to a player's game totals. |
| `percentage_defender_total_time` | Float64 | Share of the defender's floor time spent guarding this offensive player. |
| `percentage_offensive_total_time` | Float64 | Share of the offensive player's floor time spent guarded by this defender. |
| `percentage_total_time_both_on` | Float64 | Share of the time both players were on the floor together that they were matched up. |
| `switches_on` | Int64 | Times the defense switched this defender onto the offensive player. |
| `player_points` | Int64 | Points the offensive player scored while guarded by this defender. |
| `team_points` | Int64 | Points the offensive player's team scored while this matchup was on. |
| `matchup_assists` | Int64 | Assists by the offensive player while guarded by this defender. |
| `matchup_potential_assists` | Int64 | Passes by the offensive player that would have been assists had the shot fallen, while guarded by this defender. |
| `matchup_turnovers` | Int64 | Turnovers by the offensive player while guarded by this defender. |
| `matchup_blocks` | Int64 | Shots by the offensive player blocked by this defender. |
| `matchup_field_goals_made` | Int64 | Field goals made by the offensive player against this defender. |
| `matchup_field_goals_attempted` | Int64 | Field goals attempted by the offensive player against this defender. |
| `matchup_field_goals_percentage` | Float64 | Field-goal percentage of the offensive player against this defender. |
| `matchup_three_pointers_made` | Int64 | Three-pointers made by the offensive player against this defender. |
| `matchup_three_pointers_attempted` | Int64 | Three-pointers attempted by the offensive player against this defender. |
| `matchup_three_pointers_percentage` | Float64 | Three-point percentage of the offensive player against this defender. |
| `help_blocks` | Int64 | Blocks by this defender on the offensive player when helping off another assignment rather than as the primary defender. |
| `help_field_goals_made` | Int64 | Field goals the offensive player made against this defender in help defense. |
| `help_field_goals_attempted` | Int64 | Field goals the offensive player attempted against this defender in help defense. |
| `help_field_goals_percentage` | Float64 | Field-goal percentage allowed by this defender in help defense. |
| `matchup_free_throws_made` | Int64 | Free throws made by the offensive player on trips drawn against this defender. |
| `matchup_free_throws_attempted` | Int64 | Free throws attempted by the offensive player on trips drawn against this defender. |
| `shooting_fouls` | Int64 | Shooting fouls committed by this defender on the offensive player. |
| `game_id` | String | Unique game identifier. |
| `season` | Int32 | Season year. |
| `season_type_id` | String | Season-type digit: the 3rd character of game_id (and the leading digit of season_id). 1 = preseason, 2 = regular season, 3 = All-Star, 4 = playoffs, 5 = play-in, 6 = NBA Cup final, 9 = international. |

```python
load_nba_stats_game_matchups(seasons=2025)
```

## load_nba_stats_injury_report

Release: [nba_stats_injury_report](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_injury_report) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_injury_report/injury_report_{season + 1}.parquet`
### Returns {#load_nba_stats_injury_report-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season as its ENDING year (2026 = the 2025-26 season), the published asset's stamp. |
| `report_datetime` | Datetime(time_unit='us', time_zone=None) | Publish time of the report version the row comes from (US Eastern, naive). The league re-publishes the report through the day, so a listing repeats once per version. |
| `game_date` | Date | Game date as the report prints it (US Eastern). |
| `game_time` | String | Tip time as the report prints it ("07:30 (ET)", no AM/PM). |
| `report_matchup` | String | Game as the report prints it, away@home tricodes ("CLE@ATL"). |
| `away_team_abbr` | String | Away team tricode as the report prints it. |
| `home_team_abbr` | String | Home team tricode as the report prints it. |
| `team` | String | Team the listing belongs to, full name as printed ("Cleveland Cavaliers"). |
| `report_player_name` | String | Player as the report prints it, "Last, First" ("James, LeBron"); null on a team's NOT YET SUBMITTED row. |
| `current_status` | String | Listed status in that version: Available, Probable, Questionable, Doubtful or Out; null on a NOT YET SUBMITTED row. |
| `reason` | String | Reason as printed ("Injury/Illness - Left Ankle; Sprain"); "NOT YET SUBMITTED" for a team that had not filed by that version. |
| `category` | String | Category column of the early report format; last printed 2019-11-14, null after. |
| `previous_status` | String | Previous Status column of the early report format; last printed 2019-12-17, null after. |
| `game_id` | String | stats.nba.com game id, joined on the game date and tricodes; null for a game postponed off its printed date, a playoff game that was not needed, or a Summer League game. |
| `team_id` | Int64 | stats.nba.com team id of the listing's team, from its printed name. |
| `person_id` | Int64 | stats.nba.com person id matched from the printed name (see match_method); null when unmatched. |
| `match_method` | String | How person_id was matched: exact (full name on the team's boxscores that season), family (family name and first initial, unique on the team), league (name unique league-wide that season), roster (name on the team's roster, which lists players who have not played), or null. |

```python
load_nba_stats_injury_report(seasons=2025)
```

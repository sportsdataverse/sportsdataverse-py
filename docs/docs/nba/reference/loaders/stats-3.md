---
title: "NBA dataset loaders — Stats: team–shot"
sidebar_label: "Stats: team–shot"
sidebar_position: 8
description: "NBA dataset loaders — Stats: team–shot — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# NBA dataset loaders — Stats: team–shot

## load_nba_stats_team_boxscores

Release: [nba_stats_team_boxscores](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_team_boxscores) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_team_boxscores/team_boxscores_{season + 1}.parquet`

:::caution[Coverage]
Regular season, playoffs, play-in and NBA Cup final only: no preseason or All-Star games. The 2012-13 file has two blank rows with team_id 0 for game 0021201214, which was canceled and never played.
:::

### Returns {#load_nba_stats_team_boxscores-returns}

| col_name | type | description |
|---|---|---|
| `team_id` | Int64 | Unique team identifier. |
| `team_city` | String | City/market of the team ("Indiana"); pair with `team_name` for the full club name. |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `team_tricode` | String | Three-letter team code (e.g. 'LAS' / 'NYL'). |
| `team_slug` | String | URL slug of the team ("pacers"). |
| `side` | String | Side label (e.g. 'home', 'away', or 'overUnder'). |
| `minutes` | String | Minutes played, formatted MM:SS (V3 PT-duration parsed) or decimal minutes (V2). |
| `field_goals_made` | Int64 | Field goals made (2-pt + 3-pt). |
| `field_goals_attempted` | Int64 | Field goal attempts (2-pt + 3-pt). |
| `field_goals_percentage` | Float64 | Field goal percentage (0-1 decimal). |
| `three_pointers_made` | Int64 | Three-point field goals made. |
| `three_pointers_attempted` | Int64 | Three-point field goal attempts. |
| `three_pointers_percentage` | Float64 | Three-point field goal percentage (0-1 decimal). |
| `free_throws_made` | Int64 | Free throws made. |
| `free_throws_attempted` | Int64 | Free throw attempts. |
| `free_throws_percentage` | Float64 | Free throw percentage (0-1 decimal). |
| `rebounds_offensive` | Int64 | Offensive rebounds. |
| `rebounds_defensive` | Int64 | Defensive rebounds. |
| `rebounds_total` | Int64 | Total rebounds. |
| `assists` | Int64 | Total assists. |
| `steals` | Int64 | Total steals. |
| `blocks` | Int64 | Total blocks. |
| `turnovers` | Int64 | Total turnovers. |
| `fouls_personal` | Int64 | Personal fouls. |
| `points` | Int64 | Points scored. |
| `plus_minus_points` | Float64 | Plus/minus point differential while on court. |
| `game_id` | String | Unique game identifier. |
| `season` | Int32 | Season year. |
| `season_type_id` | String | Season-type digit: the 3rd character of game_id (and the leading digit of season_id). 1 = preseason, 2 = regular season, 3 = All-Star, 4 = playoffs, 5 = play-in, 6 = NBA Cup final, 9 = international. |

```python
load_nba_stats_team_boxscores(seasons=2025)
```

## load_nba_stats_team_season_stats

Release: [nba_stats_team_season_stats](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_team_season_stats) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_team_season_stats/team_season_stats_{season + 1}.parquet`
### Returns {#load_nba_stats_team_season_stats-returns}

| col_name | type | description |
|---|---|---|
| `team_id` | Int64 | Unique team identifier. |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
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
| `opp_pts_off_tov` | Float64 | Opponent points scored off opponent turnovers allowed over the split. |
| `opp_pts_2nd_chance` | Float64 | Opponent second-chance points allowed over the split. |
| `opp_pts_fb` | Float64 | Opponent fast-break points allowed over the split. |
| `opp_pts_paint` | Float64 | Opponent points in the paint allowed over the split. |
| `opp_pts_off_tov_rank` | Int64 | League rank of the row's opponent points scored off opponent turnovers for the season and split. |
| `opp_pts_2nd_chance_rank` | Int64 | League rank of the row's opponent second-chance points for the season and split. |
| `opp_pts_fb_rank` | Int64 | League rank of the row's opponent fast-break points for the season and split. |
| `opp_pts_paint_rank` | Int64 | League rank of the row's opponent points in the paint for the season and split. |
| `fta_rate` | Float64 | The team's free-throw attempts per field-goal attempt, as a decimal. Filled on measure_type "four-factors" rows only, from the 2026-27 file on. |
| `opp_efg_pct` | Float64 | Opponents' effective field-goal percentage, as a decimal (made threes count one and a half times). Filled on measure_type "four-factors" rows only, from the 2026-27 file on. |
| `opp_fta_rate` | Float64 | Opponents' free-throw attempts per field-goal attempt, as a decimal. Filled on measure_type "four-factors" rows only, from the 2026-27 file on. |
| `opp_tov_pct` | Float64 | Opponents' turnovers per possession, as a decimal. Filled on measure_type "four-factors" rows only, from the 2026-27 file on. |
| `opp_oreb_pct` | Float64 | Share of available offensive rebounds the opponents get, as a decimal. Filled on measure_type "four-factors" rows only, from the 2026-27 file on. |
| `fta_rate_rank` | Int64 | League rank of the row's fta_rate; 1 is the highest. Filled on measure_type "four-factors" rows only, from the 2026-27 file on. |
| `opp_efg_pct_rank` | Int64 | League rank of the row's opp_efg_pct; 1 is the lowest. Filled on measure_type "four-factors" rows only, from the 2026-27 file on. |
| `opp_fta_rate_rank` | Int64 | League rank of the row's opp_fta_rate; 1 is the lowest. Filled on measure_type "four-factors" rows only, from the 2026-27 file on. |
| `opp_tov_pct_rank` | Int64 | League rank of the row's opp_tov_pct; 1 is the highest. Filled on measure_type "four-factors" rows only, from the 2026-27 file on. |
| `opp_oreb_pct_rank` | Int64 | League rank of the row's opp_oreb_pct; 1 is the lowest. Filled on measure_type "four-factors" rows only, from the 2026-27 file on. |
| `pts_off_tov` | Float64 | Points scored off opponent turnovers over the split. |
| `pts_2nd_chance` | Float64 | Second-chance points over the split. |
| `pts_fb` | Float64 | Fast-break points over the split. |
| `pts_paint` | Float64 | Points in the paint over the split. |
| `pts_off_tov_rank` | Int64 | League rank of the row's points scored off opponent turnovers for the season and split. |
| `pts_2nd_chance_rank` | Int64 | League rank of the row's second-chance points for the season and split. |
| `pts_fb_rank` | Int64 | League rank of the row's fast-break points for the season and split. |
| `pts_paint_rank` | Int64 | League rank of the row's points in the paint for the season and split. |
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
load_nba_stats_team_season_stats(seasons=2025)
```

## load_nba_stats_dunk_scores

Release: [nba_stats_dunk_scores](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_dunk_scores) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_dunk_scores/dunk_scores_{season + 1}.parquet`

:::caution[Coverage]
One row per dunk that stats.nba.com's dunkscoreleaders endpoint (nba.com Inside the Game) lists, every dunk rather than a leaderboard, built by hoopR-nba-stats-data stage 26 with columns renamed to snake_case. Assets exist for END years 2025-2027, so seasons 2024-2026 (2024-25 through 2026-27); nba.com serves no earlier season, and a season with no asset is skipped. event_num is not a unique key: in 2026-27, 21 (game_id, event_num) pairs carry two different dunks by the same player, and one dunk appears twice as identical rows. Ids are returned as published (no casts).
:::

### Returns {#load_nba_stats_dunk_scores-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season as its END year (2027 = the 2026-27 season), matching the asset filename; the loader's seasons argument is the START year, so seasons=2026 returns season 2027 (Int64). |
| `season_type` | String | Season type of the capture as the raw store's slug: regular-season or playoffs (playin / ist if ever captured); the 2026-27 asset holds regular-season rows only so far. |
| `game_id` | String | stats.nba.com game id as the zero-padded 10-character String ("0022600001"); its third character is the season type (2 = regular season). |
| `game_date` | Date | Game date (calendar date, US Eastern), parsed from nba.com's M/D/YYYY string to a Date. |
| `matchup` | String | Game matchup as "AWAY @ HOME" ("ORL @ CLE"), the same string on both teams' dunks; one 2026-27 game (0022600189) reads "DEN vs. IND" instead. |
| `period` | Int64 | Period of the dunk (1-4; 5 and up are overtimes). |
| `game_clock_time` | String | Game clock (time left in the period) at the dunk: "M:SS", or "SS.s" inside the last minute ("30.4"). |
| `event_num` | Int64 | stats.nba.com play-by-play event number of the dunk within the game. Not unique: 21 (game_id, event_num) pairs in 2026-27 carry two different dunks by the same player. |
| `player_id` | Int64 | stats.nba.com person id of the dunker (Int64); joins player_id / person_id in the other nba_stats_* loaders. |
| `player_name` | String | Dunker's display name ("P.J. Washington"); first_name + " " + last_name on every 2026-27 row. |
| `first_name` | String | Dunker's first name as nba.com ships it. |
| `last_name` | String | Dunker's last name as nba.com ships it. |
| `team_id` | Int64 | stats.nba.com team id of the dunker's team (Int64, e.g. 1610612737 = Atlanta Hawks). |
| `team_name` | String | Nickname of the dunker's team ("Hawks"). |
| `team_city` | String | City or region of the dunker's team ("Atlanta", "LA"). |
| `team_abbreviation` | String | Three-letter abbreviation of the dunker's team ("ATL"). |
| `dunk_score` | Float64 | nba.com's dunk score (unpublished formula), built from the jump, power, style and defensive-contest subscores; not capped at 100 (11.9-120.1 in 2026-27). |
| `jump_subscore` | Float64 | Jump component of dunk_score, on nba.com's 0-100 scale (4.8-92.7 in 2026-27). |
| `power_subscore` | Float64 | Power component of dunk_score, on nba.com's 0-100 scale (4.4-99.9 in 2026-27). |
| `style_subscore` | Float64 | Style component of dunk_score, on nba.com's 0-100 scale (20.3-94.4 in 2026-27). |
| `defensive_contest_subscore` | Float64 | Defensive-contest component of dunk_score, 0-100; 0 on 1,404 of 3,226 2026-27 dunks (no contest). |
| `max_ball_height` | Float64 | nba.com's maxBallHeight, passed through: highest point the ball reached on the dunk; unit not published (10.3-11.9 in 2026-27, consistent with feet above a 10-ft rim). |
| `ball_speed_through_rim` | Float64 | nba.com's ballSpeedThroughRim, passed through: speed of the ball through the rim; unit not published (2.4-39.3 in 2026-27). |
| `player_vertical` | Float64 | nba.com's playerVertical, passed through: the dunker's vertical leap; unit not published (9.5-41.5 in 2026-27, consistent with inches). |
| `hang_time` | Float64 | nba.com's hangTime, passed through: time the dunker was in the air (0.18-0.70 in 2026-27, consistent with seconds). |
| `takeoff_distance` | Float64 | nba.com's takeoffDistance, passed through: the dunker's distance from the basket at takeoff; unit not published (0.3-10.4 in 2026-27, consistent with feet). |
| `reverse_dunk` | Boolean | True when nba.com flags the dunk as a reverse (33 of 3,226 in 2026-27). |
| `dunk360` | Boolean | True when nba.com flags a 360 dunk; false on every 2026-27 row. |
| `through_the_legs` | Boolean | True when nba.com flags a through-the-legs dunk; false on every 2026-27 row. |
| `alley_oop` | Boolean | True when the dunk finished an alley-oop pass; passer_id is set on exactly these rows. |
| `tip_in` | Boolean | True when the dunk put back a missed shot; shooter_id is set on exactly these rows. |
| `self_oop` | Boolean | True when the dunker threw the lob to himself; false on every 2026-27 row. |
| `player_rotation` | Float64 | nba.com's playerRotation, passed through: the dunker's body rotation in the air, in degrees per sdv-py's dunkscoreleaders docs (1.1-169.2 in 2026-27). |
| `player_lateral_speed` | Float64 | nba.com's playerLateralSpeed, passed through: the dunker's sideways speed; unit not published (0.09-11.4 in 2026-27). |
| `ball_distance_traveled` | Float64 | nba.com's ballDistanceTraveled, passed through: distance the ball moved during the dunk motion; unit not published (0-6.7 in 2026-27). |
| `ball_reach_back` | Float64 | nba.com's ballReachBack, passed through: how far the dunker drew the ball back; unit not published (0-2.8; 0 on 2,320 of 3,226 2026-27 dunks). |
| `total_ball_acceleration` | Float64 | nba.com's totalBallAcceleration, passed through: the ball's acceleration through the dunk; unit not published (0-2.3 in 2026-27). |
| `dunking_hand` | String | Hand that dunked: left, right or both. |
| `jumping_foot` | String | Takeoff foot: left, right or both. |
| `pass_length` | Float64 | nba.com's passLength, passed through: length of the alley-oop pass (0-55.5 in 2026-27, consistent with feet); 0 on every dunk without a passer. |
| `catching_hand` | String | Hand that caught the pass or tip: left, right or both on alley-oop and tip-in dunks; an empty string on every other dunk. |
| `catch_distance` | Float64 | nba.com's catchDistance, passed through: the dunker's distance at the catch (0-6.2 in 2026-27, consistent with feet); 0 unless alley_oop or tip_in. |
| `lateral_catch_distance` | Float64 | nba.com's lateralCatchDistance, passed through: the sideways part of catch_distance (never larger than it); 0 unless alley_oop or tip_in. |
| `passer_id` | Int64 | stats.nba.com person id of the alley-oop passer (Int64); null on every other dunk (nba.com's 0 is published as null). |
| `passer_name` | String | Alley-oop passer's display name; null when passer_id is null. |
| `passer_first_name` | String | Alley-oop passer's first name; null when passer_id is null. |
| `passer_last_name` | String | Alley-oop passer's last name; null when passer_id is null. |
| `pass_release_point` | String | Where the alley-oop pass left the passer's hand, as one "x,y,z" string ("354.306,-119.176,100.444"); unit not published; an empty string (not null) when there is no passer. |
| `shooter_id` | Int64 | stats.nba.com person id of the player whose missed shot the dunk tipped in (Int64); null unless tip_in (nba.com's 0 is published as null). |
| `shooter_name` | String | Display name of the player whose miss was tipped in; null when shooter_id is null. |
| `shooter_first_name` | String | First name of the player whose miss was tipped in; null when shooter_id is null. |
| `shooter_last_name` | String | Last name of the player whose miss was tipped in; null when shooter_id is null. |
| `shot_release_point` | String | Where the tipped shot left the shooter's hand, as one "x,y,z" string; unit not published; an empty string (not null) unless tip_in. |
| `shot_length` | Float64 | nba.com's shotLength, passed through: distance of the missed shot that was tipped in (up to 30.8 in 2026-27, consistent with feet); 0 unless tip_in. |
| `defensive_contest_level` | Float64 | nba.com's defensiveContestLevel, passed through: how hard the dunk was contested (0-91.6 in 2026-27); it tracks defensive_contest_subscore closely (correlation 0.995). |
| `possible_attempted_charge` | Boolean | True when nba.com flags that a defender may have tried to draw a charge (2 of 3,226 in 2026-27). |
| `video_available` | Boolean | True when nba.com has a video clip of the dunk (3,218 of 3,226 in 2026-27). |

```python
load_nba_stats_dunk_scores(seasons=2026)
```

## load_nba_stats_game_report_moments

Release: [nba_stats_game_report_moments](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_game_report_moments) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_game_report_moments/game_report_moments_{season + 1}.parquet`

:::caution[Coverage]
One row per defining moment (five per game, four on a few) in nba.com's Inside the Game postgame report (www.nba.com/inside-the-game/blueprint/{game_id}), parsed by sdv-py's parse_nba_game_report and published by hoopR-nba-stats-data stage 29. Reports exist from 2026-27 only, so the one asset is season 2027 (seasons=2026); every finished game is covered, preseason and the NBA Cup final included. Ids are returned as published (no casts).
:::

### Returns {#load_nba_stats_game_report_moments-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | String | stats.nba.com game id as the zero-padded 10-character String ("0022600001"); the reports cover preseason (001...), regular-season (002...) and NBA Cup final (006...) games. |
| `season` | Int64 | Season as its END year (2027 = the 2026-27 season), matching the asset filename; the loader's seasons argument is the START year, so seasons=2026 returns season 2027 (Int64). |
| `rank` | Int64 | Order of the moment in the report, 1-5 (four moments on 12 of 411 2026-27 games). |
| `guid` | String | nba.com's video id (UUID) of the moment's clip; unique per row. |
| `title` | String | Headline of the moment ("Saddiq Bey Finds the Mark from Three"). |
| `summary` | String | nba.com's generated one-sentence write-up of the play. |
| `category` | String | nba.com's label for the moment: Scoring (1,878 of 2,043 in 2026-27), Highlight, Momentum, Clutch, Defense, Creation or Milestone. |
| `event_num` | Int64 | stats.nba.com play-by-play event number of the moment's play within the game. |
| `player_id` | Int64 | stats.nba.com person id of the moment's player (Int64). |
| `play_list_url` | String | HLS (.m3u8) master playlist URL of the clip on videos.nba.com. |
| `large_url` | String | MP4 URL of the clip's large rendition (1280x720). |
| `large_hls` | String | HLS (.m3u8) URL of the clip's large rendition (3500 kbps, 1280x720). |
| `large_thumbnail` | String | Thumbnail image (JPG) URL of the clip's large rendition. |
| `large_duration` | Int64 | Clip length in milliseconds (4,266-31,166 in 2026-27); the same value in all three renditions. |
| `medium_url` | String | MP4 URL of the clip's medium rendition (960x540). |
| `medium_hls` | String | HLS URL of the clip's medium rendition; an empty string on every 2026-27 row. |
| `medium_thumbnail` | String | Thumbnail image (JPG) URL of the clip's medium rendition. |
| `medium_duration` | Int64 | Clip length in milliseconds (4,266-31,166 in 2026-27); the same value in all three renditions. |
| `small_url` | String | MP4 URL of the clip's small rendition (320x180). |
| `small_hls` | String | HLS URL of the clip's small rendition; an empty string on every 2026-27 row. |
| `small_thumbnail` | String | Thumbnail image (JPG) URL of the clip's small rendition. |
| `small_duration` | Int64 | Clip length in milliseconds (4,266-31,166 in 2026-27); the same value in all three renditions. |

```python
load_nba_stats_game_report_moments(seasons=2026)
```

## load_nba_stats_game_report_shots

Release: [nba_stats_game_report_shots](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_game_report_shots) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_game_report_shots/game_report_shots_{season + 1}.parquet`

:::caution[Coverage]
One row per shot in nba.com's Inside the Game postgame report (its shot_difficulty module: every field-goal attempt, no qualifier), with the closest defender, tracking attributes and nba.com's expected FG%, parsed by sdv-py's parse_nba_game_report and published by hoopR-nba-stats-data stage 27. Reports exist from 2026-27 only (one asset, season 2027, seasons=2026), preseason and the NBA Cup final included; preseason games against non-NBA clubs carry non-NBA team and person ids (team 50015 = London Lions). Ten shots appear twice as identical rows in 2026-27. Ids are returned as published (no casts).
:::

### Returns {#load_nba_stats_game_report_shots-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | String | stats.nba.com game id as the zero-padded 10-character String ("0022600001"); the reports cover preseason (001...), regular-season (002...) and NBA Cup final (006...) games. |
| `season` | Int64 | Season as its END year (2027 = the 2026-27 season), matching the asset filename; the loader's seasons argument is the START year, so seasons=2026 returns season 2027 (Int64). |
| `period` | Int64 | Period of the shot (1-4; 5 and up are overtimes). |
| `game_clock` | String | Game clock (time left in the period) at the shot, "M:SS". |
| `shot_clock` | Float64 | Shot clock at the shot, in seconds (0-24). |
| `shot_type` | String | Point value of the attempt: 2pt or 3pt. |
| `home_score` | Int64 | Home team's score after the shot (a made shot is counted). |
| `away_score` | Int64 | Away team's score after the shot (a made shot is counted). |
| `shot_made` | Boolean | True when the shot went in; equals shot_result == MADE on every row. |
| `featured` | Boolean | nba.com's featured flag on the shot; true on every 2026-27 row. |
| `shooter_player_id` | Int64 | stats.nba.com person id of the shooter (Int64); non-NBA ids appear for non-NBA clubs' players in preseason. |
| `shooter_first_name` | String | Shooter's first name. |
| `shooter_last_name` | String | Shooter's last name. |
| `shooter_name_i` | String | Shooter's first initial and last name ("S. Gilgeous-Alexander"). |
| `shooter_team_id` | Int64 | stats.nba.com team id of the shooter's team (Int64; 50015 = London Lions in a 2026 preseason game). |
| `shooter_team_city` | String | City or region of the shooter's team ("Oklahoma City", "LA"). |
| `shooter_team_name` | String | Nickname of the shooter's team ("Thunder"). |
| `shooter_team_abbreviation` | String | Three-letter abbreviation of the shooter's team ("OKC"). |
| `defender_player_id` | Int64 | stats.nba.com person id of the closest defender at the release (Int64); always on the other team. |
| `defender_first_name` | String | Closest defender's first name. |
| `defender_last_name` | String | Closest defender's last name. |
| `defender_name_i` | String | Closest defender's first initial and last name. |
| `defender_team_id` | Int64 | stats.nba.com team id of the closest defender's team (Int64). |
| `defender_team_city` | String | City or region of the closest defender's team. |
| `defender_team_name` | String | Nickname of the closest defender's team. |
| `defender_team_abbreviation` | String | Three-letter abbreviation of the closest defender's team. |
| `contest_distance` | Float64 | nba.com's attributes.contestDistance, passed through: distance from the closest defender to the shooter at the release; unit not published (median 34.9, max 749.5 in 2026-27). |
| `contest_height` | Float64 | nba.com's attributes.contestHeight, passed through: height of the closest defender's contest at the release; unit not published (median 92.1, -1.1 to 131.5 in 2026-27). |
| `shot_vertical` | Float64 | nba.com's attributes.shotVertical, passed through: the shooter's vertical rise on the shot; unit not published (0-40.9 in 2026-27, 0 on 1,249 shots). |
| `shooter_speed` | Float64 | nba.com's attributes.shooterSpeed, passed through: the shooter's speed going into the shot; unit not published (median 2.8, max 23.8 in 2026-27). |
| `shot_distance` | Float64 | nba.com's attributes.shotDistance, passed through: tracked distance of the shot from the basket (0-89.5 in 2026-27, consistent with feet). It does not always agree with shot_type (88 threes under 22 and 182 twos over 24 in 2026-27). |
| `release_time` | Float64 | nba.com's attributes.releaseTime, passed through (0-1.0 in 2026-27, consistent with seconds); 0 on 42% of 2026-27 shots. |
| `shot_result` | String | Outcome of the shot as nba.com ships it: MADE or MISS. |
| `exp_fg_pct` | Float64 | nba.com's expected field-goal percentage for the shot (0-1), from its shot quality model; compare with shot_made. |
| `ngss_event_id` | Int64 | nba.com tracking (NGSS) event id of the shot within the game; 11 (game_id, ngss_event_id) pairs repeat in 2026-27, 10 of them identical duplicate rows. |
| `x` | Float64 | Court x of the shot as the report ships it, in the report's own units (-250 to 250 in 2026-27). |
| `y` | Float64 | Court y of the shot as the report ships it, in the report's own units (-52 to 759 in 2026-27). |

```python
load_nba_stats_game_report_shots(seasons=2026)
```

## load_nba_stats_game_report_spotlights

Release: [nba_stats_game_report_spotlights](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_game_report_spotlights) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_game_report_spotlights/game_report_spotlights_{season + 1}.parquet`

:::caution[Coverage]
One row per game x spotlight module (gravity, leverage, defensive) x side in nba.com's Inside the Game postgame report: one spotlighted player per team per module, with only that module's columns filled. Parsed by sdv-py's parse_nba_game_report and published by hoopR-nba-stats-data stage 28; reports exist from 2026-27 only (one asset, season 2027, seasons=2026), preseason and the NBA Cup final included. 38 of 416 2026-27 games (preseason and regular season, plus the NBA Cup final) have no gravity rows. leverage_overall is on two scales: most rows are a tenth of the figure the write-up quotes, but 39 rows from 20 early-preseason games already carry the quoted figure (up to 6.78), and 40 other early-preseason leverage rows have no write-up to compare. Ids are returned as published (no casts).
:::

### Returns {#load_nba_stats_game_report_spotlights-returns}

| col_name | type | description |
|---|---|---|
| `game_id` | String | stats.nba.com game id as the zero-padded 10-character String ("0022600001"); the reports cover preseason (001...), regular-season (002...) and NBA Cup final (006...) games. |
| `season` | Int64 | Season as its END year (2027 = the 2026-27 season), matching the asset filename; the loader's seasons argument is the START year, so seasons=2026 returns season 2027 (Int64). |
| `module` | String | Spotlight module of the row: gravity, leverage or defensive. Only that module's columns are filled; the others are null. |
| `side` | String | Side of the game of the spotlighted player's team: home or away. |
| `team_id` | Int64 | stats.nba.com team id of the spotlighted player's team (Int64; the defender's team on defensive rows; 50015 = London Lions in a 2026 preseason game). |
| `player_id` | Int64 | stats.nba.com person id of the spotlighted player (Int64); the defender on defensive rows. |
| `player_first_name` | String | Spotlighted player's first name. |
| `player_last_name` | String | Spotlighted player's last name. |
| `player_jersey` | String | Spotlighted player's jersey number as text; null on every defensive row and on 40 leverage rows. |
| `player_position` | String | Spotlighted player's listed position ("PG", "F-C"); null on every defensive row and on some gravity and leverage rows. |
| `summary` | String | nba.com's generated write-up of the spotlight; null on 40 leverage rows in 2026-27. |
| `gravity_overall` | Float64 | Gravity rows: the player's average Gravity in the game, the defensive attention drawn beyond what nba.com's model expects (it matches the write-up's figure to one decimal on 752 of 756 2026-27 rows). |
| `gravity_on_ball_perimeter` | Float64 | Gravity rows: Gravity drawn with the ball on the perimeter (more than 20 feet out, per sdv-py's game-report docs); can be negative. |
| `gravity_off_ball_perimeter` | Float64 | Gravity rows: Gravity drawn without the ball on the perimeter (more than 20 feet out). |
| `gravity_on_ball_interior` | Float64 | Gravity rows: Gravity drawn with the ball in the interior (inside 20 feet); can be negative. |
| `gravity_off_ball_interior` | Float64 | Gravity rows: Gravity drawn without the ball in the interior (inside 20 feet); can be negative. |
| `gravity_frames_total` | Int64 | Gravity rows: tracking frames behind the player's gravity heat maps. |
| `gravity_frames_on_ball` | Int64 | Gravity rows: of gravity_frames_total, the frames with the player holding the ball. |
| `gravity_heat_maps` | String | Gravity rows: the report's heat maps as a JSON string (grid, shape, extent, vmax and encoding per map) as the page ships them. |
| `leverage_overall` | Float64 | Leverage rows: the player's Total Leverage in the game (nba.com's model, unpublished formula). Most rows are a tenth of the figure the write-up quotes; 39 early-preseason rows are already on the quoted scale (up to 6.78). |
| `leverage_shooting` | Float64 | Leverage rows: leverage credited to shooting. The five components need not sum to leverage_overall. |
| `leverage_creation` | Float64 | Leverage rows: leverage credited to creation (self-created shots, assists and potential assists). |
| `leverage_on_ball_defense` | Float64 | Leverage rows: leverage credited to on-ball defense; can be negative. |
| `leverage_rebounding` | Float64 | Leverage rows: leverage credited to rebounding (0 or positive in 2026-27). |
| `leverage_turnovers` | Float64 | Leverage rows: leverage credited to turnovers; 0 or negative (turnovers cost value). |
| `matchup_player_id` | Int64 | Defensive rows: stats.nba.com person id of the opponent the spotlighted defender guarded (Int64). |
| `matchup_player_first_name` | String | Defensive rows: guarded opponent's first name. |
| `matchup_player_last_name` | String | Defensive rows: guarded opponent's last name. |
| `matchup_team_id` | Int64 | Defensive rows: stats.nba.com team id of the guarded opponent's team (Int64); always the other team. |
| `matchup_time` | String | Defensive rows: tracked time the defender spent on that opponent, "M:SS". |
| `total_defense_time` | String | Defensive rows: the defender's total tracked defensive time in the game, "M:SS". |
| `matchup_player_points` | Int64 | Defensive rows: points the guarded opponent scored on field goals in the matchup. |
| `matchup_team_points` | Int64 | Defensive rows: points the opponent's team scored on field goals while the defender guarded that player. |
| `matchup_fgm` | Int64 | Defensive rows: guarded opponent's field goals made in the matchup. |
| `matchup_fga` | Int64 | Defensive rows: guarded opponent's field-goal attempts in the matchup (3 or more on every 2026-27 row). |
| `matchup_fg_pct` | Float64 | Defensive rows: matchup_fgm / matchup_fga as a decimal (0-1). |
| `matchup_fg3m` | Int64 | Defensive rows: guarded opponent's three-pointers made in the matchup. |
| `matchup_fg3a` | Int64 | Defensive rows: guarded opponent's three-point attempts in the matchup. |
| `matchup_fg3_pct` | Float64 | Defensive rows: matchup_fg3m / matchup_fg3a as a decimal (0-1). |
| `matchup_assists` | Int64 | Defensive rows: guarded opponent's assists in the matchup. |

```python
load_nba_stats_game_report_spotlights(seasons=2026)
```

## load_nba_stats_handle_scores

Release: [nba_stats_handle_scores](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_handle_scores) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_handle_scores/handle_scores_{season + 1}.parquet`

:::caution[Coverage]
One row per handle (a ball handler's possession segment) that stats.nba.com's handlescore endpoint serves, behind nba.com's Inside the Game handle score page; only handles scoring 60 or more are served. Built by hoopR-nba-stats-data stage 25, with the clip's VIDEO_DATA flattened into video_* columns. Assets exist for END years 2026-2027, so seasons 2025-2026 (2025-26 and 2026-27); nba.com serves no earlier season, and a season with no asset is skipped. Ids are returned as published (no casts).
:::

### Returns {#load_nba_stats_handle_scores-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season as its END year (2027 = the 2026-27 season), matching the asset filename; the loader's seasons argument is the START year, so seasons=2026 returns season 2027 (Int64). |
| `season_type` | String | Season type of the capture as the raw store's slug: regular-season or playoffs (playin / ist if ever captured); the 2026-27 asset holds regular-season rows only so far. |
| `game_id` | String | stats.nba.com game id as the zero-padded 10-character String ("0022600001"); its third character is the season type (2 = regular season). |
| `game_date` | Date | Game date (calendar date, US Eastern), parsed from nba.com's M/D/YYYY string to a Date. |
| `home_team_id` | Int64 | stats.nba.com team id of the home team (Int64). |
| `home_team_city` | String | City or region of the home team. |
| `home_team_name` | String | Nickname of the home team. |
| `home_team_abbreviation` | String | Three-letter abbreviation of the home team ("SAC"). |
| `away_team_id` | Int64 | stats.nba.com team id of the away team (Int64). |
| `away_team_city` | String | City or region of the away team. |
| `away_team_name` | String | Nickname of the away team. |
| `away_team_abbreviation` | String | Three-letter abbreviation of the away team ("DET"). |
| `period` | Int64 | Period of the handle (1-4; 5 and up are overtimes). |
| `possession` | Int64 | nba.com's possession identifier within the game (an id, not a count: 5-1,055 in 2026-27). |
| `start_game_clock` | String | Game clock when the handle starts: "M:SS", or "SS.s" inside the last minute. |
| `end_game_clock` | String | Game clock when the handle ends: "M:SS", or "SS.s" inside the last minute. |
| `player_id` | Int64 | stats.nba.com person id of the ball handler (Int64); joins player_id / person_id in the other nba_stats_* loaders. |
| `player_name` | String | Ball handler's display name. |
| `team_id` | Int64 | stats.nba.com team id of the ball handler's team (Int64); always the home or the away team. |
| `team_city` | String | City or region of the ball handler's team. |
| `team_name` | String | Nickname of the ball handler's team. |
| `team_abbreviation` | String | Three-letter abbreviation of the ball handler's team ("OKC"). |
| `handle_score` | Float64 | nba.com's handle score for the handle (unpublished formula); 60 or more on every row (60.0-80.7 in 2026-27). |
| `dribbles` | Int64 | Dribbles in the handle. |
| `through_legs_count` | Int64 | Between-the-legs dribbles in the handle. |
| `behind_back_count` | Int64 | Behind-the-back dribbles in the handle. |
| `hand_switch_count` | Int64 | Times the ball switched hands during the handle. |
| `total_maneuvers` | Int64 | Dribble moves nba.com counts as maneuvers in the handle; its own count, equal to through-legs + behind-back + spins on 563 of 693 2026-27 rows. |
| `spin_count` | Int64 | Spin moves in the handle. |
| `total_distance` | Float64 | nba.com's TOTAL_DISTANCE, passed through: distance the ball handler traveled during the handle (23.7-187.4 in 2026-27, consistent with feet). |
| `max_speed` | Float64 | nba.com's MAX_SPEED, passed through: the ball handler's top speed in the handle; unit not published (8.2-31.3 in 2026-27, plus one 571.39 tracking outlier). |
| `start_distance_to_basket` | Float64 | Ball handler's distance from the basket when the handle starts (1.2-91.5 in 2026-27, consistent with feet on a 94-ft court). |
| `end_distance_to_basket` | Float64 | Ball handler's distance from the basket when the handle ends (0.25-59.8 in 2026-27, consistent with feet). |
| `net_distance_change` | Float64 | end_distance_to_basket minus start_distance_to_basket (exact on every 2026-27 row); negative = the handler moved toward the basket. |
| `avg_primary_defender_distance` | Float64 | Mean distance of the primary defender during the handle (3.0-20.0 in 2026-27, consistent with feet). |
| `defender_on_ground` | Boolean | True when nba.com flags that a defender ended up on the floor during the handle (16 of 693 in 2026-27). |
| `video_guid` | String | nba.com clip id (UUID) of the handle; unique per row. |
| `video_small_url` | String | MP4 URL of the clip's small rendition (320x180) on videos.nba.com. |
| `video_med_url` | String | MP4 URL of the clip's medium rendition. |
| `video_large_url` | String | MP4 URL of the clip's large rendition. |
| `video_duration` | Int64 | Clip length in milliseconds (7,741-29,763 in 2026-27). |
| `video_small_thumb` | String | Thumbnail image (JPG) URL of the clip's small rendition. |
| `video_med_thumb` | String | Thumbnail image (JPG) URL of the clip's medium rendition. |
| `video_large_thumb` | String | Thumbnail image (JPG) URL of the clip's large rendition. |
| `video_vtt` | String | WebVTT caption file URL of the clip. |
| `video_scc` | String | SCC caption file URL of the clip; an empty string on every 2026-27 row. |
| `video_srt` | String | SRT caption file URL of the clip. |
| `video_small_hls_url` | String | HLS (.m3u8) URL of the clip's small rendition. |
| `video_med_hls_url` | String | HLS (.m3u8) URL of the clip's medium rendition. |
| `video_large_hls_url` | String | HLS (.m3u8) URL of the clip's large rendition. |
| `video_playlist` | String | HLS (.m3u8) master playlist URL of the clip. |

```python
load_nba_stats_handle_scores(seasons=2026)
```

## load_nba_stats_shot_quality

Release: [nba_stats_shot_quality](https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_shot_quality) · asset `https://github.com/sportsdataverse/sportsdataverse-data/releases/download/nba_stats_shot_quality/shot_quality_{season + 1}.parquet`

:::caution[Coverage]
One row per qualified shooter per season type from stats.nba.com's shotqualityleaders endpoint (nba.com's Inside the Game shot difficulty page), built by hoopR-nba-stats-data stage 21. The endpoint filters to qualified players server-side (134 players in the 2026-27 asset), so a missing player was below the bar, not untracked. Assets exist for END years 2026-2027, so seasons 2025-2026 (2025-26 and 2026-27); nba.com serves no earlier season, and a season with no asset is skipped. Ids are returned as published (no casts).
:::

### Returns {#load_nba_stats_shot_quality-returns}

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season as its END year (2027 = the 2026-27 season), matching the asset filename; the loader's seasons argument is the START year, so seasons=2026 returns season 2027 (Int64). |
| `season_type` | String | Season type of the capture as the raw store's slug: regular-season or playoffs (playin / ist if ever captured); the 2026-27 asset holds regular-season rows only so far. |
| `player_id` | Int64 | stats.nba.com person id of the shooter (Int64); joins player_id / person_id in the other nba_stats_* loaders. |
| `first_name` | String | Player's first name, as the nba.com feed spells it. |
| `last_name` | String | Player's last name, as the nba.com feed spells it. |
| `player_name` | String | Player's display name; first_name + " " + last_name on every row. |
| `jersey_num` | String | Player's jersey number as text. |
| `position` | String | Player's listed position ("G", "F-C"). |
| `team_id` | Int64 | stats.nba.com team id of the player's team (Int64, e.g. 1610612737 = Atlanta Hawks). |
| `team_city` | String | City or region of the player's team. |
| `team_name` | String | Nickname of the player's team. |
| `team_abbreviation` | String | Three-letter abbreviation of the player's team ("ATL"). |
| `avg_shot_quality` | Float64 | Mean shot quality (nba.com's modeled make probability of each shot, 0-1) over the player's field-goal attempts: the expected FG%. |
| `avg_made_shot_quality` | Float64 | Mean shot quality (nba.com's modeled make probability, 0-1) of the player's made field goals. |
| `avg_missed_shot_quality` | Float64 | Mean shot quality (nba.com's modeled make probability, 0-1) of the player's missed field goals. |
| `min_shot_quality_on_make` | Float64 | Lowest shot quality (modeled make probability, 0-1) among the player's made field goals: the hardest make. |
| `avg_shot_quality_2pt` | Float64 | Mean shot quality (modeled make probability, 0-1) of the player's two-point attempts. |
| `avg_made_shot_quality_2pt` | Float64 | Mean shot quality (modeled make probability, 0-1) of the player's made two-point field goals. |
| `avg_missed_shot_quality_2pt` | Float64 | Mean shot quality (modeled make probability, 0-1) of the player's missed two-point field goals. |
| `avg_shot_quality_3pt` | Float64 | Mean shot quality (modeled make probability, 0-1) of the player's three-point attempts. 0 for a player with no three-point attempts. |
| `avg_made_shot_quality_3pt` | Float64 | Mean shot quality (modeled make probability, 0-1) of the player's made three-point field goals. |
| `avg_missed_shot_quality_3pt` | Float64 | Mean shot quality (modeled make probability, 0-1) of the player's missed three-point field goals. |
| `fg2m` | Int64 | Two-point field goals made in the season type. |
| `fg2m_rank` | Int64 | Rank of fg2m among the season type's rows (1 = the most). Correct on the 2026-27 rows, but the producer docs report nba.com filled the 2025-26 playoff rows with the fg2a rank (equal to fg2a_rank); rank fg2m yourself there. |
| `fg2a` | Int64 | Two-point field goals attempted in the season type. |
| `fg2a_rank` | Int64 | Rank of fg2a among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `fg3m` | Int64 | Three-point field goals made in the season type. |
| `fg3m_rank` | Int64 | Rank of fg3m among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `fg3a` | Int64 | Three-point field goals attempted in the season type (0 for a few players). |
| `fg3a_rank` | Int64 | Rank of fg3a among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `fgm` | Int64 | Field goals made in the season type (fg2m + fg3m). |
| `fgm_rank` | Int64 | Rank of fgm among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `fga` | Int64 | Field goals attempted in the season type (fg2a + fg3a); the endpoint lists only players above a server-side volume bar. |
| `fga_rank` | Int64 | Rank of fga among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `fg_pct` | Float64 | Field-goal percentage, fgm / fga, as a decimal (0-1). |
| `fg_pct_above_expected` | Float64 | fg_pct minus avg_shot_quality (to within 0.001): positive = the player made more than the shots' difficulty predicts. |
| `fg3_pct` | Float64 | Three-point percentage, fg3m / fg3a, as a decimal (0-1); 0 when fg3a is 0. |
| `fg3_pct_above_expected` | Float64 | fg3_pct minus avg_shot_quality_3pt (to within 0.001): three-point shooting above the threes' expected rate. |
| `avg_defensive_hand_height` | Float64 | nba.com's AVGDEFENSIVEHANDHEIGHT, passed through: mean height of the closest defender's hand at the player's shots; unit not published (75.6-93.1 in 2026-27, consistent with inches). |
| `avg_defender_ball_distance` | Float64 | nba.com's AVGDEFENDERBALLDISTANCE, passed through: mean distance from the closest defender to the ball at the player's shots; unit not published (32.5-67.5 in 2026-27). |
| `avg_shooter_speed` | Float64 | nba.com's AVGSHOOTERSPEED, passed through: the shooter's mean speed at the shot; unit not published (2.8-8.6 in 2026-27). |
| `avg_rotation_degrees` | Float64 | Mean shooter body rotation at the shot, in degrees. 0.0 on every 2025-26 and 2026-27 row: nba.com does not fill it, so avg_rotation_degrees_rank is 1 for everyone. |
| `avg_defender_pressure_score` | Float64 | Mean defender pressure score on the player's attempts, nba.com's own composite (unpublished formula; 0.78-0.87 in 2026-27). |
| `avg_shot_quality_rank` | Int64 | Rank of avg_shot_quality among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `avg_made_shot_quality_rank` | Int64 | Rank of avg_made_shot_quality among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `avg_missed_shot_quality_rank` | Int64 | Rank of avg_missed_shot_quality among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `min_shot_quality_on_make_rank` | Int64 | Rank of min_shot_quality_on_make among the season type's rows (1 = the lowest value; tied values share a rank), as nba.com ranks it. |
| `avg_shot_quality_2pt_rank` | Int64 | Rank of avg_shot_quality_2pt among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `avg_made_shot_quality_2pt_rank` | Int64 | Rank of avg_made_shot_quality_2pt among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `avg_missed_shot_quality_2pt_rank` | Int64 | Rank of avg_missed_shot_quality_2pt among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `avg_shot_quality_3pt_rank` | Int64 | Rank of avg_shot_quality_3pt among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `avg_made_shot_quality_3pt_rank` | Int64 | Rank of avg_made_shot_quality_3pt among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `avg_missed_shot_quality_3pt_rank` | Int64 | Rank of avg_missed_shot_quality_3pt among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `fg_pct_rank` | Int64 | Rank of fg_pct among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `fg_pct_above_expected_rank` | Int64 | Rank of fg_pct_above_expected among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `fg3_pct_rank` | Int64 | Rank of fg3_pct among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `fg3_pct_above_expected_rank` | Int64 | Rank of fg3_pct_above_expected among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `avg_defensive_hand_height_rank` | Int64 | Rank of avg_defensive_hand_height among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `avg_defender_ball_distance_rank` | Int64 | Rank of avg_defender_ball_distance among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `avg_shooter_speed_rank` | Int64 | Rank of avg_shooter_speed among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |
| `avg_rotation_degrees_rank` | Int64 | Rank of avg_rotation_degrees among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. 1 on every row while avg_rotation_degrees is all 0.0. |
| `avg_defender_pressure_score_rank` | Int64 | Rank of avg_defender_pressure_score among the season type's rows (1 = the highest value; tied values share a rank), as nba.com ranks it. |

```python
load_nba_stats_shot_quality(seasons=2026)
```

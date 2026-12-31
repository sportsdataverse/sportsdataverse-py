---
title: "WNBA — additional Python functions — sportsdataverse-data releases: standings–team_season"
sidebar_label: "sportsdataverse-data releases: standings–team_season"
sidebar_position: 4
description: "WNBA — additional Python functions — sportsdataverse-data releases: standings–team_season — function reference in sdv-py, the SportsDataverse Python package."
---
# WNBA — additional Python functions — sportsdataverse-data releases: standings–team_season

### load_wnba_stats_standings {#load_wnba_stats_standings}

`load_wnba_stats_standings(seasons: 'int | _Iterable[int]', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | _pd.DataFrame'`

Load season-level WNBA standings (deprecated).

Source: https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_leaguedash

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| _Iterable[int]` |  | an int or iterable of seasons. |
| `return_as_pandas` | `bool` | `False` | return a pandas DataFrame instead of polars. |

**Returns**

A polars (or pandas) DataFrame, one row per team-season, read from the `wnba_stats_leaguedash` cube's `standings` asset -- the same underlying `leaguestandingsv3` endpoint/params as the old `wnba_stats_standings` tag, so this is close to a pure passthrough.

| col_name | type | description |
|---|---|---|
| `league_id` | String | League identifier ('10' = WNBA). |
| `season_id` | String | Unique season identifier. |
| `team_id` | Int64 | Unique team identifier. |
| `team_city` | String | Team city or region (e.g. 'Las Vegas'). |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `team_slug` | String | URL-safe team identifier (e.g. 'lasvegas-aces' / 'aces'). |
| `conference` | String | Filter players or teams by conference. |
| `conference_record` | String | Conference win-loss record. |
| `playoff_rank` | Int64 | League/season rank for playoff. |
| `clinch_indicator` | String | Playoff clinch indicator (e.g. 'x' clinched playoff, 'e' eliminated). |
| `division` | String | Team division. |
| `division_record` | String | Win-loss record in games against division opponents. |
| `division_rank` | Int64 | Team's rank within its division. |
| `wins` | Int64 | Total wins. |
| `losses` | Int64 | Total losses. |
| `win_pct` | Float64 | Win percentage (0-1 decimal). |
| `league_rank` | Int64 | Team's rank within its conference in recent seasons, despite the name; 0 on every row of some older seasons (2010) and null in others (2003). |
| `record` | String | Record string (e.g. '12-4'). |
| `home` | String | Home. |
| `road` | String | Road. |
| `l10` | String | L10. |
| `last10_home` | String | Win-loss record over the team's last 10 home games. |
| `last10_road` | String | Win-loss record over the team's last 10 road games. |
| `ot` | String | Ot. |
| `three_pts_or_less` | String | Win-loss record in games decided by three points or fewer. |
| `ten_pts_or_more` | String | Win-loss record in games decided by ten points or more. |
| `long_home_streak` | Int64 | Longest home streak of the season in games, positive for wins and negative for losses. |
| `str_long_home_streak` | String | Longest home streak of the season as text, with W for wins or L for losses followed by the number of games, such as W 14. |
| `long_road_streak` | Int64 | Longest road streak of the season in games, positive for wins and negative for losses. |
| `str_long_road_streak` | String | Longest road streak of the season as text, with W for wins or L for losses followed by the number of games, such as W 8. |
| `long_win_streak` | Int64 | Longest winning streak of the season, in games. |
| `long_loss_streak` | Int64 | Longest losing streak of the season, in games, given as a positive number. |
| `current_home_streak` | Int64 | Current streak in home games, positive for consecutive wins and negative for consecutive losses. |
| `str_current_home_streak` | String | Current streak in home games as text, with W for wins or L for losses followed by the number of games, such as W 10. |
| `current_road_streak` | Int64 | Current streak in road games, positive for consecutive wins and negative for consecutive losses. |
| `str_current_road_streak` | String | Current streak in road games as text, with W for wins or L for losses followed by the number of games, such as L 1. |
| `current_streak` | Int64 | Current streak across all games, positive for consecutive wins and negative for consecutive losses. |
| `str_current_streak` | String | Current streak across all games as text, with W for wins or L for losses followed by the number of games, such as W 16. |
| `conference_games_back` | Float64 | Games the team trails the conference leader by, with 0.0 for the leader. |
| `division_games_back` | Float64 | Games the team is behind the leader of its division. |
| `clinched_conference_title` | Int64 | Flag equal to 1 when the team has clinched its conference title, otherwise 0. |
| `clinched_division_title` | Int64 | Flag equal to 1 when the team has clinched its division title, otherwise 0. |
| `clinched_playoff_birth` | Int64 | Flag equal to 1 when the team has clinched a playoff berth, otherwise 0. |
| `clinched_play_in` | Int64 | Flag equal to 1 when the team has clinched a play-in spot, otherwise 0. |
| `eliminated_conference` | Int64 | 1 when the team missed the playoffs, else 0; some seasons are not filled (0 on every row of 2022, null in 2003). |
| `eliminated_division` | Int64 | 1 when the team missed the playoffs, else 0, the same as `eliminated_conference`; some seasons are not filled (0 on every row of 2022, null in 2003). |
| `ahead_at_half` | String | Win-loss record in games the team led at halftime. |
| `behind_at_half` | String | Win-loss record in games the team trailed at halftime. |
| `tied_at_half` | String | Win-loss record in games that were tied at halftime. |
| `ahead_at_third` | String | Win-loss record in games the team led at the end of the third quarter. |
| `behind_at_third` | String | Win-loss record in games the team trailed at the end of the third quarter. |
| `tied_at_third` | String | Win-loss record in games that were tied at the end of the third quarter. |
| `score100_pts` | String | Win-loss record in games where the team scored 100 or more points. |
| `opp_score100_pts` | String | Win-loss record in games where the opponent scored 100 or more points. |
| `opp_over500` | String | Win-loss record against opponents with a win percentage over .500. |
| `lead_in_fgpct` | String | Win-loss record in games where the team had a higher field goal percentage than its opponent. |
| `lead_in_reb` | String | Win-loss record in games where the team had more rebounds than its opponent. |
| `fewer_turnovers` | String | Win-loss record in games where the team committed fewer turnovers than its opponent. |
| `points_pg` | Float64 | Points pg. |
| `opp_points_pg` | Float64 | Opponent points pg. |
| `diff_points_pg` | Float64 | Diff points pg. |
| `vs_east` | String | Win-loss record against Eastern Conference teams. |
| `vs_atlantic` | String | Win-loss record against Atlantic Division teams, as wins-losses. |
| `vs_central` | String | Win-loss record against Central Division teams, as wins-losses. |
| `vs_southeast` | String | Win-loss record against Southeast Division teams, as wins-losses. |
| `vs_west` | String | Win-loss record against Western Conference teams, as wins-losses, such as 20-4. |
| `vs_northwest` | String | Win-loss record against Northwest Division teams, as wins-losses. |
| `vs_pacific` | String | Win-loss record against Pacific Division teams, as wins-losses. |
| `vs_southwest` | String | Win-loss record against Southwest Division teams, as wins-losses. |
| `jan` | String | Win-loss record in January games, as wins-losses. |
| `feb` | String | Win-loss record in February games, as wins-losses. |
| `mar` | String | Win-loss record in March games, as wins-losses. |
| `apr` | String | Win-loss record in April games, as wins-losses. |
| `may` | String | Win-loss record in May games, as wins-losses, such as 6-0. |
| `jun` | String | Win-loss record in June games, as wins-losses, such as 8-2. |
| `jul` | String | Win-loss record in July games, as wins-losses, such as 9-3. |
| `aug` | String | Win-loss record in August games, as wins-losses, such as 12-1. |
| `sep` | String | Win-loss record in September games, as wins-losses, such as 4-0. |
| `oct` | String | Win-loss record in October games, as wins-losses. |
| `nov` | String | Win-loss record in November games, as wins-losses. |
| `dec` | String | Win-loss record in December games, as wins-losses. |
| `score_80_plus` | String | Win-loss record in games where the team scored 80 or more points, as wins-losses, such as 28-4. |
| `opp_score_80_plus` | String | Team's win-loss record in games where the opponent scored 80 or more points, such as 9-7. |
| `score_below_80` | String | Team's win-loss record in games where it scored fewer than 80 points, such as 6-6. |
| `opp_score_below_80` | String | Team's win-loss record in games where the opponent scored fewer than 80 points, such as 25-3. |
| `total_points` | Int64 | Total points the team scored over the season. |
| `opp_total_points` | Int64 | Total points opponents scored against the team over the season. |
| `diff_total_points` | Int64 | Season point differential, `total_points` minus `opp_total_points`, positive when the team outscored its opponents. |
| `league_games_back` | Float64 | Games the team trails the team with the best record in the league, with 0.0 for the leader. |
| `playoff_seeding` | String | Team's playoff seed, 1 to 8, as text; null for teams that missed the playoffs and for whole seasons the source does not fill. |
| `clinched_post_season` | Int64 |  |
| `neutral` | String | Neutral. |
| `season` | Int64 | Season, the calendar year it is played in. |
| `season_type` | String | Season type (1=pre-season, 2=regular season, 3=postseason, 4=off-season for ESPN; or string label for WNBA Stats). |

**Example**

```python
from sportsdataverse.wnba import load_wnba_stats_standings
df = load_wnba_stats_standings(seasons=2026)
print(df.shape)
```

### load_wnba_stats_team_season_stats {#load_wnba_stats_team_season_stats}

`load_wnba_stats_team_season_stats(seasons: 'int | _Iterable[int]', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | _pd.DataFrame'`

Load season-level WNBA team statistics (deprecated).

Source: https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_leaguedash

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| _Iterable[int]` |  | an int or iterable of seasons. |
| `return_as_pandas` | `bool` | `False` | return a pandas DataFrame instead of polars. |

**Returns**

A polars (or pandas) DataFrame, one row per team-season-measure_type, stacked from the `wnba_stats_leaguedash` cube's `team_stats_*` assets (`Base`/`Advanced`/`Misc`/`Scoring`/`Defense`/ `Opponent` — matches the old `wnba_stats_team_season_stats` tag's coverage; team-level `Usage`/`Four Factors` are empty upstream).

| col_name | type | description |
|---|---|---|
| `team_id` | Int64 | Unique team identifier. |
| `team_name` | String | Full team display name (e.g. 'Las Vegas Aces'). |
| `gp` | Int64 | Games played. |
| `w` | Int64 | Wins. |
| `l` | Int64 | Losses. |
| `w_pct` | Float64 | Wins percentage (0-1 decimal). |
| `min` | Float64 | Minutes played. |
| `fgm` | Int64 | Field goals made. |
| `fga` | Int64 | Field goal attempts. |
| `fg_pct` | Float64 | Field goal percentage (0-1). |
| `fg3_m` | Int64 | Three-point field goals made. |
| `fg3_a` | Int64 | Three-point field goal attempts. |
| `fg3_pct` | Float64 | Three-point field goal percentage (0-1). |
| `ftm` | Int64 | Free throws made. |
| `fta` | Int64 | Free throw attempts. |
| `ft_pct` | Float64 | Free throw percentage (0-1). |
| `oreb` | Int64 | Offensive rebounds. |
| `dreb` | Int64 | Defensive rebounds. |
| `reb` | Int64 | Total rebounds. |
| `ast` | Int64 | Assists. |
| `tov` | Float64 | Turnovers. |
| `stl` | Int64 | Steals. |
| `blk` | Int64 | Blocks. |
| `blka` | Int64 | Team field-goal attempts that the opponent blocked. |
| `pf` | Int64 | Personal fouls. |
| `pfd` | Int64 | Personal fouls drawn by the team (fouls committed against it). |
| `pts` | Int64 | Points scored. |
| `plus_minus` | Float64 | Plus/minus point differential while on court. |
| `gp_rank` | Int64 | Team's league rank in games played among teams in the same season and measure type. |
| `w_rank` | Int64 | Team's league rank in wins among teams in the same season and measure type. |
| `l_rank` | Int64 | Team's league rank in losses among teams in the same season and measure type. |
| `w_pct_rank` | Int64 | Team's league rank in winning percentage among teams in the same season and measure type. |
| `min_rank` | Int64 | Team's league rank in minutes played among teams in the same season and measure type. |
| `fgm_rank` | Int64 | Team's league rank in field goals made among teams in the same season and measure type. |
| `fga_rank` | Int64 | Team's league rank in field goal attempts among teams in the same season and measure type. |
| `fg_pct_rank` | Int64 | Team's league rank in field goal percentage among teams in the same season and measure type. |
| `fg3_m_rank` | Int64 | Team's league rank in three-point field goals made among teams in the same season and measure type. |
| `fg3_a_rank` | Int64 | Team's league rank in three-point attempts among teams in the same season and measure type. |
| `fg3_pct_rank` | Int64 | Team's league rank in three-point percentage among teams in the same season and measure type. |
| `ftm_rank` | Int64 | Team's league rank in free throws made among teams in the same season and measure type. |
| `fta_rank` | Int64 | Team's league rank in free throw attempts among teams in the same season and measure type. |
| `ft_pct_rank` | Int64 | Team's league rank in free throw percentage among teams in the same season and measure type. |
| `oreb_rank` | Int64 | Team's league rank in offensive rebounds among teams in the same season and measure type. |
| `dreb_rank` | Int64 | Team's league rank in defensive rebounds among teams in the same season and measure type (1 is the most). |
| `reb_rank` | Int64 | Team's league rank in total rebounds among teams in the same season and measure type. |
| `ast_rank` | Int64 | Team's league rank in assists among teams in the same season and measure type (1 is the most). |
| `tov_rank` | Int64 | Team's league rank in turnovers among teams in the same season and measure type. |
| `stl_rank` | Int64 | Team's league rank in steals among teams in the same season and measure type. |
| `blk_rank` | Int64 | Team's league rank in blocks among teams in the same season and measure type (1 is the most). |
| `blka_rank` | Int64 | Team's league rank in its own field-goal attempts blocked by opponents among teams in the same season and measure type (1 is the fewest). |
| `pf_rank` | Int64 | Team's league rank in personal fouls committed among teams in the same season and measure type. |
| `pfd_rank` | Int64 | Team's league rank in personal fouls drawn among teams in the same season and measure type. |
| `pts_rank` | Int64 | Team's league rank in points scored among teams in the same season and measure type. |
| `plus_minus_rank` | Int64 | Team's league rank in plus-minus (point differential) among teams in the same season and measure type. |
| `season` | Int64 | Season, the calendar year it is played in. |
| `league_id` | String | League identifier ('10' = WNBA). |
| `season_type` | String | Season type (1=pre-season, 2=regular season, 3=postseason, 4=off-season for ESPN; or string label for WNBA Stats). |
| `per_mode` | String | Basis on which the statistics are reported, such as `Totals` for season totals. |
| `measure_type` | String | Label of the measure-type asset the row was stacked from (Base, Advanced, Misc, Scoring, Defense or Opponent). Columns specific to other measure types are null on the row. |
| `e_off_rating` | Float64 | Estimated offensive rating: points scored per 100 estimated possessions. |
| `off_rating` | Float64 | Offensive rating: points the team scored per 100 possessions. |
| `e_def_rating` | Float64 | Estimated defensive rating: points allowed per 100 estimated possessions. |
| `def_rating` | Float64 | Defensive rating: points the team allowed per 100 possessions. |
| `e_net_rating` | Float64 | Estimated net rating: estimated offensive rating minus estimated defensive rating, in points per 100 possessions. |
| `net_rating` | Float64 | Net rating (off rating - def rating). |
| `ast_pct` | Float64 | Assist percentage. |
| `ast_to` | Float64 | Assist-to-turnover ratio: team assists divided by team turnovers. |
| `ast_ratio` | Float64 | Assist ratio: assists per 100 possessions the team used (roughly FGA + 0.44 * FTA + AST + TOV). |
| `oreb_pct` | Float64 | Offensive rebound percentage: share of available offensive rebounds the team grabbed. |
| `dreb_pct` | Float64 | Defensive rebound percentage: share of available defensive rebounds the team grabbed. |
| `reb_pct` | Float64 | Total rebound percentage: share of all available rebounds the team grabbed. |
| `tm_tov_pct` | Float64 | Team turnover percentage: turnovers per possession, as a 0-1 fraction (e.g., 0.173). |
| `efg_pct` | Float64 | Effective field goal percentage: (FGM + 0.5 × 3PM) / FGA, crediting the extra value of three-pointers. |
| `ts_pct` | Float64 | True shooting percentage (0-1). |
| `e_pace` | Float64 | Estimated pace: estimated number of possessions per 48 minutes, per the stats.wnba.com definition, for the team. |
| `pace` | Float64 | Possessions per 48 minutes. |
| `pace_per40` | Float64 | Pace per40. |
| `poss` | Int64 | Poss. |
| `pie` | Float64 | Player Impact Estimate (0-1). |
| `off_rating_rank` | Int64 | Team's league rank in offensive rating among teams in the same season and measure type. |
| `def_rating_rank` | Int64 | Team's league rank in defensive rating among teams in the same season and measure type. |
| `net_rating_rank` | Int64 | Team's league rank in net rating among teams in the same season and measure type. |
| `ast_pct_rank` | Int64 | Team's league rank in assist percentage among teams in the same season and measure type. |
| `ast_to_rank` | Int64 | Team's league rank in assist-to-turnover ratio among teams in the same season and measure type. |
| `ast_ratio_rank` | Int64 | Team's league rank in assist ratio among teams in the same season and measure type. |
| `oreb_pct_rank` | Int64 | Team's league rank in offensive rebound percentage among teams in the same season and measure type. |
| `dreb_pct_rank` | Int64 | Team's league rank in defensive rebound percentage among teams in the same season and measure type. |
| `reb_pct_rank` | Int64 | Team's league rank in total rebound percentage among teams in the same season and measure type. |
| `tm_tov_pct_rank` | Int64 | Team's league rank in turnover percentage among teams in the same season and measure type. |
| `efg_pct_rank` | Int64 | Team's league rank in effective field goal percentage among teams in the same season and measure type. |
| `ts_pct_rank` | Int64 | Team's league rank in true shooting percentage among teams in the same season and measure type. |
| `pace_rank` | Int64 | Team's league rank in pace among teams in the same season and measure type. |
| `pie_rank` | Int64 | Team's league rank in PIE (impact estimate) among teams in the same season and measure type. |
| `pts_off_tov` | Float64 | Points the team scored off opponent turnovers. |
| `pts_2_nd_chance` | Float64 | Second-chance points the team scored after offensive rebounds. |
| `pts_fb` | Float64 | Fast-break points the team scored. |
| `pts_paint` | Float64 | Points the team scored in the paint. |
| `opp_pts_off_tov` | Float64 | Points opponents scored off the team's turnovers. |
| `opp_pts_2_nd_chance` | Float64 | Second-chance points the team allowed to opponents. |
| `opp_pts_fb` | Float64 | Fast-break points the team allowed to opponents. |
| `opp_pts_paint` | Float64 | Points in the paint the team allowed to opponents. |
| `pts_off_tov_rank` | Int64 | Team's league rank in points off turnovers among teams in the same season and measure type. |
| `pts_2_nd_chance_rank` | Int64 | Team's league rank in second-chance points among teams in the same season and measure type. |
| `pts_fb_rank` | Int64 | Team's league rank in fast-break points among teams in the same season and measure type. |
| `pts_paint_rank` | Int64 | Team's league rank in points in the paint among teams in the same season and measure type. |
| `opp_pts_off_tov_rank` | Int64 | Team's league rank in opponent points off turnovers allowed among teams in the same season and measure type. |
| `opp_pts_2_nd_chance_rank` | Int64 | Team's league rank in opponent second-chance points allowed among teams in the same season and measure type. |
| `opp_pts_fb_rank` | Int64 | Team's league rank in opponent fast-break points allowed among teams in the same season and measure type. |
| `opp_pts_paint_rank` | Int64 | Team's league rank in opponent points in the paint allowed among teams in the same season and measure type. |
| `pct_fga_2_pt` | Float64 | Share of the team's field goal attempts that were two-pointers. |
| `pct_fga_3_pt` | Float64 | Share of the team's field goal attempts that were three-pointers. |
| `pct_pts_2_pt` | Float64 | Share of the team's points that came from two-point field goals. |
| `pct_pts_2_pt_mr` | Float64 | Share of the team's points that came from mid-range two-point field goals. |
| `pct_pts_3_pt` | Float64 | Share of the team's points that came from three-point field goals. |
| `pct_pts_fb` | Float64 | Share of the team's points that came on fast breaks. |
| `pct_pts_ft` | Float64 | Share of the team's points that came from free throws. |
| `pct_pts_off_tov` | Float64 | Share of the team's points that came off opponent turnovers. |
| `pct_pts_paint` | Float64 | Share of the team's points that were scored in the paint. |
| `pct_ast_2_pm` | Float64 | Share of the team's made two-point field goals that were assisted. |
| `pct_uast_2_pm` | Float64 | Share of the team's made two-point field goals that were unassisted. |
| `pct_ast_3_pm` | Float64 | Share of the team's made three-point field goals that were assisted. |
| `pct_uast_3_pm` | Float64 | Share of the team's made three-point field goals that were unassisted. |
| `pct_ast_fgm` | Float64 | Share of all the team's made field goals that were assisted. |
| `pct_uast_fgm` | Float64 | Share of all the team's made field goals that were unassisted. |
| `pct_fga_2_pt_rank` | Int64 | Team's league rank in share of attempts from two-point range among teams in the same season and measure type. |
| `pct_fga_3_pt_rank` | Int64 | Team's league rank in share of attempts from three-point range among teams in the same season and measure type. |
| `pct_pts_2_pt_rank` | Int64 | Team's league rank in share of points from two-pointers among teams in the same season and measure type. |
| `pct_pts_2_pt_mr_rank` | Int64 | Team's league rank in share of points from mid-range twos among teams in the same season and measure type. |
| `pct_pts_3_pt_rank` | Int64 | Team's league rank in share of points from three-pointers among teams in the same season and measure type. |
| `pct_pts_fb_rank` | Int64 | Team's league rank in share of points from fast breaks among teams in the same season and measure type. |
| `pct_pts_ft_rank` | Int64 | Team's league rank in share of points from free throws among teams in the same season and measure type. |
| `pct_pts_off_tov_rank` | Int64 | Team's league rank in share of points off turnovers among teams in the same season and measure type. |
| `pct_pts_paint_rank` | Int64 | Team's league rank in share of points in the paint among teams in the same season and measure type. |
| `pct_ast_2_pm_rank` | Int64 | Team's league rank in share of made twos that were assisted among teams in the same season and measure type. |
| `pct_uast_2_pm_rank` | Int64 | Team's league rank in share of made twos that were unassisted among teams in the same season and measure type. |
| `pct_ast_3_pm_rank` | Int64 | Team's league rank in share of made threes that were assisted among teams in the same season and measure type. |
| `pct_uast_3_pm_rank` | Int64 | Team's league rank in share of made threes that were unassisted among teams in the same season and measure type. |
| `pct_ast_fgm_rank` | Int64 | Team's league rank in share of made field goals that were assisted among teams in the same season and measure type. |
| `pct_uast_fgm_rank` | Int64 | Team's league rank in share of made field goals that were unassisted among teams in the same season and measure type. |
| `opp_fgm` | Float64 | Field goals made by the team's opponents. |
| `opp_fga` | Float64 | Field goal attempts by the team's opponents. |
| `opp_fg_pct` | Float64 | Field goal percentage of the team's opponents. |
| `opp_fg3_m` | Float64 | Three-point field goals made by the team's opponents. |
| `opp_fg3_a` | Float64 | Three-point field goal attempts by the team's opponents. |
| `opp_fg3_pct` | Float64 | Three-point percentage of the team's opponents. |
| `opp_ftm` | Float64 | Free throws made by the team's opponents. |
| `opp_fta` | Float64 | Free throw attempts by the team's opponents. |
| `opp_ft_pct` | Float64 | Free throw percentage of the team's opponents. |
| `opp_oreb` | Float64 | Offensive rebounds grabbed by the team's opponents. |
| `opp_dreb` | Float64 | Defensive rebounds grabbed by the team's opponents. |
| `opp_reb` | Float64 | Total rebounds grabbed by the team's opponents. |
| `opp_ast` | Float64 | Assists recorded by the team's opponents. |
| `opp_tov` | Float64 | Turnovers committed by the team's opponents. |
| `opp_stl` | Float64 | Steals recorded by the team's opponents. |
| `opp_blk` | Float64 | Blocks made by opponents against the team. |
| `opp_blka` | Float64 | Opponent field-goal attempts that the team blocked. |
| `opp_pf` | Float64 | Personal fouls committed by the team's opponents. |
| `opp_pfd` | Float64 | Personal fouls drawn by the team's opponents. |
| `opp_pts` | Float64 | Opponent points. |
| `opp_fgm_rank` | Int64 | Team's league rank in opponent field goals made among teams in the same season and measure type. |
| `opp_fga_rank` | Int64 | Team's league rank in opponent field goal attempts among teams in the same season and measure type. |
| `opp_fg_pct_rank` | Int64 | Team's league rank in opponent field goal percentage among teams in the same season and measure type. |
| `opp_fg3_m_rank` | Int64 | Team's league rank in opponent three-pointers made among teams in the same season and measure type. |
| `opp_fg3_a_rank` | Int64 | Team's league rank in opponent three-point attempts among teams in the same season and measure type. |
| `opp_fg3_pct_rank` | Int64 | Team's league rank in opponent three-point percentage among teams in the same season and measure type. |
| `opp_ftm_rank` | Int64 | Team's league rank in opponent free throws made among teams in the same season and measure type. |
| `opp_fta_rank` | Int64 | Team's league rank in opponent free throw attempts among teams in the same season and measure type. |
| `opp_ft_pct_rank` | Int64 | Team's league rank in opponent free throw percentage among teams in the same season and measure type. |
| `opp_oreb_rank` | Int64 | Team's league rank in opponent offensive rebounds among teams in the same season and measure type. |
| `opp_dreb_rank` | Int64 | Team's league rank in opponent defensive rebounds among teams in the same season and measure type. |
| `opp_reb_rank` | Int64 | Team's league rank in opponent total rebounds among teams in the same season and measure type. |
| `opp_ast_rank` | Int64 | Team's league rank in opponent assists among teams in the same season and measure type. |
| `opp_tov_rank` | Int64 | Team's league rank in opponent turnovers among teams in the same season and measure type. |
| `opp_stl_rank` | Int64 | Team's league rank in opponent steals among teams in the same season and measure type. |
| `opp_blk_rank` | Int64 | Team's league rank in blocks made by opponents against it among teams in the same season and measure type (1 is the fewest). |
| `opp_blka_rank` | Int64 | Team's league rank in opponent field-goal attempts it blocked among teams in the same season and measure type (1 is the most). |
| `opp_pf_rank` | Int64 | Team's league rank in opponent personal fouls among teams in the same season and measure type. |
| `opp_pfd_rank` | Int64 | Team's league rank in opponent fouls drawn among teams in the same season and measure type. |
| `opp_pts_rank` | Int64 | Team's league rank in points allowed to opponents among teams in the same season and measure type. |

**Example**

```python
from sportsdataverse.wnba import load_wnba_stats_team_season_stats
df = load_wnba_stats_team_season_stats(seasons=2026)
print(df.shape)
```

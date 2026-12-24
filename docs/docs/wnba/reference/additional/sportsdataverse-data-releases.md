---
title: "WNBA — additional Python functions — sportsdataverse-data releases"
sidebar_label: "sportsdataverse-data releases"
sidebar_position: 3
description: "WNBA — additional Python functions — sportsdataverse-data releases — function reference in sdv-py, the SportsDataverse Python package."
---
# WNBA — additional Python functions — sportsdataverse-data releases

### load_wnba_stats_leaguedash {#load_wnba_stats_leaguedash}

`load_wnba_stats_leaguedash(family: 'str', seasons: 'int | _Iterable[int]', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | _pd.DataFrame'`

Load one asset family of the `wnba_stats_leaguedash` release.

Source: https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_leaguedash

`wnba_stats_leaguedash` is a parameter cube: one asset per
(family, season) pair rather than one per season, so a family must be named.
The valid families are exported as `WNBA_STATS_LEAGUEDASH_FAMILIES` --
import that tuple to discover them rather than passing a bare string; an
unknown family raises `ValueError` listing every valid value. This is the
non-deprecated way to reach the cube; the four `load_wnba_stats_*` shims
below only reconstruct retired tags' stacked shapes from it.

Column sets are family-specific (a `lineups_*` frame keys on `group_id`,
a `player_*` frame on `player_id`), so this loader documents no fixed
returns table. `player_id` / `team_id` are `Int64` in every family and
season, so cross-family joins need no dtype reconciliation.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `family` | `str` |  | Asset family, e.g. `"player_stats_advanced"`. Must be one of `WNBA_STATS_LEAGUEDASH_FAMILIES`. |
| `seasons` | `int \| Iterable[int]` |  | Season, or iterable of seasons, to load. WNBA seasons are single calendar years. 1997 is the earliest season on the tag. A requested season the family does not publish is warned about and skipped, not an error. |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe. If False, returns a polars dataframe. |

**Returns**

Polars dataframe with one row per player / team / lineup per requested season for the requested family; an empty frame when no requested season is published.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `player_name` | String | Player name. |
| `nickname` | String | Team or athlete nickname. |
| `team_id` | Int64 | Unique team identifier. |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `age` | Float64 | Player age (in years). |
| `gp` | Int64 | Games played. |
| `w` | Int64 | Wins. |
| `l` | Int64 | Losses. |
| `w_pct` | Float64 | Wins percentage (0-1 decimal). |
| `min` | Float64 | Minutes played. |
| `e_off_rating` | Float64 | Estimated offensive rating, in points scored per 100 possessions. |
| `off_rating` | Float64 | Offensive rating, in points scored per 100 possessions. |
| `sp_work_off_rating` | Float64 |  |
| `e_def_rating` | Float64 | Estimated defensive rating, in points allowed per 100 possessions (lower is better). |
| `def_rating` | Float64 | Defensive rating, in points allowed per 100 possessions (lower is better). |
| `sp_work_def_rating` | Float64 |  |
| `e_net_rating` | Float64 | Estimated net rating per 100 possessions (`e_off_rating` - `e_def_rating`), where positive means outscoring opponents. |
| `net_rating` | Float64 | Net rating (off rating - def rating). |
| `sp_work_net_rating` | Float64 |  |
| `ast_pct` | Float64 | Assist percentage. |
| `ast_to` | Float64 | Assist-to-turnover ratio (assists divided by turnovers). |
| `ast_ratio` | Float64 | Assist ratio, the number of assists per 100 possessions used. |
| `oreb_pct` | Float64 | Offensive rebound percentage, the share of available offensive rebounds grabbed (0-1). |
| `dreb_pct` | Float64 | Defensive rebound percentage, the share of available defensive rebounds grabbed (0-1). |
| `reb_pct` | Float64 | Total rebound percentage, the share of available rebounds grabbed by the row's player, team or lineup while on the court (0-1). |
| `tm_tov_pct` | Float64 | Turnover percentage, the share of possessions ending in a turnover, stored as a 0-1 decimal in some rows, including lineups, and on a 0-100 scale in others. |
| `e_tov_pct` | Float64 | Estimated turnover percentage, the share of possessions ending in a turnover (0-100). |
| `efg_pct` | Float64 | Effective field goal percentage, which counts a made three-pointer as 1.5 field goals (decimal, so 0.5 is 50 percent). |
| `ts_pct` | Float64 | True shooting percentage (0-1). |
| `usg_pct` | Float64 | Usage percentage, the share of team plays used by the player while on the court (0-1). |
| `e_usg_pct` | Float64 | Estimated usage percentage, the share of team plays used by the player while on the court (0-1). |
| `e_pace` | Float64 | Estimated pace, in possessions per 48 minutes. |
| `pace` | Float64 | Possessions per 48 minutes. |
| `pace_per40` | Float64 | Pace per40. |
| `sp_work_pace` | Float64 |  |
| `pie` | Float64 | Player Impact Estimate (0-1). |
| `poss` | Int64 | Poss. |
| `fgm` | Int64 | Field goals made. |
| `fga` | Int64 | Field goal attempts. |
| `fgm_pg` | Float64 | Field goals made per game. |
| `fga_pg` | Float64 | Field goal attempts per game. |
| `fg_pct` | Float64 | Field goal percentage (0-1). |
| `gp_rank` | Int64 | Rank by games played (`gp`). |
| `w_rank` | Int64 | Rank by wins (`w`), with more wins ranking closer to 1. |
| `l_rank` | Int64 | Rank by losses (`l`), with fewer losses ranking closer to 1. |
| `w_pct_rank` | Int64 | Rank by wins percentage (`w_pct`), with higher percentages ranking closer to 1. |
| `min_rank` | Int64 | Rank by minutes played (`min`), where 1 is the most minutes. |
| `e_off_rating_rank` | Int64 |  |
| `off_rating_rank` | Int64 | Rank by offensive rating (`off_rating`), with higher ratings ranking closer to 1. |
| `sp_work_off_rating_rank` | Int64 |  |
| `e_def_rating_rank` | Int64 |  |
| `def_rating_rank` | Int64 | Rank by defensive rating (`def_rating`), with lower ratings ranking closer to 1. |
| `sp_work_def_rating_rank` | Int64 |  |
| `e_net_rating_rank` | Int64 |  |
| `net_rating_rank` | Int64 | Rank by net rating (`net_rating`), with higher ratings ranking closer to 1. |
| `sp_work_net_rating_rank` | Int64 |  |
| `ast_pct_rank` | Int64 | Rank by assist percentage (`ast_pct`), with higher percentages ranking closer to 1. |
| `ast_to_rank` | Int64 | Rank by assist-to-turnover ratio (`ast_to`), with higher ratios ranking closer to 1. |
| `ast_ratio_rank` | Int64 | Rank by assist ratio (`ast_ratio`), with higher ratios ranking closer to 1. |
| `oreb_pct_rank` | Int64 | Rank by offensive rebound percentage (`oreb_pct`), with higher percentages ranking closer to 1. |
| `dreb_pct_rank` | Int64 | Rank of the row's player, team or lineup by defensive rebound percentage, with 1 the highest. |
| `reb_pct_rank` | Int64 | Rank of the row's player, team or lineup by total rebound percentage, with 1 the highest. |
| `tm_tov_pct_rank` | Int64 | Rank of the row's player, team or lineup by team turnover percentage, with 1 the lowest turnover rate. |
| `e_tov_pct_rank` | Int64 | Rank of the player by estimated turnover percentage. |
| `efg_pct_rank` | Int64 | Rank of the row's player, team or lineup by effective field goal percentage, with 1 the highest. |
| `ts_pct_rank` | Int64 | Rank of the row's player, team or lineup by true shooting percentage, with 1 the highest. |
| `usg_pct_rank` | Int64 | Rank of the player by usage percentage. |
| `e_usg_pct_rank` | Int64 | Rank of the player by estimated usage percentage. |
| `e_pace_rank` | Int64 | Rank of the player by estimated pace (possessions per 48 minutes). |
| `pace_rank` | Int64 | Rank of the row's player, team or lineup by pace (possessions per 48 minutes). |
| `sp_work_pace_rank` | Int64 |  |
| `pie_rank` | Int64 | Rank of the row's player, team or lineup by Player Impact Estimate. |
| `fgm_rank` | Int64 | Rank of the row's player, team or lineup by field goals made. |
| `fga_rank` | Int64 | Rank of the row's player, team or lineup by field goal attempts. |
| `fgm_pg_rank` | Int64 | Rank of the player by field goals made per game. |
| `fga_pg_rank` | Int64 | Rank of the player by field goal attempts per game. |
| `fg_pct_rank` | Int64 | Rank of the row's player, team or lineup by field goal percentage. |
| `team_count` | Int64 | Number of teams the player played for in the season. |
| `season` | Int64 | Season identifier (4-digit year or 'YYYY-YY' string). |
| `league_id` | String | League identifier ('10' = WNBA). |
| `season_type` | String | Season type (1=pre-season, 2=regular season, 3=postseason, 4=off-season for ESPN; or string label for WNBA Stats). |
| `per_mode` | String | Basis on which the statistics are reported, such as `Totals` for season totals. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `family` is not one of `WNBA_STATS_LEAGUEDASH_FAMILIES`. |
| `SeasonNotFoundError` | If any requested season is less than 1997. |
| `AssetFetchError` | If a release asset request fails (a 403 or an exhausted retry budget) -- distinct from an absent season, which is skipped. |

**Example**

```python
from sportsdataverse.wnba import load_wnba_stats_leaguedash
adv = load_wnba_stats_leaguedash("player_stats_advanced", seasons=2025)
print(adv.shape)

# Discover the valid families

from sportsdataverse.wnba import WNBA_STATS_LEAGUEDASH_FAMILIES
print(WNBA_STATS_LEAGUEDASH_FAMILIES)

# Multi-season, pandas round-trip

team_pd = load_wnba_stats_leaguedash(
    "team_stats_base", seasons=range(2020, 2026), return_as_pandas=True
)

# Pipeline next step (best net rating in 2025)

import polars as pl
load_wnba_stats_leaguedash("team_stats_advanced", seasons=2025).sort(
    "net_rating", descending=True
).head()
```

### load_wnba_stats_lineups {#load_wnba_stats_lineups}

`load_wnba_stats_lineups(seasons: 'int | _Iterable[int]', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | _pd.DataFrame'`

Load season-level WNBA 5-man lineup statistics (deprecated).

Source: https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_leaguedash

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| _Iterable[int]` |  | an int or iterable of seasons. |
| `return_as_pandas` | `bool` | `False` | return a pandas DataFrame instead of polars. |

**Returns**

A polars (or pandas) DataFrame, one row per lineup-season-measure_type, stacked from the `wnba_stats_leaguedash` cube's `lineups_{base, advanced}` assets filtered to `group_quantity == 5` — matching the old `wnba_stats_lineups` tag's 5-man-only, Base+Advanced-only coverage. Call the cube's `lineups_*` assets directly (unfiltered) for 2/3/4-man lineups or the other 4 measure types.

| col_name | type | description |
|---|---|---|
| `group_set` | String | Label for the type of grouping the row belongs to, such as Lineups. |
| `group_id` | String | ESPN group id. |
| `group_name` | String | Display name of the lineup, listing the players in the group. |
| `team_id` | Int64 | Unique team identifier. |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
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
| `blka` | Int64 | Field-goal attempts by the lineup that opponents blocked. |
| `pf` | Int64 | Personal fouls. |
| `pfd` | Int64 | Personal fouls drawn by the lineup. |
| `pts` | Int64 | Points scored. |
| `plus_minus` | Float64 | Plus/minus point differential while on court. |
| `gp_rank` | Int64 | Rank of the lineup by games played among lineups in the source result set (1 = first). |
| `w_rank` | Int64 | Rank of the lineup by wins among lineups in the source result set (1 = first). |
| `l_rank` | Int64 | Rank of the lineup by losses among lineups in the source result set (1 = first). |
| `w_pct_rank` | Int64 | Rank of the lineup by win percentage among lineups in the source result set (1 = first). |
| `min_rank` | Int64 | Rank of the lineup by minutes played among lineups in the source result set (1 = first). |
| `fgm_rank` | Int64 | Rank of the lineup by field goals made among lineups in the source result set (1 = first). |
| `fga_rank` | Int64 | Rank of the lineup by field-goal attempts among lineups in the source result set (1 = first). |
| `fg_pct_rank` | Int64 | Rank of the lineup by field-goal percentage among lineups in the source result set (1 = first). |
| `fg3_m_rank` | Int64 | Rank of the lineup by three-point field goals made among lineups in the source result set (1 = first). |
| `fg3_a_rank` | Int64 | Rank of the lineup by three-point attempts among lineups in the source result set (1 = first). |
| `fg3_pct_rank` | Int64 | Rank of the lineup by three-point percentage among lineups in the source result set (1 = first). |
| `ftm_rank` | Int64 | Rank of the lineup by free throws made among lineups in the source result set (1 = first). |
| `fta_rank` | Int64 | Rank of the lineup by free-throw attempts among lineups in the source result set (1 = first). |
| `ft_pct_rank` | Int64 | Rank of the lineup by free-throw percentage among lineups in the source result set (1 = first). |
| `oreb_rank` | Int64 | Rank of the lineup by offensive rebounds among lineups in the source result set (1 = first). |
| `dreb_rank` | Int64 | Rank of the lineup by defensive rebounds among lineups in the source result set (1 = first). |
| `reb_rank` | Int64 | Rank of the lineup by total rebounds among lineups in the source result set (1 = first). |
| `ast_rank` | Int64 | Rank of the lineup by assists among lineups in the source result set (1 = first). |
| `tov_rank` | Int64 | Rank of the lineup by turnovers among lineups in the source result set (1 = first). |
| `stl_rank` | Int64 | Rank of the lineup by steals among lineups in the source result set (1 = first). |
| `blk_rank` | Int64 | Rank of the lineup by blocks among lineups in the source result set (1 = first). |
| `blka_rank` | Int64 | Rank of the lineup by blocked attempts against among lineups in the source result set (1 = first). |
| `pf_rank` | Int64 | Rank of the lineup by personal fouls committed among lineups in the source result set (1 = first). |
| `pfd_rank` | Int64 | Rank of the lineup by personal fouls drawn among lineups in the source result set (1 = first). |
| `pts_rank` | Int64 | Rank of the lineup by points scored among lineups in the source result set (1 = first). |
| `plus_minus_rank` | Int64 | Rank of the lineup by plus-minus among lineups in the source result set (1 = first). |
| `sum_time_played` | Int64 | Total time the lineup played, on a finer scale than `min`, with roughly 3,000 units per minute played. |
| `season` | Int64 | Season identifier (4-digit year or 'YYYY-YY' string). |
| `league_id` | String | League identifier ('10' = WNBA). |
| `season_type` | String | Season type (1=pre-season, 2=regular season, 3=postseason, 4=off-season for ESPN; or string label for WNBA Stats). |
| `per_mode` | String | Basis on which the statistics are reported, such as `Totals` for season totals. |
| `group_quantity` | Int64 | Number of players in the lineup group; always 5 in this table, because the loader keeps only five-player lineups. |
| `measure_type` | String | Measure-type label for the stacked asset the row came from: Base box-score totals or Advanced efficiency metrics. Columns belonging to the other measure type are null on that row. |
| `e_off_rating` | Float64 | Estimated offensive rating of the lineup, in points scored per 100 estimated possessions. |
| `off_rating` | Float64 | Offensive rating of the lineup, in points scored per 100 possessions. |
| `e_def_rating` | Float64 | Estimated defensive rating of the lineup, in points allowed per 100 estimated possessions. |
| `def_rating` | Float64 | Defensive rating of the lineup, in points allowed per 100 possessions. |
| `e_net_rating` | Float64 | Estimated net rating of the lineup: estimated offensive rating minus estimated defensive rating, per 100 possessions. |
| `net_rating` | Float64 | Net rating (off rating - def rating). |
| `ast_pct` | Float64 | Assist percentage. |
| `ast_to` | Float64 | Assist-to-turnover ratio of the lineup. |
| `ast_ratio` | Float64 | Assist ratio of the lineup, measured as assists per 100 possessions used. |
| `oreb_pct` | Float64 | Offensive rebound percentage of the lineup: the share of available offensive rebounds it secured, as a fraction. |
| `dreb_pct` | Float64 | Defensive rebound percentage of the lineup: the share of available defensive rebounds it secured, as a fraction. |
| `reb_pct` | Float64 | Total rebound percentage of the lineup: the share of all available rebounds it secured, as a fraction. |
| `tm_tov_pct` | Float64 | Team turnover percentage while the lineup was on court, the share of possessions ending in a turnover (0-1). |
| `efg_pct` | Float64 | Effective field-goal percentage of the lineup, weighting made threes at 1.5 field goals, as a fraction. |
| `ts_pct` | Float64 | True shooting percentage (0-1). |
| `e_pace` | Float64 | Estimated pace of the lineup, in possessions per 48 minutes. |
| `pace` | Float64 | Possessions per 48 minutes. |
| `pace_per40` | Float64 | Pace per40. |
| `poss` | Int64 | Poss. |
| `pie` | Float64 | Player Impact Estimate (0-1). |
| `off_rating_rank` | Int64 | Rank of the lineup by offensive rating among lineups in the source result set (1 = first). |
| `def_rating_rank` | Int64 | Rank of the lineup by defensive rating among lineups in the source result set (1 = first). |
| `net_rating_rank` | Int64 | Rank of the lineup by net rating among lineups in the source result set (1 = first). |
| `ast_pct_rank` | Int64 | Rank of the lineup by assist percentage among lineups in the source result set (1 = first). |
| `ast_to_rank` | Int64 | Rank of the lineup by assist-to-turnover ratio among lineups in the source result set (1 = first). |
| `ast_ratio_rank` | Int64 | Rank of the lineup by assist ratio among lineups in the source result set (1 = first). |
| `oreb_pct_rank` | Int64 | Rank of the lineup by offensive rebound percentage among lineups in the source result set (1 = first). |
| `dreb_pct_rank` | Int64 | Rank of the lineup by defensive rebound percentage among lineups in the source result set (1 = first). |
| `reb_pct_rank` | Int64 | Rank of the lineup by total rebound percentage among lineups in the source result set (1 = first). |
| `tm_tov_pct_rank` | Int64 | Rank of the lineup by team turnover percentage among lineups in the source result set (1 = first). |
| `efg_pct_rank` | Int64 | Rank of the lineup by effective field-goal percentage among lineups in the source result set (1 = first). |
| `ts_pct_rank` | Int64 | Rank of the lineup by true shooting percentage among lineups in the source result set (1 = first). |
| `pace_rank` | Int64 | Rank of the lineup by pace among lineups in the source result set (1 = first). |
| `pie_rank` | Int64 | Rank of the lineup by Player Impact Estimate (PIE) among lineups in the source result set (1 = first). |

**Example**

```python
from sportsdataverse.wnba import load_wnba_stats_lineups
df = load_wnba_stats_lineups(seasons=2026)
print(df.shape)
```

### load_wnba_stats_player_season_stats {#load_wnba_stats_player_season_stats}

`load_wnba_stats_player_season_stats(seasons: 'int | _Iterable[int]', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | _pd.DataFrame'`

Load season-level WNBA player statistics (deprecated).

Source: https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_leaguedash

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| _Iterable[int]` |  | an int or iterable of seasons. |
| `return_as_pandas` | `bool` | `False` | return a pandas DataFrame instead of polars. |

**Returns**

A polars (or pandas) DataFrame, one row per player-season-measure_type, stacked from the `wnba_stats_leaguedash` cube's `player_stats_*` assets (`Base`/`Advanced`/`Misc`/`Scoring`/`Usage`/`Defense` — matches the old `wnba_stats_player_season_stats` tag's coverage; player-level `Opponent`/`Four Factors` are empty upstream and were never populated by either version).

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `player_name` | String | Player name. |
| `nickname` | String | Team or athlete nickname. |
| `team_id` | Int64 | Unique team identifier. |
| `team_abbreviation` | String | Short team abbreviation (e.g. 'LAS'). |
| `age` | Float64 | Player age (in years). |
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
| `tov` | Int64 | Turnovers. |
| `stl` | Int64 | Steals. |
| `blk` | Int64 | Blocks. |
| `blka` | Int64 | Field-goal attempts by the player that were blocked by an opponent. |
| `pf` | Int64 | Personal fouls. |
| `pfd` | Int64 | Personal fouls drawn by the player, meaning fouls committed against them. |
| `pts` | Int64 | Points scored. |
| `plus_minus` | Int64 | Plus/minus point differential while on court. |
| `nba_fantasy_pts` | Float64 | Fantasy points credited to the player under the provider's NBA-style fantasy scoring formula. |
| `dd2` | Int64 | Number of double-doubles recorded by the player, meaning games with 10 or more in two statistical categories. |
| `td3` | Int64 | Number of triple-doubles recorded by the player, meaning games with 10 or more in three statistical categories. |
| `wnba_fantasy_pts` | Float64 | Fantasy points credited to the player under the provider's WNBA fantasy scoring formula. |
| `gp_rank` | Int64 | Player's league-wide rank in games played for the season and measure type. |
| `w_rank` | Int64 | Player's league-wide rank in team wins in games the player appeared in. |
| `l_rank` | Int64 | Player's league-wide rank in team losses in games the player appeared in. |
| `w_pct_rank` | Int64 | Player's league-wide rank in team win percentage in games the player appeared in. |
| `min_rank` | Int64 | Player's league-wide rank in minutes played. |
| `fgm_rank` | Int64 | Player's league-wide rank in field goals made. |
| `fga_rank` | Int64 | Player's league-wide rank in field goal attempts. |
| `fg_pct_rank` | Int64 | Player's league-wide rank in field goal percentage. |
| `fg3_m_rank` | Int64 | Player's league-wide rank in three-point field goals made. |
| `fg3_a_rank` | Int64 | Player's league-wide rank in three-point field goal attempts. |
| `fg3_pct_rank` | Int64 | Player's league-wide rank in three-point field goal percentage. |
| `ftm_rank` | Int64 | Player's league-wide rank in free throws made. |
| `fta_rank` | Int64 | Player's league-wide rank in free throw attempts. |
| `ft_pct_rank` | Int64 | Player's league-wide rank in free throw percentage. |
| `oreb_rank` | Int64 | Player's league-wide rank in offensive rebounds. |
| `dreb_rank` | Int64 | Player's league-wide rank in defensive rebounds. |
| `reb_rank` | Int64 | Player's league-wide rank in total rebounds. |
| `ast_rank` | Int64 | Player's league-wide rank in assists. |
| `tov_rank` | Int64 | Player's league-wide rank in turnovers. |
| `stl_rank` | Int64 | Player's league-wide rank in steals. |
| `blk_rank` | Int64 | Player's league-wide rank in blocked shots. |
| `blka_rank` | Int64 | Player's league-wide rank in their own shot attempts that were blocked. |
| `pf_rank` | Int64 | Player's league-wide rank in personal fouls committed. |
| `pfd_rank` | Int64 | Player's league-wide rank in personal fouls drawn. |
| `pts_rank` | Int64 | Player's league-wide rank in points scored. |
| `plus_minus_rank` | Int64 | Player's league-wide rank in plus-minus. |
| `nba_fantasy_pts_rank` | Int64 | Player's league-wide rank in NBA-style fantasy points. |
| `dd2_rank` | Int64 | Player's league-wide rank in double-doubles. |
| `td3_rank` | Int64 | Player's league-wide rank in triple-doubles. |
| `wnba_fantasy_pts_rank` | Int64 | Player's league-wide rank in WNBA fantasy points. |
| `team_count` | Int64 | Number of teams the player played for during the season. |
| `season` | Int64 | Season identifier (4-digit year or 'YYYY-YY' string). |
| `league_id` | String | League identifier ('10' = WNBA). |
| `season_type` | String | Season type (1=pre-season, 2=regular season, 3=postseason, 4=off-season for ESPN; or string label for WNBA Stats). |
| `per_mode` | String | Aggregation mode the provider applied to the row's stats, for example season totals or per-game values. |
| `measure_type` | String | Stats measure family that the row was stacked from: one of "Base", "Advanced", "Misc", "Scoring", "Usage" or "Defense". |
| `e_off_rating` | Float64 | Estimated offensive rating: the provider's estimate of points scored per 100 possessions while the player is on the floor. |
| `off_rating` | Float64 | Offensive rating: points scored per 100 possessions while the player is on the floor. |
| `sp_work_off_rating` | Float64 |  |
| `e_def_rating` | Float64 | Estimated defensive rating: the provider's estimate of points allowed per 100 possessions while the player is on the floor. |
| `def_rating` | Float64 | Defensive rating: points allowed per 100 possessions while the player is on the floor. |
| `sp_work_def_rating` | Float64 |  |
| `e_net_rating` | Float64 | Estimated net rating: estimated offensive rating minus estimated defensive rating, per 100 possessions. |
| `net_rating` | Float64 | Net rating (off rating - def rating). |
| `sp_work_net_rating` | Float64 |  |
| `ast_pct` | Float64 | Assist percentage. |
| `ast_to` | Float64 | Assist-to-turnover ratio: the player's assists divided by turnovers. |
| `ast_ratio` | Float64 | Assist ratio: assists per 100 possessions used by the player. |
| `oreb_pct` | Float64 | Offensive rebound percentage: share of available offensive rebounds the player grabbed while on the floor. |
| `dreb_pct` | Float64 | Defensive rebound percentage: share of available defensive rebounds the player grabbed while on the floor. |
| `reb_pct` | Float64 | Total rebound percentage: share of all available rebounds the player grabbed while on the floor. |
| `tm_tov_pct` | Float64 | Turnover ratio: the player's turnovers per 100 plays used. |
| `e_tov_pct` | Float64 | Estimated turnover percentage as computed by stats.wnba.com, on a 0-100 scale (e.g., 7.3, not 0.073). |
| `efg_pct` | Float64 | Effective field goal percentage, which credits made three-pointers 1.5 times a made two-pointer. |
| `ts_pct` | Float64 | True shooting percentage (0-1). |
| `usg_pct` | Float64 | Usage percentage: share of team plays the player used while on the floor. |
| `e_usg_pct` | Float64 | Estimated usage percentage, as computed by the provider. |
| `e_pace` | Float64 | Estimated pace, a possession-based measure of how fast the game is played while the player is on court. |
| `pace` | Float64 | Possessions per 48 minutes. |
| `pace_per40` | Float64 | Pace per40. |
| `sp_work_pace` | Float64 |  |
| `pie` | Float64 | Player Impact Estimate (0-1). |
| `poss` | Int64 | Poss. |
| `fgm_pg` | Float64 | Field goals made per game. |
| `fga_pg` | Float64 | Field goal attempts per game. |
| `e_off_rating_rank` | Int64 | Player's league-wide rank in estimated offensive rating. |
| `off_rating_rank` | Int64 | Player's league-wide rank in offensive rating. |
| `sp_work_off_rating_rank` | Int64 |  |
| `e_def_rating_rank` | Int64 | Player's league-wide rank in estimated defensive rating. |
| `def_rating_rank` | Int64 | Player's league-wide rank in defensive rating. |
| `sp_work_def_rating_rank` | Int64 |  |
| `e_net_rating_rank` | Int64 | Player's league-wide rank in estimated net rating. |
| `net_rating_rank` | Int64 | Player's league-wide rank in net rating. |
| `sp_work_net_rating_rank` | Int64 |  |
| `ast_pct_rank` | Int64 | Player's league-wide rank in assist percentage. |
| `ast_to_rank` | Int64 | Player's league-wide rank in assist-to-turnover ratio. |
| `ast_ratio_rank` | Int64 | Player's league-wide rank in assist ratio. |
| `oreb_pct_rank` | Int64 | Player's league-wide rank in offensive rebound percentage. |
| `dreb_pct_rank` | Int64 | Player's league-wide rank in defensive rebound percentage. |
| `reb_pct_rank` | Int64 | Player's league-wide rank in total rebound percentage. |
| `tm_tov_pct_rank` | Int64 | Player's league-wide rank in turnover ratio. |
| `e_tov_pct_rank` | Int64 | Player's league-wide rank in estimated turnover percentage. |
| `efg_pct_rank` | Int64 | Player's league-wide rank in effective field goal percentage. |
| `ts_pct_rank` | Int64 | Player's league-wide rank in true shooting percentage. |
| `usg_pct_rank` | Int64 | Player's league-wide rank in usage percentage. |
| `e_usg_pct_rank` | Int64 | Player's league-wide rank in estimated usage percentage. |
| `e_pace_rank` | Int64 | Player's league-wide rank in estimated pace. |
| `pace_rank` | Int64 | Player's league-wide rank in pace. |
| `sp_work_pace_rank` | Int64 |  |
| `pie_rank` | Int64 | Player's league-wide rank in Player Impact Estimate (PIE). |
| `fgm_pg_rank` | Int64 | Player's league-wide rank in field goals made per game. |
| `fga_pg_rank` | Int64 | Player's league-wide rank in field goal attempts per game. |
| `pts_off_tov` | Int64 | Points the player scored off opponent turnovers. |
| `pts_2_nd_chance` | Int64 | Second-chance points the player scored, meaning points after an offensive rebound. |
| `pts_fb` | Int64 | Fast-break points the player scored. |
| `pts_paint` | Int64 | Points the player scored in the paint. |
| `opp_pts_off_tov` | Float64 | Opponent points scored off turnovers while the player is on the floor. |
| `opp_pts_2_nd_chance` | Float64 | Opponent second-chance points while the player is on the floor. |
| `opp_pts_fb` | Float64 | Opponent fast-break points while the player is on the floor. |
| `opp_pts_paint` | Float64 | Opponent points in the paint while the player is on the floor. |
| `pts_off_tov_rank` | Int64 | Player's league-wide rank in points off turnovers. |
| `pts_2_nd_chance_rank` | Int64 | Player's league-wide rank in second-chance points. |
| `pts_fb_rank` | Int64 | Player's league-wide rank in fast-break points. |
| `pts_paint_rank` | Int64 | Player's league-wide rank in points in the paint. |
| `opp_pts_off_tov_rank` | Int64 | Player's league-wide rank in opponent points off turnovers. |
| `opp_pts_2_nd_chance_rank` | Int64 | Player's league-wide rank in opponent second-chance points. |
| `opp_pts_fb_rank` | Int64 | Player's league-wide rank in opponent fast-break points. |
| `opp_pts_paint_rank` | Int64 | Player's league-wide rank in opponent points in the paint. |
| `pct_fga_2_pt` | Float64 | Share of the player's field goal attempts that were two-pointers. |
| `pct_fga_3_pt` | Float64 | Share of the player's field goal attempts that were three-pointers. |
| `pct_pts_2_pt` | Float64 | Share of the player's points that came from two-point field goals. |
| `pct_pts_2_pt_mr` | Float64 | Share of the player's points that came from mid-range two-point field goals. |
| `pct_pts_3_pt` | Float64 | Share of the player's points that came from three-point field goals. |
| `pct_pts_fb` | Float64 | Share of the player's points that came on fast breaks. |
| `pct_pts_ft` | Float64 | Share of the player's points that came from free throws. |
| `pct_pts_off_tov` | Float64 | Share of the player's points that came off opponent turnovers. |
| `pct_pts_paint` | Float64 | Share of the player's points that came in the paint. |
| `pct_ast_2_pm` | Float64 | Share of the player's made two-point field goals that were assisted. |
| `pct_uast_2_pm` | Float64 | Share of the player's made two-point field goals that were unassisted. |
| `pct_ast_3_pm` | Float64 | Share of the player's made three-point field goals that were assisted. |
| `pct_uast_3_pm` | Float64 | Share of the player's made three-point field goals that were unassisted. |
| `pct_ast_fgm` | Float64 | Share of the player's made field goals that were assisted. |
| `pct_uast_fgm` | Float64 | Share of the player's made field goals that were unassisted. |
| `pct_fga_2_pt_rank` | Int64 | Player's league-wide rank in share of field goal attempts that were two-pointers. |
| `pct_fga_3_pt_rank` | Int64 | Player's league-wide rank in share of field goal attempts that were three-pointers. |
| `pct_pts_2_pt_rank` | Int64 | Player's league-wide rank in share of points from two-point field goals. |
| `pct_pts_2_pt_mr_rank` | Int64 | Player's league-wide rank in share of points from mid-range two-pointers. |
| `pct_pts_3_pt_rank` | Int64 | Player's league-wide rank in share of points from three-point field goals. |
| `pct_pts_fb_rank` | Int64 | Player's league-wide rank in share of points from fast breaks. |
| `pct_pts_ft_rank` | Int64 | Player's league-wide rank in share of points from free throws. |
| `pct_pts_off_tov_rank` | Int64 | Player's league-wide rank in share of points off turnovers. |
| `pct_pts_paint_rank` | Int64 | Player's league-wide rank in share of points in the paint. |
| `pct_ast_2_pm_rank` | Int64 | Player's league-wide rank in share of made two-pointers that were assisted. |
| `pct_uast_2_pm_rank` | Int64 | Player's league-wide rank in share of made two-pointers that were unassisted. |
| `pct_ast_3_pm_rank` | Int64 | Player's league-wide rank in share of made three-pointers that were assisted. |
| `pct_uast_3_pm_rank` | Int64 | Player's league-wide rank in share of made three-pointers that were unassisted. |
| `pct_ast_fgm_rank` | Int64 | Player's league-wide rank in share of made field goals that were assisted. |
| `pct_uast_fgm_rank` | Int64 | Player's league-wide rank in share of made field goals that were unassisted. |
| `pct_fgm` | Float64 | Share of the team's field goals made that the player accounted for while on the floor. |
| `pct_fga` | Float64 | Share of the team's field goal attempts that the player accounted for while on the floor. |
| `pct_fg3_m` | Float64 | Share of the team's made three-pointers that the player accounted for while on the floor. |
| `pct_fg3_a` | Float64 | Share of the team's three-point attempts that the player accounted for while on the floor. |
| `pct_ftm` | Float64 | Share of the team's made free throws that the player accounted for while on the floor. |
| `pct_fta` | Float64 | Share of the team's free throw attempts that the player accounted for while on the floor. |
| `pct_oreb` | Float64 | Share of the team's offensive rebounds that the player accounted for while on the floor. |
| `pct_dreb` | Float64 | Share of the team's defensive rebounds that the player accounted for while on the floor. |
| `pct_reb` | Float64 | Share of the team's total rebounds that the player accounted for while on the floor. |
| `pct_ast` | Float64 | Share of the team's assists that the player accounted for while on the floor. |
| `pct_tov` | Float64 | Share of the team's turnovers that the player accounted for while on the floor. |
| `pct_stl` | Float64 | Share of the team's steals that the player accounted for while on the floor. |
| `pct_blk` | Float64 | Share of the team's blocks that the player accounted for while on the floor. |
| `pct_blka` | Float64 | Share of the team's blocked shot attempts that were the player's while on the floor. |
| `pct_pf` | Float64 | Share of the team's personal fouls that the player committed while on the floor. |
| `pct_pfd` | Float64 | Share of the team's fouls drawn that the player drew while on the floor. |
| `pct_pts` | Float64 | Share of the team's points scored by the player while on court (0-1). |
| `pct_fgm_rank` | Int64 | Player's league-wide rank in share of the team's field goals made while on court. |
| `pct_fga_rank` | Int64 | Player's league-wide rank in share of the team's field goal attempts while on court. |
| `pct_fg3_m_rank` | Int64 | Player's league-wide rank in share of the team's three-point field goals made while on court. |
| `pct_fg3_a_rank` | Int64 | Player's league-wide rank in share of the team's three-point field goal attempts while on court. |
| `pct_ftm_rank` | Int64 | Player's league-wide rank in share of the team's free throws made while on court. |
| `pct_fta_rank` | Int64 | Player's league-wide rank in share of the team's free throw attempts while on court. |
| `pct_oreb_rank` | Int64 | Player's league-wide rank in share of the team's offensive rebounds while on court. |
| `pct_dreb_rank` | Int64 | Player's league-wide rank in share of the team's defensive rebounds while on court. |
| `pct_reb_rank` | Int64 | Player's league-wide rank in share of the team's total rebounds while on court. |
| `pct_ast_rank` | Int64 | Player's league-wide rank in share of the team's assists while on court. |
| `pct_tov_rank` | Int64 | Player's league-wide rank in share of the team's turnovers while on court. |
| `pct_stl_rank` | Int64 | Player's league-wide rank in share of the team's steals while on court. |
| `pct_blk_rank` | Int64 | Player's league-wide rank in share of the team's blocks while on court. |
| `pct_blka_rank` | Int64 | Player's league-wide rank in share of the team's blocked field goal attempts (shots blocked by an opponent) while on court. |
| `pct_pf_rank` | Int64 | Player's league-wide rank in share of the team's personal fouls while on court. |
| `pct_pfd_rank` | Int64 | Player's league-wide rank in share of the team's personal fouls drawn while on court. |
| `pct_pts_rank` | Int64 | Player's league-wide rank in share of the team's points while on court. |
| `def_ws` | Float64 | Defensive win shares credited to the player, rounded to two decimals; values can be negative. |
| `def_ws_raw` | Float64 | Unrounded defensive win shares credited to the player, the full-precision version of `def_ws`. |
| `def_ws_rank` | Int64 | Player's league-wide rank in defensive win shares. |

**Example**

```python
from sportsdataverse.wnba import load_wnba_stats_player_season_stats
df = load_wnba_stats_player_season_stats(seasons=2026)
print(df.shape)

# Pipeline next step (Advanced-only rows)

import polars as pl
adv = df.filter(pl.col("measure_type") == "Advanced")
```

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
| `league_rank` | Int64 |  |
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
| `eliminated_conference` | Int64 |  |
| `eliminated_division` | Int64 |  |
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
| `playoff_seeding` | String |  |
| `clinched_post_season` | Int64 |  |
| `neutral` | String | Neutral. |
| `season` | Int64 | Season identifier (4-digit year or 'YYYY-YY' string). |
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
| `season` | Int64 | Season identifier (4-digit year or 'YYYY-YY' string). |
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

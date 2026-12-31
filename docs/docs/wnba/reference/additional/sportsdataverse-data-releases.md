---
title: "WNBA — additional Python functions — sportsdataverse-data releases: leaguedash–player_season"
sidebar_label: "sportsdataverse-data releases: leaguedash–player_season"
sidebar_position: 3
description: "WNBA — additional Python functions — sportsdataverse-data releases: leaguedash–player_season — function reference in sdv-py, the SportsDataverse Python package."
---
# WNBA — additional Python functions — sportsdataverse-data releases: leaguedash–player_season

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
| `sp_work_off_rating` | Float64 | Offensive rating carried in the stats API's SP_WORK column set (mirrors off_rating) over the split. |
| `e_def_rating` | Float64 | Estimated defensive rating, in points allowed per 100 possessions (lower is better). |
| `def_rating` | Float64 | Defensive rating, in points allowed per 100 possessions (lower is better). |
| `sp_work_def_rating` | Float64 | Defensive rating carried in the stats API's SP_WORK column set (mirrors def_rating) over the split. |
| `e_net_rating` | Float64 | Estimated net rating per 100 possessions (`e_off_rating` - `e_def_rating`), where positive means outscoring opponents. |
| `net_rating` | Float64 | Net rating (off rating - def rating). |
| `sp_work_net_rating` | Float64 | Net rating carried in the stats API's SP_WORK column set (mirrors net_rating) over the split. |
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
| `sp_work_pace` | Float64 | Pace carried in the stats API's SP_WORK column set (mirrors pace) over the split. |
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
| `e_off_rating_rank` | Int64 | Rank of the player's estimated offensive rating among all players in the season's frame. |
| `off_rating_rank` | Int64 | Rank by offensive rating (`off_rating`), with higher ratings ranking closer to 1. |
| `sp_work_off_rating_rank` | Int64 | League rank of the row's offensive rating carried in the stats API's SP_WORK column set (mirrors off_rating) for the season and split. |
| `e_def_rating_rank` | Int64 | Rank of the player's estimated defensive rating among all players in the season's frame. |
| `def_rating_rank` | Int64 | Rank by defensive rating (`def_rating`), with lower ratings ranking closer to 1. |
| `sp_work_def_rating_rank` | Int64 | League rank of the row's defensive rating carried in the stats API's SP_WORK column set (mirrors def_rating) for the season and split. |
| `e_net_rating_rank` | Int64 | Rank of the player's estimated net rating among all players in the season's frame. |
| `net_rating_rank` | Int64 | Rank by net rating (`net_rating`), with higher ratings ranking closer to 1. |
| `sp_work_net_rating_rank` | Int64 | League rank of the row's net rating carried in the stats API's SP_WORK column set (mirrors net_rating) for the season and split. |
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
| `sp_work_pace_rank` | Int64 | League rank of the row's pace carried in the stats API's SP_WORK column set (mirrors pace) for the season and split. |
| `pie_rank` | Int64 | Rank of the row's player, team or lineup by Player Impact Estimate. |
| `fgm_rank` | Int64 | Rank of the row's player, team or lineup by field goals made. |
| `fga_rank` | Int64 | Rank of the row's player, team or lineup by field goal attempts. |
| `fgm_pg_rank` | Int64 | Rank of the player by field goals made per game. |
| `fga_pg_rank` | Int64 | Rank of the player by field goal attempts per game. |
| `fg_pct_rank` | Int64 | Rank of the row's player, team or lineup by field goal percentage. |
| `team_count` | Int64 | Number of teams the player played for in the season. |
| `season` | Int64 | Season, the calendar year it is played in. |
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
| `season` | Int64 | Season, the calendar year it is played in. |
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

### load_wnba_stats_matchups {#load_wnba_stats_matchups}

`load_wnba_stats_matchups(seasons: 'int | _Iterable[int]', per_mode: '_Choice' = None, return_as_pandas: 'bool' = False, season_type: '_Choice' = 'regular-season') -> 'pl.DataFrame | _pd.DataFrame'`

Load offensive-vs-defensive player matchups (the `wnba_stats_matchups` release).

Source: https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/wnba_stats_matchups

Reads `leagueseasonmatchups_{season_type}_{per_mode}_{season}.parquet` from
`wnba_stats_matchups`: one row per (offensive player, defensive player) pair. The
regular-season files by default; `season_type="playoffs"` reads the playoff files.
The WNBA twin of `sportsdataverse.nba.load_nba_stats_matchups`, without the
position roll-up, which the release does not carry.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| Iterable[int]` |  | Season(s), one calendar year each. 2023 is the earliest on the tag; stats.wnba.com has no matchups before it. |
| `per_mode` | `str \| Iterable[str] \| None` | `None` | `"pergame"` and/or `"totals"`; `None` reads both. `matchup_min` is `"MM:SS"` text in `totals` files and decimal minutes in `pergame` files, so reading both makes it String; counting columns (Int64 in `totals` files through 2025, Float64 in 2026 and in `pergame` files) widen to Float64. Pass one `per_mode` to keep the native dtypes. |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe. If False, returns a polars dataframe. |
| `season_type` | `str \| Iterable[str] \| None` | `'regular-season'` | `"regular-season"` (the default) and/or `"playoffs"`, the release's file names; `None` reads both. Rows carry the file's `season_type`. |

**Returns**

One row per matchup pair per season type and per mode (13,000 to 23,000 per regular season and per mode). `season_id` is stats.wnba.com's code (`22024`, `42024` for playoffs). An empty frame when no requested season is published.

| col_name | type | description |
|---|---|---|
| `season_id` | String | stats.wnba.com season code: a season-type digit (2 = regular season, 4 = playoffs) followed by the season, e.g. '22024' = the 2024 regular season. |
| `off_player_id` | Int64 | stats.wnba.com identifier of the offensive player in the matchup; Int64. |
| `off_player_name` | String | Offensive player's display name. |
| `def_player_id` | Int64 | stats.wnba.com identifier of the defender; Int64. |
| `def_player_name` | String | Defender's display name. |
| `gp` | Int64 | Games played in the split. |
| `matchup_min` | String | Time matched up: 'MM:SS' text in 'totals' files, decimal minutes in 'pergame' files (String when both are loaded together). |
| `partial_poss` | Float64 | Possessions the pair was matched up for, apportioned by time (fractional). |
| `player_pts` | Float64 | Points the offensive player scored while guarded by the defender. |
| `team_pts` | Float64 | Points the offensive player's team scored while the pair was matched up. |
| `matchup_ast` | Float64 | Assists by the offensive player while guarded by the defender. |
| `matchup_tov` | Float64 | Turnovers by the offensive player while guarded by the defender. |
| `matchup_blk` | Float64 | Blocks by the defender on the offensive player's shots. |
| `matchup_fgm` | Float64 | Field goals made by the offensive player against the defender. |
| `matchup_fga` | Float64 | Field goals attempted by the offensive player against the defender. |
| `matchup_fg_pct` | Float64 | Field-goal percentage (0-1) of the offensive player against the defender. |
| `matchup_fg3_m` | Float64 | Three-pointers made by the offensive player against the defender. |
| `matchup_fg3_a` | Float64 | Three-pointers attempted by the offensive player against the defender. |
| `matchup_fg3_pct` | Float64 | Three-point percentage (0-1) of the offensive player against the defender. |
| `help_blk` | Int64 | Help-defense blocks credited to the matchup; stats.wnba.com ships 0 in every row checked. |
| `help_fgm` | Int64 | Field goals made against help defense; stats.wnba.com ships 0 in every row checked. |
| `help_fga` | Int64 | Field goals attempted against help defense; stats.wnba.com ships 0 in every row checked. |
| `help_fg_perc` | Int64 | Field-goal percentage against help defense; stats.wnba.com ships 0 in every row checked. |
| `matchup_ftm` | Float64 | Free throws made by the offensive player on fouls by the defender. |
| `matchup_fta` | Float64 | Free throws attempted by the offensive player on fouls by the defender. |
| `sfl` | Float64 | Shooting fouls committed by the defender on the offensive player. |
| `matchup_time_sec` | Float64 | Time matched up in seconds; in every 'totals' file and no 'pergame' file (null on 'pergame' rows). |
| `season` | Int64 | WNBA season, one calendar year; the same year as the `seasons` argument. |
| `season_type` | String | Season type of the source file: 'regular-season' or 'playoffs' (the release file-name token). |
| `per_mode` | String | Aggregation of the source file: 'pergame' (per-game averages) or 'totals' (season totals); stamped from the file name when the rows lack it. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `per_mode` or `season_type` is unknown. |
| `SeasonNotFoundError` | If any requested season is below 2023. |
| `AssetFetchError` | If a release asset request fails. |

**Example**

```python
from sportsdataverse.wnba import load_wnba_stats_matchups
pairs = load_wnba_stats_matchups(2025, per_mode="totals")
print(pairs.shape)
playoffs = load_wnba_stats_matchups(2025, per_mode="totals", season_type="playoffs")

# Pipeline next step (who guarded a scorer the most)

import polars as pl
pairs.filter(pl.col("off_player_id") == 1628932).sort("partial_poss", descending=True).head()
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
| `season` | Int64 | Season, the calendar year it is played in. |
| `league_id` | String | League identifier ('10' = WNBA). |
| `season_type` | String | Season type (1=pre-season, 2=regular season, 3=postseason, 4=off-season for ESPN; or string label for WNBA Stats). |
| `per_mode` | String | Aggregation mode the provider applied to the row's stats, for example season totals or per-game values. |
| `measure_type` | String | Stats measure family that the row was stacked from: one of "Base", "Advanced", "Misc", "Scoring", "Usage" or "Defense". |
| `e_off_rating` | Float64 | Estimated offensive rating: the provider's estimate of points scored per 100 possessions while the player is on the floor. |
| `off_rating` | Float64 | Offensive rating: points scored per 100 possessions while the player is on the floor. |
| `sp_work_off_rating` | Float64 | Offensive rating carried in the stats API's SP_WORK column set (mirrors off_rating) over the split. |
| `e_def_rating` | Float64 | Estimated defensive rating: the provider's estimate of points allowed per 100 possessions while the player is on the floor. |
| `def_rating` | Float64 | Defensive rating: points allowed per 100 possessions while the player is on the floor. |
| `sp_work_def_rating` | Float64 | Defensive rating carried in the stats API's SP_WORK column set (mirrors def_rating) over the split. |
| `e_net_rating` | Float64 | Estimated net rating: estimated offensive rating minus estimated defensive rating, per 100 possessions. |
| `net_rating` | Float64 | Net rating (off rating - def rating). |
| `sp_work_net_rating` | Float64 | Net rating carried in the stats API's SP_WORK column set (mirrors net_rating) over the split. |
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
| `sp_work_pace` | Float64 | Pace carried in the stats API's SP_WORK column set (mirrors pace) over the split. |
| `pie` | Float64 | Player Impact Estimate (0-1). |
| `poss` | Int64 | Poss. |
| `fgm_pg` | Float64 | Field goals made per game. |
| `fga_pg` | Float64 | Field goal attempts per game. |
| `e_off_rating_rank` | Int64 | Player's league-wide rank in estimated offensive rating. |
| `off_rating_rank` | Int64 | Player's league-wide rank in offensive rating. |
| `sp_work_off_rating_rank` | Int64 | League rank of the row's offensive rating carried in the stats API's SP_WORK column set (mirrors off_rating) for the season and split. |
| `e_def_rating_rank` | Int64 | Player's league-wide rank in estimated defensive rating. |
| `def_rating_rank` | Int64 | Player's league-wide rank in defensive rating. |
| `sp_work_def_rating_rank` | Int64 | League rank of the row's defensive rating carried in the stats API's SP_WORK column set (mirrors def_rating) for the season and split. |
| `e_net_rating_rank` | Int64 | Player's league-wide rank in estimated net rating. |
| `net_rating_rank` | Int64 | Player's league-wide rank in net rating. |
| `sp_work_net_rating_rank` | Int64 | League rank of the row's net rating carried in the stats API's SP_WORK column set (mirrors net_rating) for the season and split. |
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
| `sp_work_pace_rank` | Int64 | League rank of the row's pace carried in the stats API's SP_WORK column set (mirrors pace) for the season and split. |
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

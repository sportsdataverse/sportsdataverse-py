---
title: "NBA — additional Python functions — sportsdataverse-data releases: shooting–synergy"
sidebar_label: "sportsdataverse-data releases: shooting–synergy"
sidebar_position: 4
description: "NBA — additional Python functions — sportsdataverse-data releases: shooting–synergy — function reference in sdv-py, the SportsDataverse Python package."
---
# NBA — additional Python functions — sportsdataverse-data releases: shooting–synergy

### load_nba_stats_shooting {#load_nba_stats_shooting}

`load_nba_stats_shooting(table: 'str', seasons: 'int | Iterable[int]', return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Load one table of the `nba_stats_shooting` release: shooting by zone, tracked shots or shot defense.

Source: https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_shooting

The tables, exported as `NBA_STATS_SHOOTING_TABLES`:

* `player_shot_locations`, `team_shot_locations`: makes, attempts and percentage in each zone of the floor.
* `player_opp_shot_locations`, `team_opp_shot_locations`: the same for the opponents, for a player while on
  the floor.
* `player_shots`, `team_shots`, `opp_shots`: two-pointers, three-pointers and effective percentage from
  tracked shots; `opp_shots` is what each team's opponents shot.
* `player_shot_defense`, `team_shot_defense`: shots taken with the player or team as the closest defender,
  against the same shooters' usual percentage.

Every file stacks regular season and playoffs, per-game averages and totals and, for shot defense, six kinds of
shot that overlap. Filter on `season_type`, `per_mode` and `defense_category` before summing. In
`player_shot_defense` a player whose listed position changed during the season has a row per position.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `table` | `str` |  | One of `NBA_STATS_SHOOTING_TABLES`, e.g. `"team_shot_locations"`. |
| `seasons` | `int \| Iterable[int]` |  | Season START year(s), e.g. `2024` for 2024-25 (the asset is keyed by the END year; the loader translates). The shot location tables start in 1996, the others in 2013. |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe. If False, returns a polars dataframe. |

**Returns**

One row per player or team per split. `season` is the END year (`2025` for 2024-25). Each table has its own columns: the returns table lists all of them and says which table a column belongs to. An empty frame when no requested season is published.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | stats.nba.com player identifier; Int64, joins to every other nba_stats loader. Player tables only. |
| `player_name` | String | Player's full name as stats.nba.com lists it. Player tables only. |
| `player_last_team_id` | Int64 | stats.nba.com id of the player's last team of the season (player_shots and player_shot_defense). |
| `player_last_team_abbreviation` | String | Abbreviation of the player's last team of the season (player_shots and player_shot_defense). |
| `player_position` | String | Listed position, e.g. 'G' or 'F-C' (player_shot_defense). A player whose listed position changed during the season has a row for each. |
| `team_id` | Int64 | stats.nba.com team identifier; Int64. Team tables and the player shot location tables. |
| `team_name` | String | Team's full name, e.g. 'Boston Celtics'. Team tables only. |
| `team_abbreviation` | String | Team abbreviation, e.g. 'BOS'. Not in the team shot location tables. |
| `age` | Float64 | Player's age in years as stats.nba.com lists it for the season. Player tables only. |
| `nickname` | String | Player's first name or nickname as stats.nba.com lists it (player shot location tables). |
| `gp` | Int64 | Games played in the split. Tracked shot and shot defense tables. |
| `g` | Int64 | Games stats.nba.com counts for the split (its G column). Tracked shot and shot defense tables. |
| `fga_frequency` | Float64 | Share (0-1) of all field-goal attempts that the row covers; 1 because these tables cover every shot. |
| `fgm` | Float64 | Field goals made in the row's per_mode. In opp_shots, made by the team's opponents. |
| `fga` | Float64 | Field goals attempted in the row's per_mode. In opp_shots, attempted by the team's opponents. |
| `fg_pct` | Float64 | Field-goal percentage (0-1). |
| `efg_pct` | Float64 | Effective field-goal percentage (0-1), weighting made threes by 1.5. |
| `fg2_a_frequency` | Float64 | Share (0-1) of field-goal attempts that were two-pointers. |
| `fg2_m` | Float64 | Two-point field goals made. |
| `fg2_a` | Float64 | Two-point field goals attempted. |
| `fg2_pct` | Float64 | Two-point field-goal percentage (0-1). |
| `fg3_a_frequency` | Float64 | Share (0-1) of field-goal attempts that were three-pointers. |
| `fg3_m` | Float64 | Three-point field goals made. |
| `fg3_a` | Float64 | Three-point field goals attempted. |
| `fg3_pct` | Float64 | Three-point field-goal percentage (0-1). |
| `freq` | Float64 | Share (0-1) of the shots defended that fall in the row's defense_category (shot defense tables). |
| `d_fgm` | Float64 | Field goals made while the player or team was the closest defender (shot defense tables). |
| `d_fga` | Float64 | Field goals attempted while the player or team was the closest defender (shot defense tables). |
| `d_fg_pct` | Float64 | Field-goal percentage (0-1) allowed as the closest defender (shot defense tables). |
| `normal_fg_pct` | Float64 | Usual field-goal percentage (0-1) of the same shooters on this kind of shot (shot defense tables). |
| `pct_plusminus` | Float64 | d_fg_pct minus normal_fg_pct: negative means shooters did worse than usual (shot defense tables). |
| `restricted_area_fgm` | Float64 | Field goals made in the restricted area (shot location tables). |
| `restricted_area_fga` | Float64 | Field goals attempted in the restricted area (shot location tables). |
| `restricted_area_fg_pct` | Float64 | Field-goal percentage (0-1) in the restricted area (shot location tables). |
| `in_the_paint_non_ra_fgm` | Float64 | Field goals made in the paint outside the restricted area (shot location tables). |
| `in_the_paint_non_ra_fga` | Float64 | Field goals attempted in the paint outside the restricted area (shot location tables). |
| `in_the_paint_non_ra_fg_pct` | Float64 | Field-goal percentage (0-1) in the paint outside the restricted area (shot location tables). |
| `mid_range_fgm` | Float64 | Field goals made from mid-range (shot location tables). |
| `mid_range_fga` | Float64 | Field goals attempted from mid-range (shot location tables). |
| `mid_range_fg_pct` | Float64 | Field-goal percentage (0-1) from mid-range (shot location tables). |
| `left_corner_3_fgm` | Float64 | Field goals made from three in the left corner (shot location tables). |
| `left_corner_3_fga` | Float64 | Field goals attempted from three in the left corner (shot location tables). |
| `left_corner_3_fg_pct` | Float64 | Field-goal percentage (0-1) from three in the left corner (shot location tables). |
| `right_corner_3_fgm` | Float64 | Field goals made from three in the right corner (shot location tables). |
| `right_corner_3_fga` | Float64 | Field goals attempted from three in the right corner (shot location tables). |
| `right_corner_3_fg_pct` | Float64 | Field-goal percentage (0-1) from three in the right corner (shot location tables). |
| `above_the_break_3_fgm` | Float64 | Field goals made from three above the break (shot location tables). |
| `above_the_break_3_fga` | Float64 | Field goals attempted from three above the break (shot location tables). |
| `above_the_break_3_fg_pct` | Float64 | Field-goal percentage (0-1) from three above the break (shot location tables). |
| `backcourt_fgm` | Float64 | Field goals made from the backcourt (shot location tables). |
| `backcourt_fga` | Float64 | Field goals attempted from the backcourt (shot location tables). |
| `backcourt_fg_pct` | Float64 | Field-goal percentage (0-1) from the backcourt (shot location tables). |
| `corner_3_fgm` | Float64 | Field goals made from three in either corner (left plus right) (shot location tables). |
| `corner_3_fga` | Float64 | Field goals attempted from three in either corner (left plus right) (shot location tables). |
| `corner_3_fg_pct` | Float64 | Field-goal percentage (0-1) from three in either corner (left plus right) (shot location tables). |
| `restricted_area_opp_fgm` | Float64 | Opponent field goals made in the restricted area (opponent shot location tables). |
| `restricted_area_opp_fga` | Float64 | Opponent field goals attempted in the restricted area (opponent shot location tables). |
| `restricted_area_opp_fg_pct` | Float64 | Opponent field-goal percentage (0-1) in the restricted area (opponent shot location tables). |
| `in_the_paint_non_ra_opp_fgm` | Float64 | Opponent field goals made in the paint outside the restricted area (opponent shot location tables). |
| `in_the_paint_non_ra_opp_fga` | Float64 | Opponent field goals attempted in the paint outside the restricted area (opponent shot location tables). |
| `in_the_paint_non_ra_opp_fg_pct` | Float64 | Opponent field-goal percentage (0-1) in the paint outside the restricted area (opponent shot location tables). |
| `mid_range_opp_fgm` | Float64 | Opponent field goals made from mid-range (opponent shot location tables). |
| `mid_range_opp_fga` | Float64 | Opponent field goals attempted from mid-range (opponent shot location tables). |
| `mid_range_opp_fg_pct` | Float64 | Opponent field-goal percentage (0-1) from mid-range (opponent shot location tables). |
| `left_corner_3_opp_fgm` | Float64 | Opponent field goals made from three in the left corner (opponent shot location tables). |
| `left_corner_3_opp_fga` | Float64 | Opponent field goals attempted from three in the left corner (opponent shot location tables). |
| `left_corner_3_opp_fg_pct` | Float64 | Opponent field-goal percentage (0-1) from three in the left corner (opponent shot location tables). |
| `right_corner_3_opp_fgm` | Float64 | Opponent field goals made from three in the right corner (opponent shot location tables). |
| `right_corner_3_opp_fga` | Float64 | Opponent field goals attempted from three in the right corner (opponent shot location tables). |
| `right_corner_3_opp_fg_pct` | Float64 | Opponent field-goal percentage (0-1) from three in the right corner (opponent shot location tables). |
| `above_the_break_3_opp_fgm` | Float64 | Opponent field goals made from three above the break (opponent shot location tables). |
| `above_the_break_3_opp_fga` | Float64 | Opponent field goals attempted from three above the break (opponent shot location tables). |
| `above_the_break_3_opp_fg_pct` | Float64 | Opponent field-goal percentage (0-1) from three above the break (opponent shot location tables). |
| `backcourt_opp_fgm` | Float64 | Opponent field goals made from the backcourt (opponent shot location tables). |
| `backcourt_opp_fga` | Float64 | Opponent field goals attempted from the backcourt (opponent shot location tables). |
| `backcourt_opp_fg_pct` | Float64 | Opponent field-goal percentage (0-1) from the backcourt (opponent shot location tables). |
| `corner_3_opp_fgm` | Float64 | Opponent field goals made from three in either corner (left plus right) (opponent shot location tables). |
| `corner_3_opp_fga` | Float64 | Opponent field goals attempted from three in either corner (left plus right) (opponent shot location tables). |
| `corner_3_opp_fg_pct` | Float64 | Opponent field-goal percentage (0-1) from three in either corner (left plus right) (opponent shot location tables). |
| `season` | Int64 | Season END year (2025 for 2024-25), the year in the file name. |
| `season_type` | String | 'regular-season' or 'playoffs'. Filter on it before summing: a file holds both. |
| `per_mode` | String | 'pergame' (per-game averages) or 'totals' (season totals). Filter on it before summing: a file holds both. |
| `defense_category` | String | Kind of shot defended: 'overall', '2-pointers', '3-pointers', 'less-than-6ft', 'less-than-10ft' or 'greater-than-15ft'. They overlap, so read one at a time (shot defense tables). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `table` is not one of `NBA_STATS_SHOOTING_TABLES`. |
| `SeasonNotFoundError` | If any requested season is below the table's first one. |
| `AssetFetchError` | If a release asset request fails (a 403 or an exhausted retry budget) -- distinct from an absent season, which is skipped. |

**Example**

```python
from sportsdataverse.nba import load_nba_stats_shooting
zones = load_nba_stats_shooting("team_shot_locations", seasons=2024)
print(zones.shape)

# Corner threes attempted per game in the regular season

import polars as pl
split = (pl.col("season_type") == "regular-season") & (pl.col("per_mode") == "pergame")
zones.filter(split).sort("corner_3_fga", descending=True).select("team_name", "corner_3_fga").head()

# Pipeline next step (rim defenders over three seasons)

defense = load_nba_stats_shooting("player_shot_defense", seasons=range(2022, 2025))
defense.filter(
    pl.col("defense_category") == "less-than-6ft",
    pl.col("season_type") == "regular-season",
    pl.col("per_mode") == "totals",
    pl.col("d_fga") >= 300,
).sort("pct_plusminus").head()
```

### load_nba_stats_synergy {#load_nba_stats_synergy}

`load_nba_stats_synergy(seasons: 'int | Iterable[int]', season_type: '_Choice' = None, per_mode: '_Choice' = None, type_grouping: '_Choice' = None, play_type: '_Choice' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Load Synergy play-type stats (the `nba_stats_synergy` release).

Source: https://github.com/sportsdataverse/sportsdataverse-data/releases/tag/nba_stats_synergy

`nba_stats_synergy` publishes 72 files per season, one per
(season type, play type, offensive/defensive, per mode) combination, named
`{season_type}_{play_type}_{type_grouping}_{per_mode}_{END year}.parquet`.
This loader reads the requested combinations (all of them by default) and
unions them into one frame, one row per player per play type per split.
`season_type` and `per_mode` are stamped from the file name when a file's
rows do not carry them, so every row says which file it came from.

**Traded players, 2024-25 on.** A player has one row per team, and `gp` and the
counts cover the games with that team. Since 2024-25 stats.nba.com leaves out the
later team in most play types: on offense `cut`, `misc`, `offrebound`,
`spotup` and `transition`, on defense `isolation`, `prballhandler` and
`spotup`, and some rows of the others. The request is the same for every play
type, so the gap is in the league's answer. Don't add a traded player's play types
into a season total for those seasons.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| Iterable[int]` |  | Season START year(s), e.g. `2024` for 2024-25 (the asset is keyed by the END year; the loader translates). 2015 (2015-16) is the earliest season on the tag. |
| `season_type` | `str \| Iterable[str] \| None` | `None` | `"regular-season"` and/or `"playoffs"`; `None` reads both. |
| `per_mode` | `str \| Iterable[str] \| None` | `None` | `"pergame"` and/or `"totals"`; `None` reads both. Counting columns (`poss`, `pts`, `fgm`, `fga`, `fgmx`) are Int64 in `totals` files and Float64 in `pergame` files, so reading both widens them to Float64. |
| `type_grouping` | `str \| Iterable[str] \| None` | `None` | `"offensive"` and/or `"defensive"`; `None` reads both. |
| `play_type` | `str \| Iterable[str] \| None` | `None` | Play type(s) from `NBA_STATS_SYNERGY_PLAY_TYPES` (e.g. `"isolation"`); `None` reads every play type of each requested type grouping. |
| `return_as_pandas` | `bool` | `False` | If True, returns a pandas dataframe. If False, returns a polars dataframe. |

**Returns**

One row per player per play type per type grouping per season type per per mode. `season` is the END year (`2025` for 2024-25), the published assets' own stamp; `season_id` is stats.nba.com's code (`22024`). An empty frame when no requested season is published.

| col_name | type | description |
|---|---|---|
| `season_id` | String | stats.nba.com season code: a season-type digit (2 = regular season, 4 = playoffs) followed by the season's START year, e.g. '22024' = the 2024-25 regular season. |
| `player_id` | Int64 | stats.nba.com player identifier (PERSON_ID); Int64, joins to every other nba_stats loader. |
| `player_name` | String | Player's full name as stats.nba.com lists it (e.g. 'Nikola Jokic'). |
| `team_id` | Int64 | stats.nba.com team identifier; Int64. |
| `team_abbreviation` | String | Team tricode (e.g. 'BOS'). |
| `team_name` | String | Team nickname (e.g. 'Celtics'). |
| `play_type` | String | Synergy play type as stats.nba.com labels it, e.g. 'Isolation', 'PRBallHandler', 'Spotup', 'Transition'. |
| `type_grouping` | String | 'Offensive' (the player's own possessions of this play type) or 'Defensive' (opponent possessions of this play type the player defended). |
| `percentile` | Float64 | Percentile rank (0-1) of the row's points per possession among players with this play type. |
| `gp` | Int64 | Games played in the split. |
| `poss_pct` | Float64 | Frequency: share (0-1) of the player's possessions that were this play type. |
| `ppp` | Float64 | Points per possession on this play type. |
| `fg_pct` | Float64 | Field-goal percentage (0-1) on this play type. |
| `ft_poss_pct` | Float64 | Share (0-1) of this play type's possessions that produced free throws. |
| `tov_poss_pct` | Float64 | Share (0-1) of this play type's possessions that ended in a turnover. |
| `sf_poss_pct` | Float64 | Share (0-1) of this play type's possessions that drew a shooting foul. |
| `plusone_poss_pct` | Float64 | Share (0-1) of this play type's possessions that ended in an and-one. |
| `score_poss_pct` | Float64 | Share (0-1) of this play type's possessions that scored at least one point. |
| `efg_pct` | Float64 | Effective field-goal percentage (0-1), weighting made threes by 1.5. |
| `poss` | Float64 | Possessions of this play type (Int64 in 'totals' files, Float64 per game). |
| `pts` | Float64 | Points scored on this play type. |
| `fgm` | Float64 | Field goals made on this play type. |
| `fga` | Float64 | Field goals attempted on this play type. |
| `fgmx` | Float64 | Field goals missed on this play type. |
| `season` | Int64 | END year of the NBA season (2025 = 2024-25) -- the published asset's own stamp, one more than the `seasons` argument. |
| `season_type` | String | Season type of the source file: 'regular-season' or 'playoffs' (the release file-name token). |
| `per_mode` | String | Aggregation of the source file: 'pergame' (per-game averages) or 'totals' (season totals); stamped from the file name when the rows lack it. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a filter value is unknown, or if `play_type` and `type_grouping` select no published file (e.g. a defensive `cut`). |
| `SeasonNotFoundError` | If any requested season is below 2015. |
| `AssetFetchError` | If a release asset request fails (a 403 or an exhausted retry budget) -- distinct from an absent season, which is skipped. |

**Example**

```python
from sportsdataverse.nba import load_nba_stats_synergy
iso = load_nba_stats_synergy(2024, play_type="isolation", per_mode="totals")
print(iso.shape)

# Every play type for one split

off = load_nba_stats_synergy(2024, season_type="regular-season", type_grouping="offensive")

# Pipeline next step (most efficient isolation scorers)

import polars as pl
iso.filter(pl.col("poss") >= 100).sort("ppp", descending=True).head()
```

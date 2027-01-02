---
title: "Women's college basketball — additional Python functions — Analytics: ncaa_wbb–wbb_epv"
sidebar_label: "Analytics: ncaa_wbb–wbb_epv"
sidebar_position: 15
description: "Women's college basketball — additional Python functions — Analytics: ncaa_wbb–wbb_epv — function reference in sdv-py, the SportsDataverse Python package."
---
# Women's college basketball — additional Python functions — Analytics: ncaa_wbb–wbb_epv

### ncaa_wbb_on_off {#ncaa_wbb_on_off}

`ncaa_wbb_on_off(players: 'str | Sequence[str]', lineups: 'pl.DataFrame', *, included: 'str | Sequence[str] | None' = None, excluded: 'str | Sequence[str] | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Team stats for every on/off combination of the given WBB players.

Pure delegation to
`sportsdataverse.mbb.mbb_ncaa_lineups.ncaa_mbb_on_off`
(wbigballR `on_off_generator`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `players` | `str \| Sequence[str]` |  | Player name(s) to split on (the `status` axis). |
| `lineups` | `DataFrame` |  | Lineups frame from `ncaa_wbb_lineups`. |
| `included` | `str \| Sequence[str] \| None` | `None` | Optional membership filter forwarded to `ncaa_wbb_player_lineups`. |
| `excluded` | `str \| Sequence[str] \| None` | `None` | Optional membership filter forwarded to `ncaa_wbb_player_lineups`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

`2^k` rows — `status` + the stat columns.

| col_name | type | description |
|---|---|---|
| `status` | String | Status label. |
| `mins` | Float64 | Total minutes played, summed over every lineup that matches the row's on/off combination; 0 when no lineup matches. |
| `o_mins` | Float64 | Minutes spent on offense, summed over the lineups matching the row's on/off combination. |
| `d_mins` | Float64 | Minutes spent on defense, summed over the lineups matching the row's on/off combination. |
| `o_poss` | Float64 | Offensive possessions, summed over the lineups matching the row's on/off combination. |
| `d_poss` | Float64 | Defensive (opponent) possessions, summed over the lineups matching the row's on/off combination. |
| `ortg` | Float64 | Offensive rating: points scored per 100 offensive possessions (pts / o_poss * 100), rounded to 3 decimals. |
| `drtg` | Float64 | Defensive rating: opponent points allowed per 100 defensive possessions (d_pts / d_poss * 100), rounded to 3 decimals. |
| `netrtg` | Float64 | Net rating, offensive rating minus defensive rating, computed from the unrounded ratings and then rounded to 3 decimals. |
| `pts` | Float64 | Points scored. |
| `d_pts` | Float64 | Points allowed to the opponent, summed over the lineups matching the row's on/off combination. |
| `fga` | Float64 | Field goal attempts. |
| `d_fga` | Float64 | Opponent field-goal attempts, summed over the matching lineups. |
| `fgm` | Float64 | Field goals made. |
| `d_fgm` | Float64 | Opponent field goals made, summed over the matching lineups. |
| `tpa` | Float64 | Three-point attempts, summed over the matching lineups. |
| `d_tpa` | Float64 | Opponent three-point attempts, summed over the matching lineups. |
| `tpm` | Float64 | Three-pointers made, summed over the matching lineups. |
| `d_tpm` | Float64 | Opponent three-pointers made, summed over the matching lineups. |
| `fta` | Float64 | Free throw attempts. |
| `d_fta` | Float64 | Opponent free-throw attempts, summed over the matching lineups. |
| `ftm` | Float64 | Free throws made. |
| `d_ftm` | Float64 | Opponent free throws made, summed over the matching lineups. |
| `rima` | Float64 | Field-goal attempts at the rim, summed over the matching lineups. |
| `d_rima` | Float64 | Opponent field-goal attempts at the rim, summed over the matching lineups. |
| `rimm` | Float64 | Field goals made at the rim, summed over the matching lineups. |
| `d_rimm` | Float64 | Opponent field goals made at the rim, summed over the matching lineups. |
| `orb` | Float64 | Offensive rebounds, summed over the matching lineups. |
| `d_orb` | Float64 | Opponent offensive rebounds, summed over the matching lineups. |
| `drb` | Float64 | Defensive rebounds, summed over the matching lineups. |
| `d_drb` | Float64 | Opponent defensive rebounds, summed over the matching lineups. |
| `blk` | Float64 | Blocks. |
| `d_blk` | Float64 | Blocks by the opponent, summed over the matching lineups. |
| `to` | Float64 | To. |
| `d_to` | Float64 | Opponent turnovers, summed over the matching lineups. |
| `ast` | Float64 | Assists. |
| `d_ast` | Float64 | Opponent assists, summed over the matching lineups. |
| `e_poss` | Float64 | Estimated possessions: the average of the team and opponent estimates, each rounded to a whole number and computed as FGA + 0.475 * FTA - offensive rebounds + turnovers. |
| `fg_pct` | Float64 | Field goal percentage (0-1). |
| `d_fg_pct` | Float64 | Opponent field-goal percentage as a fraction (d_fgm / d_fga); 0 when undefined. |
| `tpp` | Float64 | Three-point percentage as a fraction (tpm / tpa); 0 when undefined. |
| `d_tpp` | Float64 | Opponent three-point percentage as a fraction (d_tpm / d_tpa); 0 when undefined. |
| `ftp` | Float64 | Free-throw percentage as a fraction (ftm / fta); 0 when undefined. |
| `d_ftp` | Float64 | Opponent free-throw percentage as a fraction (d_ftm / d_fta); 0 when undefined. |
| `efg_pct` | Float64 | Effective field-goal percentage as a fraction, (fgm + 0.5 * tpm) / fga. |
| `d_efg_pct` | Float64 | Opponent effective field-goal percentage as a fraction, (d_fgm + 0.5 * d_tpm) / d_fga. |
| `ts_pct` | Float64 | True shooting percentage (0-1). |
| `d_ts_pct` | Float64 | Opponent true-shooting percentage as a fraction, (d_pts / 2) / (d_fga + 0.475 * d_fta). |
| `rim_pct` | Float64 | Field-goal percentage on shots at the rim, as a fraction (rimm / rima). |
| `d_rim_pct` | Float64 | Opponent field-goal percentage on shots at the rim, as a fraction (d_rimm / d_rima). |
| `mid_pct` | Float64 | Mid-range field-goal percentage as a fraction: makes that are neither at the rim nor threes, divided by the matching attempts. |
| `d_mid_pct` | Float64 | Opponent mid-range field-goal percentage as a fraction: makes that are neither at the rim nor threes, divided by the matching attempts. |
| `tp_rate` | Float64 | Share of field-goal attempts taken from three, as a fraction (tpa / fga). |
| `d_tp_rate` | Float64 | Share of opponent field-goal attempts taken from three, as a fraction (d_tpa / d_fga). |
| `rim_rate` | Float64 | Share of field-goal attempts taken at the rim, as a fraction (rima / fga). |
| `d_rim_rate` | Float64 | Share of opponent field-goal attempts taken at the rim, as a fraction (d_rima / d_fga). |
| `mid_rate` | Float64 | Share of field-goal attempts that are mid-range (neither at the rim nor threes), as a fraction of fga. |
| `d_mid_rate` | Float64 | Share of opponent field-goal attempts that are mid-range (neither at the rim nor threes), as a fraction of d_fga. |
| `ft_rate` | Float64 | Ft rate. |
| `d_ft_rate` | Float64 | Opponent free-throw rate, opponent free-throw attempts per field-goal attempt (d_fta / d_fga). |
| `ast_rate` | Float64 | Share of made field goals that were assisted, as a fraction (ast / fgm). |
| `d_ast_rate` | Float64 | Share of opponent made field goals that were assisted, as a fraction (d_ast / d_fgm). |
| `to_rate` | Float64 | To rate. |
| `d_to_rate` | Float64 | Opponent turnovers per defensive possession, as a fraction (d_to / d_poss). |
| `blk_rate` | Float64 | Share of opponent field-goal attempts blocked by the team, as a fraction (blk / d_fga). |
| `o_blk_rate` | Float64 | Share of the team's own field-goal attempts blocked by the opponent, as a fraction (d_blk / fga). |
| `orb_pct` | Float64 | Offensive rebound percentage. |
| `drb_pct` | Float64 | Defensive rebound percentage. |
| `time_per_poss` | Float64 | Average length of an offensive possession in seconds (o_mins / o_poss * 60). |
| `d_time_per_poss` | Float64 | Average length of a defensive possession in seconds (d_mins / d_poss * 60). |

**Example**

```python
from sportsdataverse.wbb.wbb_ncaa_lineups import ncaa_wbb_on_off
onoff = ncaa_wbb_on_off("TE-HINA.PAOPAO", lineups)
print(onoff.shape)
```

### ncaa_wbb_player_combos {#ncaa_wbb_player_combos}

`ncaa_wbb_player_combos(lineups: 'pl.DataFrame', *, n: 'int' = 2, min_mins: 'float' = 0, included: 'str | Sequence[str] | None' = None, excluded: 'str | Sequence[str] | None' = None, include_transition: 'bool' = False, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Team stats for every n-player WBB combination on the court together.

Pure delegation to
`sportsdataverse.mbb.mbb_ncaa_lineups.ncaa_mbb_player_combos`
(wbigballR `get_player_combos`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `lineups` | `DataFrame` |  | Lineups frame from `ncaa_wbb_lineups`. |
| `n` | `int` | `2` | Combination size, 1-5. |
| `min_mins` | `float` | `0` | Keep combos with total on-court minutes strictly greater than this. |
| `included` | `str \| Sequence[str] \| None` | `None` | Player name(s) that must be on the court in every lineup. |
| `excluded` | `str \| Sequence[str] \| None` | `None` | Player name(s) that must be off the court in every lineup. |
| `include_transition` | `bool` | `False` | Re-derive the `_trans`/`_half` ratio surface. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per combo: `team, p1..pn` + the stat surface.

| col_name | type | description |
|---|---|---|
| `team` | String | Team-side label or team identifier. |
| `p1` | String | Name of the first player in the combination, as carried in the lineups frame; players within a combo are in byte-sorted (lexicographic) order. |
| `p2` | String | Name of the second player in the combination, as carried in the lineups frame; sorts after p1 in byte (lexicographic) order. |
| `mins` | Float64 | Total minutes the combination was on the court together, summed over every lineup that contains all of its players; rounded to 2 decimals. |
| `o_mins` | Float64 | Minutes the combination spent on offense together, summed across its lineups. |
| `d_mins` | Float64 | Minutes the combination spent on defense together, summed across its lineups. |
| `o_poss` | Float64 | Offensive possessions played with the combination on the court, summed across its lineups. |
| `d_poss` | Float64 | Defensive possessions played with the combination on the court, summed across its lineups. |
| `ortg` | Float64 | Offensive rating: team points per 100 offensive possessions with the combination on the court (pts / o_poss × 100); 0 when undefined. |
| `drtg` | Float64 | Defensive rating: opponent points per 100 defensive possessions with the combination on the court (d_pts / d_poss × 100); 0 when undefined. |
| `netrtg` | Float64 | Net rating, offensive rating minus defensive rating, computed from the unrounded ratings before rounding to 2 decimals. |
| `pts` | Float64 | Points scored. |
| `d_pts` | Float64 | Points allowed to the opponent while the combination was on the court. |
| `fga` | Float64 | Field goal attempts. |
| `d_fga` | Float64 | Field goals attempted by the opponent while the combination was on the court. |
| `fgm` | Float64 | Field goals made. |
| `d_fgm` | Float64 | Field goals made by the opponent while the combination was on the court. |
| `tpa` | Float64 | Three-point field goals attempted by the team while the combination was on the court. |
| `d_tpa` | Float64 | Three-point field goals attempted by the opponent while the combination was on the court. |
| `tpm` | Float64 | Three-point field goals made by the team while the combination was on the court. |
| `d_tpm` | Float64 | Three-point field goals made by the opponent while the combination was on the court. |
| `fta` | Float64 | Free throw attempts. |
| `d_fta` | Float64 | Free throws attempted by the opponent while the combination was on the court. |
| `ftm` | Float64 | Free throws made. |
| `d_ftm` | Float64 | Free throws made by the opponent while the combination was on the court. |
| `rima` | Float64 | Shots at the rim attempted by the team while the combination was on the court. |
| `d_rima` | Float64 | Shots at the rim attempted by the opponent while the combination was on the court. |
| `rimm` | Float64 | Shots at the rim made by the team while the combination was on the court. |
| `d_rimm` | Float64 | Shots at the rim made by the opponent while the combination was on the court. |
| `orb` | Float64 | Offensive rebounds grabbed by the team while the combination was on the court. |
| `d_orb` | Float64 | Offensive rebounds grabbed by the opponent while the combination was on the court. |
| `drb` | Float64 | Defensive rebounds grabbed by the team while the combination was on the court. |
| `d_drb` | Float64 | Defensive rebounds grabbed by the opponent while the combination was on the court. |
| `blk` | Float64 | Blocks. |
| `d_blk` | Float64 | Blocks recorded by the opponent while the combination was on the court. |
| `to` | Float64 | To. |
| `d_to` | Float64 | Turnovers committed by the opponent while the combination was on the court. |
| `ast` | Float64 | Assists. |
| `d_ast` | Float64 | Assists recorded by the opponent while the combination was on the court. |
| `e_poss` | Float64 | Estimated possessions, the sum of the per-lineup estimates across the combination's lineups rather than a recomputation from the summed counts. |
| `fg_pct` | Float64 | Field goal percentage (0-1). |
| `d_fg_pct` | Float64 | Opponent field-goal percentage as a fraction (d_fgm / d_fga), rounded to 2 decimals; 0 when undefined. |
| `tpp` | Float64 | Team three-point percentage as a fraction (tpm / tpa), rounded to 2 decimals; 0 when undefined. |
| `d_tpp` | Float64 | Opponent three-point percentage as a fraction (d_tpm / d_tpa), rounded to 2 decimals; 0 when undefined. |
| `ftp` | Float64 | Team free-throw percentage as a fraction (ftm / fta), rounded to 2 decimals; 0 when undefined. |
| `d_ftp` | Float64 | Opponent free-throw percentage as a fraction (d_ftm / d_fta), rounded to 2 decimals; 0 when undefined. |
| `efg_pct` | Float64 | Team effective field-goal percentage as a fraction, (fgm + 0.5 × tpm) / fga; 0 when undefined. |
| `d_efg_pct` | Float64 | Opponent effective field-goal percentage as a fraction, (d_fgm + 0.5 × d_tpm) / d_fga; 0 when undefined. |
| `ts_pct` | Float64 | True shooting percentage (0-1). |
| `d_ts_pct` | Float64 | Opponent true-shooting percentage as a fraction, (d_pts / 2) / (d_fga + 0.475 × d_fta); 0 when undefined. |
| `rim_pct` | Float64 | Team field-goal percentage on shots at the rim as a fraction (rimm / rima); 0 when undefined. |
| `d_rim_pct` | Float64 | Opponent field-goal percentage on shots at the rim as a fraction (d_rimm / d_rima); 0 when undefined. |
| `mid_pct` | Float64 | Team mid-range field-goal percentage as a fraction: field goals made excluding rim and three-point makes, divided by attempts excluding rim and three-point attempts; 0 when undefined. |
| `d_mid_pct` | Float64 | Opponent mid-range field-goal percentage as a fraction: field goals made excluding rim and three-point makes, divided by attempts excluding rim and three-point attempts; 0 when undefined. |
| `tp_rate` | Float64 | Share of team field-goal attempts that were three-pointers (tpa / fga), as a fraction. |
| `d_tp_rate` | Float64 | Share of opponent field-goal attempts that were three-pointers (d_tpa / d_fga), as a fraction. |
| `rim_rate` | Float64 | Share of team field-goal attempts taken at the rim (rima / fga), as a fraction. |
| `d_rim_rate` | Float64 | Share of opponent field-goal attempts taken at the rim (d_rima / d_fga), as a fraction. |
| `mid_rate` | Float64 | Share of team field-goal attempts that were mid-range shots (fga minus rim and three-point attempts, divided by fga), as a fraction. |
| `d_mid_rate` | Float64 | Share of opponent field-goal attempts that were mid-range shots (d_fga minus rim and three-point attempts, divided by d_fga), as a fraction. |
| `ft_rate` | Float64 | Ft rate. |
| `d_ft_rate` | Float64 | Opponent free-throw rate, free throws attempted per field-goal attempt (d_fta / d_fga). |
| `ast_rate` | Float64 | Share of team made field goals that were assisted (ast / fgm), as a fraction. |
| `d_ast_rate` | Float64 | Share of opponent made field goals that were assisted (d_ast / d_fgm), as a fraction. |
| `to_rate` | Float64 | To rate. |
| `d_to_rate` | Float64 | Opponent turnovers per defensive possession (d_to / d_poss), as a fraction. |
| `blk_rate` | Float64 | Team blocks per opponent field-goal attempt (blk / d_fga), as a fraction. |
| `o_blk_rate` | Float64 | Share of team field-goal attempts blocked by the opponent (d_blk / fga), as a fraction. |
| `orb_pct` | Float64 | Offensive rebound percentage. |
| `drb_pct` | Float64 | Defensive rebound percentage. |
| `time_per_poss` | Float64 | Average seconds per offensive possession with the combination on the court (o_mins / o_poss × 60). |
| `d_time_per_poss` | Float64 | Average seconds per defensive possession with the combination on the court (d_mins / d_poss × 60). |

**Example**

```python
from sportsdataverse.wbb.wbb_ncaa_lineups import ncaa_wbb_player_combos
combos = ncaa_wbb_player_combos(lineups, n=2)
print(combos.shape)
```

### ncaa_wbb_player_lineups {#ncaa_wbb_player_lineups}

`ncaa_wbb_player_lineups(lineups: 'pl.DataFrame', *, included: 'str | Sequence[str] | None' = None, excluded: 'str | Sequence[str] | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Filter a WBB lineups frame by on-court player membership.

Pure delegation to
`sportsdataverse.mbb.mbb_ncaa_lineups.ncaa_mbb_player_lineups`
(wbigballR `get_player_lineups`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `lineups` | `DataFrame` |  | Lineups frame from `ncaa_wbb_lineups`. |
| `included` | `str \| Sequence[str] \| None` | `None` | Player name(s) that must ALL be on the court. |
| `excluded` | `str \| Sequence[str] \| None` | `None` | Player name(s) that must NONE be on the court. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

Row-subset of `lineups`; schema unchanged.

| col_name | type | description |
|---|---|---|
| `p1` | String | Name of the first of the lineup's five on-court players in byte-wise alphabetical order (so a lineup always fills p1-p5 the same way), in the provider's uppercase "FIRST.LAST" form. |
| `p2` | String | Name of the second of the lineup's five on-court players in byte-wise alphabetical order (so a lineup always fills p1-p5 the same way), in the provider's uppercase "FIRST.LAST" form. |
| `p3` | String | Name of the third of the lineup's five on-court players in byte-wise alphabetical order (so a lineup always fills p1-p5 the same way), in the provider's uppercase "FIRST.LAST" form. |
| `p4` | String | Name of the fourth of the lineup's five on-court players in byte-wise alphabetical order (so a lineup always fills p1-p5 the same way), in the provider's uppercase "FIRST.LAST" form. |
| `p5` | String | Name of the fifth of the lineup's five on-court players in byte-wise alphabetical order (so a lineup always fills p1-p5 the same way), in the provider's uppercase "FIRST.LAST" form. |
| `team` | String | Team-side label or team identifier. |
| `mins` | Float64 | Minutes the five-player lineup spent on the court. |
| `o_mins` | Float64 | Minutes the five-player lineup spent on offense. |
| `d_mins` | Float64 | Minutes the five-player lineup spent on defense. |
| `o_poss` | Float64 | Offensive possessions the team had with the lineup on the court. |
| `d_poss` | Float64 | Defensive possessions for the lineup, meaning opponent possessions while it was on the court. |
| `ortg` | Float64 | Offensive rating, the points the team scored per 100 possessions with the lineup on the court; higher is better. |
| `drtg` | Float64 | Defensive rating, the points allowed per 100 possessions with the lineup on the court; lower is better. |
| `netrtg` | Float64 | Net rating, `ortg` minus `drtg`, for the lineup's time on the court; higher is better. |
| `pts` | Float64 | Points scored. |
| `d_pts` | Float64 | Points scored by the opponent while the lineup was on the court. |
| `fga` | Float64 | Field goal attempts. |
| `d_fga` | Float64 | Field goal attempts by the opponent while the lineup was on the court. |
| `fgm` | Float64 | Field goals made. |
| `d_fgm` | Float64 | Field goals made by the opponent while the lineup was on the court. |
| `tpa` | Float64 | Three-point attempts by the lineup's team while the lineup was on the floor. |
| `d_tpa` | Float64 | Three-point field goal attempts by the opponent while the lineup was on the court. |
| `tpm` | Float64 | Three-pointers made by the lineup's team while the lineup was on the floor. |
| `d_tpm` | Float64 | Three-point field goals made by the opponent while the lineup was on the court. |
| `fta` | Float64 | Free throw attempts. |
| `d_fta` | Float64 | Free throw attempts by the opponent while the lineup was on the court. |
| `ftm` | Float64 | Free throws made. |
| `d_ftm` | Float64 | Free throws made by the opponent while the lineup was on the court. |
| `rima` | Float64 | Field goal attempts at the rim by the team while the lineup was on the court. |
| `d_rima` | Float64 | Field goal attempts at the rim by the opponent while the lineup was on the court. |
| `rimm` | Float64 | Field goals made at the rim by the team while the lineup was on the court. |
| `d_rimm` | Float64 | Field goals made at the rim by the opponent while the lineup was on the court. |
| `orb` | Float64 | Offensive rebounds by the lineup's team while the lineup was on the floor. |
| `d_orb` | Float64 | Offensive rebounds by the opponent while the lineup was on the court. |
| `drb` | Float64 | Defensive rebounds by the lineup's team while the lineup was on the floor. |
| `d_drb` | Float64 | Defensive rebounds by the opponent while the lineup was on the court. |
| `blk` | Float64 | Blocks. |
| `d_blk` | Float64 | Blocked shots credited to the opponent while the lineup was on the floor, i.e. the lineup's own shots that were blocked. |
| `to` | Float64 | To. |
| `d_to` | Float64 | Turnovers committed by the opponent while the lineup was on the court. |
| `ast` | Float64 | Assists. |
| `d_ast` | Float64 | Assists by the opponent while the lineup was on the court. |
| `e_poss` | Float64 | Estimated possessions: the average of the team's and the opponent's rounded FGA + weighted FTA − ORB + TO totals. |
| `fg_pct` | Float64 | Field goal percentage (0-1). |
| `d_fg_pct` | Float64 | Opponent field goal percentage while the lineup was on the court (0-1). |
| `tpp` | Float64 | Three-point percentage (tpm / tpa) as a 0–1 fraction, rounded to 3 decimals; 0 when there were no attempts. |
| `d_tpp` | Float64 | Opponent three-point percentage while the lineup was on the court. |
| `ftp` | Float64 | Free throw percentage (ftm / fta) as a 0–1 fraction, rounded to 3 decimals; 0 when there were no attempts. |
| `d_ftp` | Float64 | Opponent free throw percentage while the lineup was on the court. |
| `efg_pct` | Float64 | Effective field goal percentage, which gives made three-pointers 1.5 times the weight of made two-pointers. |
| `d_efg_pct` | Float64 | Opponent effective field goal percentage while the lineup was on the court, with made three-pointers weighted 1.5 times. |
| `ts_pct` | Float64 | True shooting percentage (0-1). |
| `d_ts_pct` | Float64 | Opponent true shooting percentage while the lineup was on the court, as a decimal where 0.5 is 50 percent. |
| `rim_pct` | Float64 | Field goal percentage on shots at the rim. |
| `d_rim_pct` | Float64 | Opponent field goal percentage on shots at the rim while the lineup was on the court. |
| `mid_pct` | Float64 | Field goal percentage on mid-range shots. |
| `d_mid_pct` | Float64 | Opponent field goal percentage on mid-range shots while the lineup was on the court. |
| `tp_rate` | Float64 | Share of field goal attempts that were three-pointers. |
| `d_tp_rate` | Float64 | Share of opponent field goal attempts that were three-pointers while the lineup was on the court. |
| `rim_rate` | Float64 | Share of field goal attempts taken at the rim. |
| `d_rim_rate` | Float64 | Share of opponent field goal attempts taken at the rim while the lineup was on the court. |
| `mid_rate` | Float64 | Share of field goal attempts taken from mid-range. |
| `d_mid_rate` | Float64 | Share of opponent field goal attempts taken from mid-range while the lineup was on the court. |
| `ft_rate` | Float64 | Ft rate. |
| `d_ft_rate` | Float64 | Opponent free throw rate: opponent free throw attempts per field goal attempt (d_fta / d_fga). |
| `ast_rate` | Float64 | Assisted share of made field goals (ast / fgm), rounded to 3 decimals. |
| `d_ast_rate` | Float64 | Assisted share of opponent made field goals (d_ast / d_fgm). |
| `to_rate` | Float64 | To rate. |
| `d_to_rate` | Float64 | Opponent turnovers per opponent possession while the lineup was on the court. |
| `blk_rate` | Float64 | Share of opponent field goal attempts blocked by the lineup's team (blk / d_fga). |
| `o_blk_rate` | Float64 | Share of the team's own field goal attempts that were blocked by the opponent (d_blk / fga). |
| `orb_pct` | Float64 | Offensive rebound percentage. |
| `drb_pct` | Float64 | Defensive rebound percentage. |
| `time_per_poss` | Float64 | Average length of the lineup's offensive possessions, in seconds. |
| `d_time_per_poss` | Float64 | Average length of opponents' possessions while the lineup was on defense, in seconds. |

**Example**

```python
from sportsdataverse.wbb.wbb_ncaa_lineups import ncaa_wbb_player_lineups
on = ncaa_wbb_player_lineups(lineups, included="TE-HINA.PAOPAO")
print(on.shape)
```

### order_lineup {#order_lineup}

`order_lineup(player_codes_and_ids: 'list[dict[str, str]]', players_by_id: 'dict[str, dict[str, Any]]', team_season: 'str') -> 'list[dict[str, str]]'`

Order a 5-man lineup `X1_X2_X3_X4_X5` into PG/SG/SF/PF/C slot order.

Faithful port of `PositionUtils.orderLineup` (`PositionUtils.ts:696-761`).
Greedily fits each player (in input order) to their best-scoring slot via
`_fit_player` (dominated by `pos_class_to_score` on the
player's `posClass`, tie-broken by their raw `posConfidences`),
evicting and recursively re-fitting any player displaced along the way,
then applies `apply_relative_positional_overrides` (keyed on
`team_season`) as a final hand-tuned correction pass.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `player_codes_and_ids` | `list[dict[str, str]]` |  | The lineup membership, each a `{"code": ..., "id": ...}` dict. Order does not affect the final result (the slot-fitting algorithm is order-invariant by construction -- displaced players are always re-fit). |
| `players_by_id` | `dict[str, dict[str, Any]]` |  | Per-player positional info keyed by `id`, each a `{"posConfidences": [pg, sg, sf, pf, c], "posClass": "..."}` dict (the tradPosList-ordered raw confidence scores plus the classifier's `ID_TO_POSITION`-keyed class label). |
| `team_season` | `str` |  | Key into `RELATIVE_POSITION_FIXES` for the final override pass. |

**Returns**

A 5-element list of `{"code": ..., "id": ...}` dicts in PG/SG/SF/PF/C order.

**Example**

```python
::

from sportsdataverse.mbb.mbb_positions import order_lineup
players_by_id = {
    "Cowan, Anthony": {"posConfidences": [60, 40, 10, 0, 0], "posClass": "s-PG"},
    "Ayala, Eric": {"posConfidences": [40, 60, 10, 0, 0], "posClass": "CG"},
}
order_lineup(
    [{"code": "AnCowan", "id": "Cowan, Anthony"},
     {"code": "ErAyala", "id": "Ayala, Eric"}],
    players_by_id, "",
)
```

### pos_class_to_score {#pos_class_to_score}

`pos_class_to_score(pos_class: 'str') -> 'int'`

Ordinal "positional weight" for a position class, PG=1000..C=8000.

Faithful port of `PositionUtils.posClassToScore` (`PositionUtils.ts:629-654`,
a literal `switch`). Unmapped classes default to `4000` (the TS
default-case comment notes "won't happen").

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pos_class` | `str` |  | A position-class code (e.g. `"PG"`, `"WF"`, `"C"`). |

**Returns**

The class's ordinal score.

**Example**

```python
::

from sportsdataverse.mbb.mbb_positions import pos_class_to_score
pos_class_to_score("WF")
```

### project_bracket {#project_bracket}

`project_bracket(resume: 'pl.DataFrame', auto_bids: 'set[str]', *, league: 'str' = 'mens', field_size: 'int | None' = None) -> 'pl.DataFrame'`

Select and seed a tournament field from a per-team résumé frame.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `resume` | `DataFrame` |  | One row per (season, team_id) with `adj_em_z, sos, wab, quad1_w`: the frame `mbb_strength_of_schedule()` or `wbb_strength_of_schedule()` returns. With its `eligible` column, teams barred from the tournament are left out of the field. |
| `auto_bids` | `set[str]` |  | `team_id` set of conference auto-bid teams (see `~sportsdataverse.mbb.mbb_college_season.conference_auto_bids`); always in the field. |
| `league` | `str` | `'mens'` | `"mens"` or `"womens"`. It picks the season's field size; the blend is league-agnostic. |
| `field_size` | `int \| None` | `None` | Tournament field size. `None` (default) is the season's own: men 65 teams from 2001, 68 from 2011 and 76 from 2027; women 64 through 2021, 68 from 2022 and 76 from 2027. |

**Returns**

One row per input team: `season, team_id, resume_score, projected_seed` (1-16, null outside the field; the lowest at-large and auto-bid teams share a slot with their opening-game opponent, four of each kind in a 68-team field and 12 in a 76-team field, so every line has four slots), `at_large_prob` (logistic in `resume_score` centered on the selection cutoff -- every selected at-large clears 0.5), `auto_bid`, `at_large_rank` (1 = the best résumé without an auto-bid; null for auto-bids), `bid` (exactly `field_size` true, or every scored team when there are fewer). A team that is not eligible, or whose résumé is still incomplete (no Division I game yet), is not scored: null numbers and no bid, last in its season.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by its end year (2024 is 2023-24). |
| `team_id` | String | ESPN team id (Utf8). |
| `resume_score` | Float64 | Committee-style résumé: 0.35 * adj_em_z + 0.20 * z(sos) + 0.35 * z(wab) + 0.10 * z(quad1_w), over the scored teams. Null for a team that is not eligible or has no Division I game yet. |
| `projected_seed` | Int64 | Projected seed line, 1-16. The lowest at-large teams and auto-bids play the opening games in pairs (four of each in a 68-team field, 12 of each in a 76-team field), so every line has four slots. Null outside the field. |
| `at_large_prob` | Float64 | At-large probability: a logistic in resume_score centered midway between the last at-large team in and the first out. |
| `auto_bid` | Boolean | True for a scored team the caller listed in auto_bids. |
| `at_large_rank` | Int64 | Order among scored teams without an auto-bid, by resume_score (1 = best). Null for auto-bids and unscored teams. |
| `bid` | Boolean | In the projected field. |

**Example**

```python
from sportsdataverse.mbb import mbb_strength_of_schedule, project_bracket
resume = mbb_strength_of_schedule([2025])
field = project_bracket(resume, auto_bids={"2", "150"})

:func:`mbb_bracketology` does both steps and works out the auto-bids itself.
```

### regress_shot_quality {#regress_shot_quality}

`regress_shot_quality(stat: 'float', pos: 'int', feat: 'str', player: 'dict[str, Any]') -> 'float'`

Shrink a small-sample shot-quality stat toward its positional average.

Faithful port of `PositionUtils.regressShotQuality`
(`PositionUtils.ts:216-258`). Only the three relative shot-quality
features (`calc_three_relative` / `calc_rim_relative` /
`calc_mid_relative`) are regressed; any other `feat` passes `stat`
through unchanged. A player is regressed toward the positional average
whenever the relevant shot volume is below `max(0.25 * total_fga, 15)`
(i.e. under 25% of their attempts come from that zone, floored at 15
attempts). A `center` (`pos == 4`) who took 0-2 threes and made none is
left at `0` to avoid widespread changes.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `stat` | `float` |  | The raw (unregressed) feature value. |
| `pos` | `int` |  | Position index (`0=pg` ... `4=c`). |
| `feat` | `str` |  | Feature field name (only the three relative shot-quality keys trigger regression; anything else is a passthrough). |
| `player` | `dict[str, Any]` |  | The player stat dict; reads `total_off_fga` and the per-feature volume field (`total_off_{3p,2pmid,2prim}_attempts`), each shaped `{"value": N}`. |

**Returns**

The regressed feature value (or `stat` unchanged when the feature is not regressed, volume is sufficient, or the center-3s carve-out fires).

**Raises**

| Exception | Description |
|---|---|
| `KeyError` | If `player` lacks `total_off_fga` (faithful to the TS, which throws on the same missing field). |

**Example**

```python
from sportsdataverse.mbb.mbb_positions import regress_shot_quality
player = {"total_off_fga": {"value": 25},
          "total_off_3p_attempts": {"value": 1}}
regress_shot_quality(-15.5, 2, "misc_feature", player)

# Low-volume shrink toward the positional average

regress_shot_quality(100, 3, "calc_rim_relative",
    {"total_off_fga": {"value": 25},
     "total_off_2prim_attempts": {"value": 8}})
```

### strength_of_schedule {#strength_of_schedule}

`strength_of_schedule(results: 'pl.DataFrame', ratings: 'pl.DataFrame', *, league: 'str' = 'mens') -> 'pl.DataFrame'`

Per-team SoS + Quad 1-4 record + WAB from completed games and ratings.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `results` | `DataFrame` |  | Games with `game_id, season, home_team_id, away_team_id, home_score, away_score, neutral_site`. Games without a result (null or equal scores, which is how ESPN ships one not played) are ignored, and so are games `status_type_completed` marks unfinished, when that column is there. |
| `ratings` | `DataFrame` |  | One row per team and season with `season, team_id, adj_em, rank` (the `mbb_team_ratings` output). `results`' team ids (or ESPN's `home_id` / `away_id`) are cast to the dtype of `ratings['team_id']`. |
| `league` | `str` | `'mens'` | `"mens"` or `"womens"` (quad thresholds, HFA, bubble EM). |

**Returns**

One row per (season, team_id): `season, team_id, sos, sos_rank, wab, quad1_w .. quad4_l, quality_wins`. `sos` is the mean opponent `adj_em` (rank 1 = hardest schedule); quads follow the NET venue-adjusted opponent-rank thresholds; `quality_wins` is Quad-1 + Quad-2 wins; `wab` is actual wins minus a bubble-quality team's expected wins against the same schedule. Empty input returns the schema with zero rows.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (2026 is 2025-26). |
| `team_id` | String | Unique team identifier. |
| `sos` | Float64 | Strength of schedule. |
| `sos_rank` | Int64 | Rank of sos within the season, 1 = the hardest schedule (ties share the better rank). |
| `wab` | Float64 | Wins above bubble. |
| `quad1_w` | Int64 | Wins against Quad 1 opponents: ranked 1-30 at home, 1-50 neutral or 1-75 away (women: 1-25, 1-35 and 1-45), by the ratings frame's rank. |
| `quad1_l` | Int64 | Losses against Quad 1 opponents: ranked 1-30 at home, 1-50 neutral or 1-75 away (women: 1-25, 1-35 and 1-45), by the ratings frame's rank. |
| `quad2_w` | Int64 | Wins against Quad 2 opponents: ranked 31-75 at home, 51-100 neutral or 76-135 away (women: 26-55, 36-65 and 46-80), by the ratings frame's rank. |
| `quad2_l` | Int64 | Losses against Quad 2 opponents: ranked 31-75 at home, 51-100 neutral or 76-135 away (women: 26-55, 36-65 and 46-80), by the ratings frame's rank. |
| `quad3_w` | Int64 | Wins against Quad 3 opponents: ranked 76-160 at home, 101-200 neutral or 136-240 away (women: 56-90, 66-105 and 81-130), by the ratings frame's rank. |
| `quad3_l` | Int64 | Losses against Quad 3 opponents: ranked 76-160 at home, 101-200 neutral or 136-240 away (women: 56-90, 66-105 and 81-130), by the ratings frame's rank. |
| `quad4_w` | Int64 | Wins against Quad 4 opponents: ranked below 160 at home, 200 neutral or 240 away (women: 90, 105 and 130), by the ratings frame's rank. |
| `quad4_l` | Int64 | Losses against Quad 4 opponents: ranked below 160 at home, 200 neutral or 240 away (women: 90, 105 and 130), by the ratings frame's rank. |
| `quality_wins` | Int64 | Quad 1 plus Quad 2 wins (quad1_w + quad2_w). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a team id in `results` has no safe cast to `ratings['team_id']`'s dtype. |

**Example**

```python
from sportsdataverse.mbb.mbb_strength_of_schedule import strength_of_schedule
resume = strength_of_schedule(results, ratings)
```

### test_positional_aware_filter {#test_positional_aware_filter}

`test_positional_aware_filter(sorted_to_test: 'list[dict[str, str]]', pve_frags: 'list[dict[str, Any]]', nve_frags: 'list[dict[str, Any]]') -> 'bool'`

Check a positional-aware filter (from `build_positional_aware_filter`)

against a sorted (`order_lineup`-ordered) lineup array.

Faithful port of `PositionUtils.testPositionalAwareFilter`
(`PositionUtils.ts:831-858`). A fragment matches if any of its
position-restricted slots (or, when `pos` is empty, any slot at all)
has a `code`/`id` containing the fragment's filter text
(case-insensitive substring match). Every positive fragment must match
(vacuously true if there are none); no negative fragment may match
(vacuously true if there are none).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `sorted_to_test` | `list[dict[str, str]]` |  | The ordered lineup, each a `{"id": ..., "code": ...}` dict (as returned by `order_lineup`). |
| `pve_frags` | `list[dict[str, Any]]` |  | Positive-filter fragments (must ALL match). |
| `nve_frags` | `list[dict[str, Any]]` |  | Negative-filter fragments (NONE may match). |

**Returns**

Whether the lineup satisfies both the positive and negative filters.

**Example**

```python
::

from sportsdataverse.mbb.mbb_positions import test_positional_aware_filter
lineup = [{"code": "AnCowan", "id": "Cowan, Anthony"}]
test_positional_aware_filter(lineup, [{"filter": "cowan", "pos": []}], [])
```

### using_roster_pos {#using_roster_pos}

`using_roster_pos(pos_class: 'str', roster_pos: 'str | None') -> 'tuple[str, str | None]'`

Reconcile a stats-derived position class against roster metadata.

Faithful port of `PositionUtils.usingRosterPos` (`PositionUtils.ts:583-626`).
When the classifier landed on an "unsure" bucket (`"G?"`/`"F/C?"`),
roster info narrows it (a roster `"C"` always wins outright); otherwise
an obviously-wrong stats classification is compromised toward the
roster-implied side, gated by `pos_class_to_score` thresholds.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pos_class` | `str` |  | The stats-derived position class. |
| `roster_pos` | `str \| None` |  | The roster-reported position (`"G"`/`"F"`/`"C"`), or `None`/`""` when unknown. `if (rosterPos)` (ts:587) is a plain JS truthiness check on a string -- `""` and `None` behave identically (both mean "no correction"), so `if not roster_pos` is the faithful Python mirror, not an `is None` landmine. |

**Returns**

A `(position, info)` tuple. `info` is `None` when no correction/explanation applies (matches the TS `undefined`), else a human-readable note on why the position was adjusted.

**Example**

```python
from sportsdataverse.mbb.mbb_positions import using_roster_pos
using_roster_pos("G?", "C")
```

### wbb_bracketology {#wbb_bracketology}

`wbb_bracketology(season: 'int', *, as_of_date: 'datetime.date | None' = None, ineligible: 'Iterable[str] | None' = None, net_method: 'NetMethod' = 'auto', net_weight: 'float | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Women's daily `bracketology` table: the projected field, seeds and bubble.

Delegates to `sportsdataverse.mbb.mbb_bracketology.mbb_bracketology` with `league="womens"` (WBB loaders + women's constants).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `int` |  | Season to project (e.g. `2024`). |
| `as_of_date` | `date \| None` | `None` | Only use games strictly before this date; `None` uses every completed game. |
| `ineligible` | `Iterable[str] \| None` | `None` | Team ids barred from the NCAA tournament (in 2024, Southern Indiana won the OVC final while reclassifying; UT Martin took the bid). `None` (default) reads the bundled list. |
| `net_method` | `NetMethod` | `'auto'` | How the NET estimate (and so the quads) is made. `"auto"` (default) uses the early-season blend before December 1 of the season and the NCAA's formula from December 1 on; women's seasons before 2021 always use the blend. `"blend"` or `"formula"` forces one on any date and raises if it cannot run. `"blend"` gives the numbers this function returned before the formula existed. The result's `net_method` column says which was used. On the day `"auto"` switches, ranks move about 15 places on average. See `~sportsdataverse.mbb.mbb_college_season.net_estimate`. |
| `net_weight` | `float \| None` | `None` | Your own weight for the formula, in place of the bundled one (`~sportsdataverse.mbb.mbb_net_formula.fit_net_formula_weight` fits one from an official ranking). Refused with `"blend"`. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per Division I team -- see the mbb core for the full contract. The last column, `net_method`, names the method behind the NET ranks and quads.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by its end year (2024 is 2023-24). |
| `as_of_date` | Date | The as-of date: only games strictly before it count as played. Null when every completed game is used. |
| `team_id` | String | ESPN team id (Utf8). |
| `team` | String | Team (ESPN location name). |
| `conference` | String | Conference short name. Null for independents, which get no auto-bid. |
| `eligible` | Boolean | False for a team the caller listed as barred from the NCAA tournament (reclassifying to Division I, a postseason ban). It counts in every rating and résumé but gets no bid. |
| `wins` | Int64 | Wins in played games, against every opponent (non-Division I included). |
| `losses` | Int64 | Losses in played games, against every opponent. |
| `net_estimate_rank` | Float64 | NET-estimate rank (strength_of_schedule). |
| `rpi_rank` | Float64 | RPI rank (strength_of_schedule). |
| `wab` | Float64 | Wins above bubble: Division I wins minus a bubble-quality team's expected wins against the same schedule and venues. |
| `quad1_w` | Int64 | Quad 1 wins over Division I opponents (strength_of_schedule). |
| `quad1_l` | Int64 | Quad 1 losses to Division I opponents (strength_of_schedule). |
| `resume_score` | Float64 | Committee-style résumé: 0.35 * adj_em_z + 0.20 * z(sos) + 0.35 * z(wab) + 0.10 * z(quad1_w), over eligible teams. Null for ineligible teams. |
| `auto_bid` | Boolean | Holds the conference's auto-bid: the conference-tournament champion, or before the final the conference leader still alive. |
| `conf_champion` | Boolean | True when the conference-tournament final has been played and this team holds the auto-bid (the runner-up when the champion is ineligible). |
| `at_large_rank` | Int64 | Order among eligible teams without an auto-bid, by resume_score (1 = best). Null for auto-bids and ineligible teams. |
| `bid` | Boolean | In the projected field (68 teams; 76 from 2027). |
| `projected_seed` | Int64 | Projected seed line, 1-16. The lowest at-large teams and auto-bids play the opening games in pairs (four of each in a 68-team field, 12 of each in a 76-team field), so every line has four slots. Null outside the field. |
| `at_large_prob` | Float64 | At-large probability: a logistic in resume_score centered midway between the last at-large team in and the first out. |
| `bubble` | String | last_four_byes (the last four at-large teams that skip the opening games), last_four_in, first_four_out, next_four_out; null otherwise. With 36 at-large slots of 68 those are at-large ranks 29-32, 33-36, 37-40 and 41-44; with 44 of 76, 29-32, 41-44, 45-48 and 49-52 (33-40 also play an opening game). |
| `net_method` | String | How net_estimate was computed for this season: formula or blend. Set by the net_method argument; under its default, auto, the blend until December 1 of the season and the formula from then on (men from 2024, women from 2021). |

**Example**

```python
from sportsdataverse.wbb import wbb_bracketology
field = wbb_bracketology(2024)
```

### wbb_coach_careers {#wbb_coach_careers}

`wbb_coach_careers(seasons: 'int | list[int]', coaches: 'pl.DataFrame', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Women's college head-coach careers over `seasons`.

Delegates to `sportsdataverse.mbb.mbb_coach_seasons.mbb_coach_careers` with
`league="womens"`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | The seasons the careers cover. |
| `coaches` | `DataFrame` |  | `~sportsdataverse.mbb.mbb_coach_seasons.ncaa_team_coaches` rows for them. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per `coach_id`, most games first; see the mbb core.

| col_name | type | description |
|---|---|---|
| `coach_id` | Int64 | NCAA person id of the head coach (stats.ncaa.org /people/{id}). |
| `coach` | String | Head coach's name (the stats.ncaa.org coach card). |
| `role` | String | HC: head coach (the only role the table carries). |
| `teams` | String | Teams coached, first to last, comma-joined (schools in college, abbreviations in the pros). |
| `seasons` | Int64 | Distinct seasons in the career (only the seasons passed in). |
| `first_season` | Int64 | First season in the career. |
| `last_season` | Int64 | Last season in the career. |
| `games` | Int64 | Games credited to the coach over the seasons passed in. |
| `wins` | Int64 | Wins in the coach's games (final scores). |
| `losses` | Int64 | Losses in the coach's games (final scores). |
| `win_pct` | Float64 | Win fraction: wins divided by games, from the final scores. |
| `pts` | Int64 | Points scored in the coach's games (final scores). |
| `opp_pts` | Int64 | Points allowed in the coach's games (final scores). |
| `pbp_games` | Int64 | The coach's games with published possessions; the ratings and four factors cover these. |
| `poss` | Int64 | Offensive possessions in the coach's games. |
| `opp_poss` | Int64 | Defensive possessions in the coach's games. |
| `poss_pts` | Int64 | Points scored on those possessions (the off_rtg numerator; can differ from pts by a few points a game). |
| `opp_poss_pts` | Int64 | Points allowed on those possessions (the def_rtg numerator). |
| `seconds` | Float64 | Game clock, in seconds, that the coach's possessions used (the pace denominator). |
| `o_fga` | Float64 | The team's field-goal attempts in the coach's games (a four-factor count; null when the source has none). |
| `d_fga` | Float64 | Opponents' field-goal attempts in the coach's games (a four-factor count). |
| `o_fgm` | Float64 | The team's field goals made in the coach's games (a four-factor count; null when the source has none). |
| `d_fgm` | Float64 | Opponents' field goals made in the coach's games (a four-factor count). |
| `o_fg3m` | Float64 | The team's three-pointers made in the coach's games (a four-factor count; null when the source has none). |
| `d_fg3m` | Float64 | Opponents' three-pointers made in the coach's games (a four-factor count). |
| `o_fta` | Float64 | The team's free-throw attempts in the coach's games (a four-factor count; null when the source has none). |
| `d_fta` | Float64 | Opponents' free-throw attempts in the coach's games (a four-factor count). |
| `o_oreb` | Float64 | The team's offensive rebounds in the coach's games (a four-factor count; null when the source has none). |
| `d_oreb` | Float64 | Opponents' offensive rebounds in the coach's games (a four-factor count). |
| `o_dreb` | Float64 | The team's defensive rebounds in the coach's games (a four-factor count; null when the source has none). |
| `d_dreb` | Float64 | Opponents' defensive rebounds in the coach's games (a four-factor count). |
| `o_tov` | Float64 | The team's turnovers in the coach's games (a four-factor count; null when the source has none). |
| `d_tov` | Float64 | Opponents' turnovers in the coach's games (a four-factor count). |
| `o_ff_poss` | Float64 | The team's possessions counted for the turnover rate (the box possessions in college) in the coach's games (a four-factor count; null when the source has none). |
| `d_ff_poss` | Float64 | Opponents' possessions counted for the turnover rate (the box possessions in college) in the coach's games (a four-factor count). |
| `off_rtg` | Float64 | Offensive rating: points scored per 100 offensive possessions, over the coach's games. |
| `def_rtg` | Float64 | Defensive rating: points allowed per 100 defensive possessions, over the coach's games. |
| `net_rtg` | Float64 | Net rating: off_rtg minus def_rtg. |
| `pace` | Float64 | Pace: possessions per 40 minutes, the mean of poss and opp_poss over the game clock those possessions used. |
| `efg_pct` | Float64 | Effective field-goal percentage, (FGM + 0.5 * 3PM) / FGA, as a fraction. |
| `tov_pct` | Float64 | Turnovers per possession, as a fraction. |
| `orb_pct` | Float64 | Offensive rebound rate: offensive rebounds over offensive-rebound chances (own OREB plus the defense's DREB), as a fraction. |
| `ft_rate` | Float64 | Free-throw rate, FTA / FGA. |
| `opp_efg_pct` | Float64 | Opponents' effective field-goal percentage, as a fraction. |
| `opp_tov_pct` | Float64 | Opponents' turnovers per possession (turnovers forced), as a fraction. |
| `opp_orb_pct` | Float64 | Opponents' offensive rebound rate, as a fraction. |
| `opp_ft_rate` | Float64 | Opponents' free-throw rate, FTA / FGA. |
| `win_pct_rank` | Float64 | Rank of win_pct among coaches with at least one full season of games (the most games any team played in a season of the input; null under five) (the highest value ranks 1; ties average). |
| `off_rtg_rank` | Float64 | Rank of off_rtg among coaches with at least one full season of games (the most games any team played in a season of the input; null under five) (the highest value ranks 1; ties average). |
| `def_rtg_rank` | Float64 | Rank of def_rtg among coaches with at least one full season of games (the most games any team played in a season of the input; null under five) (the lowest value ranks 1; ties average). |
| `net_rtg_rank` | Float64 | Rank of net_rtg among coaches with at least one full season of games (the most games any team played in a season of the input; null under five) (the highest value ranks 1; ties average). |
| `pace_rank` | Float64 | Rank of pace among coaches with at least one full season of games (the most games any team played in a season of the input; null under five) (the highest value ranks 1; ties average). |
| `efg_pct_rank` | Float64 | Rank of efg_pct among coaches with at least one full season of games (the most games any team played in a season of the input; null under five) (the highest value ranks 1; ties average). |
| `tov_pct_rank` | Float64 | Rank of tov_pct among coaches with at least one full season of games (the most games any team played in a season of the input; null under five) (the lowest value ranks 1; ties average). |
| `orb_pct_rank` | Float64 | Rank of orb_pct among coaches with at least one full season of games (the most games any team played in a season of the input; null under five) (the highest value ranks 1; ties average). |
| `ft_rate_rank` | Float64 | Rank of ft_rate among coaches with at least one full season of games (the most games any team played in a season of the input; null under five) (the highest value ranks 1; ties average). |
| `opp_efg_pct_rank` | Float64 | Rank of opp_efg_pct among coaches with at least one full season of games (the most games any team played in a season of the input; null under five) (the lowest value ranks 1; ties average). |
| `opp_tov_pct_rank` | Float64 | Rank of opp_tov_pct among coaches with at least one full season of games (the most games any team played in a season of the input; null under five) (the highest value ranks 1; ties average). |
| `opp_orb_pct_rank` | Float64 | Rank of opp_orb_pct among coaches with at least one full season of games (the most games any team played in a season of the input; null under five) (the lowest value ranks 1; ties average). |
| `opp_ft_rate_rank` | Float64 | Rank of opp_ft_rate among coaches with at least one full season of games (the most games any team played in a season of the input; null under five) (the lowest value ranks 1; ties average). |
| `win_pct_pct` | Float64 | Percentile of win_pct among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `off_rtg_pct` | Float64 | Percentile of off_rtg among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `def_rtg_pct` | Float64 | Percentile of def_rtg among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `net_rtg_pct` | Float64 | Percentile of net_rtg among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `pace_pct` | Float64 | Percentile of pace among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `efg_pct_pct` | Float64 | Percentile of efg_pct among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `tov_pct_pct` | Float64 | Percentile of tov_pct among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `orb_pct_pct` | Float64 | Percentile of orb_pct among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `ft_rate_pct` | Float64 | Percentile of ft_rate among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `opp_efg_pct_pct` | Float64 | Percentile of opp_efg_pct among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `opp_tov_pct_pct` | Float64 | Percentile of opp_tov_pct among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `opp_orb_pct_pct` | Float64 | Percentile of opp_orb_pct among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `opp_ft_rate_pct` | Float64 | Percentile of opp_ft_rate among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `win_pct_n` | Int64 | Sample size of win_pct: games. |
| `off_rtg_n` | Int64 | Sample size of off_rtg: offensive possessions. |
| `def_rtg_n` | Int64 | Sample size of def_rtg: defensive possessions. |
| `net_rtg_n` | Int64 | Sample size of net_rtg: offensive plus defensive possessions. |
| `pace_n` | Int64 | Sample size of pace: the games with possessions (pbp_games). |
| `efg_pct_n` | Int64 | Sample size of efg_pct: field-goal attempts. |
| `tov_pct_n` | Int64 | Sample size of tov_pct: turnover-rate possessions. |
| `orb_pct_n` | Int64 | Sample size of orb_pct: offensive-rebound chances. |
| `ft_rate_n` | Int64 | Sample size of ft_rate: field-goal attempts. |
| `opp_efg_pct_n` | Int64 | Sample size of opp_efg_pct: opponents' field-goal attempts. |
| `opp_tov_pct_n` | Int64 | Sample size of opp_tov_pct: opponents' turnover-rate possessions. |
| `opp_orb_pct_n` | Int64 | Sample size of opp_orb_pct: opponents' offensive-rebound chances. |
| `opp_ft_rate_n` | Int64 | Sample size of opp_ft_rate: opponents' field-goal attempts. |

**Example**

```python
from sportsdataverse.wbb import wbb_coach_careers
wbb_coach_careers([2024, 2025], coaches).head()
```

### wbb_coach_seasons {#wbb_coach_seasons}

`wbb_coach_seasons(seasons: 'int | list[int]', coaches: 'pl.DataFrame', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Women's college head-coach seasons: W-L, ratings and four factors of each coach's team-seasons.

Delegates to `sportsdataverse.mbb.mbb_coach_seasons.mbb_coach_seasons` with
`league="womens"`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A season or list of seasons, named by the year it ends (`2025` is 2024-25). |
| `coaches` | `DataFrame` |  | `~sportsdataverse.mbb.mbb_coach_seasons.ncaa_team_coaches` rows (`league="womens"`) for those seasons and the season before each. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

One row per `(season, team_id, coach_id)`; see the mbb core for the columns.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (2026 is 2025-26; the WNBA season is its calendar year). |
| `team_id` | Int64 | ESPN team id of the school (ESPN's schedule and the crosswalk of the NCAA team-season id). |
| `team` | String | School (ESPN location). |
| `coach_id` | Int64 | NCAA person id of the head coach (stats.ncaa.org /people/{id}). |
| `coach` | String | Head coach's name (the stats.ncaa.org coach card). |
| `role` | String | HC: head coach (the only role the table carries). |
| `team_games` | Int64 | The team's completed games in the season (and season type); games < team_games means the coach shared the season. |
| `first_game_date` | Date | Date of the coach's first credited game that season. |
| `last_game_date` | Date | Date of the coach's last credited game that season. |
| `games` | Int64 | Games credited to the coach: each completed game goes to the coach of record for it. |
| `wins` | Int64 | Wins in the coach's games (final scores). |
| `losses` | Int64 | Losses in the coach's games (final scores). |
| `win_pct` | Float64 | Win fraction: wins divided by games, from the final scores. |
| `pts` | Int64 | Points scored in the coach's games (final scores). |
| `opp_pts` | Int64 | Points allowed in the coach's games (final scores). |
| `pbp_games` | Int64 | The coach's games with published possessions; the ratings and four factors cover these. |
| `poss` | Int64 | Offensive possessions in the coach's games. |
| `opp_poss` | Int64 | Defensive possessions in the coach's games. |
| `poss_pts` | Int64 | Points scored on those possessions (the off_rtg numerator; can differ from pts by a few points a game). |
| `opp_poss_pts` | Int64 | Points allowed on those possessions (the def_rtg numerator). |
| `seconds` | Float64 | Game clock, in seconds, that the coach's possessions used (the pace denominator). |
| `o_fga` | Float64 | The team's field-goal attempts in the coach's games (a four-factor count; null when the source has none). |
| `d_fga` | Float64 | Opponents' field-goal attempts in the coach's games (a four-factor count). |
| `o_fgm` | Float64 | The team's field goals made in the coach's games (a four-factor count; null when the source has none). |
| `d_fgm` | Float64 | Opponents' field goals made in the coach's games (a four-factor count). |
| `o_fg3m` | Float64 | The team's three-pointers made in the coach's games (a four-factor count; null when the source has none). |
| `d_fg3m` | Float64 | Opponents' three-pointers made in the coach's games (a four-factor count). |
| `o_fta` | Float64 | The team's free-throw attempts in the coach's games (a four-factor count; null when the source has none). |
| `d_fta` | Float64 | Opponents' free-throw attempts in the coach's games (a four-factor count). |
| `o_oreb` | Float64 | The team's offensive rebounds in the coach's games (a four-factor count; null when the source has none). |
| `d_oreb` | Float64 | Opponents' offensive rebounds in the coach's games (a four-factor count). |
| `o_dreb` | Float64 | The team's defensive rebounds in the coach's games (a four-factor count; null when the source has none). |
| `d_dreb` | Float64 | Opponents' defensive rebounds in the coach's games (a four-factor count). |
| `o_tov` | Float64 | The team's turnovers in the coach's games (a four-factor count; null when the source has none). |
| `d_tov` | Float64 | Opponents' turnovers in the coach's games (a four-factor count). |
| `o_ff_poss` | Float64 | The team's possessions counted for the turnover rate (the box possessions in college) in the coach's games (a four-factor count; null when the source has none). |
| `d_ff_poss` | Float64 | Opponents' possessions counted for the turnover rate (the box possessions in college) in the coach's games (a four-factor count). |
| `off_rtg` | Float64 | Offensive rating: points scored per 100 offensive possessions, over the coach's games. |
| `def_rtg` | Float64 | Defensive rating: points allowed per 100 defensive possessions, over the coach's games. |
| `net_rtg` | Float64 | Net rating: off_rtg minus def_rtg. |
| `pace` | Float64 | Pace: possessions per 40 minutes, the mean of poss and opp_poss over the game clock those possessions used. |
| `efg_pct` | Float64 | Effective field-goal percentage, (FGM + 0.5 * 3PM) / FGA, as a fraction. |
| `tov_pct` | Float64 | Turnovers per possession, as a fraction. |
| `orb_pct` | Float64 | Offensive rebound rate: offensive rebounds over offensive-rebound chances (own OREB plus the defense's DREB), as a fraction. |
| `ft_rate` | Float64 | Free-throw rate, FTA / FGA. |
| `opp_efg_pct` | Float64 | Opponents' effective field-goal percentage, as a fraction. |
| `opp_tov_pct` | Float64 | Opponents' turnovers per possession (turnovers forced), as a fraction. |
| `opp_orb_pct` | Float64 | Opponents' offensive rebound rate, as a fraction. |
| `opp_ft_rate` | Float64 | Opponents' free-throw rate, FTA / FGA. |
| `win_pct_rank` | Float64 | Rank of win_pct within the season among coaches with at least half the most games any team played (null under five coaches) (the highest value ranks 1; ties average). |
| `off_rtg_rank` | Float64 | Rank of off_rtg within the season among coaches with at least half the most games any team played (null under five coaches) (the highest value ranks 1; ties average). |
| `def_rtg_rank` | Float64 | Rank of def_rtg within the season among coaches with at least half the most games any team played (null under five coaches) (the lowest value ranks 1; ties average). |
| `net_rtg_rank` | Float64 | Rank of net_rtg within the season among coaches with at least half the most games any team played (null under five coaches) (the highest value ranks 1; ties average). |
| `pace_rank` | Float64 | Rank of pace within the season among coaches with at least half the most games any team played (null under five coaches) (the highest value ranks 1; ties average). |
| `efg_pct_rank` | Float64 | Rank of efg_pct within the season among coaches with at least half the most games any team played (null under five coaches) (the highest value ranks 1; ties average). |
| `tov_pct_rank` | Float64 | Rank of tov_pct within the season among coaches with at least half the most games any team played (null under five coaches) (the lowest value ranks 1; ties average). |
| `orb_pct_rank` | Float64 | Rank of orb_pct within the season among coaches with at least half the most games any team played (null under five coaches) (the highest value ranks 1; ties average). |
| `ft_rate_rank` | Float64 | Rank of ft_rate within the season among coaches with at least half the most games any team played (null under five coaches) (the highest value ranks 1; ties average). |
| `opp_efg_pct_rank` | Float64 | Rank of opp_efg_pct within the season among coaches with at least half the most games any team played (null under five coaches) (the lowest value ranks 1; ties average). |
| `opp_tov_pct_rank` | Float64 | Rank of opp_tov_pct within the season among coaches with at least half the most games any team played (null under five coaches) (the highest value ranks 1; ties average). |
| `opp_orb_pct_rank` | Float64 | Rank of opp_orb_pct within the season among coaches with at least half the most games any team played (null under five coaches) (the lowest value ranks 1; ties average). |
| `opp_ft_rate_rank` | Float64 | Rank of opp_ft_rate within the season among coaches with at least half the most games any team played (null under five coaches) (the lowest value ranks 1; ties average). |
| `win_pct_pct` | Float64 | Percentile of win_pct among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `off_rtg_pct` | Float64 | Percentile of off_rtg among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `def_rtg_pct` | Float64 | Percentile of def_rtg among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `net_rtg_pct` | Float64 | Percentile of net_rtg among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `pace_pct` | Float64 | Percentile of pace among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `efg_pct_pct` | Float64 | Percentile of efg_pct among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `tov_pct_pct` | Float64 | Percentile of tov_pct among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `orb_pct_pct` | Float64 | Percentile of orb_pct among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `ft_rate_pct` | Float64 | Percentile of ft_rate among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `opp_efg_pct_pct` | Float64 | Percentile of opp_efg_pct among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `opp_tov_pct_pct` | Float64 | Percentile of opp_tov_pct among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `opp_orb_pct_pct` | Float64 | Percentile of opp_orb_pct among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `opp_ft_rate_pct` | Float64 | Percentile of opp_ft_rate among the same qualified coaches: 100 * (n + 1 - rank) / (n + 1), n the qualifiers with a value. |
| `win_pct_n` | Int64 | Sample size of win_pct: games. |
| `off_rtg_n` | Int64 | Sample size of off_rtg: offensive possessions. |
| `def_rtg_n` | Int64 | Sample size of def_rtg: defensive possessions. |
| `net_rtg_n` | Int64 | Sample size of net_rtg: offensive plus defensive possessions. |
| `pace_n` | Int64 | Sample size of pace: the games with possessions (pbp_games). |
| `efg_pct_n` | Int64 | Sample size of efg_pct: field-goal attempts. |
| `tov_pct_n` | Int64 | Sample size of tov_pct: turnover-rate possessions. |
| `orb_pct_n` | Int64 | Sample size of orb_pct: offensive-rebound chances. |
| `ft_rate_n` | Int64 | Sample size of ft_rate: field-goal attempts. |
| `opp_efg_pct_n` | Int64 | Sample size of opp_efg_pct: opponents' field-goal attempts. |
| `opp_tov_pct_n` | Int64 | Sample size of opp_tov_pct: opponents' turnover-rate possessions. |
| `opp_orb_pct_n` | Int64 | Sample size of opp_orb_pct: opponents' offensive-rebound chances. |
| `opp_ft_rate_n` | Int64 | Sample size of opp_ft_rate: opponents' field-goal attempts. |

**Example**

```python
from sportsdataverse.wbb import wbb_coach_seasons
wbb_coach_seasons(2025, coaches).sort("net_rtg_rank").head()
```

### wbb_epv_lineup_games {#wbb_epv_lineup_games}

`wbb_epv_lineup_games(seasons: 'int | list[int]', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Per women's college five-woman unit and game: the EPV added with the unit on the floor.

Delegates to `sportsdataverse.mbb.mbb_epv.mbb_epv_lineup_games` with `league="womens"`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| list[int]` |  | A season or list of seasons, named by the year it ends (`2026` is 2025-26), from the booster's first training season (2022) on. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

The columns of `sportsdataverse.mbb.mbb_epv.mbb_epv_lineup_games`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends. |
| `game_id` | String | stats.ncaa.org contest id. |
| `team_id` | Int64 | ESPN team id of the unit's team. |
| `lineup_id` | String | The five stats.ncaa.org player ids, sorted and joined with '-'. |
| `off_epv` | Float64 | EPV added by the unit's team with the ball while the unit was on. |
| `def_epv` | Float64 | EPV added by the opponent with the ball while the unit was on. |
| `net_epv` | Float64 | off_epv - def_epv. |
| `plays` | Int64 | Play-by-play events with the unit on the floor (the ten on the event's row; the possession's starting ten where the row's is incomplete). |
| `rim_source` | String | Whether the ncaa shots chart covers the game: 'chart' when it places any of the game's field goals (a placed two is zoned by its distance, the rim under 4 ft; an unplaced two still by shot type and paint tag), else 'stand-in' (every two zoned by shot type and paint tag; every game before 2019). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a season is before the first one served. |

**Example**

```python
from sportsdataverse.wbb import wbb_epv_lineup_games
wbb_epv_lineup_games(2026).sort("net_epv", descending=True).head()
```

---
title: "Men's college basketball — additional Python functions — Analytics: ncaa_mbb–regress_shot"
sidebar_label: "Analytics: ncaa_mbb–regress_shot"
sidebar_position: 22
description: "Men's college basketball — additional Python functions — Analytics: ncaa_mbb–regress_shot — function reference in sdv-py, the SportsDataverse Python package."
---
# Men's college basketball — additional Python functions — Analytics: ncaa_mbb–regress_shot

### ncaa_mbb_lineups {#ncaa_mbb_lineups}

`ncaa_mbb_lineups(pbp: 'pl.DataFrame', *, include_transition: 'bool' = False, fix_tip_in: 'bool' = True, return_as_pandas: 'bool' = False) -> 'Union[pl.DataFrame, pd.DataFrame]'`

Aggregate bigballR-contract play-by-play into per-lineup stats.

Port of bigballR `get_lineups` (`all_functions.R:1945-2521`). Rows
with any missing on-court player and substitution rows are dropped, each
row's home/away five are byte-sorted so a lineup always occupies the same
columns, and the home + away passes are combined per `(p1..p5, team)`.
Ratios are derived from the summed counters, rounded to 3 decimals, and
NA/Inf are zeroed exactly where R does it.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | Play-by-play frame in the sdv-py 35-column snake_case bigballR contract (`parse_ncaa_bb_game_pbp` output). May span multiple games. |
| `include_transition` | `bool` | `False` | When True, append the `_trans`/`_half` split surface plus `o_trans_pct`/`d_trans_pct` (213 columns total). |
| `fix_tip_in` | `bool` | `True` | When True (default), rim stats count the scrape engine's real `"Tip In"` vocabulary. When False, reproduce R's literal `"Tip-In"` test (`all_functions.R:2012`) — tip-ins silently excluded — for oracle parity. |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of polars. |

**Returns**

`pl.DataFrame` (or `pd.DataFrame`) with one row per lineup+team — 75 columns (`LINEUPS_COLUMNS`) or 213 with `include_transition=True` (`LINEUPS_TRANSITION_COLUMNS`), rows sorted by `p1..p5, team`. Empty input yields an empty frame with the documented schema.

| col_name | type | description |
|---|---|---|
| `p1` | String | First on-court player of the five-man lineup after the five are sorted in byte (C-locale) order, so the same lineup always fills the same p1-p5 slots. |
| `p2` | String | Second on-court player of the five-man lineup after the five are sorted in byte (C-locale) order. |
| `p3` | String | Third on-court player of the five-man lineup after the five are sorted in byte (C-locale) order. |
| `p4` | String | Fourth on-court player of the five-man lineup after the five are sorted in byte (C-locale) order. |
| `p5` | String | Fifth on-court player of the five-man lineup after the five are sorted in byte (C-locale) order. |
| `team` | String | Team-side label or team identifier. |
| `mins` | Float64 | Total minutes the lineup was on the court, summed from play-by-play event lengths (seconds divided by 60) and rounded to 3 decimals. |
| `o_mins` | Float64 | Minutes the lineup was on the court while its team had possession, summed from play-by-play event lengths. |
| `d_mins` | Float64 | Minutes the lineup was on the court while the opponent had possession, summed from play-by-play event lengths. |
| `o_poss` | Float64 | Number of distinct offensive possessions (unique game id + possession number) the lineup played. |
| `d_poss` | Float64 | Number of distinct defensive possessions (unique game id + possession number) the lineup played. |
| `ortg` | Float64 | Offensive rating: the lineup team's points per 100 offensive possessions, rounded to 3 decimals (0 when there were no possessions). |
| `drtg` | Float64 | Defensive rating: opponent points allowed per 100 defensive possessions while the lineup was on the court, rounded to 3 decimals (0 when there were no possessions). |
| `netrtg` | Float64 | Net rating: offensive rating minus defensive rating, computed from the unrounded ratings and then rounded to 3 decimals. |
| `pts` | Float64 | Points scored. |
| `d_pts` | Float64 | Points scored by the opponent while the lineup was on the court. |
| `fga` | Float64 | Field goal attempts. |
| `d_fga` | Float64 | Field goal attempts (2s and 3s) by the opponent while the lineup was on the court. |
| `fgm` | Float64 | Field goals made. |
| `d_fgm` | Float64 | Field goals made by the opponent while the lineup was on the court. |
| `tpa` | Float64 | Three-point attempts by the lineup's team while the lineup was on the court. |
| `d_tpa` | Float64 | Three-point attempts by the opponent while the lineup was on the court. |
| `tpm` | Float64 | Three-pointers made by the lineup's team while the lineup was on the court. |
| `d_tpm` | Float64 | Three-pointers made by the opponent while the lineup was on the court. |
| `fta` | Float64 | Free throw attempts. |
| `d_fta` | Float64 | Free throw attempts by the opponent while the lineup was on the court. |
| `ftm` | Float64 | Free throws made. |
| `d_ftm` | Float64 | Free throws made by the opponent while the lineup was on the court. |
| `rima` | Float64 | Rim shot attempts by the lineup's team: events whose type is in the rim-shot vocabulary. Tip-ins are counted unless fix_tip_in is False. |
| `d_rima` | Float64 | Rim shot attempts by the opponent while the lineup was on the court. |
| `rimm` | Float64 | Made rim shots by the lineup's team while the lineup was on the court. |
| `d_rimm` | Float64 | Made rim shots by the opponent while the lineup was on the court. |
| `orb` | Float64 | Offensive rebounds by the lineup's team while the lineup was on the court. |
| `d_orb` | Float64 | Offensive rebounds by the opponent while the lineup was on the court. |
| `drb` | Float64 | Defensive rebounds by the lineup's team while the lineup was on the court. |
| `d_drb` | Float64 | Defensive rebounds by the opponent while the lineup was on the court. |
| `blk` | Float64 | Blocks. |
| `d_blk` | Float64 | Blocked shots credited to the opponent (blocks of the lineup team's shots) while the lineup was on the court. |
| `to` | Float64 | To. |
| `d_to` | Float64 | Turnovers committed by the opponent while the lineup was on the court. |
| `ast` | Float64 | Assists. |
| `d_ast` | Float64 | Opponent events carrying a secondary (assisting) player, i.e. opponent assists, while the lineup was on the court. |
| `e_poss` | Float64 | Estimated possessions: the average of the team and opponent estimates, each computed as FGA + weight × FTA − ORB + TO (college free-throw weight) and rounded to whole numbers. |
| `fg_pct` | Float64 | Field goal percentage (0-1). |
| `d_fg_pct` | Float64 | Opponent field goal percentage (d_fgm / d_fga) as a 0-1 fraction, rounded to 3 decimals; 0 when undefined. |
| `tpp` | Float64 | Three-point percentage (tpm / tpa) as a 0-1 fraction, rounded to 3 decimals; 0 when undefined. |
| `d_tpp` | Float64 | Opponent three-point percentage (d_tpm / d_tpa) as a 0-1 fraction, rounded to 3 decimals; 0 when undefined. |
| `ftp` | Float64 | Free throw percentage (ftm / fta) as a 0-1 fraction, rounded to 3 decimals; 0 when undefined. |
| `d_ftp` | Float64 | Opponent free throw percentage (d_ftm / d_fta) as a 0-1 fraction, rounded to 3 decimals; 0 when undefined. |
| `efg_pct` | Float64 | Effective field goal percentage, (fgm + 0.5 × tpm) / fga, as a fraction rounded to 3 decimals; 0 when undefined. |
| `d_efg_pct` | Float64 | Opponent effective field goal percentage, (d_fgm + 0.5 × d_tpm) / d_fga, rounded to 3 decimals; 0 when undefined. |
| `ts_pct` | Float64 | True shooting percentage (0-1). |
| `d_ts_pct` | Float64 | Opponent true shooting percentage, (d_pts / 2) / (d_fga + 0.475 × d_fta), rounded to 3 decimals; 0 when undefined. |
| `rim_pct` | Float64 | Rim shot make rate (rimm / rima) as a 0-1 fraction, rounded to 3 decimals; 0 when undefined. |
| `d_rim_pct` | Float64 | Opponent rim shot make rate (d_rimm / d_rima) as a 0-1 fraction, rounded to 3 decimals; 0 when undefined. |
| `mid_pct` | Float64 | Mid-range make rate: (fgm − rimm − tpm) / (fga − rima − tpa), rounded to 3 decimals; 0 when undefined. |
| `d_mid_pct` | Float64 | Opponent mid-range make rate: (d_fgm − d_rimm − d_tpm) / (d_fga − d_rima − d_tpa), rounded to 3 decimals; 0 when undefined. |
| `tp_rate` | Float64 | Share of field goal attempts that were threes (tpa / fga), rounded to 3 decimals; 0 when undefined. |
| `d_tp_rate` | Float64 | Share of opponent field goal attempts that were threes (d_tpa / d_fga), rounded to 3 decimals; 0 when undefined. |
| `rim_rate` | Float64 | Share of field goal attempts that were rim shots (rima / fga), rounded to 3 decimals; 0 when undefined. |
| `d_rim_rate` | Float64 | Share of opponent field goal attempts that were rim shots (d_rima / d_fga), rounded to 3 decimals; 0 when undefined. |
| `mid_rate` | Float64 | Share of field goal attempts that were mid-range shots, (fga − rima − tpa) / fga, rounded to 3 decimals; 0 when undefined. |
| `d_mid_rate` | Float64 | Share of opponent field goal attempts that were mid-range shots, (d_fga − d_rima − d_tpa) / d_fga, rounded to 3 decimals; 0 when undefined. |
| `ft_rate` | Float64 | Ft rate. |
| `d_ft_rate` | Float64 | Opponent free throw rate (d_fta / d_fga), rounded to 3 decimals; 0 when undefined. |
| `ast_rate` | Float64 | Share of made field goals that were assisted (ast / fgm), rounded to 3 decimals; 0 when undefined. |
| `d_ast_rate` | Float64 | Share of opponent made field goals that were assisted (d_ast / d_fgm), rounded to 3 decimals; 0 when undefined. |
| `to_rate` | Float64 | To rate. |
| `d_to_rate` | Float64 | Opponent turnovers per defensive possession (d_to / d_poss), rounded to 3 decimals; 0 when undefined. |
| `blk_rate` | Float64 | Blocks by the lineup's team per opponent field goal attempt (blk / d_fga), rounded to 3 decimals; 0 when undefined. |
| `o_blk_rate` | Float64 | Share of the lineup team's field goal attempts that the opponent blocked (d_blk / fga), rounded to 3 decimals; 0 when undefined. |
| `orb_pct` | Float64 | Offensive rebound percentage. |
| `drb_pct` | Float64 | Defensive rebound percentage. |
| `time_per_poss` | Float64 | Average seconds per offensive possession (o_mins / o_poss × 60), rounded to 3 decimals; 0 when undefined. |
| `d_time_per_poss` | Float64 | Average seconds per defensive possession (d_mins / d_poss × 60), rounded to 3 decimals; 0 when undefined. |

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_lineups import ncaa_mbb_lineups
lineups = ncaa_mbb_lineups(pbp)
print(lineups.shape)

# Transition/half-court splits, pandas out

df_pd = ncaa_mbb_lineups(pbp, include_transition=True, return_as_pandas=True)

# Pipeline next step (one line)

lineups.filter(pl.col("mins") > 10).sort("netrtg", descending=True).head()
```

### ncaa_mbb_on_off {#ncaa_mbb_on_off}

`ncaa_mbb_on_off(players: 'Union[str, Sequence[str]]', lineups: 'pl.DataFrame', *, included: 'Union[str, Sequence[str], None]' = None, excluded: 'Union[str, Sequence[str], None]' = None, return_as_pandas: 'bool' = False) -> 'Union[pl.DataFrame, pd.DataFrame]'`

Team stats for every on/off combination of the given players.

Port of bigballR `on_off_generator` (`all_functions.R:2555-2749`,
`include_transition=F` path). For k players, all `2^k` on/off
assignments are enumerated in R's `expand.grid` order (first player
varies fastest; first row all-On, last all-Off); each combination sums
the lineups whose membership matches exactly, re-derives the full ratio
block (including `e_poss`), rounds to 3 decimals, and zeroes NA/Inf.
Combinations matching zero lineups produce an all-zero row.

Faithful R quirk (kept, flagged): when `included`/`excluded` is
passed, the base lineup set comes from the membership filter ONLY — the
inferred-team filter is skipped (`all_functions.R:2584-2589`), so an
included player on another team would leak that team's lineups in.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `players` | `Union[str, Sequence[str]]` |  | Player name(s) to split on (the `Status` axis). |
| `lineups` | `DataFrame` |  | Lineups frame from `ncaa_mbb_lineups`. |
| `included` | `Union[str, Sequence[str], None]` | `None` | Optional membership filter forwarded to `ncaa_mbb_player_lineups` (replaces the team filter). |
| `excluded` | `Union[str, Sequence[str], None]` | `None` | Optional membership filter forwarded to `ncaa_mbb_player_lineups` (replaces the team filter). |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of polars. |

**Returns**

`pl.DataFrame` (or `pd.DataFrame`) with `2^k` rows — `status` (e.g. `"A.PLAYER On | B.PLAYER Off"`) + the 69 stat columns (`ON_OFF_COLUMNS`).

| col_name | type | description |
|---|---|---|
| `status` | String | Status label. |
| `mins` | Float64 | Total minutes played by the lineups matching this on/off combination, summed across those lineups; 0 when no lineup matches. |
| `o_mins` | Float64 | Minutes the matching lineups spent on offense, summed across lineups. |
| `d_mins` | Float64 | Minutes the matching lineups spent on defense, summed across lineups. |
| `o_poss` | Float64 | Offensive possessions played by the matching lineups, summed across lineups. |
| `d_poss` | Float64 | Defensive possessions (opponent possessions) faced by the matching lineups, summed across lineups. |
| `ortg` | Float64 | Offensive rating: points scored per 100 offensive possessions (pts / o_poss × 100), rounded to 3 decimals; 0 when there are no possessions. |
| `drtg` | Float64 | Defensive rating: opponent points allowed per 100 defensive possessions (d_pts / d_poss × 100), rounded to 3 decimals; 0 when there are no possessions. |
| `netrtg` | Float64 | Net rating: offensive rating minus defensive rating, computed from the unrounded ratings and then rounded to 3 decimals. |
| `pts` | Float64 | Points scored. |
| `d_pts` | Float64 | Points scored by the opponent against the matching lineups, summed across lineups. |
| `fga` | Float64 | Field goal attempts. |
| `d_fga` | Float64 | Opponent field-goal attempts against the matching lineups, summed across lineups. |
| `fgm` | Float64 | Field goals made. |
| `d_fgm` | Float64 | Opponent field goals made against the matching lineups, summed across lineups. |
| `tpa` | Float64 | Three-point attempts by the matching lineups, summed across lineups. |
| `d_tpa` | Float64 | Opponent three-point attempts against the matching lineups, summed across lineups. |
| `tpm` | Float64 | Three-pointers made by the matching lineups, summed across lineups. |
| `d_tpm` | Float64 | Opponent three-pointers made against the matching lineups, summed across lineups. |
| `fta` | Float64 | Free throw attempts. |
| `d_fta` | Float64 | Opponent free-throw attempts against the matching lineups, summed across lineups. |
| `ftm` | Float64 | Free throws made. |
| `d_ftm` | Float64 | Opponent free throws made against the matching lineups, summed across lineups. |
| `rima` | Float64 | Field-goal attempts at the rim by the matching lineups, summed across lineups. |
| `d_rima` | Float64 | Opponent field-goal attempts at the rim against the matching lineups, summed across lineups. |
| `rimm` | Float64 | Field goals made at the rim by the matching lineups, summed across lineups. |
| `d_rimm` | Float64 | Opponent field goals made at the rim against the matching lineups, summed across lineups. |
| `orb` | Float64 | Offensive rebounds grabbed by the matching lineups, summed across lineups. |
| `d_orb` | Float64 | Offensive rebounds grabbed by the opponent against the matching lineups, summed across lineups. |
| `drb` | Float64 | Defensive rebounds grabbed by the matching lineups, summed across lineups. |
| `d_drb` | Float64 | Defensive rebounds grabbed by the opponent while the matching lineups were on offense, summed across lineups. |
| `blk` | Float64 | Blocks. |
| `d_blk` | Float64 | Blocks recorded by the opponent against the matching lineups' shots, summed across lineups. |
| `to` | Float64 | To. |
| `d_to` | Float64 | Turnovers committed by the opponent against the matching lineups, summed across lineups. |
| `ast` | Float64 | Assists. |
| `d_ast` | Float64 | Assists recorded by the opponent against the matching lineups, summed across lineups. |
| `e_poss` | Float64 | Estimated possessions: the average of the team and opponent estimates. Each estimate is FGA + a college free-throw weight × FTA − ORB + TO, rounded to a whole number before averaging. |
| `fg_pct` | Float64 | Field goal percentage (0-1). |
| `d_fg_pct` | Float64 | Opponent field-goal percentage as a fraction (d_fgm / d_fga), rounded to 3 decimals; 0 when there are no attempts. |
| `tpp` | Float64 | Three-point percentage as a fraction (tpm / tpa), rounded to 3 decimals; 0 when there are no attempts. |
| `d_tpp` | Float64 | Opponent three-point percentage as a fraction (d_tpm / d_tpa), rounded to 3 decimals; 0 when there are no attempts. |
| `ftp` | Float64 | Free-throw percentage as a fraction (ftm / fta), rounded to 3 decimals; 0 when there are no attempts. |
| `d_ftp` | Float64 | Opponent free-throw percentage as a fraction (d_ftm / d_fta), rounded to 3 decimals; 0 when there are no attempts. |
| `efg_pct` | Float64 | Effective field-goal percentage as a fraction ((fgm + 0.5 × tpm) / fga), rounded to 3 decimals. |
| `d_efg_pct` | Float64 | Opponent effective field-goal percentage as a fraction ((d_fgm + 0.5 × d_tpm) / d_fga), rounded to 3 decimals. |
| `ts_pct` | Float64 | True shooting percentage (0-1). |
| `d_ts_pct` | Float64 | Opponent true-shooting percentage as a fraction ((d_pts / 2) / (d_fga + 0.475 × d_fta)), rounded to 3 decimals. |
| `rim_pct` | Float64 | Field-goal percentage on shots at the rim as a fraction (rimm / rima), rounded to 3 decimals. |
| `d_rim_pct` | Float64 | Opponent field-goal percentage on shots at the rim as a fraction (d_rimm / d_rima), rounded to 3 decimals. |
| `mid_pct` | Float64 | Mid-range field-goal percentage as a fraction, where mid-range means non-rim two-pointers: (fgm − rimm − tpm) / (fga − rima − tpa). |
| `d_mid_pct` | Float64 | Opponent mid-range field-goal percentage as a fraction: (d_fgm − d_rimm − d_tpm) / (d_fga − d_rima − d_tpa). |
| `tp_rate` | Float64 | Share of field-goal attempts that were three-pointers (tpa / fga), rounded to 3 decimals. |
| `d_tp_rate` | Float64 | Share of opponent field-goal attempts that were three-pointers (d_tpa / d_fga), rounded to 3 decimals. |
| `rim_rate` | Float64 | Share of field-goal attempts taken at the rim (rima / fga), rounded to 3 decimals. |
| `d_rim_rate` | Float64 | Share of opponent field-goal attempts taken at the rim (d_rima / d_fga), rounded to 3 decimals. |
| `mid_rate` | Float64 | Share of field-goal attempts that were mid-range, non-rim two-pointers ((fga − rima − tpa) / fga), rounded to 3 decimals. |
| `d_mid_rate` | Float64 | Share of opponent field-goal attempts that were mid-range, non-rim two-pointers ((d_fga − d_rima − d_tpa) / d_fga), rounded to 3 decimals. |
| `ft_rate` | Float64 | Ft rate. |
| `d_ft_rate` | Float64 | Opponent free-throw rate: free-throw attempts per field-goal attempt (d_fta / d_fga), rounded to 3 decimals. |
| `ast_rate` | Float64 | Share of made field goals that were assisted (ast / fgm), rounded to 3 decimals. |
| `d_ast_rate` | Float64 | Share of opponent made field goals that were assisted (d_ast / d_fgm), rounded to 3 decimals. |
| `to_rate` | Float64 | To rate. |
| `d_to_rate` | Float64 | Opponent turnovers per defensive possession (d_to / d_poss), rounded to 3 decimals. |
| `blk_rate` | Float64 | Share of opponent field-goal attempts blocked by the matching lineups (blk / d_fga), rounded to 3 decimals. |
| `o_blk_rate` | Float64 | Share of the matching lineups' own field-goal attempts blocked by the opponent (d_blk / fga), rounded to 3 decimals. |
| `orb_pct` | Float64 | Offensive rebound percentage. |
| `drb_pct` | Float64 | Defensive rebound percentage. |
| `time_per_poss` | Float64 | Average length of an offensive possession in seconds (o_mins / o_poss × 60), rounded to 3 decimals. |
| `d_time_per_poss` | Float64 | Average length of a defensive possession in seconds (d_mins / d_poss × 60), rounded to 3 decimals. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If the players' team cannot be uniquely inferred from the lineups (R's `"ERROR- Player team not found"`). |

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_lineups import ncaa_mbb_on_off
split = ncaa_mbb_on_off("KEATON.WAGLER", lineups)
print(split.shape)

# Two-player interaction

duo = ncaa_mbb_on_off(["A.PLAYER", "B.PLAYER"], lineups)

# Pipeline next step (one line)

split.select("status", "netrtg")
```

### ncaa_mbb_player_combos {#ncaa_mbb_player_combos}

`ncaa_mbb_player_combos(lineups: 'pl.DataFrame', *, n: 'int' = 2, min_mins: 'float' = 0, included: 'Union[str, Sequence[str], None]' = None, excluded: 'Union[str, Sequence[str], None]' = None, include_transition: 'bool' = False, return_as_pandas: 'bool' = False) -> 'Union[pl.DataFrame, pd.DataFrame]'`

Team stats for every n-player combination on the court together.

Port of bigballR `get_player_combos` + `team_comb`
(`get_player_combos.R:19-38` + `:42-191`). Combos are enumerated per
team over the byte-sorted unique player pool (lexicographic
`gtools::combinations` order), filtered to combos whose lineups total
strictly more than `min_mins` minutes, then each combo's lineup rows
are summed and the ratio block re-derived. **Rounding is 2 decimals**
here (R rounds 3 in `get_lineups` / `on_off_generator`) and `e_poss`
is the SUM of the per-lineup estimates, not a recompute — both faithful.

R's `include_transition` switch is dead code (an exact-match guard at
`get_player_combos.R:28-30` always forces it back to `FALSE`); the
port implements the suffix-match intent but keeps the `False` default,
which is the only R-reachable behavior.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `lineups` | `DataFrame` |  | Lineups frame from `ncaa_mbb_lineups`. |
| `n` | `int` | `2` | Combination size, 1-5. |
| `min_mins` | `float` | `0` | Keep combos with total on-court minutes strictly greater than this (summed over the rounded per-lineup `mins`). |
| `included` | `Union[str, Sequence[str], None]` | `None` | Player name(s) that must be on the court in every lineup considered. |
| `excluded` | `Union[str, Sequence[str], None]` | `None` | Player name(s) that must be off the court in every lineup considered. |
| `include_transition` | `bool` | `False` | Re-derive the `_trans`/`_half` ratio surface (requires a transition lineups frame; forced `False` otherwise). |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of polars. |

**Returns**

`pl.DataFrame` (or `pd.DataFrame`) with one row per combo: `team, p1..pn` + the stat surface of the input frame. Teams appear in byte-sorted order.

| col_name | type | description |
|---|---|---|
| `team` | String | Team-side label or team identifier. |
| `p1` | String | First player of the on-court combination, as named in the lineups frame (e.g., "KEATON.WAGLER"). Players within a combo are in byte-sorted (lexicographic) order. |
| `p2` | String | Second player of the on-court combination, in byte-sorted order after p1. Present when the combination size is 2 or more. |
| `mins` | Float64 | Total minutes the combination was on the court together, summed over every lineup that contains all its players and rounded to 2 decimals. |
| `o_mins` | Float64 | Minutes the combination spent on offense, summed over the lineups that contain it. |
| `d_mins` | Float64 | Minutes the combination spent on defense, summed over the lineups that contain it. |
| `o_poss` | Float64 | Offensive possessions played with the combination on the court, summed across its lineups. |
| `d_poss` | Float64 | Defensive possessions played with the combination on the court, summed across its lineups. |
| `ortg` | Float64 | Offensive rating: team points per 100 offensive possessions (pts / o_poss * 100) with the combination on the court. Rounded to 2 decimals; 0 when undefined. |
| `drtg` | Float64 | Defensive rating: opponent points per 100 defensive possessions (d_pts / d_poss * 100) with the combination on the court. Rounded to 2 decimals; 0 when undefined. |
| `netrtg` | Float64 | Net rating: offensive rating minus defensive rating, computed from the unrounded ratings and then rounded to 2 decimals. |
| `pts` | Float64 | Points scored. |
| `d_pts` | Float64 | Points scored by the opponent while the combination was on the court. |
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
| `d_blk` | Float64 | Blocks recorded by the opponent (shots by the combination's team that were blocked) while the combination was on the court. |
| `to` | Float64 | To. |
| `d_to` | Float64 | Turnovers committed by the opponent while the combination was on the court. |
| `ast` | Float64 | Assists. |
| `d_ast` | Float64 | Assists recorded by the opponent while the combination was on the court. |
| `e_poss` | Float64 | Estimated possessions for the combination, taken as the sum of the per-lineup estimates rather than recomputed from the summed box stats. |
| `fg_pct` | Float64 | Field goal percentage (0-1). |
| `d_fg_pct` | Float64 | Opponent field-goal percentage as a fraction (d_fgm / d_fga) with the combination on the court. Rounded to 2 decimals; 0 when there are no attempts. |
| `tpp` | Float64 | Team three-point percentage as a fraction (tpm / tpa) with the combination on the court. Rounded to 2 decimals; 0 when there are no attempts. |
| `d_tpp` | Float64 | Opponent three-point percentage as a fraction (d_tpm / d_tpa) with the combination on the court. Rounded to 2 decimals; 0 when there are no attempts. |
| `ftp` | Float64 | Team free-throw percentage as a fraction (ftm / fta) with the combination on the court. Rounded to 2 decimals; 0 when there are no attempts. |
| `d_ftp` | Float64 | Opponent free-throw percentage as a fraction (d_ftm / d_fta) with the combination on the court. Rounded to 2 decimals; 0 when there are no attempts. |
| `efg_pct` | Float64 | Team effective field-goal percentage as a fraction, (fgm + 0.5 * tpm) / fga, with the combination on the court. Rounded to 2 decimals. |
| `d_efg_pct` | Float64 | Opponent effective field-goal percentage as a fraction, (d_fgm + 0.5 * d_tpm) / d_fga, with the combination on the court. Rounded to 2 decimals. |
| `ts_pct` | Float64 | True shooting percentage (0-1). |
| `d_ts_pct` | Float64 | Opponent true-shooting percentage as a fraction, (d_pts / 2) / (d_fga + 0.475 * d_fta), with the combination on the court. Rounded to 2 decimals. |
| `rim_pct` | Float64 | Team field-goal percentage on shots at the rim as a fraction (rimm / rima). Rounded to 2 decimals; 0 when there are no attempts. |
| `d_rim_pct` | Float64 | Opponent field-goal percentage on shots at the rim as a fraction (d_rimm / d_rima). Rounded to 2 decimals; 0 when there are no attempts. |
| `mid_pct` | Float64 | Team mid-range field-goal percentage as a fraction. Mid-range makes and attempts are the field goals left after removing rim and three-point shots. Rounded to 2 decimals. |
| `d_mid_pct` | Float64 | Opponent mid-range field-goal percentage as a fraction. Mid-range makes and attempts are the field goals left after removing rim and three-point shots. Rounded to 2 decimals. |
| `tp_rate` | Float64 | Share of team field-goal attempts that were three-pointers (tpa / fga). Rounded to 2 decimals. |
| `d_tp_rate` | Float64 | Share of opponent field-goal attempts that were three-pointers (d_tpa / d_fga). Rounded to 2 decimals. |
| `rim_rate` | Float64 | Share of team field-goal attempts taken at the rim (rima / fga). Rounded to 2 decimals. |
| `d_rim_rate` | Float64 | Share of opponent field-goal attempts taken at the rim (d_rima / d_fga). Rounded to 2 decimals. |
| `mid_rate` | Float64 | Share of team field-goal attempts that were mid-range shots, i.e. (fga - rima - tpa) / fga. Rounded to 2 decimals. |
| `d_mid_rate` | Float64 | Share of opponent field-goal attempts that were mid-range shots, i.e. (d_fga - d_rima - d_tpa) / d_fga. Rounded to 2 decimals. |
| `ft_rate` | Float64 | Ft rate. |
| `d_ft_rate` | Float64 | Opponent free-throw rate: free throws attempted per field-goal attempt (d_fta / d_fga). Rounded to 2 decimals. |
| `ast_rate` | Float64 | Share of team made field goals that were assisted (ast / fgm). Rounded to 2 decimals. |
| `d_ast_rate` | Float64 | Share of opponent made field goals that were assisted (d_ast / d_fgm). Rounded to 2 decimals. |
| `to_rate` | Float64 | To rate. |
| `d_to_rate` | Float64 | Opponent turnovers per defensive possession (d_to / d_poss) with the combination on the court. Rounded to 2 decimals. |
| `blk_rate` | Float64 | Team blocks per opponent field-goal attempt (blk / d_fga) with the combination on the court. Rounded to 2 decimals. |
| `o_blk_rate` | Float64 | Share of team field-goal attempts blocked by the opponent (d_blk / fga) with the combination on the court. Rounded to 2 decimals. |
| `orb_pct` | Float64 | Offensive rebound percentage. |
| `drb_pct` | Float64 | Defensive rebound percentage. |
| `time_per_poss` | Float64 | Average seconds per offensive possession (o_mins / o_poss * 60) with the combination on the court. Rounded to 2 decimals. |
| `d_time_per_poss` | Float64 | Average seconds per defensive possession (d_mins / d_poss * 60) with the combination on the court. Rounded to 2 decimals. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `n` is not an integer from 1 to 5. |

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_lineups import ncaa_mbb_player_combos
duos = ncaa_mbb_player_combos(lineups, n=2, min_mins=5)
print(duos.shape)

# Anchored on one player

trios = ncaa_mbb_player_combos(lineups, n=3, included="KEATON.WAGLER")

# Pipeline next step (one line)

duos.sort("netrtg", descending=True).head()
```

### ncaa_mbb_player_lineups {#ncaa_mbb_player_lineups}

`ncaa_mbb_player_lineups(lineups: 'pl.DataFrame', *, included: 'Union[str, Sequence[str], None]' = None, excluded: 'Union[str, Sequence[str], None]' = None, return_as_pandas: 'bool' = False) -> 'Union[pl.DataFrame, pd.DataFrame]'`

Filter a lineups frame by on-court player membership.

Port of bigballR `get_player_lineups` (`all_functions.R:2761-2792`):
keep rows where every `included` player is on the court (in `p1..p5`)
and no `excluded` player is. With both filters `None` the input is
returned unchanged (R's `Included = NA, Excluded = NA` passthrough).
Membership is tested by name against `p1..p5` (R tests the positional
first five columns); row order is preserved.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `lineups` | `DataFrame` |  | Lineups frame from `ncaa_mbb_lineups` (any frame with `p1..p5` works). |
| `included` | `Union[str, Sequence[str], None]` | `None` | Player name(s) that must ALL be on the court. |
| `excluded` | `Union[str, Sequence[str], None]` | `None` | Player name(s) that must NONE be on the court. |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of polars. |

**Returns**

Row-subset of `lineups`; schema unchanged.

| col_name | type | description |
|---|---|---|
| `p1` | String | Name of the first of the five players on the court for this lineup, in the play-by-play's uppercase FIRST.LAST form (e.g., "KEATON.WAGLER"); the player filter matches names across all of p1 through p5. |
| `p2` | String | Name of the second of the five players on the court for this lineup, in the play-by-play's uppercase FIRST.LAST form. |
| `p3` | String | Name of the third of the five players on the court for this lineup, in the play-by-play's uppercase FIRST.LAST form. |
| `p4` | String | Name of the fourth of the five players on the court for this lineup, in the play-by-play's uppercase FIRST.LAST form. |
| `p5` | String | Name of the fifth of the five players on the court for this lineup, in the play-by-play's uppercase FIRST.LAST form. |
| `team` | String | Team-side label or team identifier. |
| `mins` | Float64 | Total minutes this five-man lineup was on the court together. |
| `o_mins` | Float64 | Minutes this lineup spent on offense, used with `o_poss` to compute `time_per_poss`. |
| `d_mins` | Float64 | Minutes this lineup spent on defense, used with `d_poss` to compute `d_time_per_poss`. |
| `o_poss` | Float64 | Offensive possessions played by this lineup. |
| `d_poss` | Float64 | Defensive possessions played by this lineup. |
| `ortg` | Float64 | Offensive rating: points scored per 100 offensive possessions with this lineup on the court. |
| `drtg` | Float64 | Defensive rating: points allowed per 100 defensive possessions with this lineup on the court; lower is better. |
| `netrtg` | Float64 | Net rating: `ortg` minus `drtg`, in points per 100 possessions, computed before rounding; higher is better. |
| `pts` | Float64 | Points scored. |
| `d_pts` | Float64 | Points allowed to the opponent while this lineup was on the court. |
| `fga` | Float64 | Field goal attempts. |
| `d_fga` | Float64 | Opponent field goal attempts while this lineup was on the court. |
| `fgm` | Float64 | Field goals made. |
| `d_fgm` | Float64 | Opponent field goals made while this lineup was on the court. |
| `tpa` | Float64 | Three-point field goal attempts. |
| `d_tpa` | Float64 | Opponent three-point field goal attempts while this lineup was on the court. |
| `tpm` | Float64 | Three-point field goals made. |
| `d_tpm` | Float64 | Opponent three-point field goals made while this lineup was on the court. |
| `fta` | Float64 | Free throw attempts. |
| `d_fta` | Float64 | Opponent free throw attempts while this lineup was on the court. |
| `ftm` | Float64 | Free throws made. |
| `d_ftm` | Float64 | Opponent free throws made while this lineup was on the court. |
| `rima` | Float64 | Field goal attempts at the rim by the lineup's team while the lineup was on the court. |
| `d_rima` | Float64 | Field goal attempts at the rim by the opponent while the lineup was on the court. |
| `rimm` | Float64 | Field goals made at the rim by the lineup's team while the lineup was on the court. |
| `d_rimm` | Float64 | Field goals made at the rim by the opponent while the lineup was on the court. |
| `orb` | Float64 | Offensive rebounds by the lineup's team while the lineup was on the court. |
| `d_orb` | Float64 | Offensive rebounds by the opponent while the lineup was on the court. |
| `drb` | Float64 | Defensive rebounds by the lineup's team while the lineup was on the court. |
| `d_drb` | Float64 | Defensive rebounds by the opponent while the lineup was on the court. |
| `blk` | Float64 | Blocks. |
| `d_blk` | Float64 | Blocks by the opponent on the lineup's team's shots while the lineup was on the court. |
| `to` | Float64 | To. |
| `d_to` | Float64 | Turnovers committed by the opponent while the lineup was on the court. |
| `ast` | Float64 | Assists. |
| `d_ast` | Float64 | Assists by the opponent while the lineup was on the court. |
| `e_poss` | Float64 | Estimated possessions per side, averaging the team's and opponent's estimates from field goal attempts, free throw attempts, offensive rebounds and turnovers. |
| `fg_pct` | Float64 | Field goal percentage (0-1). |
| `d_fg_pct` | Float64 | Opponent field goal percentage while the lineup was on the court (0-1). |
| `tpp` | Float64 | Three-point field goal percentage of the lineup's team while the lineup was on the court (0-1). |
| `d_tpp` | Float64 | Opponent three-point field goal percentage while the lineup was on the court (0-1). |
| `ftp` | Float64 | Free throw percentage of the lineup's team while the lineup was on the court (0-1). |
| `d_ftp` | Float64 | Opponent free throw percentage while the lineup was on the court (0-1). |
| `efg_pct` | Float64 | Effective field goal percentage of the lineup's team, which gives extra weight to made three-pointers, as a decimal where 0.5 is 50 percent. |
| `d_efg_pct` | Float64 | Opponent effective field goal percentage while the lineup was on the court, which gives extra weight to made three-pointers, as a decimal where 0.5 is 50 percent. |
| `ts_pct` | Float64 | True shooting percentage (0-1). |
| `d_ts_pct` | Float64 | Opponent true shooting percentage while the lineup was on the court, combining field goals and free throws, as a decimal where 0.5 is 50 percent. |
| `rim_pct` | Float64 | Field goal percentage on the lineup's shots at the rim. |
| `d_rim_pct` | Float64 | Field goal percentage allowed to opponents on shots at the rim while this lineup was on the court. |
| `mid_pct` | Float64 | Field goal percentage on the lineup's mid-range shots. |
| `d_mid_pct` | Float64 | Field goal percentage allowed to opponents on mid-range shots while this lineup was on the court. |
| `tp_rate` | Float64 | Share of the lineup's field goal attempts that were three-pointers. |
| `d_tp_rate` | Float64 | Share of opponents' field goal attempts that were three-pointers while this lineup was on the court. |
| `rim_rate` | Float64 | Share of the lineup's field goal attempts that were taken at the rim. |
| `d_rim_rate` | Float64 | Share of opponents' field goal attempts that were taken at the rim while this lineup was on the court. |
| `mid_rate` | Float64 | Share of the lineup's field goal attempts that were mid-range shots. |
| `d_mid_rate` | Float64 | Share of opponents' field goal attempts that were mid-range shots while this lineup was on the court. |
| `ft_rate` | Float64 | Ft rate. |
| `d_ft_rate` | Float64 | Opponents' free throw rate, their free throws relative to field goal attempts, while this lineup was on the court. |
| `ast_rate` | Float64 |  |
| `d_ast_rate` | Float64 |  |
| `to_rate` | Float64 | To rate. |
| `d_to_rate` | Float64 | Opponent turnovers per opponent possession while the lineup was on the court. |
| `blk_rate` | Float64 |  |
| `o_blk_rate` | Float64 |  |
| `orb_pct` | Float64 | Offensive rebound percentage. |
| `drb_pct` | Float64 | Defensive rebound percentage. |
| `time_per_poss` | Float64 | Average length of the lineup's offensive possessions, in seconds. |
| `d_time_per_poss` | Float64 | Average length of opponents' possessions while the lineup was on defense, in seconds. |

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_lineups import ncaa_mbb_player_lineups
on = ncaa_mbb_player_lineups(lineups, included="KEATON.WAGLER")
print(on.shape)

# Included + excluded combination

df = ncaa_mbb_player_lineups(lineups, included=["A.PLAYER"], excluded=["B.PLAYER"])

# Pipeline next step (one line)

on.select(pl.col("mins").sum())
```

### ncaa_possession_rate_rows {#ncaa_possession_rate_rows}

`ncaa_possession_rate_rows(possessions: 'pl.DataFrame', schedule: 'pl.DataFrame', *, league: 'str' = 'mens', pbp: 'pl.DataFrame | None' = None) -> 'pl.DataFrame'`

Map `ncaa_{mbb,wbb}_possessions` rows onto the team-season-rates possession frame.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `possessions` | `DataFrame` |  | `load_ncaa_mbb_possessions` / `load_ncaa_wbb_possessions` rows. |
| `schedule` | `DataFrame` |  | `load_mbb_schedule` / `load_wbb_schedule` rows (`game_id`, `neutral_site`), joined on `espn_game_id`. |
| `league` | `str` | `'mens'` | `"mens"` (two 20-minute halves) or `"womens"` (10-minute quarters from 2016, halves before). |
| `pbp` | `DataFrame \| None` | `None` | `load_ncaa_mbb_pbp` / `load_ncaa_wbb_pbp` rows of the same contests and build. Given, each possession carries its own box (`~sportsdataverse.mbb.mbb_ncaa_pbp_canonical.ncaa_possessions_canonical`: the offense's field goals, free throws, offensive rebounds and turnovers, the defense's defensive rebounds), as the NBA possessions do, and `ff_poss` is 1. |

**Returns**

One row per possession in `~sportsdataverse._common.team_season_rates.RATE_ROWS_SCHEMA`, with the four-factor counts from `pbp`, null without it.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends. |
| `game_id` | String | The stats.ncaa.org contest id. |
| `period` | Int64 | Period of the possession; overtimes follow the last regulation period. |
| `possession_number` | Int64 | Order of the possession in the game. |
| `late` | Boolean | True in the 2nd half (men; women before 2016), the 4th quarter (women from 2016) or an overtime: the periods the clutch window can fall in. |
| `start_clock` | Float64 | Seconds left in the period when the possession starts: its length plus the lengths of the later possessions in the period. |
| `end_clock` | Float64 | Seconds left in the period when the possession ends. |
| `offense_team_id` | Int64 | ESPN id of the team with the ball; null for a non-D1 team. |
| `defense_team_id` | Int64 | ESPN id of the team on defense; null for a non-D1 team. |
| `offense_is_home` | Boolean | True when the offense is the (nominal) home team; it signs the running score for the clutch margin. |
| `neutral_site` | Boolean | True for an ESPN neutral-site game (False when ESPN does not carry the game); such a game is in neither the home nor the away split. |
| `points` | Int64 | Points the offense scored on the possession. |
| `fga` | Float64 | Always null: the NCAA possessions carry no fga counts; the four factors come from the team box (ncaa_team_box_count_rows). |
| `fgm` | Float64 | Always null: the NCAA possessions carry no fgm counts; the four factors come from the team box (ncaa_team_box_count_rows). |
| `fg3m` | Float64 | Always null: the NCAA possessions carry no fg3m counts; the four factors come from the team box (ncaa_team_box_count_rows). |
| `fta` | Float64 | Always null: the NCAA possessions carry no fta counts; the four factors come from the team box (ncaa_team_box_count_rows). |
| `ftm` | Float64 | Always null: the NCAA possessions carry no ftm counts; the four factors come from the team box (ncaa_team_box_count_rows). |
| `oreb` | Float64 | Always null: the NCAA possessions carry no oreb counts; the four factors come from the team box (ncaa_team_box_count_rows). |
| `dreb` | Float64 | Always null: the NCAA possessions carry no dreb counts; the four factors come from the team box (ncaa_team_box_count_rows). |
| `tov` | Float64 | Always null: the NCAA possessions carry no tov counts; the four factors come from the team box (ncaa_team_box_count_rows). |
| `ff_poss` | Float64 | Always null: the turnover rate's denominator comes from the team box. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league` is not `"mens"` or `"womens"`, `pbp` matches none of the possessions, or it lacks a column `~sportsdataverse.mbb.mbb_ncaa_pbp_canonical.ncaa_possessions_canonical` reads or its `contest_id` type differs from the possessions'. |

**Example**

```python
from sportsdataverse.mbb.mbb_loaders import load_mbb_schedule, load_ncaa_mbb_possessions
from sportsdataverse.mbb.mbb_team_season_rates import ncaa_possession_rate_rows
rows = ncaa_possession_rate_rows(load_ncaa_mbb_possessions(2025), load_mbb_schedule(2025))
```

### ncaa_score_rows {#ncaa_score_rows}

`ncaa_score_rows(pbp: 'pl.DataFrame', schedule: 'pl.DataFrame', *, league: 'str' = 'mens') -> 'pl.DataFrame'`

Map the stats.ncaa.org play-by-play onto the game-flow score rows.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | `load_ncaa_mbb_pbp` / `load_ncaa_wbb_pbp` rows, in release (game) order (`contest_id`, `season`, `period`, `game_seconds`, `home_score`, `away_score`, `event_team_espn_team_id`, `home_espn_team_id`, `away_espn_team_id`, `espn_game_id`, `event_type`, `event_result`). |
| `schedule` | `DataFrame` |  | `load_mbb_schedule` / `load_wbb_schedule` rows (`game_id`, `neutral_site`), joined on `espn_game_id`; a contest it lacks is not neutral. |
| `league` | `str` | `'mens'` | `"mens"` or `"womens"`. |

**Returns**

Rows in `~sportsdataverse._common.game_flow.SCORE_ROWS_SCHEMA`, without `home_wp`, plus `type_text`, `scoring_play` and `shooting_play`: the event in the ESPN pbp vocabulary the college win-probability model's possession input reads (`~sportsdataverse.mbb.mbb_game_predict.in_game_features`; see `_NCAA_EVENT_TYPES`). `~sportsdataverse._common.game_flow.game_flow` ignores the extra columns.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (the WNBA season is its calendar year). |
| `game_id` | String | stats.ncaa.org contest id. |
| `order` | Int64 | The play's position in its game (the pbp order_index, or the release row order for college). |
| `home_team_id` | Int64 | The home team's id (stats.nba.com, or the ESPN team id for college; null for a non-D1 host). |
| `away_team_id` | Int64 | The away team's id (stats.nba.com, or the ESPN team id for college; null for a non-D1 visitor). |
| `neutral_site` | Boolean | True for a neutral-site game (no home-court prior); always False in the NBA / WNBA stats schedule, which carries no venue. |
| `elapsed` | Float64 | Game-clock seconds run when the play happens, counted from the tip. |
| `sec_left` | Float64 | The win-probability clock: seconds left in regulation, or in the overtime period. |
| `game_seconds` | Float64 | Game length in seconds: regulation plus the overtimes played. |
| `event_team_id` | Int64 | The play's team (the model's ball side); 0 or null for a team-less play. |
| `home_score` | Int64 | Home running score after the play. |
| `away_score` | Int64 | Away running score after the play. |
| `type_text` | String | The stats.ncaa.org event in the ESPN play-by-play vocabulary the college in-game win probability's possession input reads: rebounds, Steal, Turnover, FreeThrow, Dead Ball Rebound, Jumpball, Substitution and the timeouts, or the event type as given. |
| `scoring_play` | Boolean | Whether the play scored (a made field goal or free throw), from the stats.ncaa.org event and result. |
| `shooting_play` | Boolean | Whether the play is a field-goal attempt (jumper, layup, dunk or hook). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league` is not `"mens"` or `"womens"`. |

**Example**

```python
from sportsdataverse.mbb.mbb_loaders import load_mbb_schedule, load_ncaa_mbb_pbp
from sportsdataverse.mbb.mbb_game_flow import ncaa_score_rows
rows = ncaa_score_rows(load_ncaa_mbb_pbp(2026), load_mbb_schedule(2026))
```

### ncaa_situation_rows {#ncaa_situation_rows}

`ncaa_situation_rows(possessions: 'pl.DataFrame', schedule: 'pl.DataFrame', *, league: 'str' = 'mens') -> 'pl.DataFrame'`

Map `ncaa_{mbb,wbb}_possessions` rows onto the situational-splits possession frame.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `possessions` | `DataFrame` |  | `load_ncaa_mbb_possessions` / `load_ncaa_wbb_possessions` rows. |
| `schedule` | `DataFrame` |  | `load_mbb_schedule` / `load_wbb_schedule` rows (`game_id`, `neutral_site`). |
| `league` | `str` | `'mens'` | `"mens"` or `"womens"`. |

**Returns**

One row per possession in `~sportsdataverse._common.situational_splits.situation_row_schema` (String player ids, null `is_second_chance`).

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends. |
| `game_id` | String | The stats.ncaa.org contest id. |
| `period` | Int64 | Period of the possession; overtimes follow the last regulation period. |
| `possession_number` | Int64 | Order of the possession in the game. |
| `late` | Boolean | True in the 2nd half (men; women before 2016), the 4th quarter (women from 2016) or an overtime: the periods the clutch window can fall in. |
| `start_clock` | Float64 | Seconds left in the period when the possession starts: its length plus the lengths of the later possessions in the period. |
| `end_clock` | Float64 | Seconds left in the period when the possession ends. |
| `offense_team_id` | Int64 | ESPN id of the team with the ball; null for a non-D1 team. |
| `defense_team_id` | Int64 | ESPN id of the team on defense; null for a non-D1 team. |
| `offense_is_home` | Boolean | True when the offense is the (nominal) home team; it signs the running score for the clutch margin. |
| `neutral_site` | Boolean | True for an ESPN neutral-site game (False when ESPN does not carry the game); such a game is in neither the home nor the away split. |
| `points` | Int64 | Points the offense scored on the possession. |
| `fga` | Float64 | Always null: the NCAA possessions carry no fga counts; the four factors come from the team box (ncaa_team_box_count_rows). |
| `fgm` | Float64 | Always null: the NCAA possessions carry no fgm counts; the four factors come from the team box (ncaa_team_box_count_rows). |
| `fg3m` | Float64 | Always null: the NCAA possessions carry no fg3m counts; the four factors come from the team box (ncaa_team_box_count_rows). |
| `fta` | Float64 | Always null: the NCAA possessions carry no fta counts; the four factors come from the team box (ncaa_team_box_count_rows). |
| `ftm` | Float64 | Always null: the NCAA possessions carry no ftm counts; the four factors come from the team box (ncaa_team_box_count_rows). |
| `oreb` | Float64 | Always null: the NCAA possessions carry no oreb counts; the four factors come from the team box (ncaa_team_box_count_rows). |
| `dreb` | Float64 | Always null: the NCAA possessions carry no dreb counts; the four factors come from the team box (ncaa_team_box_count_rows). |
| `tov` | Float64 | Always null: the NCAA possessions carry no tov counts; the four factors come from the team box (ncaa_team_box_count_rows). |
| `ff_poss` | Float64 | Always null: the turnover rate's denominator comes from the team box. |
| `reg_periods` | Int64 | Regulation periods of the game: 4 quarters, or 2 halves. |
| `is_transition` | Boolean | The possession is transition (BB-D7's flag for the pros, the release's own for college). |
| `is_garbage_time` | Boolean | The possession is in garbage time (bigballR's rule; BB-D7 for the pros, the release's flag for college). |
| `is_second_chance` | Boolean | The possession had an offensive rebound; null in college (the NCAA possessions carry no rebound counts). |
| `off_1` | String | Offense player 1 on the floor as the possession starts. |
| `off_2` | String | Offense player 2 on the floor as the possession starts. |
| `off_3` | String | Offense player 3 on the floor as the possession starts. |
| `off_4` | String | Offense player 4 on the floor as the possession starts. |
| `off_5` | String | Offense player 5 on the floor as the possession starts. |
| `def_1` | String | Defense player 1 on the floor as the possession starts. |
| `def_2` | String | Defense player 2 on the floor as the possession starts. |
| `def_3` | String | Defense player 3 on the floor as the possession starts. |
| `def_4` | String | Defense player 4 on the floor as the possession starts. |
| `def_5` | String | Defense player 5 on the floor as the possession starts. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league` is not `"mens"` or `"womens"`. |

**Example**

```python
from sportsdataverse.mbb.mbb_loaders import load_mbb_schedule, load_ncaa_mbb_possessions
from sportsdataverse.mbb.mbb_situational import ncaa_situation_rows
rows = ncaa_situation_rows(load_ncaa_mbb_possessions(2025), load_mbb_schedule(2025))
```

### ncaa_stint_rows {#ncaa_stint_rows}

`ncaa_stint_rows(pbp: 'pl.DataFrame', possessions: 'pl.DataFrame', *, league: 'str' = 'mens') -> 'pl.DataFrame'`

Map the stats.ncaa.org pbp and possessions onto the stint-row frame.

One row per event in game order, on the event's lineup: its clock, its points (a free throw's
on the row of its own foul (the latest, or the one logged after it at the same clock reading; not an earlier period's once clock has run)) and the possessions that start at it. A possession starts
at the first event of its `poss_num`; one whose `poss_team` is neither side is dropped.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | `load_ncaa_mbb_pbp` / `load_ncaa_wbb_pbp` rows, in release (game) order, with `period`, `game_seconds` and `poss_num`. |
| `possessions` | `DataFrame` |  | `load_ncaa_mbb_possessions` / `load_ncaa_wbb_possessions` rows (`contest_id`, `poss_num`, `poss_team`, `home`, `away`). |
| `league` | `str` | `'mens'` | `"mens"` (20-minute halves) or `"womens"` (10-minute quarters from 2016, halves before); overtimes are 5 minutes. |

**Returns**

Rows in `sportsdataverse._common.game_stints.stint_row_schema` with String player ids: `period`, `clock` (seconds left in the period after the event), `order` (the event's row in the release) and `is_garbage_time` (the event's own flag).

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season of the action. |
| `game_id` | String | stats.ncaa.org contest id. |
| `home_team_id` | Int64 | Home ESPN team id (null for a non-D1 team). |
| `away_team_id` | Int64 | Away ESPN team id (null for a non-D1 team). |
| `home_1` | String | Home player 1 on the floor. |
| `home_2` | String | Home player 2 on the floor. |
| `home_3` | String | Home player 3 on the floor. |
| `home_4` | String | Home player 4 on the floor. |
| `home_5` | String | Home player 5 on the floor. |
| `away_1` | String | Away player 1 on the floor. |
| `away_2` | String | Away player 2 on the floor. |
| `away_3` | String | Away player 3 on the floor. |
| `away_4` | String | Away player 4 on the floor. |
| `away_5` | String | Away player 5 on the floor. |
| `seconds` | Float64 | Game clock that ran into this action (from the previous action of the period). |
| `home_pts` | Int64 | Points the home team scored on this action; a free throw's points sit on the row of its foul (`ft_foul_order`). |
| `away_pts` | Int64 | Points the away team scored on this action; a free throw's points sit on the row of its foul (`ft_foul_order`). |
| `home_poss` | Int64 | Possessions of the home team that start at this action. |
| `away_poss` | Int64 | Possessions of the away team that start at this action. |
| `period` | Int64 | Period of the action. |
| `clock` | Float64 | Period clock (seconds left) after the event; 0 on the period's last event, which takes the period's tail. |
| `order` | Int64 | The event's row in the pbp release (its place in the game). |
| `is_garbage_time` | Boolean | Whether the event is in garbage time: the release's own is_garbage_time (bigballR's rule). |
| `ft_foul_order` | Int64 | On a free throw whose points moved, the order of its foul's row: the game's latest foul, or the one logged after it at the same clock reading; an earlier period's foul only while no clock has run in the free throw's period. Null on every other row. game_stints puts the free throw's box counts on that row's stint when the shooter is on it. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league` is not `"mens"` or `"womens"`. |

**Example**

```python
from sportsdataverse.mbb.mbb_loaders import load_ncaa_mbb_pbp, load_ncaa_mbb_possessions
from sportsdataverse.mbb.mbb_game_stints import ncaa_stint_rows
rows = ncaa_stint_rows(load_ncaa_mbb_pbp(2025), load_ncaa_mbb_possessions(2025))
```

### ncaa_team_box_count_rows {#ncaa_team_box_count_rows}

`ncaa_team_box_count_rows(team_box: 'pl.DataFrame') -> 'pl.DataFrame'`

Map `ncaa_{mbb,wbb}_team_box` rows onto the four-factor count frame.

Each row is one team's offense in one game: its FGA, FGM, 3PM, FTA, FTM, offensive rebounds and
turnovers, the opponent's defensive rebounds (`d_drb`) and its own possessions (`o_poss`).
`offense_is_home` is the box's own home designation (`team == home`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `team_box` | `DataFrame` |  | `load_ncaa_mbb_team_box` / `load_ncaa_wbb_team_box` rows. |

**Returns**

One row per (game, team) in `~sportsdataverse._common.team_season_rates.COUNT_ROWS_SCHEMA`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (2025 is 2024-25). |
| `game_id` | String | The stats.ncaa.org contest id. |
| `offense_team_id` | Int64 | ESPN id of the team whose offense the row counts; null for a non-D1 team. |
| `defense_team_id` | Int64 | ESPN id of its opponent; null for a non-D1 team. |
| `offense_is_home` | Boolean | True when the team is the game's (nominal) home team in the NCAA team box; a neutral-site game is in neither split. |
| `fga` | Float64 | Field-goal attempts in the game. |
| `fgm` | Float64 | Field goals made in the game. |
| `fg3m` | Float64 | Three-pointers made in the game. |
| `fta` | Float64 | Free-throw attempts in the game. |
| `ftm` | Float64 | Free throws made in the game. |
| `oreb` | Float64 | Offensive rebounds in the game. |
| `dreb` | Float64 | The opponent's defensive rebounds in the game (the other half of the offensive-rebound chances). |
| `tov` | Float64 | Turnovers in the game. |
| `ff_poss` | Float64 | The team box's offensive possessions in the game, the turnover-rate denominator. |

**Example**

```python
from sportsdataverse.mbb.mbb_loaders import load_ncaa_mbb_team_box
from sportsdataverse.mbb.mbb_team_season_rates import ncaa_team_box_count_rows
counts = ncaa_team_box_count_rows(load_ncaa_mbb_team_box(2025))
```

### ncaa_team_coaches {#ncaa_team_coaches}

`ncaa_team_coaches(root: 'str | Path', seasons: 'int | list[int]', *, league: 'str' = 'mens') -> 'pl.DataFrame'`

Every team-season's head coach from a raw-repo tree of stats.ncaa.org roster pages.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `root` | `str \| Path` |  | The `ncaa-mbb-hoops-raw` / `ncaa-wbb-hoops-raw` checkout. |
| `seasons` | `int \| list[int]` |  | A season or list of seasons, named by the year it ends. |
| `league` | `str` | `'mens'` | `"mens"` or `"womens"`. |

**Returns**

One row per page with a coach card, in `NCAA_COACHES_SCHEMA`; `team_id` is the ESPN team id from the season's `teams/json` crosswalk (null when it has none). A season with no crosswalk file is skipped with a warning.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season, named by the year it ends (2025 is 2024-25). |
| `ncaa_team_id` | Int64 | stats.ncaa.org team-season id (the roster page's file name, teams/{id}). |
| `team_id` | Int64 | ESPN team id of the school, from the season's teams/json crosswalk; null when the crosswalk has none. |
| `team` | String | School name as stats.ncaa.org's crosswalk gives it. |
| `coach_id` | Int64 | NCAA person id of the head coach (stats.ncaa.org /people/{id}). |
| `coach` | String | Head coach's name on the page's Coach card. |
| `career_seasons` | Int64 | The coach's seasons as a head coach through this one, every school and division (the card's Seasons). |
| `career_wins` | Int64 | The coach's career wins through this season (the card's Record; the NCAA drops vacated wins). |
| `career_losses` | Int64 | The coach's career losses through this season (the card's Record). |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `league` is not `"mens"` or `"womens"`. |

### ncaa_team_game_counts {#ncaa_team_game_counts}

`ncaa_team_game_counts(pbp: 'pl.DataFrame') -> 'pl.DataFrame'`

Each team's shots, free throws, rebounds and turnovers per game, whole and with garbage time split out.

Sums the stats.ncaa.org events by the team that made them (`event_team_espn_team_id`): a
field goal is a `shot_value` 2 or 3 event, a free throw a `shot_value` 1 event, made when
`event_result` is `made`; `oreb` / `dreb` / `tov` count the `Offensive Rebound` /
`Defensive Rebound` / `Turnover` events (team rebounds and team turnovers included,
`Deadball Rebound` not). The `garbage` split is each event's own `is_garbage_time`
(bigballR's flag, the one the possessions release carries); an event with no flag is in
`all` only.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | `load_ncaa_mbb_pbp` / `load_ncaa_wbb_pbp` rows. |

**Returns**

One row per `(season, game_id, team_id, family, split)`: family `all` (split `all`) and family `garbage` (`garbage_time`, `not_garbage_time`, a split with no event of the team has no row), with `game_id` the stats.ncaa.org contest id (Utf8), `team_id` the ESPN team id (Int64; an event of a team without one, a non-D1 side, is dropped) and the `COUNT_COLUMNS` (Int64). Within a game the two garbage rows add up to the `all` row when every event is flagged. An empty input returns that schema with zero rows.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year (the year the season ends). |
| `game_id` | String | The stats.ncaa.org contest id. |
| `team_id` | Int64 | ESPN team id of the team that made the events; events of a side with no ESPN id (non-D1) are dropped. |
| `family` | String | all (the whole game) or garbage. |
| `split` | String | all, or garbage_time / not_garbage_time by each event's is_garbage_time. |
| `fga` | Int64 | Field-goal attempts in the split: the team's shot_value 2 and 3 events in the ncaa pbp. |
| `fgm` | Int64 | Made field goals in the split (event_result made). |
| `fg3a` | Int64 | Three-point attempts in the split (shot_value 3). |
| `fg3m` | Int64 | Made threes in the split. |
| `fta` | Int64 | Free-throw attempts in the split (shot_value 1). |
| `ftm` | Int64 | Made free throws in the split. |
| `oreb` | Int64 | Offensive rebounds in the split (Offensive Rebound events, team rebounds included). |
| `dreb` | Int64 | Defensive rebounds in the split (Defensive Rebound events, team rebounds included). |
| `tov` | Int64 | Turnovers in the split (Turnover events, team turnovers included). |

**Raises**

| Exception | Description |
|---|---|
| `KeyError` | If `pbp` is missing a column it reads. |

**Example**

```python
from sportsdataverse.mbb.mbb_loaders import load_ncaa_mbb_pbp
from sportsdataverse.mbb.mbb_situational import ncaa_team_game_counts
ncaa_team_game_counts(load_ncaa_mbb_pbp(2026)).filter(split="not_garbage_time").head()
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

`project_bracket(resume: 'pl.DataFrame', auto_bids: 'set[str]', *, league: 'str' = 'mens', field_size: 'int' = 68) -> 'pl.DataFrame'`

Select and seed a tournament field from a per-team résumé frame.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `resume` | `DataFrame` |  | One row per (season, team_id) with `adj_em_z, sos, wab, quad1_w` (the ratings + strength-of-schedule outputs joined). |
| `auto_bids` | `set[str]` |  | `team_id` set of conference auto-bid teams (see `~sportsdataverse.mbb.mbb_college_season.conference_auto_bids`); always in the field. |
| `league` | `str` | `'mens'` | `"mens"` or `"womens"` (kept for shim parity; the blend is league-agnostic). |
| `field_size` | `int` | `68` | Tournament field size (68). |

**Returns**

One row per input team: `season, team_id, resume_score, projected_seed` (1-16, null outside the field; in a 68-team field the last four at-large teams and the four worst auto-bids share First Four slots, so every line has four slots), `at_large_prob` (logistic in `resume_score` centered on the selection cutoff -- every selected at-large clears 0.5), `auto_bid`, `at_large_rank` (1 = the best résumé without an auto-bid; null for auto-bids), `bid` (exactly `field_size` true).

No returns table is published for this function: no capture: it needs a resume frame (strength of schedule joined with the ratings' adj_em_z) that no package function returns.

**Example**

```python
from sportsdataverse.mbb.mbb_bracketology import project_bracket
field = project_bracket(resume, auto_bids)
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

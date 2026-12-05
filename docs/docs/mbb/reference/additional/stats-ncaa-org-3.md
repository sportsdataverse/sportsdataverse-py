---
title: "Men's college basketball — additional Python functions — stats.ncaa.org: ncaa_mbb–reset_config"
sidebar_label: "stats.ncaa.org: ncaa_mbb–reset_config"
sidebar_position: 5
description: "Men's college basketball — additional Python functions — stats.ncaa.org: ncaa_mbb–reset_config — function reference in sdv-py, the SportsDataverse Python package."
---
# Men's college basketball — additional Python functions — stats.ncaa.org: ncaa_mbb–reset_config

### ncaa_mbb_player_stats {#ncaa_mbb_player_stats}

`ncaa_mbb_player_stats(pbp: 'pl.DataFrame', *, multi_games: 'bool' = False, simple: 'bool' = False, fix_tip_in: 'bool' = True, return_as_pandas: 'bool' = False) -> 'Union[pl.DataFrame, pd.DataFrame]'`

Aggregate bigballR-contract play-by-play into per-player box stats.

Port of bigballR `get_player_stats` (`all_functions.R:2810-3177`) +
its `get_mins` helper (`:3240-3263`). Counting stats are summarised
per (game, team, player), assists counted from `player_2`, minutes and
offensive possessions derived from the ten on-court columns, and rates
(FG%, TS%, eFG%, rim/mid splits, ...) computed from the counters and
rounded to 3 decimals with R's `round` semantics. With
`multi_games=True` the per-game rows are summed per (player, team),
every rate is recomputed from the summed counters (never averaged), and
`GP`/`GS` are appended.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | Play-by-play frame in the sdv-py 35-column snake_case bigballR contract. May span multiple games. |
| `multi_games` | `bool` | `False` | When True, aggregate across games per (player, team) — the season-stat surface. When False (default, R parity), treat each game separately and keep the game id columns. |
| `simple` | `bool` | `False` | When True, return the reduced 33-column (multi) / 35-column (per-game) surface without the transition / assisted / putback / block-location splits. |
| `fix_tip_in` | `bool` | `True` | When True (default), rim and putback stats count the scrape engine's real `"Tip In"` vocabulary. When False, reproduce R's literal `"Tip-In"` test (`all_functions.R:2827`) — tip-ins silently excluded — for oracle parity. |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of polars. |

**Returns**

`pl.DataFrame` (or `pd.DataFrame`): one row per player+team (+game when `multi_games=False`). Columns follow `PLAYER_STATS_COLUMNS` / `PLAYER_STATS_SIMPLE_COLUMNS` / `PLAYER_GAME_STATS_COLUMNS` / `PLAYER_GAME_STATS_SIMPLE_COLUMNS`. Rows sorted by the group keys (byte order, matching dplyr's C-locale group order). Empty input yields an empty frame with the documented schema.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `game_date` | String | Game date (YYYY-MM-DD). |
| `home` | String | Home. |
| `away` | String | Away record. |
| `team` | String | Team-side label or team identifier. |
| `player` | String | Player name. |
| `mins` | Float64 |  |
| `o_poss` | Float64 |  |
| `pts` | Float64 | Points scored. |
| `orb` | Float64 |  |
| `drb` | Float64 |  |
| `ast` | Float64 | Assists. |
| `stl` | Float64 | Steals. |
| `blk` | Float64 | Blocks. |
| `tov` | Float64 | Turnovers. |
| `pf` | Float64 | Personal fouls. |
| `ts_pct` | Float64 | True shooting percentage (0-1). |
| `efg_pct` | Float64 |  |
| `fgm` | Float64 | Field goals made. |
| `fga` | Float64 | Field goal attempts. |
| `fg_pct` | Float64 | Field goal percentage (0-1). |
| `tpm` | Float64 |  |
| `tpa` | Float64 |  |
| `tp_pct` | Float64 |  |
| `ftm` | Float64 | Free throws made. |
| `fta` | Float64 | Free throw attempts. |
| `ft_pct` | Float64 | Free throw percentage (0-1). |
| `rimm` | Float64 |  |
| `rima` | Float64 |  |
| `rim_pct` | Float64 |  |
| `midm` | Float64 |  |
| `mida` | Float64 |  |
| `mid_pct` | Float64 |  |
| `pbackm` | Float64 |  |
| `pbacka` | Float64 |  |
| `pback_pct` | Float64 |  |
| `blk_rim` | Float64 |  |
| `blk_mid` | Float64 |  |
| `blk_three` | Float64 |  |
| `pct_fga_trans` | Float64 |  |
| `pct_tpa_trans` | Float64 |  |
| `pct_rima_trans` | Float64 |  |
| `pct_fgm_trans` | Float64 |  |
| `pct_tpm_trans` | Float64 |  |
| `pct_rimm_trans` | Float64 |  |
| `pct_fgm_ast` | Float64 |  |
| `pct_tpm_ast` | Float64 |  |
| `pct_rimm_ast` | Float64 |  |
| `pts_trans` | Float64 |  |
| `orb_trans` | Float64 |  |
| `drb_trans` | Float64 |  |
| `ast_trans` | Float64 |  |
| `stl_trans` | Float64 |  |
| `blk_trans` | Float64 |  |
| `tov_trans` | Float64 |  |
| `ts_pct_trans` | Float64 |  |
| `efg_pct_trans` | Float64 |  |
| `fgm_trans` | Float64 |  |
| `fga_trans` | Float64 |  |
| `fg_pct_trans` | Float64 |  |
| `tpm_trans` | Float64 |  |
| `tpa_trans` | Float64 |  |
| `tp_pct_trans` | Float64 |  |
| `ftm_trans` | Float64 |  |
| `fta_trans` | Float64 |  |
| `ft_pct_trans` | Float64 |  |
| `rimm_trans` | Float64 |  |
| `rima_trans` | Float64 |  |
| `rim_pct_trans` | Float64 |  |
| `midm_trans` | Float64 |  |
| `mida_trans` | Float64 |  |
| `mid_pct_trans` | Float64 |  |
| `pts_half` | Float64 |  |
| `orb_half` | Float64 |  |
| `drb_half` | Float64 |  |
| `ast_half` | Float64 |  |
| `stl_half` | Float64 |  |
| `blk_half` | Float64 |  |
| `tov_half` | Float64 |  |
| `ts_pct_half` | Float64 |  |
| `efg_pct_half` | Float64 |  |
| `fgm_half` | Float64 |  |
| `fga_half` | Float64 |  |
| `fg_pct_half` | Float64 |  |
| `tpm_half` | Float64 |  |
| `tpa_half` | Float64 |  |
| `tp_pct_half` | Float64 |  |
| `ftm_half` | Float64 |  |
| `fta_half` | Float64 |  |
| `ft_pct_half` | Float64 |  |
| `rimm_half` | Float64 |  |
| `rima_half` | Float64 |  |
| `rim_pct_half` | Float64 |  |
| `midm_half` | Float64 |  |
| `mida_half` | Float64 |  |
| `mid_pct_half` | Float64 |  |
| `pts_ast` | Float64 |  |
| `fgm_ast` | Float64 |  |
| `tpm_ast` | Float64 |  |
| `rimm_ast` | Float64 |  |
| `midm_ast` | Float64 |  |
| `pts_unast` | Float64 |  |
| `efg_pct_unast` | Float64 |  |
| `fgm_unast` | Float64 |  |
| `fga_unast` | Float64 |  |
| `fg_pct_unast` | Float64 |  |
| `tpm_unast` | Float64 |  |
| `tpa_unast` | Float64 |  |
| `tp_pct_unast` | Float64 |  |
| `rimm_unast` | Float64 |  |
| `rima_unast` | Float64 |  |
| `rim_pct_unast` | Float64 |  |
| `midm_unast` | Float64 |  |
| `mida_unast` | Float64 |  |
| `mid_pct_unast` | Float64 |  |

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_stats_agg import ncaa_mbb_player_stats
season = ncaa_mbb_player_stats(pbp, multi_games=True)
print(season.shape)

# Reduced surface, pandas out

df_pd = ncaa_mbb_player_stats(pbp, multi_games=True, simple=True, return_as_pandas=True)

# Pipeline next step (one line)

season.filter(pl.col("mins") > 50).sort("pts", descending=True).head()
```

### ncaa_mbb_possessions {#ncaa_mbb_possessions}

`ncaa_mbb_possessions(pbp: 'pl.DataFrame', *, simple: 'bool' = False, fix_cross_game_leak: 'bool' = True, return_as_pandas: 'bool' = False) -> 'Union[pl.DataFrame, pd.DataFrame]'`

Aggregate bigballR-contract play-by-play into one row per possession.

Port of bigballR `get_possessions` (`all_functions.R:3686-3745`).
Groups by the possession keys stamped upstream by the scrape engine
(`poss_num`, `poss_team`, the ten on-court lineup columns, plus game
identity), drops possessions with any missing on-court player, and — in
the full variant — sorts each row's home/away lineup alphabetically so a
given lineup always occupies the same columns.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | Play-by-play frame in the sdv-py 35-column snake_case bigballR contract (`parse_ncaa_bb_game_pbp` output). May span multiple games; rows must be in scrape order. |
| `simple` | `bool` | `False` | When True, return only the 17-column possession/points frame (`all_functions.R:3687-3694`) with lineups in on-court order. When False (default), return the full 28-column frame with per-possession context columns and alpha-sorted lineups. |
| `fix_cross_game_leak` | `bool` | `True` | When True (default, and the CORRECT behavior), window the `start_event_type` lag with `.over("game_id")` so a game's first possession has a null start event instead of inheriting the PREVIOUS game's last event. When False, reproduce R's ungrouped `dplyr::lag` (`all_functions.R:3698`) and its cross-game leak. Parity tests pass False. Ignored when `simple=True` (that variant emits no `start_event_type`). |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of polars. |

**Returns**

`pl.DataFrame` (or `pd.DataFrame`) with one row per possession — 28 columns per `POSSESSION_SEG_SCHEMA` (full) or 17 per `POSSESSIONS_SIMPLE_SCHEMA` (simple). Empty input yields an empty frame carrying the documented schema.

| col_name | type | description |
|---|---|---|
| `game_id` | String | stats.ncaa.org game id of the play-by-play page the possession comes from. |
| `game_date` | String | Game date (YYYY-MM-DD). |
| `home` | String | Home team's name as the stats.ncaa.org play-by-play page lists it. |
| `away` | String | Away team's name as the stats.ncaa.org play-by-play page lists it. |
| `period` | Int64 | Period number from the stats.ncaa.org page: 1-2 for halves (3+ = overtime), or 1-4 for quarters (5+ = overtime) on a quarters page (women's games from 2015-16). |
| `poss_num` | Int64 | Possession number within the game, stamped upstream by the play-by-play chain (parse_ncaa_bb_game_pbp). |
| `poss_team` | String | Name of the team in possession. |
| `home_1` | String | Home on-court player 1 of 5. The full variant sorts the five names alphabetically within the row, so a lineup always occupies the same columns; simple=True keeps on-court order. |
| `home_2` | String | Home on-court player 2 of 5 (alphabetical in the full variant, on-court order with simple=True). |
| `home_3` | String | Home on-court player 3 of 5 (alphabetical in the full variant, on-court order with simple=True). |
| `home_4` | String | Home on-court player 4 of 5 (alphabetical in the full variant, on-court order with simple=True). |
| `home_5` | String | Home on-court player 5 of 5 (alphabetical in the full variant, on-court order with simple=True). |
| `away_1` | String | Away on-court player 1 of 5. The full variant sorts the five names alphabetically within the row, so a lineup always occupies the same columns; simple=True keeps on-court order. |
| `away_2` | String | Away on-court player 2 of 5 (alphabetical in the full variant, on-court order with simple=True). |
| `away_3` | String | Away on-court player 3 of 5 (alphabetical in the full variant, on-court order with simple=True). |
| `away_4` | String | Away on-court player 4 of 5 (alphabetical in the full variant, on-court order with simple=True). |
| `away_5` | String | Away on-court player 5 of 5 (alphabetical in the full variant, on-court order with simple=True). |
| `home_score` | Int64 | Home team's score on the possession's first event row (the page's running score after that event). |
| `away_score` | Int64 | Away team's score on the possession's first event row (the page's running score after that event). |
| `pts` | Int64 | Points scored on the possession, summing shot_value (3, 2, or 1 for a free throw) over its made shots. |
| `is_assisted` | Int64 | Count of the possession's events that carry a second player (player_2), usually 0 or 1 -- a count, not a flag, kept from bigballR's get_possessions for parity. |
| `is_transition` | Int64 | 1 when the possession is a transition possession, else 0: its first event (a steal or a shot type, or a foul in the possessing team's favour) came within 10 seconds of the possession start and the previous possession ended on a terminal event. Null when any event of the possession has no flag. |
| `is_garbage_time` | Int64 | 1 when any event of the possession falls in garbage time, else 0. Garbage time starts at the first event with a margin of 25+ inside the last 10 minutes of regulation (or later), 20+ inside the last 5 or 15+ inside the last 2, while at most 3 of the two teams' 10 starters are on the floor, and lasts to the end of the game. Null when any event has no flag. |
| `start_event_type` | String | Event type of the play immediately before the possession's first event (what started it, e.g. a defensive rebound or a made basket). Null for a game's first possession (fix_cross_game_leak=True, the default). |
| `first_shot_time` | Int64 | Seconds into the possession (poss_length) at its first field-goal attempt; null when the possession had no shot. |
| `first_shot_type` | String | Event type of the possession's first field-goal attempt ("Layup", "Three Point Jumper", "Two Point Jumper", "Hook", "Dunk", "Tip In"); null when the possession had no shot. |
| `last_event_time` | Int64 | Seconds into the possession (poss_length) at its final event. |
| `last_event_type` | String | Event type of the possession's final event (e.g. a made shot, a turnover or a defensive rebound). |

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_possession_seg import ncaa_mbb_possessions
poss = ncaa_mbb_possessions(pbp)
print(poss.shape)

# Simple points-per-possession variant

poss_pd = ncaa_mbb_possessions(pbp, simple=True, return_as_pandas=True)

# Pipeline next step (one line)

poss.group_by("poss_team").agg(pl.col("pts").mean())
```

### ncaa_mbb_shot_locations {#ncaa_mbb_shot_locations}

`ncaa_mbb_shot_locations(game_ids: "'Sequence[object]'", *, fetcher: 'Optional[_SupportsFetchGameBox]' = None, return_as_pandas: 'bool' = False) -> "'Union[pl.DataFrame, Any]'"`

Scrape MBB shot locations for one or more games (bigballR

`get_shot_locations`, `get_shot_locations.R:3-89`).

Fetches each game's `stats.ncaa.org/contests/{id}/box_score` page and
parses the embedded shot-chart JS through `parse_ncaa_bb_shots`.
NA ids are dropped up front (R `:5`); per-game "shots found" messages
go to the module logger (R `message`, `:69-70`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_ids` | `Sequence[object]` |  | NCAA contest ids; `None`/NaN entries are dropped. |
| `fetcher` | `Optional[_SupportsFetchGameBox]` | `None` | Optional injected fetcher exposing `fetch_game_box` (for tests/offline use). Defaults to a fresh `NcaaFetcher.with_browser()` context per call. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

All games' shots row-bound (zero-row `SHOTS_SCHEMA` frame when no ids survive or no charts are found).

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `clock` | String | Game clock value. |
| `game_seconds` | Int64 |  |
| `team` | String | Team-side label or team identifier. |
| `player` | String | Player name. |
| `shot_result` | String | Shot result ('Made' / 'Missed'). |
| `x` | Float64 | X. |
| `y` | Float64 | Y. |
| `shot_dist` | Float64 |  |

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_shots import ncaa_mbb_shot_locations
df = ncaa_mbb_shot_locations(["6470186", "6479639"])
print(df.shape)

# Offline with an injected fetcher

df = ncaa_mbb_shot_locations(["6470186"], fetcher=my_fetcher)

# Pipeline next step (one line)

df.group_by("team").agg(pl.col("shot_dist").mean()).head()
```

### ncaa_mbb_team_stats {#ncaa_mbb_team_stats}

`ncaa_mbb_team_stats(pbp: 'pl.DataFrame', *, include_transition: 'bool' = False, fix_tip_in: 'bool' = True, return_as_pandas: 'bool' = False) -> 'Union[pl.DataFrame, pd.DataFrame]'`

Aggregate bigballR-contract play-by-play into per-team game stats.

Port of bigballR `get_team_stats` (`all_functions.R:2530-2538`): the
ten on-court columns are blanked so every row shares one "lineup", then
`get_lineups` (`ncaa_mbb_lineups`) runs per game and the lineup
key columns are dropped — yielding two rows (one per team) per game.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | Play-by-play frame in the sdv-py 35-column snake_case bigballR contract. May span multiple games. |
| `include_transition` | `bool` | `False` | When True, append the `_trans`/`_half` split surface plus `o_trans_pct`/`d_trans_pct`. |
| `fix_tip_in` | `bool` | `True` | When True (default), rim stats count the scrape engine's real `"Tip In"` vocabulary; `False` reproduces R's literal `"Tip-In"` bug for oracle parity. |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of polars. |

**Returns**

`pl.DataFrame` (or `pd.DataFrame`) with one row per team per game — `TEAM_STATS_COLUMNS` (73) or `TEAM_STATS_TRANSITION_COLUMNS` with `include_transition=True`. Games ordered by the Utf8 `game_id` byte sort (R's do() sorts a numeric ID — identical for equal-width ids), teams within a game byte-sorted. Empty input yields an empty frame with the documented schema.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `home` | String | Home. |
| `away` | String | Away record. |
| `team` | String | Team-side label or team identifier. |
| `mins` | Float64 |  |
| `o_mins` | Float64 |  |
| `d_mins` | Float64 |  |
| `o_poss` | Float64 |  |
| `d_poss` | Float64 |  |
| `ortg` | Float64 |  |
| `drtg` | Float64 |  |
| `netrtg` | Float64 |  |
| `pts` | Float64 | Points scored. |
| `d_pts` | Float64 |  |
| `fga` | Float64 | Field goal attempts. |
| `d_fga` | Float64 |  |
| `fgm` | Float64 | Field goals made. |
| `d_fgm` | Float64 |  |
| `tpa` | Float64 |  |
| `d_tpa` | Float64 |  |
| `tpm` | Float64 |  |
| `d_tpm` | Float64 |  |
| `fta` | Float64 | Free throw attempts. |
| `d_fta` | Float64 |  |
| `ftm` | Float64 | Free throws made. |
| `d_ftm` | Float64 |  |
| `rima` | Float64 |  |
| `d_rima` | Float64 |  |
| `rimm` | Float64 |  |
| `d_rimm` | Float64 |  |
| `orb` | Float64 |  |
| `d_orb` | Float64 |  |
| `drb` | Float64 |  |
| `d_drb` | Float64 |  |
| `blk` | Float64 | Blocks. |
| `d_blk` | Float64 |  |
| `to` | Float64 | To. |
| `d_to` | Float64 |  |
| `ast` | Float64 | Assists. |
| `d_ast` | Float64 |  |
| `e_poss` | Float64 |  |
| `fg_pct` | Float64 | Field goal percentage (0-1). |
| `d_fg_pct` | Float64 |  |
| `tpp` | Float64 |  |
| `d_tpp` | Float64 |  |
| `ftp` | Float64 |  |
| `d_ftp` | Float64 |  |
| `efg_pct` | Float64 |  |
| `d_efg_pct` | Float64 |  |
| `ts_pct` | Float64 | True shooting percentage (0-1). |
| `d_ts_pct` | Float64 |  |
| `rim_pct` | Float64 |  |
| `d_rim_pct` | Float64 |  |
| `mid_pct` | Float64 |  |
| `d_mid_pct` | Float64 |  |
| `tp_rate` | Float64 |  |
| `d_tp_rate` | Float64 |  |
| `rim_rate` | Float64 |  |
| `d_rim_rate` | Float64 |  |
| `mid_rate` | Float64 |  |
| `d_mid_rate` | Float64 |  |
| `ft_rate` | Float64 | Ft rate. |
| `d_ft_rate` | Float64 |  |
| `ast_rate` | Float64 |  |
| `d_ast_rate` | Float64 |  |
| `to_rate` | Float64 | To rate. |
| `d_to_rate` | Float64 |  |
| `blk_rate` | Float64 |  |
| `o_blk_rate` | Float64 |  |
| `orb_pct` | Float64 | Offensive rebound percentage. |
| `drb_pct` | Float64 | Defensive rebound percentage. |
| `time_per_poss` | Float64 |  |
| `d_time_per_poss` | Float64 |  |

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_stats_agg import ncaa_mbb_team_stats
teams = ncaa_mbb_team_stats(pbp)
print(teams.shape)

# Transition splits, pandas out

df_pd = ncaa_mbb_team_stats(pbp, include_transition=True, return_as_pandas=True)

# Pipeline next step (one line)

teams.sort("netrtg", descending=True).head()
```

### ncaa_pbp_canonical {#ncaa_pbp_canonical}

`ncaa_pbp_canonical(pbp: 'pl.DataFrame', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Add the canonical cross-league columns to `ncaa_{mbb,wbb}_pbp` rows.

The returns table describes each column; the module docstring
(`sportsdataverse.mbb.mbb_ncaa_pbp_canonical`) gives the rules behind them. Existing columns
are kept; a column of the same name is replaced, so the function can run twice.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | `load_ncaa_mbb_pbp` / `load_ncaa_wbb_pbp` rows, whole contests in the release's row order (`order_index` numbers the rows as given). |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

`pbp` with the canonical columns appended. Empty input gives zero rows with them.

| col_name | type | description |
|---|---|---|
| `game_date` | String | Game date as stats.ncaa.org prints it (MM/DD/YYYY). |
| `home` | String | Home team name as stats.ncaa.org prints it. |
| `away` | String | Away team name as stats.ncaa.org prints it. |
| `period` | Int64 | Period of the game: halves (1-2) in men's games, quarters (1-4) in women's since 2016; overtimes follow. |
| `clock` | String | Clock remaining in the period, MM:SS. |
| `game_time` | String | Game time elapsed at the event, MM:SS (past 40:00 in overtime). |
| `game_seconds` | Int64 | Game seconds elapsed at the event, counted across periods (5-minute overtimes). |
| `home_score` | Int64 | Home team score after the event. |
| `away_score` | Int64 | Away team score after the event. |
| `event_team` | String | Team name of the event's player or team (home or away). |
| `event_description` | String | Play text as stats.ncaa.org prints it; the newer pages carry tags such as fastbreak or 2ndchance. |
| `player_1` | String | Name of the primary player credited on the event (shooter, fouler, rebounder, etc.), as scraped from stats.ncaa.org. |
| `player_2` | String | Name of the secondary player on the event (e.g., the assister or the player subbed for), when present. |
| `event_type` | String | Event type parsed from the play text (Two Point Jumper, Draw Foul, Commits Foul, Enters Game, ...); empty on the few shots the parse leaves untyped. |
| `event_result` | String | Outcome of the event, e.g. made or missed for shot attempts. |
| `shot_value` | Int64 | Point value of a field goal (2 or 3); null for other events and for an untyped shot. |
| `event_length` | Int64 | Seconds elapsed between this event and the previous event in the game. |
| `poss_num` | Int64 | Sequential possession number within the game that the event belongs to. |
| `poss_team` | String | Name of the team in possession when the event occurred. |
| `poss_length` | Int64 | Duration of the enclosing possession in seconds. |
| `is_transition` | Boolean | Flag marking events that occurred in transition, within the opening seconds of the possession. |
| `home_1` | String | Name of the home team's on-floor player in lineup slot 1 for the event, from the substitution walk-forward. |
| `home_2` | String | Name of the home team's on-floor player in lineup slot 2 for the event, from the substitution walk-forward. |
| `home_3` | String | Name of the home team's on-floor player in lineup slot 3 for the event, from the substitution walk-forward. |
| `home_4` | String | Name of the home team's on-floor player in lineup slot 4 for the event, from the substitution walk-forward. |
| `home_5` | String | Name of the home team's on-floor player in lineup slot 5 for the event, from the substitution walk-forward. |
| `away_1` | String | Name of the away team's on-floor player in lineup slot 1 for the event, from the substitution walk-forward. |
| `away_2` | String | Name of the away team's on-floor player in lineup slot 2 for the event, from the substitution walk-forward. |
| `away_3` | String | Name of the away team's on-floor player in lineup slot 3 for the event, from the substitution walk-forward. |
| `away_4` | String | Name of the away team's on-floor player in lineup slot 4 for the event, from the substitution walk-forward. |
| `away_5` | String | Name of the away team's on-floor player in lineup slot 5 for the event, from the substitution walk-forward. |
| `status` | String | Parse status of the contest (bigballR's): CLEAN, SUB_MISTAKE when the substitutions do not pair up, NO_PLAYER when the page has no usable player names or substitutions (no lineups). |
| `is_garbage_time` | Boolean | Flag marking events in garbage time under the score-margin and clock rule of the pbp builder. |
| `sub_deviate` | Int64 | Per-game count of substitution-tracking deviations found while walking lineups forward; nonzero flags imperfect substitution data. |
| `contest_id` | String | stats.ncaa.org contest identifier. |
| `home_ncaa_team_id` | String | stats.ncaa.org team identifier for the home team. |
| `home_espn_team_id` | Int32 | ESPN team identifier of the home team, via the NCAA-to-ESPN crosswalk; null for a non-Division I team. |
| `away_ncaa_team_id` | String | stats.ncaa.org team identifier for the away team. |
| `away_espn_team_id` | Int32 | ESPN team identifier of the away team, via the NCAA-to-ESPN crosswalk; null for a non-Division I team. |
| `event_team_ncaa_team_id` | String | stats.ncaa.org team identifier of the team credited with the event. |
| `event_team_espn_team_id` | Int32 | ESPN team identifier of the team credited with the event, via the NCAA-to-ESPN crosswalk. |
| `poss_team_ncaa_team_id` | String | stats.ncaa.org team identifier of the team in possession. |
| `poss_team_espn_team_id` | Int32 | ESPN team identifier of the team in possession, via the NCAA-to-ESPN crosswalk. |
| `player_1_id` | String | stats.ncaa.org player identifier for player_1, resolved through the roster name matcher. |
| `player_1_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name for player_1. |
| `player_2_id` | String | stats.ncaa.org player identifier for player_2, resolved through the roster name matcher. |
| `player_2_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name for player_2. |
| `home_1_player_id` | String | stats.ncaa.org player identifier for the home slot-1 on-floor player. |
| `home_1_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the home slot-1 on-floor player. |
| `home_2_player_id` | String | stats.ncaa.org player identifier for the home slot-2 on-floor player. |
| `home_2_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the home slot-2 on-floor player. |
| `home_3_player_id` | String | stats.ncaa.org player identifier for the home slot-3 on-floor player. |
| `home_3_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the home slot-3 on-floor player. |
| `home_4_player_id` | String | stats.ncaa.org player identifier for the home slot-4 on-floor player. |
| `home_4_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the home slot-4 on-floor player. |
| `home_5_player_id` | String | stats.ncaa.org player identifier for the home slot-5 on-floor player. |
| `home_5_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the home slot-5 on-floor player. |
| `away_1_player_id` | String | stats.ncaa.org player identifier for the away slot-1 on-floor player. |
| `away_1_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the away slot-1 on-floor player. |
| `away_2_player_id` | String | stats.ncaa.org player identifier for the away slot-2 on-floor player. |
| `away_2_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the away slot-2 on-floor player. |
| `away_3_player_id` | String | stats.ncaa.org player identifier for the away slot-3 on-floor player. |
| `away_3_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the away slot-3 on-floor player. |
| `away_4_player_id` | String | stats.ncaa.org player identifier for the away slot-4 on-floor player. |
| `away_4_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the away slot-4 on-floor player. |
| `away_5_player_id` | String | stats.ncaa.org player identifier for the away slot-5 on-floor player. |
| `away_5_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the away slot-5 on-floor player. |
| `espn_game_id` | Int32 | ESPN game identifier of the contest, via the crosswalk; null when unmatched. |
| `is_fastbreak` | Boolean | Flag marking the shot as a fast-break attempt, from the stats.ncaa.org play text. |
| `is_from_turnover` | Boolean | Flag marking an attempt generated off an opponent turnover. |
| `is_paint` | Boolean | Flag marking the shot as attempted in the paint. |
| `is_second_chance` | Boolean | Flag marking a second-chance attempt following an offensive rebound. |
| `assist_player` | String | Name of the player credited with the assist on a made shot, when present. |
| `ft_number` | Int64 | Which free throw of the trip this attempt is (1 of 2, 2 of 2, etc.). |
| `ft_attempts` | Int64 | Total free throws in the trip this attempt belongs to. |
| `foul_class` | String | Parsed category of the foul event (e.g. personal, offensive). |
| `is_shooting_foul` | Boolean | Flag marking the foul as a shooting foul. |
| `is_looseball_foul` | Boolean | Flag marking the foul as a loose-ball foul. |
| `is_one_and_one` | Boolean | Flag marking a bonus one-and-one free-throw trip. |
| `is_flagrant` | Boolean | Flag marking the foul as flagrant. |
| `foul_tech_class` | String | Parsed technical-foul class for technical foul events, when present. |
| `ft_awarded` | Int64 | Number of free throws awarded by the foul. |
| `turnover_type` | String | Turnover kind from the play text, as the page spells it (badpass, lostball, travel, ...); null otherwise. |
| `is_team_turnover` | Boolean | Flag marking a turnover charged to the team rather than an individual player. |
| `timeout_type` | String | Timeout kind from the play text (short or full on the LiveStats pages); null otherwise. |
| `challenge_outcome` | String | Outcome of a coach's challenge or video-review event, when present. |
| `season` | Int64 | Season, the year in which it ends. |
| `points_in_paint` | Int64 | 1 when the play text marks the shot in the paint (the token is_paint reads), else 0; parsed from the LiveStats tokens in event_description (mbb_ncaa_qualifiers). Absent from the seasons the release built before 2026-11-30; null on an old-format (V1) row and on a 2027 contest built before then. |
| `from_turnover` | Int64 | 1 when the play text marks the shot off a turnover (the token is_from_turnover reads), else 0; parsed from the LiveStats tokens in event_description (mbb_ncaa_qualifiers). Absent from the seasons the release built before 2026-11-30; null on an old-format (V1) row and on a 2027 contest built before then. |
| `second_chance` | Int64 | 1 when the play text marks the shot a second chance (the token is_second_chance reads), else 0; parsed from the LiveStats tokens in event_description (mbb_ncaa_qualifiers). Absent from the seasons the release built before 2026-11-30; null on an old-format (V1) row and on a 2027 contest built before then. |
| `fast_break` | Int64 | 1 when the play text marks the shot a fast break (the token is_fastbreak reads), else 0; parsed from the LiveStats tokens in event_description (mbb_ncaa_qualifiers). Absent from the seasons the release built before 2026-11-30; null on an old-format (V1) row and on a 2027 contest built before then. |
| `in_penalty` | String | Always null: stats.ncaa.org prints no penalty or bonus token. Kept for the NBA qualifiers schema. |
| `foul_subtype` | String | Foul kind (personal, offensive, technical, admin, coach, bench); parsed from the LiveStats tokens in event_description (mbb_ncaa_qualifiers). Absent from the seasons the release built before 2026-11-30; null on an old-format (V1) row and on a 2027 contest built before then. |
| `foul_descriptor` | String | Foul detail (shooting, classa, flagrant1, oneandone, ...); parsed from the LiveStats tokens in event_description (mbb_ncaa_qualifiers). Absent from the seasons the release built before 2026-11-30; null on an old-format (V1) row and on a 2027 contest built before then. |
| `turnover_subtype` | String | Turnover kind, the same value as turnover_type where both are set (badpass, lostball, offensive, outofbounds, ...); parsed from the LiveStats tokens in event_description (mbb_ncaa_qualifiers). Absent from the seasons the release built before 2026-11-30; null on an old-format (V1) row and on a 2027 contest built before then. |
| `free_throws_awarded` | Int64 | Free throws the foul awards (the count ft_awarded reads); parsed from the LiveStats tokens in event_description (mbb_ncaa_qualifiers). Absent from the seasons the release built before 2026-11-30; null on an old-format (V1) row and on a 2027 contest built before then. |
| `order_index` | Int64 | Event order within the contest, 1..n, from the release's row order (game order). |
| `possession_number` | Int64 | Possession number within the contest (poss_num as Int64). |
| `seconds_remaining` | Float64 | Seconds remaining in the period, read from clock; null when clock is not MM:SS (blank or garbled). |
| `home_team_id` | Int64 | ESPN team identifier of the home team (home_espn_team_id as Int64); null for a non-Division I team. |
| `away_team_id` | Int64 | ESPN team identifier of the away team (away_espn_team_id as Int64); null for a non-Division I team. |
| `offense_team_id` | Int64 | ESPN team identifier of the team in possession (poss_team); null for a non-Division I team. |
| `defense_team_id` | Int64 | ESPN team identifier of the team not in possession; null for a non-Division I team. |
| `is_home_offense` | Boolean | True when the home team has the ball (poss_team is home). |
| `off_player_1_id` | String | stats.ncaa.org player identifier of offensive player 1: the home_1 or away_1 slot of the team in possession. |
| `off_player_2_id` | String | stats.ncaa.org player identifier of offensive player 2: the home_2 or away_2 slot of the team in possession. |
| `off_player_3_id` | String | stats.ncaa.org player identifier of offensive player 3: the home_3 or away_3 slot of the team in possession. |
| `off_player_4_id` | String | stats.ncaa.org player identifier of offensive player 4: the home_4 or away_4 slot of the team in possession. |
| `off_player_5_id` | String | stats.ncaa.org player identifier of offensive player 5: the home_5 or away_5 slot of the team in possession. |
| `def_player_1_id` | String | stats.ncaa.org player identifier of defensive player 1: the home_1 or away_1 slot of the team not in possession. |
| `def_player_2_id` | String | stats.ncaa.org player identifier of defensive player 2: the home_2 or away_2 slot of the team not in possession. |
| `def_player_3_id` | String | stats.ncaa.org player identifier of defensive player 3: the home_3 or away_3 slot of the team not in possession. |
| `def_player_4_id` | String | stats.ncaa.org player identifier of defensive player 4: the home_4 or away_4 slot of the team not in possession. |
| `def_player_5_id` | String | stats.ncaa.org player identifier of defensive player 5: the home_5 or away_5 slot of the team not in possession. |
| `is_field_goal` | Boolean | True for a field-goal attempt: a made or missed event that is not a free throw, untyped shots included. |
| `is_made_shot` | Boolean | True for a made field goal. |
| `is_missed_shot` | Boolean | True for a missed field goal. |
| `is_free_throw` | Boolean | True for a free-throw attempt. |
| `is_rebound` | Boolean | True for an offensive, defensive or deadball rebound. |
| `is_turnover` | Boolean | True for a turnover. |
| `is_foul` | Boolean | True on the fouler's row (Commits Foul), not the fouled player's Draw Foul row, so a foul counts once. |
| `is_substitution` | Boolean | True for a player entering or leaving the game. |
| `is_jump_ball` | Boolean | True for a jump-ball row (won, lost, held, lodged or out of bounds). |
| `is_timeout` | Boolean | True for a timeout. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a column the function reads is missing. |

**Example**

```python
import polars as pl
from sportsdataverse.mbb import load_ncaa_mbb_pbp, ncaa_pbp_canonical
pbp = ncaa_pbp_canonical(load_ncaa_mbb_pbp(2025))
pbp.filter(pl.col("is_field_goal") == True).group_by("offense_team_id").len()
```

### ncaa_pbp_shot_locations {#ncaa_pbp_shot_locations}

`ncaa_pbp_shot_locations(pbp: 'pl.DataFrame', shots: 'pl.DataFrame', *, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Add the shot chart's location to each field goal of the stats.ncaa.org play-by-play release.

Each two- or three-point attempt (`shot_value` 2/3, `made` / `missed`) is paired with one shot of
the `ncaa_{mbb,wbb}_shots` release, in two passes:

1. **time**: the same contest, period, seconds left (the pbp's period `clock`), result and point value,
   the n-th such attempt with the n-th such shot. A pair whose two shooter ids disagree is dropped.
2. **sequence**, for what pass 1 left: the same contest, shooter, result and point value, in game order.
   It is the only pass for the seasons whose shots carry no timing (2019-2026 as released).

Of the field goals in contests the chart covers: 2027 (timed) pairs 99.9% for both leagues (99.8% by time);
2019-2026, by sequence alone, 91.8-95.5%. Where both passes could pair a 2027 field goal they pick the same
shot 99.8-99.9% of the time. Under a minute the chart keeps tenths of a second and the pbp clock whole
seconds, so the time key is the chart's floor. Free throws, non-shots and unpaired field goals get nulls.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `pbp` | `DataFrame` |  | `load_ncaa_mbb_pbp` / `load_ncaa_wbb_pbp` rows: whole contests, in the release's row order (game order). A contest missing some of its field goals shifts the n-th pairing onto the wrong attempts. |
| `shots` | `DataFrame` |  | `load_ncaa_mbb_shots` / `load_ncaa_wbb_shots` rows: every charted shot of the same contests, since a missing one shifts the n-th pairing too. Timed shots are put in game order by period and seconds left; untimed ones (2019-2026) have nothing to sort by and are taken in the order given, which in the release is game order. |
| `return_as_pandas` | `bool` | `False` | Return a pandas frame instead of polars. |

**Returns**

`pbp` in its own row order with `shot_x` / `shot_y` (feet, the chart's frame, from the basket), `shot_distance` (feet, the NBA release's name), `shot_zone` and `shot_match` (`time` or `sequence`) appended. A column of the same name is replaced, so the function can run twice.

| col_name | type | description |
|---|---|---|
| `game_date` | String | Game date as stats.ncaa.org prints it (MM/DD/YYYY). |
| `home` | String | Home team name as stats.ncaa.org prints it. |
| `away` | String | Away team name as stats.ncaa.org prints it. |
| `period` | Int64 | Period of the game: halves (1-2) in men's games, quarters (1-4) in women's since 2016; overtimes follow. |
| `clock` | String | Clock remaining in the period, MM:SS. |
| `game_time` | String | Game time elapsed at the event, MM:SS (past 40:00 in overtime). |
| `game_seconds` | Int64 | Game seconds elapsed at the event, counted across periods (5-minute overtimes). |
| `home_score` | Int64 | Home team score after the event. |
| `away_score` | Int64 | Away team score after the event. |
| `event_team` | String | Team name of the event's player or team (home or away). |
| `event_description` | String | Play text as stats.ncaa.org prints it; the newer pages carry tags such as fastbreak or 2ndchance. |
| `player_1` | String | Name of the primary player credited on the event (shooter, fouler, rebounder, etc.), as scraped from stats.ncaa.org. |
| `player_2` | String | Name of the secondary player on the event (e.g., the assister or the player subbed for), when present. |
| `event_type` | String | Event type parsed from the play text (Two Point Jumper, Draw Foul, Commits Foul, Enters Game, ...); empty on the few shots the parse leaves untyped. |
| `event_result` | String | Outcome of the event, e.g. made or missed for shot attempts. |
| `shot_value` | Int64 | Point value of a field goal (2 or 3); null for other events and for an untyped shot. |
| `event_length` | Int64 | Seconds elapsed between this event and the previous event in the game. |
| `poss_num` | Int64 | Sequential possession number within the game that the event belongs to. |
| `poss_team` | String | Name of the team in possession when the event occurred. |
| `poss_length` | Int64 | Duration of the enclosing possession in seconds. |
| `is_transition` | Boolean | Flag marking events that occurred in transition, within the opening seconds of the possession. |
| `home_1` | String | Name of the home team's on-floor player in lineup slot 1 for the event, from the substitution walk-forward. |
| `home_2` | String | Name of the home team's on-floor player in lineup slot 2 for the event, from the substitution walk-forward. |
| `home_3` | String | Name of the home team's on-floor player in lineup slot 3 for the event, from the substitution walk-forward. |
| `home_4` | String | Name of the home team's on-floor player in lineup slot 4 for the event, from the substitution walk-forward. |
| `home_5` | String | Name of the home team's on-floor player in lineup slot 5 for the event, from the substitution walk-forward. |
| `away_1` | String | Name of the away team's on-floor player in lineup slot 1 for the event, from the substitution walk-forward. |
| `away_2` | String | Name of the away team's on-floor player in lineup slot 2 for the event, from the substitution walk-forward. |
| `away_3` | String | Name of the away team's on-floor player in lineup slot 3 for the event, from the substitution walk-forward. |
| `away_4` | String | Name of the away team's on-floor player in lineup slot 4 for the event, from the substitution walk-forward. |
| `away_5` | String | Name of the away team's on-floor player in lineup slot 5 for the event, from the substitution walk-forward. |
| `status` | String | Parse status of the contest (bigballR's): CLEAN, SUB_MISTAKE when the substitutions do not pair up, NO_PLAYER when the page has no usable player names or substitutions (no lineups). |
| `is_garbage_time` | Boolean | Flag marking events in garbage time under the score-margin and clock rule of the pbp builder. |
| `sub_deviate` | Int64 | Per-game count of substitution-tracking deviations found while walking lineups forward; nonzero flags imperfect substitution data. |
| `contest_id` | String | stats.ncaa.org contest identifier. |
| `home_ncaa_team_id` | String | stats.ncaa.org team identifier for the home team. |
| `home_espn_team_id` | Int32 | ESPN team identifier of the home team, via the NCAA-to-ESPN crosswalk; null for a non-Division I team. |
| `away_ncaa_team_id` | String | stats.ncaa.org team identifier for the away team. |
| `away_espn_team_id` | Int32 | ESPN team identifier of the away team, via the NCAA-to-ESPN crosswalk; null for a non-Division I team. |
| `event_team_ncaa_team_id` | String | stats.ncaa.org team identifier of the team credited with the event. |
| `event_team_espn_team_id` | Int32 | ESPN team identifier of the team credited with the event, via the NCAA-to-ESPN crosswalk. |
| `poss_team_ncaa_team_id` | String | stats.ncaa.org team identifier of the team in possession. |
| `poss_team_espn_team_id` | Int32 | ESPN team identifier of the team in possession, via the NCAA-to-ESPN crosswalk. |
| `player_1_id` | String | stats.ncaa.org player identifier for player_1, resolved through the roster name matcher. |
| `player_1_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name for player_1. |
| `player_2_id` | String | stats.ncaa.org player identifier for player_2, resolved through the roster name matcher. |
| `player_2_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name for player_2. |
| `home_1_player_id` | String | stats.ncaa.org player identifier for the home slot-1 on-floor player. |
| `home_1_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the home slot-1 on-floor player. |
| `home_2_player_id` | String | stats.ncaa.org player identifier for the home slot-2 on-floor player. |
| `home_2_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the home slot-2 on-floor player. |
| `home_3_player_id` | String | stats.ncaa.org player identifier for the home slot-3 on-floor player. |
| `home_3_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the home slot-3 on-floor player. |
| `home_4_player_id` | String | stats.ncaa.org player identifier for the home slot-4 on-floor player. |
| `home_4_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the home slot-4 on-floor player. |
| `home_5_player_id` | String | stats.ncaa.org player identifier for the home slot-5 on-floor player. |
| `home_5_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the home slot-5 on-floor player. |
| `away_1_player_id` | String | stats.ncaa.org player identifier for the away slot-1 on-floor player. |
| `away_1_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the away slot-1 on-floor player. |
| `away_2_player_id` | String | stats.ncaa.org player identifier for the away slot-2 on-floor player. |
| `away_2_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the away slot-2 on-floor player. |
| `away_3_player_id` | String | stats.ncaa.org player identifier for the away slot-3 on-floor player. |
| `away_3_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the away slot-3 on-floor player. |
| `away_4_player_id` | String | stats.ncaa.org player identifier for the away slot-4 on-floor player. |
| `away_4_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the away slot-4 on-floor player. |
| `away_5_player_id` | String | stats.ncaa.org player identifier for the away slot-5 on-floor player. |
| `away_5_clean_name` | String | Normalized (diacritics- and punctuation-cleaned) name of the away slot-5 on-floor player. |
| `espn_game_id` | Int32 | ESPN game identifier of the contest, via the crosswalk; null when unmatched. |
| `is_fastbreak` | Boolean | Flag marking the shot as a fast-break attempt, from the stats.ncaa.org play text. |
| `is_from_turnover` | Boolean | Flag marking an attempt generated off an opponent turnover. |
| `is_paint` | Boolean | Flag marking the shot as attempted in the paint. |
| `is_second_chance` | Boolean | Flag marking a second-chance attempt following an offensive rebound. |
| `assist_player` | String | Name of the player credited with the assist on a made shot, when present. |
| `ft_number` | Int64 | Which free throw of the trip this attempt is (1 of 2, 2 of 2, etc.). |
| `ft_attempts` | Int64 | Total free throws in the trip this attempt belongs to. |
| `foul_class` | String | Parsed category of the foul event (e.g. personal, offensive). |
| `is_shooting_foul` | Boolean | Flag marking the foul as a shooting foul. |
| `is_looseball_foul` | Boolean | Flag marking the foul as a loose-ball foul. |
| `is_one_and_one` | Boolean | Flag marking a bonus one-and-one free-throw trip. |
| `is_flagrant` | Boolean | Flag marking the foul as flagrant. |
| `foul_tech_class` | String | Parsed technical-foul class for technical foul events, when present. |
| `ft_awarded` | Int64 | Number of free throws awarded by the foul. |
| `turnover_type` | String | Turnover kind from the play text, as the page spells it (badpass, lostball, travel, ...); null otherwise. |
| `is_team_turnover` | Boolean | Flag marking a turnover charged to the team rather than an individual player. |
| `timeout_type` | String | Timeout kind from the play text (short or full on the LiveStats pages); null otherwise. |
| `challenge_outcome` | String | Outcome of a coach's challenge or video-review event, when present. |
| `season` | Int64 | Season, the year in which it ends. |
| `points_in_paint` | Int64 | 1 when the play text marks the shot in the paint (the token is_paint reads), else 0; parsed from the LiveStats tokens in event_description (mbb_ncaa_qualifiers). Absent from the seasons the release built before 2026-11-30; null on an old-format (V1) row and on a 2027 contest built before then. |
| `from_turnover` | Int64 | 1 when the play text marks the shot off a turnover (the token is_from_turnover reads), else 0; parsed from the LiveStats tokens in event_description (mbb_ncaa_qualifiers). Absent from the seasons the release built before 2026-11-30; null on an old-format (V1) row and on a 2027 contest built before then. |
| `second_chance` | Int64 | 1 when the play text marks the shot a second chance (the token is_second_chance reads), else 0; parsed from the LiveStats tokens in event_description (mbb_ncaa_qualifiers). Absent from the seasons the release built before 2026-11-30; null on an old-format (V1) row and on a 2027 contest built before then. |
| `fast_break` | Int64 | 1 when the play text marks the shot a fast break (the token is_fastbreak reads), else 0; parsed from the LiveStats tokens in event_description (mbb_ncaa_qualifiers). Absent from the seasons the release built before 2026-11-30; null on an old-format (V1) row and on a 2027 contest built before then. |
| `in_penalty` | String | Always null: stats.ncaa.org prints no penalty or bonus token. Kept for the NBA qualifiers schema. |
| `foul_subtype` | String | Foul kind (personal, offensive, technical, admin, coach, bench); parsed from the LiveStats tokens in event_description (mbb_ncaa_qualifiers). Absent from the seasons the release built before 2026-11-30; null on an old-format (V1) row and on a 2027 contest built before then. |
| `foul_descriptor` | String | Foul detail (shooting, classa, flagrant1, oneandone, ...); parsed from the LiveStats tokens in event_description (mbb_ncaa_qualifiers). Absent from the seasons the release built before 2026-11-30; null on an old-format (V1) row and on a 2027 contest built before then. |
| `turnover_subtype` | String | Turnover kind, the same value as turnover_type where both are set (badpass, lostball, offensive, outofbounds, ...); parsed from the LiveStats tokens in event_description (mbb_ncaa_qualifiers). Absent from the seasons the release built before 2026-11-30; null on an old-format (V1) row and on a 2027 contest built before then. |
| `free_throws_awarded` | Int64 | Free throws the foul awards (the count ft_awarded reads); parsed from the LiveStats tokens in event_description (mbb_ncaa_qualifiers). Absent from the seasons the release built before 2026-11-30; null on an old-format (V1) row and on a 2027 contest built before then. |
| `shot_x` | Float64 | Shot location across the court, in feet from the basket, in the shot chart's frame (`shot_x` of the `ncaa_{mbb,wbb}_shots` release); null on a non-field-goal row and on a field goal not paired with a charted shot. |
| `shot_y` | Float64 | Shot location along the court, in feet from the basket, in the shot chart's frame (`shot_y` of the shots release); null where `shot_x` is. |
| `shot_distance` | Float64 | Shot distance in feet (the shots release's `dist_ft`, under the NBA release's name); null where `shot_x` is. |
| `shot_zone` | String | Shot zone from the shots release, a distance band: `rim`, `paint`, `mid`, `corner3` or `abovebreak3` (`paint` is a distance, not the painted lane); null where `shot_x` is. |
| `shot_match` | String | How the field goal was paired with its charted shot: `time` (contest, period, whole seconds left, result and point value, shooter ids not disagreeing) or `sequence` (contest, shooter, result and point value, in the order the shots are given: game order in the release, the only order untimed shots have); null when unpaired or not a field goal. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a column the function reads is missing from either frame. |

**Example**

```python
import polars as pl
from sportsdataverse.mbb import load_ncaa_mbb_pbp, load_ncaa_mbb_shots, ncaa_pbp_shot_locations
pbp = ncaa_pbp_shot_locations(load_ncaa_mbb_pbp(2027), load_ncaa_mbb_shots(2027))
pbp.filter(pl.col("shot_match").is_not_null()).select("event_description", "shot_distance")
```

### normalize_player_key {#normalize_player_key}

`normalize_player_key(expr: 'pl.Expr') -> 'pl.Expr'`

Normalize a player name-code so possessions and rosters agree.

Three normalizations, each fixing an observed divergence between the two
sources:

* **Trailing dots** -- `possessions` writes `ANTONIA.BATES.` where
  `team_rosters` writes `ANTONIA.BATES`. Interior dots are the
  `FIRST.LAST` separator and are load-bearing, so only trailing ones go.
* **Diacritics** -- `ANAELLE.DUTAT` on the floor vs `ANAËLLE.DUTAT` on
  the roster. NFKD-decompose and drop combining marks.
* **Case** -- belt and braces; both sources are upper today.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `expr` | `Expr` |  | A `Utf8` expression holding the raw name-code. |

**Returns**

The normalized key expression.

**Example**

```python
import polars as pl
from sportsdataverse.mbb import normalize_player_key

pl.DataFrame({"code": ["anaëlle.dutat."]}).select(normalize_player_key(pl.col("code")))
# ANAELLE.DUTAT
```

### observed_pairs {#observed_pairs}

`observed_pairs(possessions: 'pl.DataFrame') -> 'pl.DataFrame'`

Distinct `(team, player)` pairs across the ten on-floor slots.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `possessions` | `DataFrame` |  | Published `ncaa_{lg}_possessions` frame. |

**Returns**

Unique `team`/`player` frame, the input `expand_xwalk_aliases` expects.

| col_name | type | description |
|---|---|---|
| `team` | String | Team-side label or team identifier. |
| `player` | String | Player name. |

**Example**

```python
::

from sportsdataverse.mbb.mbb_ncaa_rapm_input import observed_pairs

pairs = observed_pairs(possessions)
```

### phase1_shot_event_enrichment {#phase1_shot_event_enrichment}

`phase1_shot_event_enrichment(sorted_very_raw_events: 'list[tuple[int, ShotEvent]]', second_half_override: 'Optional[set[int]]' = None) -> 'list[ShotEvent]'`

The court-geometry enrichment pass: ascending time, coordinate

transform + geo synthesis, and the self-correcting side-flip re-run
(`ShotEventParser.phase1_shot_event_enrichment`).

For each shot: compute the ascending game time, decide (from
`is_team_shooting_left_to_start` + which half the period falls in)
whether the shot's side needs flipping, run `transform_shot_location`
to get both the believed-correct and alternative (mirrored) locations,
keep whichever is closer to the basket (a >1.2x distance advantage for
the "alternative" wins, or ANY shot taken with <0.1 min left on the
clock always keeps the original -- a half-court heave near the buzzer
is plausible, so the tie-break favors trusting the raw geometry there),
then synthesize a lat/lon.

After all shots are processed, if any period had >=6 shots AND more than
75% of them came back implausibly long-distance (>50ft), the whole pass
re-runs ONCE with those periods' orientation flipped (the self-correcting
part) -- `second_half_override` is `None` on the initial call and a
non-`None` set on the one allowed retry, preventing infinite recursion.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `sorted_very_raw_events` | `list[tuple[int, ShotEvent]]` |  | The chronologically-sorted (period, shot) pairs from `parse_shot_html`, pre-geometry-transform. |
| `second_half_override` | `Optional[set[int]]` | `None` | The set of periods whose `second_half_switch` orientation should be inverted (the self-correction re-run's input); `None` on the first call. |

**Returns**

The fully court-geometry-enriched shots, in the same order as `sorted_very_raw_events`.

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_shot_parser import phase1_shot_event_enrichment
shots = phase1_shot_event_enrichment([(1, very_raw_shot)])
```

### playwright_transport {#playwright_transport}

`playwright_transport(*, headless_new: 'bool' = True, challenge_wait_ms: 'int' = 8000, nav_timeout_ms: 'int' = 45000, user_agent: 'Optional[str]' = None, solve_attempts: 'int' = 3, relaunch_backoff: 'float' = 2.0) -> "'_PlaywrightTransport'"`

Build the **suggested** stats.ncaa.org game-detail scraping transport.

Drives a real Chromium via Playwright in Chrome's new-headless mode
(`--headless=new`) to clear the Akamai `bm-verify` challenge that
`curl_cffi` cannot, then serves raw server HTML for the 5a-5e parsers.
Playwright is a **lazy optional import** (not a hard dependency); a clear
`ImportError` fires on first use if it is missing.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `headless_new` | `bool` | `True` | Use `--headless=new` (real-GPU render, no window) -- the default and the proven-working mode. `False` runs old headless (`headless_shell`), which Akamai flags -- avoid. |
| `challenge_wait_ms` | `int` | `8000` | Milliseconds to let the bm-verify sensor run after the first navigation. |
| `nav_timeout_ms` | `int` | `45000` | Per-navigation timeout. |
| `user_agent` | `Optional[str]` | `None` | Override the Chrome UA string. |
| `solve_attempts` | `int` | `3` |  |
| `relaunch_backoff` | `float` | `2.0` |  |

**Returns**

A stateful, callable `FetchTransport` reusing one browser for the session. Close it when done (it is a context manager, has `close()`, and registers an `atexit` safety net).

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_fetch import NcaaFetcher
with NcaaFetcher.with_browser() as fetcher:
    pbp = fetcher.fetch_game_pbp("1613299")               # raw PBP HTML
    box = fetcher.fetch_game_individual_stats("1613299")  # raw box HTML
# -> feed to get_box_lineup / create_lineup_data (mbb_ncaa_*_parser)
```

### possession_deciles {#possession_deciles}

`possession_deciles(players: 'pl.DataFrame', *, n_bins: 'int' = 10) -> 'pl.DataFrame'`

Equal-count possession bins: median of every SE column, mean of every coverage flag.

One table serves both SE validations: on `solve_rapm_league`
output the median posterior SE must fall with playing time (Spearman
strongly negative; the top deciles flatten at a collinearity floor --
heavy-minute starters share the floor with the same four teammates); on
`split_half_se_check` output the sampling coverage should sit
near 0.95 in every bin. Uses `poss` when present, else
`off_poss + def_poss`. Bins are rank-based (always `n_bins`
equal-count bins), so heavy ties at low possessions cannot collapse a
decile.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `players` | `DataFrame` |  | Output of `solve_rapm_league` or the `per_player` frame of `split_half_se_check`. |
| `n_bins` | `int` | `10` | Number of equal-count bins (10 = deciles). |

**Returns**

One row per bin, sorted: `decile` (0 = fewest possessions), `n`, `poss_min`, `poss_max`, `median_<se col>` ... and `coverage_<c>[_sampling]` ... (only for the columns present).

| col_name | type | description |
|---|---|---|
| `decile` | Int64 | Possession-exposure bin, 0 = the players with the fewest possessions. |
| `n` | Int64 | Number of players in the bin. |
| `poss_min` | Int64 | Fewest possessions of any player in the bin. |
| `poss_max` | Int64 | Most possessions of any player in the bin. |
| `median_orapm_se` | Float64 | Median orapm_se of the players in the bin. |
| `median_drapm_se` | Float64 | Median drapm_se of the players in the bin. |
| `median_rapm_net_se` | Float64 | Median rapm_net_se of the players in the bin. |
| `median_orapm_se_sampling` | Float64 | Median orapm_se_sampling of the players in the bin. |
| `median_drapm_se_sampling` | Float64 | Median drapm_se_sampling of the players in the bin. |
| `median_rapm_net_se_sampling` | Float64 | Median rapm_net_se_sampling of the players in the bin. |
| `coverage_orapm` | Float64 | Share of the bin's players whose split-half orapm difference falls within 2 posterior SEs (\|z\| <= 2); present only on split_half_se_check per_player input, should sit near 0.95. |
| `coverage_orapm_sampling` | Float64 | Share of the bin's players whose split-half orapm difference falls within 2 sampling SEs (\|z\| <= 2); present only on split_half_se_check per_player input, should sit near 0.95. |
| `coverage_drapm` | Float64 | Share of the bin's players whose split-half drapm difference falls within 2 posterior SEs (\|z\| <= 2); present only on split_half_se_check per_player input, should sit near 0.95. |
| `coverage_drapm_sampling` | Float64 | Share of the bin's players whose split-half drapm difference falls within 2 sampling SEs (\|z\| <= 2); present only on split_half_se_check per_player input, should sit near 0.95. |
| `coverage_rapm_net` | Float64 | Share of the bin's players whose split-half rapm_net difference falls within 2 posterior SEs (\|z\| <= 2); present only on split_half_se_check per_player input, should sit near 0.95. |
| `coverage_rapm_net_sampling` | Float64 | Share of the bin's players whose split-half rapm_net difference falls within 2 sampling SEs (\|z\| <= 2); present only on split_half_se_check per_player input, should sit near 0.95. |

**Example**

```python
d = possession_deciles(players)
assert d["median_rapm_net_se"][0] > d["median_rapm_net_se"][-1]
```

### remove_diacritics {#remove_diacritics}

`remove_diacritics(fragment: 'str') -> 'str'`

Strip diacritical marks, e.g. `"Juhász"` -> `"Juhasz"`

(NFD normalization then removal of the
combining-diacritical-marks block).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `fragment` | `str` |  | Any string (a full player name or a name fragment). |

**Returns**

The string with combining marks removed.

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_stints import remove_diacritics
print(remove_diacritics("Dorka Juhász"))  # "Dorka Juhasz"
```

### remove_html_encoding {#remove_html_encoding}

`remove_html_encoding(html_str: 'str') -> 'str'`

Undo a handful of literal HTML entity escapes (``ExtractorUtils

.remove_html_encoding`). **Scope
addition** -- the first consumer is
`mbb_ncaa_shot_parser.parse_shot_html` (the `player` name / shooting
team name extracted from an SVG shot's `<title>` text).

In practice bs4/lxml already decode standard HTML entities (`&#39;`,
`&quot;`, `&amp;``) while parsing text nodes, so this is usually a
no-op by the time it runs on already-parsed text -- ported anyway for
exact behavioral parity with any double-escaped input the upstream
Scala guards against (JSoup has the same auto-decoding behavior, so the
Scala original is equally a defensive no-op in the common case).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `html_str` | `str` |  | Any string, typically already-parsed element text. |

**Returns**

`html_str` with `&#39;`/`&quot;`/`&amp;` replaced by their literal characters, only if `"&"` appears at all (short-circuit matching the Scala's `if (html_str.indexOf("&") >= 0)` guard).

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_stints import remove_html_encoding
remove_html_encoding("De&#39;Shayne")  # "De'Shayne"
remove_html_encoding("Plain Name")  # "Plain Name" (unchanged)
```

### reorder_and_reverse {#reorder_and_reverse}

`reorder_and_reverse(reversed_partial_events: 'Iterable[PlayByPlayEvent]') -> 'list[PlayByPlayEvent]'`

Orders same-minute play-by-play events so subs never enclose the plays

they logically precede/follow.

Groups consecutive events sharing the same `min` into a block (the
input arrives in descending/reverse-chronological order, so blocks are
discovered and internally accumulated in reverse too), then -- for any
block containing a sub -- reorders it via `inner_sort`: events
referencing a subbed-OUT player (or scoring no higher than the sub) land
in a pre-sub group, the subs themselves come next (in ascending-score
order), and events referencing a subbed-IN player (or scoring higher
than the sub) land in a trailing post-sub group. Free-throw attempts
sharing the sub's inferred "direction" (team vs. opponent, inferred from
the nearest preceding shot/FT/foul) are pulled into the pre-sub group
unless the shooter is one of the players being subbed in. Blocks with no
sub are returned unchanged apart from the initial score-based sort.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `reversed_partial_events` | `Iterable[PlayByPlayEvent]` |  | Events for one lineup event, in reverse-chronological (descending-time) order -- the natural order encountered walking play-by-play text bottom-up. |

**Returns**

The same events, forward-chronological (ascending time), with each same-minute block internally reordered so no sub encloses a play it logically shouldn't.

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_models import Score
from sportsdataverse.mbb.mbb_ncaa_stints import (
    OtherTeamEvent,
    SubInEvent,
    reorder_and_reverse,
)
events = [
    SubInEvent(0.4, Score(0, 0), "player1"),
    OtherTeamEvent(0.4, Score(0, 0), "rebound"),
]
reorder_and_reverse(events)
# [OtherTeamEvent(...), SubInEvent(...)]
```

### reset_config {#reset_config}

`reset_config() -> 'NcaaFetchConfig'`

Reset the active config to its env-var-derived defaults.

**Returns**

The live singleton, now holding the env-var-derived defaults again.

**Example**

```python
from sportsdataverse.mbb.mbb_ncaa_fetch import update_config, reset_config
update_config(timeout=5)
reset_config()
```

---
title: "NBA — additional Python functions — Analytics: nba_tracking–team_play"
sidebar_label: "Analytics: nba_tracking–team_play"
sidebar_position: 29
description: "NBA — additional Python functions — Analytics: nba_tracking–team_play — function reference in sdv-py, the SportsDataverse Python package."
---
# NBA — additional Python functions — Analytics: nba_tracking–team_play

### nba_tracking_rim_protect_value {#nba_tracking_rim_protect_value}

`nba_tracking_rim_protect_value(seasons: "'int | str | list'", *, league_id: 'str' = '00', per_mode: 'str' = 'Totals', by_position: 'bool' = True, positions: 'Optional[pl.DataFrame]' = None, source: 'str' = 'leaguedash', max_players: 'int' = 0, return_as_pandas: 'bool' = False, _get_fn: 'Optional[Callable[..., dict]]' = None, _defend_get_fn: 'Optional[Callable[..., dict]]' = None) -> "'Union[pl.DataFrame, pd.DataFrame]'"`

Rim-protection / shot-defend points-saved over expected, per player-season.

Fetches the `Defense` `leaguedashptstats` measure -- which on the live
`stats.nba.com` payload exposes only rim-band defended shooting
(`def_rim_fgm`/`def_rim_fga`/`def_rim_fg_pct`, no separate overall
figure -- see the fixtures README) -- and computes
`rim_protect_pts_saved = (normal_fg_pct - d_fg_pct) * d_fga * 2` where
`normal_fg_pct` is the bucket-mean defended rate (there is no
shooters'-own-average column on this endpoint, so the bucket mean is the
baseline; this is the same attempts-weighted construction as every other
model, just sign-flipped so a defender who holds shooters BELOW the
bucket mean gets a positive points-saved value).

`source="shotdefend"` swaps in the `Less-Than-6-Ft` band from
`nba_stats_playerdashptshotdefend` for the top-`max_players` defenders
by attempt volume (capped, optional -- never a hard dependency);
`max_players=0` (default) uses the leaguedash figures for everyone.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| str \| list` |  | A single season or list of seasons. |
| `league_id` | `str` | `'00'` | `"00"` NBA (default), `"10"` WNBA, `"20"` G-League. |
| `per_mode` | `str` | `'Totals'` | `per_mode_simple` passed to the fetch (default `"Totals"`). |
| `by_position` | `bool` | `True` | Compute the baseline within role buckets (default); `False` forces one league-wide bucket. |
| `positions` | `Optional[DataFrame]` | `None` | Optional pre-fetched positions frame. |
| `source` | `str` | `'leaguedash'` | `"leaguedash"` (default) or `"shotdefend"`. |
| `max_players` | `int` | `0` | Cap on per-player `shotdefend` enrichment fetches; ignored unless `source="shotdefend"`. |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of polars. |
| `_get_fn` | `Optional[Callable[..., dict]]` | `None` | Injectable replacement for `nba_stats_leaguedashptstats`. |
| `_defend_get_fn` | `Optional[Callable[..., dict]]` | `None` | Injectable replacement for `nba_stats_playerdashptshotdefend`. |

**Returns**

One row per player-season: `season:Int64, player_id:Utf8, player_name:Utf8, team_id:Utf8, position_bucket:Utf8, gp:Int64, min:Float64, d_fga:Float64, d_fgm:Float64, d_fg_pct:Float64, normal_fg_pct:Float64, rim_protect_pts_saved:Float64, rim_protect_pts_saved_per_36:Float64, source:Utf8, league_id:Utf8`. Empty/malformed input returns a zero-row frame with this schema.

No returns table is published for this function: no capture: it reads stats.nba.com, which answers HTTP 403 to the datacenter IP the docs are built on; the function works from a residential IP.

**Example**

```python
from sportsdataverse.nba import nba_tracking_rim_protect_value
df = nba_tracking_rim_protect_value(2024)
print(df.sort("rim_protect_pts_saved", descending=True).head())
```

### nba_tracking_shot_diet_value {#nba_tracking_shot_diet_value}

`nba_tracking_shot_diet_value(seasons: "'int | str | list'", *, league_id: 'str' = '00', per_mode: 'str' = 'Totals', by_position: 'bool' = True, positions: 'Optional[pl.DataFrame]' = None, return_as_pandas: 'bool' = False, _get_fn: 'Optional[Callable[..., dict]]' = None) -> "'Union[pl.DataFrame, pd.DataFrame]'"`

Catch-&-shoot vs pull-up points-over-expected, per player-season.

Fetches `CatchShoot` and `PullUpShot` (two calls), scores each with the
shared engine, joins on `season`, `player_id` and `team_id` (dtypes
asserted equal both sides first; `player_name` and `position_bucket` are
taken from either side, catch-&-shoot first, since stats.nba can spell a
name differently across the two endpoints), and computes
`shot_diet_delta = (cs_pts_oe / cs_fga) - (pu_pts_oe / pu_fga)`
(null-safe on zero attempts) -- positive means the player's efficiency edge
comes from catch-&-shoot, negative from off-the-dribble.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| str \| list` |  | A single season or list of seasons. |
| `league_id` | `str` | `'00'` | `"00"` NBA (default), `"10"` WNBA, `"20"` G-League. |
| `per_mode` | `str` | `'Totals'` | `per_mode_simple` passed to each fetch (default `"Totals"`). |
| `by_position` | `bool` | `True` | Compute each measure's baseline within role buckets (default); `False` forces one league-wide bucket. |
| `positions` | `Optional[DataFrame]` | `None` | Optional pre-fetched positions frame. |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of polars. |
| `_get_fn` | `Optional[Callable[..., dict]]` | `None` | Injectable replacement for `nba_stats_leaguedashptstats`, dispatched by the `pt_measure_type` kwarg for each of the two calls. |

**Returns**

One row per player-season: `season:Int64, player_id:Utf8, player_name:Utf8, team_id:Utf8, position_bucket:Utf8, cs_fga:Float64, cs_pts:Float64, cs_pts_oe:Float64, pu_fga:Float64, pu_pts:Float64, pu_pts_oe:Float64, shot_diet_delta:Float64, league_id:Utf8`. Empty/malformed input returns a zero-row frame with this schema.

No returns table is published for this function: no capture: it reads stats.nba.com, which answers HTTP 403 to the datacenter IP the docs are built on; the function works from a residential IP.

**Example**

```python
from sportsdataverse.nba import nba_tracking_shot_diet_value
df = nba_tracking_shot_diet_value(2024)
print(df.sort("cs_pts_oe", descending=True).head())
```

### nba_tracking_touch_value {#nba_tracking_touch_value}

`nba_tracking_touch_value(seasons: "'int | str | list'", *, league_id: 'str' = '00', per_mode: 'str' = 'Totals', by_position: 'bool' = True, positions: 'Optional[pl.DataFrame]' = None, return_as_pandas: 'bool' = False, _get_fn: 'Optional[Callable[..., dict]]' = None) -> "'Union[pl.DataFrame, pd.DataFrame]'"`

Touch / possession-time value over expected, per player-season.

Fetches the `Possessions` `leaguedashptstats` measure and computes
`pts_per_touch_oe = pts - touches * bucket_pts_per_touch`.
`time_of_poss_eff` is the z-score of `pts / time_of_poss` within the
player's role bucket -- scoring economy per second of possession,
independent of touch volume.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `seasons` | `int \| str \| list` |  | A single season or list of seasons. |
| `league_id` | `str` | `'00'` | `"00"` NBA (default), `"10"` WNBA, `"20"` G-League. |
| `per_mode` | `str` | `'Totals'` | `per_mode_simple` passed to the fetch (default `"Totals"`). |
| `by_position` | `bool` | `True` | Compute the baseline within role buckets (default); `False` forces one league-wide bucket. |
| `positions` | `Optional[DataFrame]` | `None` | Optional pre-fetched positions frame. |
| `return_as_pandas` | `bool` | `False` | Return a `pandas.DataFrame` instead of polars. |
| `_get_fn` | `Optional[Callable[..., dict]]` | `None` | Injectable replacement for `nba_stats_leaguedashptstats`. |

**Returns**

One row per player-season: `season:Int64, player_id:Utf8, player_name:Utf8, team_id:Utf8, position_bucket:Utf8, gp:Int64, min:Float64, touches:Float64, pts:Float64, touch_baseline_rate:Float64, touch_expected:Float64, pts_per_touch_oe:Float64, time_of_poss:Float64, time_of_poss_eff:Float64, league_id:Utf8`. Empty/malformed input returns a zero-row frame with this schema.

No returns table is published for this function: no capture: it reads stats.nba.com, which answers HTTP 403 to the datacenter IP the docs are built on; the function works from a residential IP.

**Example**

```python
from sportsdataverse.nba import nba_tracking_touch_value
df = nba_tracking_touch_value(2024)
print(df.sort("pts_per_touch_oe", descending=True).head())
```

### nbadraft_mock_draft {#nbadraft_mock_draft}

`nbadraft_mock_draft(year: 'Optional[int]' = None, *, proxy: 'Any' = None, return_as_pandas: 'bool' = False) -> 'Union[pl.DataFrame, pd.DataFrame]'`

The current consensus mock draft from NBADraft.net.

One row per pick across both rounds. The page renders round 1 and round 2 as
the first two pick tables and then **repeats round 1 in a third table**, so
only the first two are taken -- concatenating all three double-counts round 1.
The `<noscript>` fallback is another false-positive JS challenge; the pick
tables are static. A traded pick's team cell carries `*`, which is stripped.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `year` | `Optional[int]` | `None` | Draft year (e.g. `2025`). `None` (default) reads the site's current mock; a year uses the `/nba-mock-drafts/{year}/` path where NBADraft.net has one. |
| `proxy` | `Any` | `None` | Proxy configuration forwarded to `~sportsdataverse.dl_utils.download` (`requests` `proxies=` shape). |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per pick with `round` (1 or 2), `pick`, `team`, `player`, `height`, `weight`, `position`, `school` and `class`. An unreachable or table-less page yields a zero-row frame with that schema.

| col_name | type | description |
|---|---|---|
| `round` | Int64 | Draft round of the pick, 1 or 2 (NBADraft.net's first two pick tables). |
| `pick` | Int64 | Pick number within the round. |
| `team` | String | Team-side label or team identifier. |
| `player` | String | Player name. |
| `height` | String | Player height (string e.g. '6-2' or inches). |
| `weight` | Int64 | Player weight in pounds. |
| `position` | String | Listed roster position (G, F, C, etc.). |
| `school` | String | Player school / pre-draft team. |
| `class` | String | College class / draft eligibility note. |

**Raises**

| Exception | Description |
|---|---|
| `UserWarning` | Emitted (not raised) when the page cannot be fetched or carries no pick table; the call still returns an empty frame. |

**Example**

```python
import polars as pl
from sportsdataverse.nba import nbadraft_mock_draft

mock = nbadraft_mock_draft()
print(mock.shape)

# A specific draft year, as pandas

mock_pd = nbadraft_mock_draft(year=2025, return_as_pandas=True)

# Pipeline next step (lottery only)

mock.filter((pl.col("round") == 1) & (pl.col("pick") <= 14))
```

### player_play_context {#player_play_context}

`player_play_context(possessions: 'pl.DataFrame', *, league_non_transition_ppp: 'Optional[float]' = None, apply_ctg_filters: 'bool' = True, return_as_pandas: 'bool' = False) -> 'Union[pl.DataFrame, pd.DataFrame]'`

Per-player offensive On/Off Play-Context table (CTG's On/Off page, offense half).

For each player: their team's offensive play-context **with them on the floor**
(`on_*`), **without them** (`off_*`), and the on-minus-off difference
(`diff_*`) — which is the number CTG actually displays.

The OFF side is derived by **subtraction** (team total minus on-court), not by a
second scan. That is deliberate: it makes the partition exact by construction —
`on_poss + off_poss == team_poss` and the same for points — so a leak (a
double-counted possession, a dropped lineup slot) is impossible to hide. The
test suite asserts that identity directly.

Like CTG's on/off, this is a **raw** split: no luck adjustment, no opponent
adjustment, no minutes threshold. It is a descriptive difference, not a causal
estimate — for that, use the RAPM surface
(`~sportsdataverse.nba.nba_rapm.nba_rapm`).

Requires `off_player_1..5` from
`~sportsdataverse.nba.nba_possessions.attach_possession_lineups`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `possessions` | `DataFrame` |  | Frame from `add_play_context` **with lineups attached**. |
| `league_non_transition_ppp` | `Optional[float]` | `None` | Pts+/Poss baseline; see `team_play_context`. One baseline is shared across the on and off sides so the diffs are comparable. |
| `apply_ctg_filters` | `bool` | `True` | Drop garbage-time / heave / non-counting possessions first. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per (player, team) with `PLAYER_PLAY_CONTEXT_SCHEMA`. Empty input returns a zero-row frame with that schema.

| col_name | type | description |
|---|---|---|
| `player_id` | Int64 | Unique player identifier. |
| `offense_team_id` | Int64 | Unique identifier for offense team. |
| `on_poss` | Int64 | Offensive possessions the player's team played with the player on the floor, after the default garbage-time, heave and non-counting filters when they are applied. |
| `off_poss` | Int64 | Offensive possessions the player's team played without the player on the floor, derived as team possessions minus on-court possessions; 0 for a player who never sat. |
| `on_points` | Int64 | Points the player's team scored on offensive possessions with the player on the floor. |
| `off_points` | Int64 | Points the player's team scored on offensive possessions without the player on the floor, derived as team points minus on-court points. |
| `on_pts_per_100` | Float64 | Team points per 100 offensive possessions with the player on the floor; null when there are no such possessions. |
| `off_pts_per_100` | Float64 | Team points per 100 offensive possessions without the player on the floor; null when the player never sat. |
| `diff_pts_per_100` | Float64 | On-minus-off difference in team points per 100 offensive possessions (on_pts_per_100 minus off_pts_per_100), a raw split with no luck or opponent adjustment. |
| `on_transition_freq` | Float64 | Share of the team's offensive possessions with the player on the floor that were transition possessions, as a fraction from 0 to 1. |
| `off_transition_freq` | Float64 | Share of the team's offensive possessions without the player on the floor that were transition possessions, as a fraction from 0 to 1; null when the player never sat. |
| `diff_transition_freq` | Float64 | On-minus-off difference in the team's transition frequency (on_transition_freq minus off_transition_freq), as a fraction; positive means the team ran more with the player on the floor. |
| `on_transition_pts_per_100` | Float64 | Team points per 100 transition possessions with the player on the floor; null when there were no such transition possessions. |
| `off_transition_pts_per_100` | Float64 | Team points per 100 transition possessions without the player on the floor; null when there were no such transition possessions. |
| `diff_transition_pts_per_100` | Float64 | On-minus-off difference in team points per 100 transition possessions (on_transition_pts_per_100 minus off_transition_pts_per_100). |
| `on_halfcourt_pts_per_100` | Float64 | Team points per 100 non-transition (halfcourt) possessions with the player on the floor; null when there were no such possessions. |
| `off_halfcourt_pts_per_100` | Float64 | Team points per 100 non-transition (halfcourt) possessions without the player on the floor; null when there were no such possessions. |
| `diff_halfcourt_pts_per_100` | Float64 | On-minus-off difference in team points per 100 non-transition (halfcourt) possessions (on_halfcourt_pts_per_100 minus off_halfcourt_pts_per_100). |
| `on_transition_pts_added_per_100` | Float64 | Transition points added per 100 possessions with the player on the floor: (transition points per 100 minus the league non-transition points per 100 baseline) times transition frequency. |
| `off_transition_pts_added_per_100` | Float64 | Transition points added per 100 possessions without the player on the floor: (transition points per 100 minus the shared league non-transition points per 100 baseline) times transition frequency. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | When the `off_player_*` columns are missing. |

**Example**

```python
poss = attach_possession_lineups(add_play_context(enh), oncourt, enh, home_team_id=home)
onoff = player_play_context(poss)
print(onoff.sort("diff_pts_per_100", descending=True).head())

# Who makes their team run?

print(onoff.sort("diff_transition_freq", descending=True).head())
```

### player_rates {#player_rates}

`player_rates(box_logs: 'pl.DataFrame', *, prior_logs: 'pl.DataFrame | None' = None, league_id: 'str | None' = None, recent_games: 'int | None' = None) -> 'pl.DataFrame'`

Per-player per-minute rate stats from box logs, shrunk toward a tier prior in the NBA.

Rows with null, zero or negative minutes (DNPs) are dropped before anything
is counted, so `games` counts only games the player logged minutes in.
The raw rate is total stat / total minutes across those games; `minutes_pg` is the
mean minutes. A traded player gets one row: the rates pool every team's
games, and `team_id` is the team on the player's last kept input row
(sort `box_logs` by date to make that the latest team).

With a `league_id` that has fitted `rate_prior_minutes` (the NBA, `"00"`), each
rate is `(stat_sum + k * tier_rate) / (min_sum + k)`: `k` pseudo-minutes of the
pooled rate of the player's minutes-and-role tier (`minutes_pg` in [0,12), [12,20),
[20,28), 28+, split by starter share >= .5). The tier rate pools `box_logs` and
`prior_logs`, each player tiered by his own profile in each frame; pass the previous
regular season as `prior_logs` so a player's first games have a prior.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `box_logs` | `DataFrame` |  | Per-player-per-game frame with `player_id, team_id, minutes` and the stats `pts, reb, ast, fg3m`; `stl, blk, tov, fgm, ftm` are optional (a stat missing from the frame, or null on every played row, gets a null rate). Shrinkage also needs `starter`. |
| `prior_logs` | `DataFrame \| None` | `None` | Earlier games (same columns), pooled into the tier rates only; they never enter a player's own totals. |
| `league_id` | `str \| None` | `None` | `None` (default) for raw rates; `"00"` / `"10"` / `"20"` for that league's fitted shrinkage. Only the NBA has one, so WNBA and G-League stay raw. |
| `recent_games` | `int \| None` | `None` | When set, each player's own totals (`games`, `minutes_pg` and the rates) cover only his last `recent_games` played rows by `game_date`, while his tier and the tier rates still come from all of `box_logs` (needs `game_date`). |

**Returns**

One row per player: `player_id, team_id, games, minutes_pg`, then `pts_per_min, reb_per_min, ast_per_min, fg3m_per_min, stl_per_min, blk_per_min, tov_per_min, fgm_per_min, ftm_per_min`; `games` is Int64. `player_id` and `team_id` keep the input's dtype (String from the `nba_player_props` loader; integer ids come back as integers); empty input returns the documented schema, with String ids, and zero rows.

| col_name | type | description |
|---|---|---|
| `player_id` | String | Unique player identifier. |
| `team_id` | String | Unique team identifier. |
| `games` | Int64 | Games played. |
| `minutes_pg` | Float64 | Mean minutes per game over the player's games with positive minutes (DNPs excluded), or over only his most recent games when a recent-game window is set. |
| `pts_per_min` | Float64 | Points per minute played: total points divided by total minutes, or shrunk toward the pooled rate of the player's minutes-and-role tier when league shrinkage is applied. |
| `reb_per_min` | Float64 | Total rebounds per minute played: summed rebounds divided by summed minutes, or shrunk toward the player's minutes-and-role tier rate when league shrinkage is applied. |
| `ast_per_min` | Float64 | Assists per minute played: summed assists divided by summed minutes, or shrunk toward the player's minutes-and-role tier rate when league shrinkage is applied. |
| `fg3m_per_min` | Float64 | Three-point field goals made per minute played, or shrunk toward the player's minutes-and-role tier rate when league shrinkage is applied. |
| `stl_per_min` | Float64 | Steals per minute played, or shrunk toward the player's minutes-and-role tier rate when league shrinkage is applied. Null when the input logs carry no steals. |
| `blk_per_min` | Float64 | Blocked shots per minute played, or shrunk toward the player's minutes-and-role tier rate when league shrinkage is applied. Null when the input logs carry no blocks. |
| `tov_per_min` | Float64 | Turnovers per minute played, or shrunk toward the player's minutes-and-role tier rate when league shrinkage is applied. Null when the input logs carry no turnovers. |
| `fgm_per_min` | Float64 | Field goals made per minute played, or shrunk toward the player's minutes-and-role tier rate when league shrinkage is applied. Null when the input logs carry no field goals made. |
| `ftm_per_min` | Float64 | Free throws made per minute played, or shrunk toward the player's minutes-and-role tier rate when league shrinkage is applied. Null when the input logs carry no free throws made. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | Shrinkage is on and `box_logs` or `prior_logs` has no `starter` value on any played row (the tiers split on it); or `recent_games` is set and `box_logs` has no `game_date`. |

**Example**

```python
from sportsdataverse.nba.nba_player_props import player_rates
rates = player_rates(box_logs)

# Shrunk toward the tier prior, with last season pooled in

rates = player_rates(box_logs, prior_logs=last_season_logs, league_id="00")
```

### players_on_court_from_pbp {#players_on_court_from_pbp}

`players_on_court_from_pbp(enhanced_pbp: 'pl.DataFrame', raw_box: 'dict', *, home_team_id: 'int', away_team_id: 'int') -> 'pl.DataFrame'`

Reconstruct the 5-on-5 on-court lineup from pbp subs + boxscore starters.

Pure function (no network). A gamerotation-free alternative to
`players_on_court_from_rotation` returning the identical
`LINEUPS_SCHEMA` frame (one row per action, slots sorted ascending or
`None`). See the module design for the algorithm.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `enhanced_pbp` | `DataFrame` |  | Output of `enhanced_pbp_from_payload`. Must carry `game_id`, `action_number`, `order_index`, `period`, `team_id`, `person_id`, `description`, `is_substitution`. |
| `raw_box` | `dict` |  | Raw `boxscoretraditionalv3` dict (starters + name map). |
| `home_team_id` | `int` |  | Home team id (from `boxscore_home_away`). |
| `away_team_id` | `int` |  | Away team id (from `boxscore_home_away`). |

**Returns**

`polars.DataFrame` conforming to `LINEUPS_SCHEMA`. Empty input returns a zero-row frame (never raises).

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `action_number` | Int64 | Sequential action number within a game (V3 PBP). |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `home_player_1` | Int64 | NBA Stats player id of the home team's first on-court player, with the ids sorted ascending; null when none is known. |
| `home_player_2` | Int64 | NBA Stats player id of the home team's second on-court player, with the ids sorted ascending; null when fewer than two are known. |
| `home_player_3` | Int64 | NBA Stats player id of the home team's third on-court player, with the ids sorted ascending; null when fewer than three are known. |
| `home_player_4` | Int64 | NBA Stats player id of the home team's fourth on-court player, with the ids sorted ascending; null when fewer than four are known. |
| `home_player_5` | Int64 | NBA Stats player id of the home team's fifth on-court player, with the ids sorted ascending; null when fewer than five are known. |
| `away_player_1` | Int64 | NBA Stats player id of the away team's first on-court player, with the ids sorted ascending; null when none is known. |
| `away_player_2` | Int64 | NBA Stats player id of the away team's second on-court player, with the ids sorted ascending; null when fewer than two are known. |
| `away_player_3` | Int64 | NBA Stats player id of the away team's third on-court player, with the ids sorted ascending; null when fewer than three are known. |
| `away_player_4` | Int64 | NBA Stats player id of the away team's fourth on-court player, with the ids sorted ascending; null when fewer than four are known. |
| `away_player_5` | Int64 | NBA Stats player id of the away team's fifth on-court player, with the ids sorted ascending; null when fewer than five are known. |

**Example**

```python
import json, pathlib
from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload
from sportsdataverse.nba.nba_lineups import (
    boxscore_home_away, players_on_court_from_pbp,
)
box = json.loads(pathlib.Path("boxscoretraditionalv3.json").read_text())
pbp = json.loads(pathlib.Path("playbyplayv3.json").read_text())
enh = enhanced_pbp_from_payload(pbp)
home, away = boxscore_home_away(box)
oc = players_on_court_from_pbp(enh, box, home_team_id=home, away_team_id=away)
print(oc.shape)
```

### players_on_court_from_quarter_boxscores {#players_on_court_from_quarter_boxscores}

`players_on_court_from_quarter_boxscores(enhanced_pbp: 'pl.DataFrame', period_boxscores: 'Dict[int, dict]', raw_box: 'Optional[dict]' = None, *, home_team_id: 'int', away_team_id: 'int') -> 'pl.DataFrame'`

Reconstruct the 5-on-5 on-court lineup, seeding each period exactly where possible.

A structural sibling of `players_on_court_from_pbp` — same
`LINEUPS_SCHEMA` output, same sub-batching walk / ffill-bfill / ascending
sort tail — whose only difference is *how each period is seeded*: when
that period's range-boxscore (`_period_box_oncourt`) narrows to
exactly 5 on-court candidates for a team, the period is seeded EXACTLY
from it; otherwise it falls back to what `players_on_court_from_pbp`
does: the listed starters of `raw_box` for the first period, and for the
others first-appearance inference (`_period_starters`, carrying the
prior period's ending lineup as the silent-starter fallback). It also falls
back when the five from the box leave more of the period's plays to players
off the floor than that inference does: a few games' range boxes list the
wrong players (WNBA 1020700066). See `_period_box_oncourt` for the
narrowing recipe (empirically re-derived against pbpstats'
`StartOfPeriod._get_starters_from_boxscore_request` — see that
function's docstring for the concrete evidence behind its zero-sentinel
polarity).

Substitution name resolution merges up to three sources via
`_merge_name_maps`: `_name_map_from_period_boxes` (the union
of every period's range-box roster), `_name_map_from_pbp_actors`
(every row's own actor identity — covers bench players who never touch a
period boundary but do record at least one action), and — when the
caller supplies it — `_boxscore_name_map` over the full-game
`raw_box` payload, the SAME full-roster source
`players_on_court_from_pbp` uses. That third source is what fixes
the one residual name-resolution gap the first two cannot cover: a
player who is subbed in and then records **zero** further pbp actions for
the rest of the game (so never appears in `_name_map_from_pbp_actors`)
and never happens to be on court at an exact period-opening tick (so
never appears in `_name_map_from_period_boxes`) is still present in the
full-game boxscore roster — which lists every player on both teams
regardless of playing time — and therefore still resolvable. Passing
`raw_box` is optional (`None` preserves the pre-existing two-source
behavior) but strongly recommended: without it this producer's per-game
agreement with the gamerotation oracle can regress well below
`players_on_court_from_pbp`'s own floor on a fixture with a
late, stat-less bench appearance (see
`tests/nba/test_nba_lineups.py::test_quarter_box_agreement_floors`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `enhanced_pbp` | `DataFrame` |  | Output of `~sportsdataverse.nba.nba_enhanced_pbp.enhanced_pbp_from_payload`. Must carry `game_id`, `action_number`, `order_index`, `period`, `team_id`, `person_id`, `player_name`, `player_name_i`, `description`, `is_substitution`. |
| `period_boxscores` | `Dict[int, dict]` |  | `{period: raw_boxscoretraditionalv3_range_payload}` — one entry per period, captured at that period's `_period_start_range` window. A missing period key falls back to pbp seeding for that period only (never raises). |
| `raw_box` | `Optional[dict]` | `None` | Optional raw full-game `boxscoretraditionalv3` payload (the same one `players_on_court_from_pbp` and `boxscore_home_away` consume) — supplies the full-roster name map described above, and the listed starters that seed the first period when its own box doesn't. `None` (default) falls back to resolving names from `period_boxscores` + pbp actors only, and to inferring the first period's five from its plays. |
| `home_team_id` | `int` |  | Home team id (from `boxscore_home_away`). |
| `away_team_id` | `int` |  | Away team id (from `boxscore_home_away`). |

**Returns**

`polars.DataFrame` conforming to `LINEUPS_SCHEMA`. Empty `enhanced_pbp` returns a zero-row frame (never raises).

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `action_number` | Int64 | Sequential action number within a game (V3 PBP). |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `home_player_1` | Int64 | NBA Stats player id of the home team's first on-court player, with the ids sorted ascending; null when none is known. |
| `home_player_2` | Int64 | NBA Stats player id of the home team's second on-court player, with the ids sorted ascending; null when fewer than two are known. |
| `home_player_3` | Int64 | NBA Stats player id of the home team's third on-court player, with the ids sorted ascending; null when fewer than three are known. |
| `home_player_4` | Int64 | NBA Stats player id of the home team's fourth on-court player, with the ids sorted ascending; null when fewer than four are known. |
| `home_player_5` | Int64 | NBA Stats player id of the home team's fifth on-court player, with the ids sorted ascending; null when fewer than five are known. |
| `away_player_1` | Int64 | NBA Stats player id of the away team's first on-court player, with the ids sorted ascending; null when none is known. |
| `away_player_2` | Int64 | NBA Stats player id of the away team's second on-court player, with the ids sorted ascending; null when fewer than two are known. |
| `away_player_3` | Int64 | NBA Stats player id of the away team's third on-court player, with the ids sorted ascending; null when fewer than three are known. |
| `away_player_4` | Int64 | NBA Stats player id of the away team's fourth on-court player, with the ids sorted ascending; null when fewer than four are known. |
| `away_player_5` | Int64 | NBA Stats player id of the away team's fifth on-court player, with the ids sorted ascending; null when fewer than five are known. |

**Example**

```python
import json, pathlib
from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload
from sportsdataverse.nba.nba_lineups import (
    boxscore_home_away, players_on_court_from_quarter_boxscores,
)
box = json.loads(pathlib.Path("boxscoretraditionalv3.json").read_text())
pbp = json.loads(pathlib.Path("playbyplayv3.json").read_text())
periods = json.loads(pathlib.Path("boxv3_periods.json").read_text())
period_boxscores = {int(k): v for k, v in periods.items()}
enh = enhanced_pbp_from_payload(pbp)
home, away = boxscore_home_away(box)
oc = players_on_court_from_quarter_boxscores(
    enh, period_boxscores, box, home_team_id=home, away_team_id=away
)
print(oc.shape)
```

### players_on_court_from_rotation {#players_on_court_from_rotation}

`players_on_court_from_rotation(enhanced_pbp: 'pl.DataFrame', rotation: 'dict[str, list[dict]]', *, home_team_id: 'int', away_team_id: 'int', league_id: 'Optional[str]' = None) -> 'pl.DataFrame'`

Reconstruct the 5-on-5 on-court lineup via the rotation (gamerotation) algorithm.

Pure function — no network calls.  Port of hoopR's `.players_on_court_v3()`
(R/nba_stats_pbp.R lines 857-1041).

The rotation dict may use either `"HomeTeam"`/`"AwayTeam"` or
`"homeTeam"`/`"awayTeam"` as keys — both are accepted.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `enhanced_pbp` | `DataFrame` |  | Output of `~sportsdataverse.nba.nba_enhanced_pbp.enhanced_pbp_from_payload`. Must contain `game_id`, `action_number`, `period`, `seconds_remaining`, `is_substitution`, and `team_id`. A substitution that shares its clock with other rows takes effect in event order: the `order_index` column when the frame carries a complete, unique integer one (`enhanced_pbp_from_payload` always does), otherwise the row order, so a frame without it must be in event order. |
| `rotation` | `dict[str, list[dict]]` |  | Parsed rotation dict, typically from `parse_rotation_resultsets`. Each team's list contains stint dicts with numeric `PERSON_ID`, `IN_TIME_REAL`, `OUT_TIME_REAL`. |
| `home_team_id` | `int` |  | Integer team ID of the home team. |
| `away_team_id` | `int` |  | Integer team ID of the away team. |
| `league_id` | `Optional[str]` | `None` | `"00"` NBA, `"10"` WNBA, `"15"` Summer League, `"20"` G League. Sets the period lengths the rotation clock runs on; when `None` the league is read off the game id. |

**Returns**

`polars.DataFrame` conforming to `LINEUPS_SCHEMA` with one row per action in *enhanced_pbp* (same row count, same ordering). Never raises — an empty or malformed rotation (stints that do not sum to five players' game time, or carry negative / inverted clocks) logs a warning and returns a zero-row frame, so callers fall back to another lineup source.

| col_name | type | description |
|---|---|---|
| `game_id` | String | Unique game identifier. |
| `action_number` | Int64 | Sequential action number within a game (V3 PBP). |
| `period` | Int64 | Period of the game (1-4 quarters; 5+ for OT). |
| `home_player_1` | Int64 | NBA Stats player id of the home team's first on-court player, with the ids sorted ascending; null when none is known. |
| `home_player_2` | Int64 | NBA Stats player id of the home team's second on-court player, with the ids sorted ascending; null when fewer than two are known. |
| `home_player_3` | Int64 | NBA Stats player id of the home team's third on-court player, with the ids sorted ascending; null when fewer than three are known. |
| `home_player_4` | Int64 | NBA Stats player id of the home team's fourth on-court player, with the ids sorted ascending; null when fewer than four are known. |
| `home_player_5` | Int64 | NBA Stats player id of the home team's fifth on-court player, with the ids sorted ascending; null when fewer than five are known. |
| `away_player_1` | Int64 | NBA Stats player id of the away team's first on-court player, with the ids sorted ascending; null when none is known. |
| `away_player_2` | Int64 | NBA Stats player id of the away team's second on-court player, with the ids sorted ascending; null when fewer than two are known. |
| `away_player_3` | Int64 | NBA Stats player id of the away team's third on-court player, with the ids sorted ascending; null when fewer than three are known. |
| `away_player_4` | Int64 | NBA Stats player id of the away team's fourth on-court player, with the ids sorted ascending; null when fewer than four are known. |
| `away_player_5` | Int64 | NBA Stats player id of the away team's fifth on-court player, with the ids sorted ascending; null when fewer than five are known. |

**Example**

```python
import json, pathlib
import polars as pl
from sportsdataverse.nba.nba_enhanced_pbp import enhanced_pbp_from_payload
from sportsdataverse.nba.nba_lineups import (
    boxscore_home_away, parse_rotation_resultsets,
    players_on_court_from_rotation,
)
box = json.loads(pathlib.Path("boxscoretraditionalv3.json").read_text())
pbp = json.loads(pathlib.Path("playbyplayv3.json").read_text())
rot = json.loads(pathlib.Path("gamerotation.json").read_text())
enh = enhanced_pbp_from_payload(pbp)
home, away = boxscore_home_away(box)
rotation = parse_rotation_resultsets(rot)
df = players_on_court_from_rotation(
    enh, rotation, home_team_id=home, away_team_id=away
)
print(df.shape)
```

### prob_over {#prob_over}

`prob_over(exp_value: 'float', line: 'float', stat: 'str', *, league_id: 'str' = '00', recent_value: 'float | None' = None, recent_weight: 'float | None' = None) -> 'float'`

Probability a stat finishes strictly above `line`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `exp_value` | `float` |  | Projected mean of the stat. |
| `line` | `float` |  | The prop line. |
| `stat` | `str` |  | A `prop_distribution` stat (`"pts"` ... `"ftm"`). |
| `league_id` | `str` | `'00'` | `"00"` NBA / `"10"` WNBA / `"20"` G-League (passed to `prop_distribution`). |
| `recent_value` | `float \| None` | `None` | The recent-window mean, for the mixture (see `prop_distribution`). |
| `recent_weight` | `float \| None` | `None` | The mixture weight; `None` or `0` prices the single distribution. |

**Returns**

`P(stat > line)` in `[0, 1]`.

**Example**

```python
from sportsdataverse.nba.nba_player_props import prob_over
prob_over(24.0, 22.5, "pts")

# Priced as the recent-window mixture (the ``nba_player_props`` columns)

prob_over(24.0, 22.5, "pts", recent_value=28.0, recent_weight=0.4)
```

### project_box {#project_box}

`project_box(logs: 'pl.DataFrame', prior_logs: 'pl.DataFrame', injury_report: 'pl.DataFrame', prior_injury_report: 'pl.DataFrame', *, season: 'int', schedule: 'pl.DataFrame | None' = None, as_of: 'dt.date | None' = None) -> 'pl.DataFrame'`

Project the box line of every player and game from frames already in hand.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `logs` | `DataFrame` |  | The season's player game logs (`~sportsdataverse.nba.nba_loaders.load_nba_stats_player_game_logs`). |
| `prior_logs` | `DataFrame` |  | Last season's. |
| `injury_report` | `DataFrame` |  | The season's official injury reports (`~sportsdataverse.nba.nba_loaders.load_nba_stats_injury_report`). The last one before each tip-off counts; a game in no report has no rows. |
| `prior_injury_report` | `DataFrame` |  | Last season's (it decides which games last season's league rates use). |
| `season` | `int` |  | The season, named by the year it ends. |
| `schedule` | `DataFrame \| None` | `None` | The season's schedule (`~sportsdataverse.nba.nba_loaders.load_nba_stats_schedules`), to add unplayed games. Only a game that is both teams' next one is projected. |
| `as_of` | `date \| None` | `None` | The first day of unplayed games to project. Needed with `schedule`. |

**Returns**

`PROJECTED_BOX_SCHEMA`, one row per player and game. `play_prob` is the chance of playing; `proj_*` are what to expect if the player plays, null for a player listed Out. `proj_team_pts` is the team's sum of `play_prob * proj_pts`. `report_datetime` is the report used (US Eastern) and `report_submitted` is false while the team's own report was still missing from it. `tip_off` is the start time printed on that report (US Eastern). `injury_status` is null for a player not on the report. `avg_*` and `last5_min` are the player's averages before the game.

| col_name | type | description |
|---|---|---|
| `season` | Int32 | Season, named by the year it ends (2027 is 2026-27). |
| `game_id` | String | stats.nba.com game id (10 digits). |
| `game_date` | Date | Game date (US Eastern). |
| `team_id` | Int64 | stats.nba.com id of the player's team: the team of their latest game, so a traded player stays with the old team until the first game for the new one. |
| `opponent_team_id` | Int64 | stats.nba.com id of the opponent. |
| `is_home` | Boolean | Whether the player's team is at home. |
| `tip_off` | Datetime | Start time printed on the injury report used (US Eastern). |
| `player_id` | Int64 | stats.nba.com player id. |
| `player_name` | String | Player name, from the latest game log. |
| `report_datetime` | Datetime | When the injury report used was issued (US Eastern): the last one before tip-off, or the latest so far for a game not yet played. |
| `report_submitted` | Boolean | False while the player's team had not submitted its own report for the game; a player listed Out for the team's last game then gets a fixed chance of playing. |
| `injury_status` | String | Status on the injury report: Available, Probable, Questionable, Doubtful or Out. Null for a player not listed. |
| `play_prob` | Float64 | Chance of playing, 0 to 1 (0 for a player listed Out), from the player's recent games played, listed status, rest and place in the rotation. |
| `proj_min` | Float64 | Projected minutes if the player plays; a team's play_prob x proj_min adds up to 240, or falls short when it has too few known players. Null for a player listed Out. |
| `proj_pts` | Float64 | Projected points if the player plays, scaled part of the way (square root) to the team projection. Null for a player listed Out. |
| `proj_reb` | Float64 | Projected rebounds if the player plays. Null for a player listed Out. |
| `proj_ast` | Float64 | Projected assists if the player plays. Null for a player listed Out. |
| `proj_fg3m` | Float64 | Projected threes made if the player plays. Null for a player listed Out. |
| `proj_stl` | Float64 | Projected steals if the player plays. Null for a player listed Out. |
| `proj_tov` | Float64 | Projected turnovers if the player plays. Null for a player listed Out. |
| `proj_team_pts` | Float64 | The team's projected points: the sum of play_prob x proj_pts over its players. |
| `games` | Int32 | Games played this season before this one. |
| `avg_min` | Float64 | Minutes per game played this season before this one. |
| `last5_min` | Float64 | Minutes per game over the player's last five games played. |
| `avg_pts` | Float64 | Points per game played this season before this one. |
| `avg_reb` | Float64 | Rebounds per game played this season before this one. |
| `avg_ast` | Float64 | Assists per game played this season before this one. |
| `avg_fg3m` | Float64 | Threes made per game played this season before this one. |
| `avg_stl` | Float64 | Steals per game played this season before this one. |
| `avg_tov` | Float64 | Turnovers per game played this season before this one. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `schedule` is given without `as_of`. |

**Example**

```python
import datetime as dt
from sportsdataverse.nba import load_nba_stats_injury_report, load_nba_stats_player_game_logs
from sportsdataverse.nba.nba_projected_box import project_box

# these loaders name a season by its first year: 2026 is 2026-27
logs, last = (load_nba_stats_player_game_logs([y]) for y in (2026, 2025))
report, last_report = (load_nba_stats_injury_report([y]) for y in (2026, 2025))
project_box(logs, last, report, last_report, season=2027).head()
```

### project_player_line {#project_player_line}

`project_player_line(rate_row: 'dict[str, Any]', exp_minutes: 'float', pace_factor: 'float' = 1.0) -> 'dict[str, float]'`

Project a player's expected counting line from per-minute rates.

`exp_stat = rate_per_min * exp_minutes * pace_factor` -- counting stats
scale with both projected minutes and pace.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `rate_row` | `dict[str, Any]` |  | One row of `player_rates` (as a dict). |
| `exp_minutes` | `float` |  | Projected minutes for the game. |
| `pace_factor` | `float` | `1.0` | Pace multiplier (`exp_poss / avg_pace`); `1.0` for a league-average-pace matchup. |

**Returns**

`{"exp_<stat>": value}` for each `<stat>_per_min` in `rate_row` that is not null: `exp_pts, exp_reb, exp_ast, exp_fg3m`, plus `exp_stl` ... `exp_ftm` from a `player_rates` row whose input carried those stats.

**Example**

```python
from sportsdataverse.nba.nba_player_props import player_rates, project_player_line
r = player_rates(box_logs).row(0, named=True)
line = project_player_line(r, exp_minutes=32.0, pace_factor=1.02)
```

### prop_distribution {#prop_distribution}

`prop_distribution(exp_value: 'float', stat: 'str', *, league_id: 'str' = '00', recent_value: 'float | None' = None, recent_weight: 'float | None' = None) -> 'tuple[str, dict[str, Any]]'`

Distribution family + parameters for a projected stat mean.

Points -> Normal `(mu, sd)` with `sd = a + b*sqrt(mu)`; counts
(reb/ast/fg3m, and stl/blk/tov/fgm/ftm where the league has their fit) ->
Negative-Binomial `(r, p)` matching mean `mu` and variance
`dispersion*mu` (Poisson if dispersion <= 1). With a positive
`recent_weight` it is the two-component mixture
`(1 - w) F(exp_value) + w F(recent_value)` of `nba_player_props`; its
points components use the mixture's own SD law (`recent_mixture` in
`~sportsdataverse.nba.nba_prediction_constants.LEAGUE_CONSTANTS`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `exp_value` | `float` |  | Projected mean of the stat (`stat_<stat>_exp`). |
| `stat` | `str` |  | One of `"pts"`, `"reb"`, `"ast"`, `"fg3m"`, `"stl"`, `"blk"`, `"tov"`, `"fgm"`, `"ftm"`. |
| `league_id` | `str` | `'00'` | `"00"` NBA / `"10"` WNBA / `"20"` G-League; selects that league's fitted SD law and dispersion. |
| `recent_value` | `float \| None` | `None` | The recent-window mean (`stat_<stat>_recent_exp`). |
| `recent_weight` | `float \| None` | `None` | The mixture weight (`recent_weight`); `None` or `0` gives the single distribution. |

**Returns**

`(family, params)` where family is `"normal"`, `"nbinom"` or `"poisson"`; or `"mixture"` with params `{"weights": [1 - w, w], "components": [(family, params), (family, params)]}`.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | `stat` is one of stl/blk/tov/fgm/ftm and the league has no fitted dispersion for it (only the NBA has one); or `recent_weight` is positive and the league has no fitted mixture or `recent_value` is missing. |

**Example**

```python
from sportsdataverse.nba.nba_player_props import prop_distribution
fam, par = prop_distribution(24.0, "pts")

# A player whose last 10 games run hotter than his season

fam, par = prop_distribution(24.0, "pts", recent_value=28.0, recent_weight=0.4)
```

### ratings_as_of {#ratings_as_of}

`ratings_as_of(model: 'AnyModel', possessions: 'pl.DataFrame', asof: 'datetime.date') -> 'RatingsFit'`

Fit `model` on every possession dated on or before `asof` and return ratings.

This is the through-date primitive: possessions with `game_date > asof`
are excluded from the fit entirely (never merely down-weighted), which is
what makes the panel built from repeated calls to this function leakage-free
by construction — see `tests/nba/test_nba_ratings_panel.py::test_ratings_as_of_is_leakage_free_append_invariant`.
NOTE: the leakage property is proven by the append-invariance test TOGETHER
with the panel's per-date-parity test — neither alone covers
cross-checkpoint-window leaks; do not prune one without the other.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `model` | `AnyModel` |  | A harness model conforming to `nba_model_validation.AnyModel` (a `RapmModel`, `RatingsModel`, or `PriorModel`). |
| `possessions` | `DataFrame` |  | A possession+lineup frame that MUST carry a `game_date` (`pl.Date`) column (as emitted by `compile_nba_season`). |
| `asof` | `date` |  | The through-date checkpoint (inclusive: `game_date <= asof`). A pregame consumer of a game on day D passes `D - 1 day`; the pregame surfaces (`nba_player_props`, `nba_team_ratings`) take a strict `as_of_date` instead. |

**Returns**

`RatingsFit` with per-player offense/defense ratings (per-100-possession scale, same sign convention as `nba_rapm`: positive `d_ratings` means good defense). Empty dicts when no possessions fall on or before `asof` or when `possessions` is empty.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `possessions` (non-empty) does not carry a `game_date` column — this is a caller-contract violation, not a normal empty case, so it raises rather than silently returning empty ratings. |

**Example**

```python
import datetime
from sportsdataverse.nba.nba_model_validation import RidgeRapmModel
from sportsdataverse.nba.nba_ratings_panel import ratings_as_of

rf = ratings_as_of(RidgeRapmModel(), season_poss, datetime.date(2023, 12, 1))
print(rf.o_ratings[201939])   # per-100 offensive rating through Dec 1
```

### rotowire_injuries {#rotowire_injuries}

`rotowire_injuries(*, proxy: 'Any' = None, return_as_pandas: 'bool' = False) -> 'Union[pl.DataFrame, pd.DataFrame]'`

The current NBA injury report from RotoWire.

One row per injured player: team, position, the injury, the designation
(Out / Doubtful / Questionable / GTD / Day-To-Day) and a link to the player's
RotoWire page. This is the live replacement for the defunct RotoWorld feed.

The rendered grid at `/basketball/news.php?view=injuries` builds itself
client-side, so this reads the JSON table endpoint the grid calls
(`/basketball/tables/injury-report.php?team=ALL&pos=ALL`) rather than
scraping the page. The projected return date is subscriber-gated and comes
back as `"Subscribers Only"`; it is returned as null for non-subscribers.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `proxy` | `Any` | `None` | Proxy configuration forwarded to `~sportsdataverse.dl_utils.download` (`requests` `proxies=` shape). |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per injured player with `player_id`, `player`, `first_name`, `last_name`, `team`, `position`, `injury`, `status`, `return_date` and `url`. An unreachable endpoint or a non-list body yields a zero-row frame with that schema.

| col_name | type | description |
|---|---|---|
| `player_id` | String | Unique player identifier. |
| `player` | String | Player name. |
| `first_name` | String | Player's first name. |
| `last_name` | String | Player's last name. |
| `team` | String | Team-side label or team identifier. |
| `position` | String | Listed roster position (G, F, C, etc.). |
| `injury` | String | Injury (body part / description). |
| `status` | String | Status label. |
| `return_date` | String | Projected return date as RotoWire shows it; null for non-subscribers (the endpoint sends "Subscribers Only") and when the cell is blank. |
| `url` | String | RotoWire player page URL. |

**Raises**

| Exception | Description |
|---|---|
| `UserWarning` | Emitted (not raised) when the endpoint cannot be fetched or does not answer with a JSON array; the call still returns an empty frame. |

**Example**

```python
import polars as pl
from sportsdataverse.nba import rotowire_injuries

injuries = rotowire_injuries()
print(injuries.shape)

# As pandas

injuries_pd = rotowire_injuries(return_as_pandas=True)

# Pipeline next step (who is ruled out)

injuries.filter(pl.col("status") == "Out").select("player", "team", "injury")
```

### score_shot_xpoints {#score_shot_xpoints}

`score_shot_xpoints(shots: 'pl.DataFrame', league_avgs: 'pl.DataFrame', *, league_id: 'str' = '00', model: "Literal['zone', 'location'] | None" = None, return_as_pandas: 'bool' = False) -> "'Union[pl.DataFrame, pd.DataFrame]'"`

Score each shot with its make chance and expected points.

`base_fg_pct` is the make chance: `model="location"` (NBA default) is `add_shot_make_prob`
on `loc_x` / `loc_y` / `action_type` / `shot_type` for twos, the zone value for threes and
unlocated shots (a `(0, 0)` rim two through 2009-10 is scored from 2 ft, see
`add_shot_make_prob`); `model="zone"` (WNBA / G League default, no booster) is the `LeagueAverages`
zone-triple FG% (unmatched: the `shot_zone_range` mean). Adds `shot_value` (3 for `3PT` else
2), `xpoints = base_fg_pct * shot_value`, `actual_points = shot_made_flag * shot_value`.

Walk-forward (`tools/models/nba_shot_value/shot_make_nba_holdout.json`) its log loss is 3% to 4%
under the zone table's every season since 2018-19, nearly all at the rim; its level misses by over
a point on 2018-19, 2020-21 and 2022-23 (owner-accepted).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `shots` | `DataFrame` |  | Per-shot `Shot_Chart_Detail` frame (needs `shot_type`, the three zone keys and `shot_made_flag`; the location model also reads `loc_x`, `loc_y` and `action_type`). |
| `league_avgs` | `DataFrame` |  | The `LeagueAverages` frame (see `xpoints_baseline`). |
| `league_id` | `str` | `'00'` | `"00"` NBA, `"10"` WNBA, `"20"` G-League (the booster to load). |
| `model` | `Literal['zone', 'location'] \| None` | `None` | `"location"`, `"zone"` or `None` (location where a booster ships). |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

The input `shots` plus `shot_value:Int64, base_fg_pct:Float64, xpoints:Float64, actual_points:Float64`. Empty input returns the augmented schema with zero rows.

No returns table is published for this function: no capture: its input is stats.nba.com shot-chart detail (shot zones and types), which answers HTTP 403 to the datacenter IP the docs are built on and is not in the raw store.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | A zone join key's dtype differs between the frames, `model` is unknown, or `model="location"` lacks a booster for `league_id` or a location column. |

**Example**

```python
import polars as pl
from sportsdataverse.nba.nba_shot_value import score_shot_xpoints
scored = score_shot_xpoints(shots, league_avgs)
located = score_shot_xpoints(shots, league_avgs, model="location")

# Pipeline next step (one line)

scored.group_by("player_id").agg(pl.col("xpoints").sum())
```

### shooter_talent {#shooter_talent}

`shooter_talent(scored_shots: 'pl.DataFrame', *, league_id: 'str' = '00', min_attempts: 'int' = 50, return_as_pandas: 'bool' = False) -> "'Union[pl.DataFrame, pd.DataFrame]'"`

Regressed shooter true-talent: make%-above-expected, shrunk to the mean.

Aggregates `score_shot_xpoints` output per shooter and regresses the
raw over-expected rate toward zero by `n/(n+k)` (`k =
get_shrinkage_k(league_id)`, fitted split-half). **As-of leakage
boundary:** to score a shooter's talent for shots after date *D*, pass
only that shooter's shots before *D* -- this function does not enforce the
cut itself.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `scored_shots` | `DataFrame` |  | `score_shot_xpoints` output (needs `player_id`, `shot_made_flag`, `base_fg_pct`, `xpoints`, `actual_points`). |
| `league_id` | `str` | `'00'` | `"00"` NBA, `"10"` WNBA, `"20"` G-League. |
| `min_attempts` | `int` | `50` | Drop shooters with fewer attempts (unstable estimate). |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per `player_id`: `player_id:Int64, n_att:Int64, actual_makes:Int64, exp_makes:Float64, points_above_expected:Float64, raw_above_pct:Float64, talent_pct:Float64`. Empty input returns the zero-row schema.

No returns table is published for this function: no capture: its input is stats.nba.com shot-chart detail (shot zones and types), which answers HTTP 403 to the datacenter IP the docs are built on and is not in the raw store.

**Example**

```python
from sportsdataverse.nba.nba_shot_value import score_shot_xpoints, shooter_talent
talent = shooter_talent(score_shot_xpoints(shots, league_avgs))

# Pipeline next step (one line)

talent.sort("talent_pct", descending=True).head(15)
```

### shot_selection_quality {#shot_selection_quality}

`shot_selection_quality(scored_shots: 'pl.DataFrame', *, min_attempts: 'int' = 50, return_as_pandas: 'bool' = False) -> "'Union[pl.DataFrame, pd.DataFrame]'"`

Player shot-selection quality: mean expected value vs the league mean.

`xev_per_shot` is a player's mean `xpoints` (the value of the LOOKS
they take, independent of makes); `selection_quality` is that minus the
league-wide mean `xpoints` over the same frame -- a rim-and-three diet
scores positive, a mid-range diet negative.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `scored_shots` | `DataFrame` |  | `score_shot_xpoints` output (needs `player_id`, `xpoints`). |
| `min_attempts` | `int` | `50` | Drop players with fewer attempts. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per `player_id`: `player_id:Int64, n_att:Int64, xev_per_shot:Float64, league_xev_per_shot:Float64, selection_quality:Float64`. Empty input returns the zero-row schema.

No returns table is published for this function: no capture: its input is stats.nba.com shot-chart detail (shot zones and types), which answers HTTP 403 to the datacenter IP the docs are built on and is not in the raw store.

**Example**

```python
from sportsdataverse.nba.nba_shot_value import score_shot_xpoints, shot_selection_quality
sel = shot_selection_quality(score_shot_xpoints(shots, league_avgs))

# Pipeline next step (one line)

sel.sort("selection_quality", descending=True).head(15)
```

### shrink_clutch {#shrink_clutch}

`shrink_clutch(delta: 'pl.DataFrame', *, league_id: 'str' = '00') -> 'pl.DataFrame'`

Empirical-Bayes / James-Stein shrinkage of `clutch_delta` toward zero.

Per-team sampling variance is `σ²_i = scale / clutch_poss` (small samples
shrink harder); the between-team signal variance `τ²` is the observed
variance of `clutch_delta` net of mean sampling variance; the shrink
factor `k_i = τ² / (τ² + σ²_i)` and `clutch_skill_shrunk = k_i · delta_i`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `delta` | `DataFrame` |  | Output of `clutch_delta` (needs `clutch_delta` + `clutch_poss`). |
| `league_id` | `str` | `'00'` | `"00"`/`"10"`/`"20"` (accepted for parity; the scale is currently league-shared). |

**Returns**

`delta` with an added `clutch_skill_shrunk` column. Empty input returns the input schema plus that column.

No returns table is published for this function: no capture: its clutch frame is built from stats.nba.com leaguedashteamclutch, which answers HTTP 403 to the datacenter IP the docs are built on.

**Example**

```python
from sportsdataverse.nba.nba_clutch import clutch_delta, shrink_clutch
skill = shrink_clutch(clutch_delta(clutch_frame, baseline_frame))
```

### spotrac_team_cap {#spotrac_team_cap}

`spotrac_team_cap(season: 'Optional[int]' = None, *, proxy: 'Any' = None, return_as_pandas: 'bool' = False) -> 'Union[pl.DataFrame, pd.DataFrame]'`

Team salary-cap allocations from Spotrac.

One row per team: cap allocations, cap space, active-player count and average
roster age for a season. No API key required.

The page carries a `<noscript>` fallback that looks like a JS challenge but
is not -- the cap table is in the static HTML. The team cell duplicates the
abbreviation (`"ORL ORL"`), so only the first token is kept, and every
`$`-formatted column is parsed to `Float64`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `season` | `Optional[int]` | `None` | Season in 4-digit ENDING-year form (`2024` = the 2023-24 season). Defaults to `~sportsdataverse.nba.nba_schedule.most_recent_nba_season`. |
| `proxy` | `Any` | `None` | Proxy configuration forwarded to `~sportsdataverse.dl_utils.download` (`requests` `proxies=` shape). |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per team. Columns follow Spotrac's table -- `rank`, `team`, `record`, `players_active`, `avg_age_team`, `total_cap_allocations`, `cap_space_all` -- plus `season`. An unreachable or table-less page yields a zero-row frame with that schema.

| col_name | type | description |
|---|---|---|
| `rank` | Int64 | Rank. |
| `team` | String | Team-side label or team identifier. |
| `record` | String | Overall win-loss record. |
| `players_active` | Int64 | Number of active players. |
| `avg_age_team` | Float64 | Average roster age. |
| `total_cap_allocations` | Float64 | Total cap allocations (USD). |
| `cap_space_all` | Float64 | Cap space / over-the-cap amount (USD). |
| `season` | Int64 | Season year. |

**Raises**

| Exception | Description |
|---|---|
| `UserWarning` | Emitted (not raised) when the page cannot be fetched or carries no table; the call still returns an empty frame. |

**Example**

```python
from sportsdataverse.nba import spotrac_team_cap

cap = spotrac_team_cap(season=2024)
print(cap.shape)

# As pandas

cap_pd = spotrac_team_cap(season=2024, return_as_pandas=True)

# Pipeline next step (most cap space)

cap.sort("cap_space_all", descending=True).head()
```

### starters_on_court_counts {#starters_on_court_counts}

`starters_on_court_counts(possessions: 'pl.DataFrame', starters: 'dict[int, list[int]]') -> 'dict[int, int]'`

Count, per possession, how many **starters** are on the floor across BOTH teams.

This supplies the second half of CTG's garbage-time rule — "there have to be
**two or fewer starters on the floor combined between the two teams**" — which
`flag_garbage_time` cannot evaluate on its own (the possession frame does
not carry who is on the floor).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `possessions` | `DataFrame` |  | Possession frame with the ten on-court columns `off_player_1..5` **and** `def_player_1..5` (from `~sportsdataverse.nba.nba_possessions.attach_possession_lineups`). |
| `starters` | `dict[int, list[int]]` |  | `{team_id: [player_id, ...]}` — e.g. from `~sportsdataverse.nba.nba_lineups._starters_from_boxscore_v3`. Player ids are matched across both teams' starting fives, so the offense/defense split of the lineup columns does not matter. |

**Returns**

`{possession_number: starters_on_floor}`, each value in `0..10`. An **empty** *starters* map yields all-zero counts, which would make CTG's `<= 2` clause vacuously true and flag every margin-qualifying possession. The counts are reported honestly rather than guessed — do not pass an empty map and then read the result as CTG-exact.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | When the `off_player_*` / `def_player_*` columns are absent. |

**Example**

```python
counts = starters_on_court_counts(poss, _starters_from_boxscore_v3(box))
print(max(counts.values()))  # 10 at the opening tip
```

### team_pace_projection {#team_pace_projection}

`team_pace_projection(home_team_id: 'str', away_team_id: 'str', ratings: 'pl.DataFrame', *, league_id: 'str' = '00') -> 'float'`

Expected possessions for a matchup (Phase-3 `expected_possessions`).

A team with no row in `ratings` (no game before the cut yet: opening night,
or an expansion team's first game) or with a null or non-finite `adj_pace`
is given the season's average pace, so the projection stays finite. That average, which also divides the
matchup, is `~sportsdataverse._common.ratings.season_pace` of `ratings`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `home_team_id` | `str` |  | Home team id (matched against `ratings['team_id']`). |
| `away_team_id` | `str` |  | Away team id. |
| `ratings` | `DataFrame` |  | One row per team with `team_id, adj_pace` and `games`, the whole league (without `games`, or with fewer than five teams, the league constant is the average). |
| `league_id` | `str` | `'00'` | `"00"`/`"10"`/`"20"`. |

**Returns**

Expected possessions for the game in regulation.

**Example**

```python
from sportsdataverse.nba.nba_player_props import team_pace_projection
poss = team_pace_projection("1", "2", ratings)
```

### team_play_context {#team_play_context}

`team_play_context(possessions: 'pl.DataFrame', *, league_non_transition_ppp: 'Optional[float]' = None, apply_ctg_filters: 'bool' = True, return_as_pandas: 'bool' = False) -> 'Union[pl.DataFrame, pd.DataFrame]'`

Roll possessions up into CTG's team Play-Context table.

Reproduces the offensive half of CTG's `/stats/league/context` page.

Columns: `poss`, `points`, `pts_per_100`, `transition_poss`,
`transition_points`, `transition_freq`, `transition_pts_per_100`
(CTG's "Eff"), `non_transition_pts_per_100`, `transition_pts_added_per_100`
(CTG's "Pts+/Poss"), plus `halfcourt_*` twins and per-source transition
frequencies (`freq_off_steal` / `freq_off_live_rebound`).

**Pts+/Poss** is the subtle one. CTG: "CTG takes a team's points per
possession that starts with transition, and subtracts out **what an average
team does** in a possession that did not start with transition. ... We take the

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `possessions` | `DataFrame` |  | Frame from `add_play_context`. |
| `league_non_transition_ppp` | `Optional[float]` | `None` | League-average points per 100 possessions on non-transition-start possessions. Computed from the frame when omitted. |
| `apply_ctg_filters` | `bool` | `True` | Drop garbage-time, heave and non-counting possessions first (CTG's default view). Set `False` for the unfiltered totals. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per `offense_team_id`. Empty input returns a zero-row frame.

| col_name | type | description |
|---|---|---|
| `offense_team_id` | Int64 | Unique identifier for offense team. |
| `poss` | Int64 | Poss. |
| `points` | Int64 | Points scored. |
| `transition_poss` | Int64 | Number of the team's offensive possessions flagged as starting in transition (is_transition_ctg), after the default garbage-time, heave and non-counting filters unless those are turned off. |
| `transition_points` | Int64 | Points the team scored on its transition-start offensive possessions. |
| `halfcourt_poss` | Int64 | Number of the team's offensive possessions that did not start in transition. |
| `pts_per_100` | Float64 | Offensive efficiency: points per 100 possessions across all the team's possessions (100 × points / poss); null when poss is 0. |
| `transition_freq` | Float64 | Share of the team's possessions that started in transition, as a 0–1 fraction (transition_poss / poss); null when poss is 0. |
| `transition_pts_per_100` | Float64 | Points per 100 transition-start possessions (Cleaning the Glass's transition "Eff"); null when the team had no transition possessions. |
| `non_transition_pts_per_100` | Float64 | Points per 100 possessions that did not start in transition (100 × non-transition points / halfcourt_poss); null when there were none. |
| `freq_off_steal` | Float64 | Share of all the team's possessions that were transition possessions sourced from a steal, as a 0–1 fraction of poss; null when poss is 0. |
| `freq_off_live_rebound` | Float64 | Share of all the team's possessions that were transition possessions sourced from a live-ball rebound, as a 0–1 fraction of poss; null when poss is 0. |
| `transition_pts_added_per_100` | Float64 | Cleaning the Glass-style "Pts+/Poss": (transition_pts_per_100 minus the league-average non-transition points per 100) × transition_freq. The baseline is supplied or computed from the input frame, so it is only league-meaningful on a season-wide frame. |
| `halfcourt_pts_per_100` | Float64 | Points per 100 non-transition (halfcourt) possessions; identical to non_transition_pts_per_100 and null when there were no such possessions. |

**Example**

```python
ctx = team_play_context(add_play_context(pbp))
print(ctx.select("offense_team_id", "transition_freq", "transition_pts_added_per_100"))

# Season-comparable Pts+/Poss

ctx = team_play_context(season_poss, league_non_transition_ppp=104.8)
```

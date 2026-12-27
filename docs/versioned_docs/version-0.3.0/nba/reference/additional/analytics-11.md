---
title: "NBA — additional Python functions — Analytics: two_for–zone_value"
sidebar_label: "Analytics: two_for–zone_value"
sidebar_position: 30
description: "NBA — additional Python functions — Analytics: two_for–zone_value — function reference in sdv-py, the SportsDataverse Python package."
---
# NBA — additional Python functions — Analytics: two_for–zone_value

### two_for_one_summary {#two_for_one_summary}

`two_for_one_summary(flagged: 'pl.DataFrame', *, by: 'tuple[str, ...]' = ('offense_team_id',), exclude_garbage: 'bool' = True, late_margin_max: 'int' = 10, n_boot: 'int' = 1000, ci: 'float' = 0.9, seed: 'int' = 0) -> 'pl.DataFrame'`

How often teams go 2-for-1, how often it pays the extra possession, and clock-matched net points.

Descriptive, not causal: whether a team goes depends on score, lineup, opponent and
timeouts, so `net_diff` is not "the value of going 2-for-1".

Kept: possessions with a `two_for_one` value, minus garbage time when
`exclude_garbage` (needs `is_garbage_time` from `add_possession_flags`), and in
period 4 and overtime only when `|margin_at_change| <= late_margin_max` (late-game
fouling is not a 2-for-1 choice).

Per `by` group: `games`, `n_went` / `n_held` / `n_other`, `go_rate` (went over
went plus held, null with neither), `extra_rate_*` (share with `extra_possession`),
`extra_rate_1s_*` (the sensitivity that counts the ball back only with 1.0 s or more on
its change clock), mean `sequence_net` per choice (`net_*`), and `net_diff`: went
minus held, taken within 1-second `change_clock` bins (`(b - 1, b]`, the window's shape)
and averaged with each bin weighted by its went plus held count, so the time each choice
starts with does not drive it. `net_diff_lo` / `net_diff_hi` are the `ci` interval of
a bootstrap that resamples whole games (never rows) within the group; a replicate whose draw
leaves no bin holding both choices is dropped, so the interval is conditional on the
comparison existing. `"other"` stays out of the comparison, so `net_went` holds no possession
that lost the ball before a shot, while `net_held` has those that lost it late. How much that
moves `net_diff` depends on which early ends were tries to go, which a row cannot show. The pooled
2015-16 to 2025-26 value is 0.52 (WNBA 0.56); with early turnovers and foul trips both as went it is
0.42 (0.44), with turnovers as went and trips as held -0.01 (-0.06), and the other way round 0.90
(0.95): scenarios, not bounds (`tools/models/nba_two_for_one_early_ends.py`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `flagged` | `DataFrame` |  | `add_two_for_one_flags` output with every possession of each game (the 1-second sensitivity reads the later possessions). Possessions carry no season column: to group by season, add one and pass it in `by`. |
| `by` | `tuple[str, ...]` | `('offense_team_id',)` | Group columns; `()` for one league row. Default `("offense_team_id",)`. |
| `exclude_garbage` | `bool` | `True` | Drop `is_garbage_time` possessions. Default True. |
| `late_margin_max` | `int` | `10` | Period 4 and overtime keep `\|margin_at_change\|` up to this. Default 10. |
| `n_boot` | `int` | `1000` | Bootstrap replicates, at least 1. Default 1000. |
| `ci` | `float` | `0.9` | Interval coverage, strictly between 0 and 1. Default 0.90. |
| `seed` | `int` | `0` | Bootstrap seed. Default 0. |

**Returns**

One row per group: the `by` columns then `TWO_FOR_ONE_SUMMARY_SCHEMA`, sorted by `by`. `net_diff` is null with no bin holding both choices. Zero rows when no possession is kept, whatever `by` is.

| col_name | type | description |
|---|---|---|
| `offense_team_id` | Int64 | NBA Stats team id of the offense (the default by group). |
| `games` | Int64 | Games with at least one kept 2-for-1-window possession for the group. |
| `n_went` | Int64 | Kept window possessions that went 2-for-1. |
| `n_held` | Int64 | Kept window possessions that held. |
| `n_other` | Int64 | Kept window possessions that were neither (an early turnover or foul trip, or an end between 24 and the floor). |
| `go_rate` | Float64 | n_went over n_went plus n_held; null when the group has neither. |
| `extra_rate_went` | Float64 | Share of went possessions whose offense got the ball back after the opponent's possession. |
| `extra_rate_held` | Float64 | Share of held possessions whose offense got the ball back after the opponent's possession. |
| `extra_rate_1s_went` | Float64 | As extra_rate_went, counting the ball back only with 1.0 s or more on its change clock. |
| `extra_rate_1s_held` | Float64 | As extra_rate_held, counting the ball back only with 1.0 s or more on its change clock. |
| `net_went` | Float64 | Mean sequence_net (the offense's rest-of-period points minus the defense's) of went possessions. |
| `net_held` | Float64 | Mean sequence_net of held possessions. |
| `net_other` | Float64 | Mean sequence_net of other possessions (a sensitivity; not in the comparison). |
| `net_diff` | Float64 | Went minus held sequence_net within 1-second change_clock bins ((b - 1, b]), averaged with each bin weighted by its went plus held count. Early turnovers and foul trips are other, so not in it. Descriptive, not the value of going 2-for-1. |
| `net_diff_lo` | Float64 | Lower end of net_diff's interval (90% by default) from a bootstrap that resamples whole games. |
| `net_diff_hi` | Float64 | Upper end of net_diff's interval (90% by default) from a bootstrap that resamples whole games. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a needed column is missing, `n_boot` is below 1, or `ci` is not strictly between 0 and 1. |

**Example**

```python
from sportsdataverse.nba.nba_possession_flags import two_for_one_summary
# poss: add_possession_flags then add_two_for_one_flags, plus a season column
print(two_for_one_summary(poss, by=("season",)))

# Per team

two_for_one_summary(poss).sort("go_rate", descending=True).head()
```

### xpoints_baseline {#xpoints_baseline}

`xpoints_baseline(league_avgs: 'pl.DataFrame') -> 'pl.DataFrame'`

League-average FG% baseline table keyed by the three shot-zone columns.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `league_avgs` | `DataFrame` |  | The `LeagueAverages` result set from `nba_stats_shotchartdetail` (`ShotChartLineupLeagueAverage` from `nba_stats_shotchartlineupdetail`, same columns: `shot_zone_basic` / `shot_zone_area` / `shot_zone_range` / `fga` / `fgm` / `fg_pct`). |

**Returns**

One row per `(shot_zone_basic, shot_zone_area, shot_zone_range)`: `... base_fg_pct:Float64, is_three:Boolean` (`is_three` = the basic zone names a three). Empty input returns the zero-row schema.

| col_name | type | description |
|---|---|---|
| `shot_zone_basic` | String | Shot zone (e.g. 'Restricted Area', 'Mid-Range', 'Above the Break 3'). |
| `shot_zone_area` | String | Shot zone area ('Left Side', 'Right Side', 'Center'). |
| `shot_zone_range` | String | Shot zone range ('Less Than 8 ft.', '8-16 ft.', '16-24 ft.', etc.). |
| `base_fg_pct` | Float64 | League-average field goal percentage for the shot zone, taken from `fg_pct` in the provider's league averages. |
| `is_three` | Boolean | Whether the zone counts as a three-point zone, true when the basic zone name contains "3" (e.g., "Above the Break 3", "Left Corner 3"). |

**Example**

```python
from sportsdataverse.nba import nba_stats
from sportsdataverse.nba.nba_shot_value import xpoints_baseline
base = xpoints_baseline(league_avgs)
```

### zone_value_map {#zone_value_map}

`zone_value_map(scored_shots: 'pl.DataFrame', *, return_as_pandas: 'bool' = False) -> "'Union[pl.DataFrame, pd.DataFrame]'"`

Per-player per-zone value map: points and expected points per shot.

Collapses `shot_zone_basic` to a canonical zone via `ZONE_COLLAPSE`
(the two corner-3 zones merge) and aggregates realized vs expected points
per shot in each zone.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `scored_shots` | `DataFrame` |  | `score_shot_xpoints` output (needs `player_id`, `shot_zone_basic`, `shot_made_flag`, `actual_points`, `xpoints`). |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One row per `(player_id, zone)`: `player_id:Int64, zone:Utf8, att:Int64, makes:Int64, pts:Float64, pps:Float64, xpps:Float64, pps_above_expected:Float64` (`pps` = points per shot, `xpps` = expected). Empty input returns the zero-row schema.

No returns table is published for this function: no capture: its input is stats.nba.com shot-chart detail (shot zones and types), which answers HTTP 403 to the datacenter IP the docs are built on and is not in the raw store.

**Example**

```python
import polars as pl
from sportsdataverse.nba.nba_shot_value import score_shot_xpoints, zone_value_map
zmap = zone_value_map(score_shot_xpoints(shots, league_avgs))

# Pipeline next step (one line)

zmap.filter(pl.col("zone") == "corner_3").sort("pps_above_expected", descending=True)
```

---
title: "Package — additional Python functions — Analytics: rolling_windows–sleeper_fantasy"
sidebar_label: "Analytics: rolling_windows–sleeper_fantasy"
sidebar_position: 16
description: "Package — additional Python functions — Analytics: rolling_windows–sleeper_fantasy — function reference in sdv-py, the SportsDataverse Python package."
---
# Package — additional Python functions — Analytics: rolling_windows–sleeper_fantasy

### rolling_windows {#rolling_windows}

`rolling_windows(events: 'pl.DataFrame', season: 'int', windows: 'dict[str, tuple[int, ...]] | None' = None) -> 'pl.DataFrame'`

Rolling-window form for every entity with an event in `season`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `events` | `DataFrame` |  | an `EVENT_SCHEMA` frame covering every season up to `season` (the career history the baselines read). |
| `season` | `int` |  | the season the rows describe; later seasons in `events` are ignored. |
| `windows` | `dict[str, tuple[int, ...]] \| None` | `None` | `{window_unit: (sizes...)}`; defaults to `WINDOWS`. |

**Returns**

one row per (entity, unit, metric, window size), `OUTPUT_SCHEMA`. Null / NaN event values are dropped before any window is computed. Columns: * `cur`: the mean of the entity's last `window_n` events through `season`. * `prev`: the mean of the `window_n` events immediately before `cur`'s window; null unless a full window of earlier history exists. * `season_start`: the mean of the `window_n` events immediately before season `season` started -- i.e. the entity's form entering the season, not counting any event actually played in `season`. * `career_baseline`: the mean of every event before `cur`'s window, including earlier events within `season` itself; null unless at least one full window of history precedes it. * `qualified`: `True` iff `n == window_n` -- the window is fully populated (not padded by a short career). Consumers building a "hottest" list should filter on this first. * `team_id` / `entity_name`: taken from the entity's single latest event through `season`, so a player who changed teams mid-season is labeled with their current team. * `delta_prev_rank`: 1 = biggest riser, ties share the lowest rank; null unless `qualified` and `prev` exists.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season the rolling-window rows describe; events from later seasons are ignored, while earlier seasons supply the history the baselines read. |
| `entity_type` | String | Kind of entity the alias record points at (e.g., "team", "player", "league"). |
| `entity_id` | String | Composite Yahoo id this editorial row was keyed under, surfaced from the collection map key (e.g., "ncaaf.g.202509200023" for a game, "ncaaf.t.29" for a team); always carried as Utf8. |
| `entity_name` | String | Display name of the entity, taken from its single latest event through the season. |
| `team_id` | String | Team id as text, taken from the entity's single latest event through the season. A player who changed teams mid-season carries their current team; in the football adapter this is the possessing team. |
| `metric` | String | Per-event measure being averaged (e.g., "epa" or "success_rate"). |
| `window_unit` | String | Kind of event the window counts (e.g., "dropback", "target", "carry"). Window sizes are measured in events of this unit. |
| `window_n` | Int64 | Window size: the number of the entity's events of this unit that each mean is meant to cover. |
| `cur` | Float64 | Mean metric value over the entity's last window_n events through the season. It covers fewer events when the entity's history is shorter; see n. |
| `prev` | Float64 | Mean metric value over the window_n events immediately before cur's window. Null unless a full window of earlier history exists. |
| `season_start` | Float64 | Mean metric value over the window_n events immediately before the season began, i.e. the entity's form entering the season. Null unless a full window of pre-season history exists. |
| `career_baseline` | Float64 | Mean metric value over every event before cur's window, including earlier events within the season itself. Null unless at least window_n such events exist. |
| `delta_prev` | Float64 | Change from the previous window: cur minus prev, rounded to 12 decimal places; null when prev is null. |
| `delta_season` | Float64 | Change from the entering-season form: cur minus season_start, rounded to 12 decimal places; null when season_start is null. |
| `delta_career` | Float64 | Change from the career baseline: cur minus career_baseline, rounded to 12 decimal places; null when career_baseline is null. |
| `delta_prev_rank` | Int64 | Rank of delta_prev in descending order within the row's ranking group (1 = biggest riser); ties share the lowest rank. Null unless the window is fully populated and prev exists. |
| `n` | Int64 | Number of events actually in cur's window; it is at most window_n. |
| `qualified` | Boolean | True when n equals window_n, meaning the current window is fully populated rather than shortened by a short history. |
| `last_event_date` | Date | Date of the entity's latest event of this unit through the season, taken from the entity's single latest event. |
| `as_of_date` | Date | Latest event date across all entities in the season, i.e. the date the whole table is current through. |

**Example**

```python
import polars as pl
from sportsdataverse.cfb import load_cfb_pbp, load_cfb_schedule
from sportsdataverse.analytics.rolling_windows import FOOTBALL_PBP_COLUMNS, football_events, rolling_windows

pbp = load_cfb_pbp(2024).select(FOOTBALL_PBP_COLUMNS)
sched = load_cfb_schedule(2024)
game_dates = sched.select(
    pl.col("game_id").cast(pl.Int64),
    game_date=pl.col("start_date")
    .str.to_datetime(time_zone="UTC")
    .dt.convert_time_zone("America/New_York")
    .dt.date(),
)
ev = football_events(pbp, game_dates)
rw = rolling_windows(ev, 2024)
rw.filter(pl.col("window_unit") == "dropback").head()

# Pipeline next step (one line)

rw.filter(pl.col("qualified") & (pl.col("delta_prev_rank") == 1)).select(
    "entity_name", "window_unit", "window_n"
)
```

### shot_attempts {#shot_attempts}

`shot_attempts(shots: 'pl.DataFrame', league: 'str' = 'nba') -> 'pl.DataFrame'`

`fg_pct_by_shot_distance` attempts from released `{nba,wnba}_stats_shots`.

Regular-season (`season_type_id` `"2"`) and playoff (`"4"`) shots; success =
`shot_result == "Made"`; player = the shooter (stats.nba `person_id`); no EPA. A frame without
`season_type_id` (every WNBA file) gets it from the third digit of `game_id`.

The distance binned is the exact release distance from the legacy coordinates,
`sqrt(x_legacy^2 + y_legacy^2) / 10` feet (tenths of a foot, rim at the origin, the
same on the NBA and WNBA feeds), not the feed's `shot_distance`: stats.nba
`playbyplayv3` reports `shot_distance` 0 for every three released under 23.5 ft
(15,378 NBA corner threes in 2025-26; most WNBA threes before the 2013 line move),
which put them in the 0-1 ft bucket and emptied 22-24 ft, and its whole-foot
rounding shifts every other bucket by half a foot. `shot_distance` is used only
when a coordinate is null.

Through 2009-10 (the WNBA: 2010) a fifth to a third of the attempts carry no location and sit at
`(0, 0)`. The jumpers, hooks and threes among them are left out. The dunks, layups and tip-ins stay
at 0 ft, so in those seasons the 0-1 ft bucket means "at the rim, distance not recorded" and the
1-4 ft buckets are short of the same shots: compare them with later seasons only as one 0-4 ft group.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `shots` | `DataFrame` |  | `load_{nba,wnba}_stats_shots` rows, any number of seasons (project to `SHOT_ATTEMPT_COLUMNS`; the WNBA files lack `season_type_id`). |
| `league` | `str` | `'nba'` | `"nba"` (default) or `"wnba"` -- which stats site the ids come from; stamps `id_source` `nba_stats` / `wnba_stats`. |

**Returns**

one row per shot, `ATTEMPT_SCHEMA`; `season` is the asset's key (END year for the NBA).

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season of the play or shot, keyed as the source asset keys it. |
| `metric` | String | Curve the attempt feeds (a key of metric_curves.BUCKET_EDGES). |
| `player_id` | String | stats.nba person_id (text) of the shooter. |
| `player_name` | String | Name of the credited player as the source carries it; null when no player is credited. |
| `team_id` | String | stats.nba team_id (text) of the shooting team. |
| `team_name` | String | Shooting team's tricode from the shot row (team_tricode). |
| `down` | Int64 | Down of the play (1-4) for success_by_down_distance; null for every other metric. |
| `x` | Float64 | Shot distance in feet, as stats.nba records it. |
| `success` | Boolean | Whether the attempt succeeded: a make, a completion, an EPA success, a fourth-down conversion or a made shot. |
| `epa` | Float64 | Always null: shots carry no EPA. |
| `id_source` | String | "nba_stats" or "wnba_stats" per the league argument: the stats site whose person_id and team_id the row carries. |

**Raises**

| Exception | Description |
|---|---|
| `TypeError` | An id column is float. |
| `ValueError` | `league` is not `"nba"` or `"wnba"`. |

**Example**

```python
import polars as pl
from sportsdataverse.nba import load_nba_stats_shots
from sportsdataverse.analytics.metric_curves import SHOT_ATTEMPT_COLUMNS, metric_curves, shot_attempts

shots = load_nba_stats_shots([2024]).select(SHOT_ATTEMPT_COLUMNS)
curves = metric_curves(shot_attempts(shots), "nba")
curves.filter((pl.col("entity_type") == "player") & (pl.col("entity_id") == "201939"))
```

### shot_events {#shot_events}

`shot_events(shots: 'pl.DataFrame', game_dates: 'pl.DataFrame') -> 'pl.DataFrame'`

Field-goal-attempt events from released `{nba,wnba}_stats_shots`.

Population: regular-season (`season_type_id` `"2"`) and playoff (`"4"`) shots,
the population `sportsdataverse.analytics.metric_curves.shot_attempts` keeps; play-in
and NBA Cup final games do not count. Every attempt is an `fga` event (metric
`fg_pct`); a three-point attempt is also an `fg3a` event (metric `fg3_pct`).
`value` is 1.0 for a make, 0.0 for a miss. `seq` orders a game's shots by
period, then game clock running down, then the provider's row order.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `shots` | `DataFrame` |  | released shots, any number of seasons (project to `SHOT_COLUMNS`; the WNBA files lack `season_type_id`, which is then read from `game_id`). `season` is the asset's key: the ENDING year for the NBA, the calendar year for the WNBA. |
| `game_dates` | `DataFrame` |  | `game_id` (text, `"0022400007"`) and `game_date` (date) for every game in `shots`. |

**Returns**

one row per attempt x unit, `EVENT_SCHEMA`. `entity_id` is the stats.nba / stats.wnba `person_id`, not an ESPN id; `entity_name` is the provider's name, which is the family name only (`"Curry"`).

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season key of the released shot data: the ending year of the season for the NBA, the calendar year for the WNBA. |
| `entity_type` | String | Kind of entity the alias record points at (e.g., "team", "player", "league"). |
| `entity_id` | String | Composite Yahoo id this editorial row was keyed under, surfaced from the collection map key (e.g., "ncaaf.g.202509200023" for a game, "ncaaf.t.29" for a team); always carried as Utf8. |
| `entity_name` | String | Shooter's name as the stats provider gives it, which is the family name only (e.g., "Curry"). |
| `team_id` | String | Stats-provider team id of the shooter's team for this attempt, stored as text. |
| `window_unit` | String | Event unit the row counts toward: "fga" for every field-goal attempt, "fg3a" for a three-point attempt. A three-point attempt appears once under each unit. |
| `metric` | String | Rate metric the event feeds: "fg_pct" for "fga" rows, "fg3_pct" for "fg3a" rows. |
| `game_id` | String | Stats-provider game id as text (e.g., "0022400007"). Covers regular-season and playoff games only. |
| `event_date` | Date | Calendar date of the game the shot was taken in, joined from the game-dates table. |
| `seq` | Int64 | Zero-based order of the shot within its game: sorted by period, then by time left on the game clock counting down, then by the provider's row order. |
| `value` | Float64 | Shot outcome as a number: 1.0 for a made attempt, 0.0 for a miss. |

**Raises**

| Exception | Description |
|---|---|
| `TypeError` | `person_id` or `team_id` is float. |
| `ValueError` | A shot's game has no `game_date`, or `game_dates` has a duplicate `game_id`. |

**Example**

```python
import polars as pl
from sportsdataverse.nba import load_nba_stats_schedules, load_nba_stats_shots
from sportsdataverse.analytics.rolling_windows import SHOT_COLUMNS, rolling_windows, shot_events

shots = load_nba_stats_shots([2024, 2025]).select(SHOT_COLUMNS)
sched = load_nba_stats_schedules([2024, 2025])
game_dates = sched.select("game_id", pl.col("game_date").str.slice(0, 10).str.to_date())
ev = shot_events(shots, game_dates.unique("game_id"))
rw = rolling_windows(ev, 2025)

# Pipeline next step (one line)

rw.filter((pl.col("window_unit") == "fg3a") & pl.col("qualified")).sort("delta_prev_rank")
```

### sleeper_fantasy_season {#sleeper_fantasy_season}

`sleeper_fantasy_season(league_id: 'str', **kwargs: 'Any') -> 'FantasySeason'`

Fetch a Sleeper league's regular season (three requests, plus one per week).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `league_id` | `str` |  | Sleeper league id, the number in the league page's URL. |

**Returns**

The league's regular season. A league with no playoffs set is read through its last scored week.

**Raises**

| Exception | Description |
|---|---|
| `NoDataError` | No such league, or it has no matchups yet. |
| `AssetFetchError` | A fetch failed. |

**Example**

```python
from sportsdataverse.analytics.fantasy_luck import fantasy_playoff_odds, sleeper_fantasy_season

league = sleeper_fantasy_season("289646328504385536")
fantasy_playoff_odds(league, seed=1)
```

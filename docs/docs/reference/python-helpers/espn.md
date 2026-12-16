---
title: "Package — additional Python functions — ESPN"
sidebar_label: "ESPN"
sidebar_position: 1
description: "Package — additional Python functions — ESPN — function reference in sdv-py, the SportsDataverse Python package."
---
# Package — additional Python functions — ESPN

### espn_coaches_snapshot {#espn_coaches_snapshot}

`espn_coaches_snapshot(league: 'str', *, season: 'Optional[int]' = None, as_of_date: 'Optional[date]' = None, request_delay: 'Optional[float]' = None, return_as_pandas: 'bool' = False) -> 'Any'`

Fetch a season's head coaches: the Core v2 list, then each coach's `$ref` in turn.

The list is `$ref`-only, so a league costs one request per coach plus the list (NFL 33,
MBB 382 on 2026-12-15). The dereferences run **sequentially**, `request_delay` apart,
because Core v2 answers aggressive polling with 403. A coach whose fetch fails is named in
one warning and the rest are kept.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `league` | `str` |  | League slug; see `ESPN_COACH_LEAGUES`. |
| `season` | `Optional[int]` | `None` | Season to list; defaults to the season ESPN's league object calls current (one extra request). |
| `as_of_date` | `Optional[date]` | `None` | Observation date stamped on every row; defaults to today (UTC). |
| `request_delay` | `Optional[float]` | `None` | Seconds between Core v2 requests; defaults to the `SDV_PY_ESPN_CORE_DELAY` environment variable, else 0.5. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One frame with `COACH_SNAPSHOT_SCHEMA`'s columns.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If the league slug is not one ESPN snapshots know (before any request). The host answering HTTP 400 / 422 also raises `ValueError`, and ends the snapshot. |
| `AssetFetchError` | The season lookup or the coach list failed, the league object had no `season.year`, or every dereference failed (when only some fail, one warning names them and the rest are kept). `NoDataError` when it was a 404. |

**Example**

```python
from sportsdataverse.espn_snapshots import espn_coaches_snapshot
df = espn_coaches_snapshot("nfl")
```

### espn_depthcharts_snapshot {#espn_depthcharts_snapshot}

`espn_depthcharts_snapshot(league: 'str', *, team_ids: 'Optional[Sequence[Union[str, int]]]' = None, as_of_date: 'Optional[date]' = None, request_delay: 'float' = 1.5, return_as_pandas: 'bool' = False) -> 'Any'`

Fetch today's depth chart for every team in a league, stamped with the date.

Unlike `injuries`, this endpoint is **per team**, so a league costs one
request per team -- NFL 32, NBA 30, MLB 30, NHL 32. Requests are issued
**sequentially** with `request_delay` seconds between them because ESPN
answers aggressive polling with 403.

A team that publishes no depth chart contributes zero rows rather than a
null-filled placeholder, so an empty observation can never be counted or
persisted as data.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `league` | `str` |  | League slug; see `ESPN_DEPTHCHART_LEAGUES`. |
| `team_ids` | `Optional[Sequence[Union[str, int]]]` | `None` | Teams to fetch. Defaults to every team from `espn_{league}_teams()` (one extra request). |
| `as_of_date` | `Optional[date]` | `None` | Observation date stamped on every row; defaults to today (UTC). |
| `request_delay` | `float` | `1.5` | Seconds to sleep between team requests. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One frame with `DEPTHCHART_SNAPSHOT_SCHEMA`'s columns, long over team.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If the league has no `espn_{league}_team_depthcharts` wrapper, or if `team_ids` was not supplied and `espn_{league}_teams()` returned no teams -- an empty directory is an upstream outage, and reporting it as zero rows would be indistinguishable from a league ESPN publishes no depth chart for. Passing `team_ids=[]` explicitly is a no-op, not an error. |

**Example**

```python
from sportsdataverse.espn_snapshots import espn_depthcharts_snapshot
df = espn_depthcharts_snapshot("nfl")

# Two teams only

df = espn_depthcharts_snapshot("nba", team_ids=[1, 2])
```

### espn_event_odds_snapshot {#espn_event_odds_snapshot}

`espn_event_odds_snapshot(leagues: 'Union[str, Sequence[str]]' = ('nfl', 'nba', 'wnba', 'nhl', 'mlb', 'cfb', 'mbb', 'wbb'), *, start_date: 'Optional[date]' = None, days: 'int' = 7, as_of_date: 'Optional[date]' = None, request_delay: 'float' = 1.5, return_as_pandas: 'bool' = False) -> 'Any'`

Fetch the scoreboard odds for `start_date` .. `start_date + days` in each league.

ESPN rejected the `dates=YYYYMMDD-YYYYMMDD` range with HTTP 400 for every league on
2026-12-15, so each date is one request: `len(leagues) * (days + 1)` requests in all
(64 for all eight leagues at the default), sequential and `request_delay` apart. The
default eight-day window reaches the next NFL game week in season. An event listed on two dates is
kept once per provider.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `leagues` | `Union[str, Sequence[str]]` | `('nfl', 'nba', 'wnba', 'nhl', 'mlb', 'cfb', 'mbb', 'wbb')` | One league slug or a sequence; defaults to `ESPN_EVENT_ODDS_LEAGUES`. |
| `start_date` | `Optional[date]` | `None` | First scoreboard date; defaults to today in US Eastern time, the zone ESPN files scoreboard dates on. |
| `days` | `int` | `7` | Days after `start_date` to include. |
| `as_of_date` | `Optional[date]` | `None` | Observation date stamped on every row; defaults to today (UTC). |
| `request_delay` | `float` | `1.5` | Seconds to sleep between requests. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One frame with `EVENT_ODDS_SNAPSHOT_SCHEMA`'s columns, long over league.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a league slug is not one ESPN snapshots know, or `days` is negative (before any request). The host answering HTTP 400 / 422 also raises `ValueError`, and ends the snapshot. |
| `AssetFetchError` | Every request failed (the last error is raised; when only some fail, one warning names them and the rest are kept). `NoDataError` when it was a 404. |

**Example**

```python
from sportsdataverse.espn_snapshots import espn_event_odds_snapshot
df = espn_event_odds_snapshot("nfl")
```

### espn_futures_snapshot {#espn_futures_snapshot}

`espn_futures_snapshot(leagues: 'Union[str, Sequence[str]]' = ('nfl', 'nba', 'wnba', 'nhl', 'mlb', 'cfb', 'mbb', 'wbb'), *, season: 'Optional[int]' = None, as_of_date: 'Optional[date]' = None, request_delay: 'Optional[float]' = None, return_as_pandas: 'bool' = False) -> 'Any'`

Fetch the Core v2 futures markets for one or more leagues.

Markets come inline, so a league costs one request, plus one for its current season when
`season` is not given. Requests are sequential, `request_delay` apart.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `leagues` | `Union[str, Sequence[str]]` | `('nfl', 'nba', 'wnba', 'nhl', 'mlb', 'cfb', 'mbb', 'wbb')` | One league slug or a sequence; defaults to `ESPN_FUTURES_LEAGUES`. |
| `season` | `Optional[int]` | `None` | Season for every league; defaults to each league's current season. |
| `as_of_date` | `Optional[date]` | `None` | Observation date stamped on every row; defaults to today (UTC). |
| `request_delay` | `Optional[float]` | `None` | Seconds between Core v2 requests; defaults to the `SDV_PY_ESPN_CORE_DELAY` environment variable, else 0.5. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One frame with `FUTURES_SNAPSHOT_SCHEMA`'s columns, long over league.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a league slug is not one ESPN snapshots know (before any request). The host answering HTTP 400 / 422 also raises `ValueError`, and ends the snapshot. |
| `AssetFetchError` | Every request failed (the last error is raised; when only some fail, one warning names them and the rest are kept). `NoDataError` when it was a 404. |

**Example**

```python
from sportsdataverse.espn_snapshots import espn_futures_snapshot
df = espn_futures_snapshot(["nfl", "nba"])
```

### espn_injuries_snapshot {#espn_injuries_snapshot}

`espn_injuries_snapshot(leagues: 'Union[str, Sequence[str]]' = ('nfl', 'nba', 'wnba', 'nhl', 'mlb', 'cfb', 'mbb', 'wbb'), *, as_of_date: 'Optional[date]' = None, request_delay: 'float' = 1.5, return_as_pandas: 'bool' = False) -> 'Any'`

Fetch today's injury report for one or more leagues, stamped with the date.

One request per league, issued **sequentially** with `request_delay` seconds
between them: ESPN answers aggressive polling with 403, and this endpoint is
cheap enough (one call per league per day) that there is nothing to gain from
concurrency.

A league whose payload reports nothing contributes zero rows rather than a
null-filled placeholder row, so an empty observation can never be counted or
persisted as data.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `leagues` | `Union[str, Sequence[str]]` | `('nfl', 'nba', 'wnba', 'nhl', 'mlb', 'cfb', 'mbb', 'wbb')` | One league slug or a sequence of them; defaults to `ESPN_INJURY_LEAGUES`. |
| `as_of_date` | `Optional[date]` | `None` | Observation date stamped on every row; defaults to today (UTC). |
| `request_delay` | `float` | `1.5` | Seconds to sleep between league requests. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One frame with `INJURY_SNAPSHOT_SCHEMA`'s columns, long over league.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a league slug has no `espn_{league}_injuries` wrapper. |

**Example**

```python
df = espn_injuries_snapshot("nfl")

# Every league that reports injuries

df = espn_injuries_snapshot(["nfl", "nba", "nhl", "mlb", "wnba", "cfb"])
```

### espn_transactions_snapshot {#espn_transactions_snapshot}

`espn_transactions_snapshot(leagues: 'Union[str, Sequence[str]]' = ('nfl', 'nba', 'wnba', 'nhl', 'mlb'), *, as_of_date: 'Optional[date]' = None, request_delay: 'float' = 1.5, return_as_pandas: 'bool' = False) -> 'Any'`

Fetch the league `transactions` feed (500 rows a page) for one or more leagues.

Usually one request per league: page 1 spans weeks (NFL 40 days on 2026-12-15). While a
page's oldest row is not yet older than the day before `as_of_date` and the feed's
`pageIndex` is below its `pageCount`, the next page is read too, so a daily snapshot
misses no row. Requests (leagues and pages) are sequential, `request_delay` apart. A
failed later page keeps the pages already read, with a warning. Pages that overlap are
deduped on `transaction_key` and `description`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `leagues` | `Union[str, Sequence[str]]` | `('nfl', 'nba', 'wnba', 'nhl', 'mlb')` | One league slug or a sequence; defaults to `ESPN_TRANSACTION_LEAGUES`. |
| `as_of_date` | `Optional[date]` | `None` | Observation date stamped on every row; defaults to today (UTC). |
| `request_delay` | `float` | `1.5` | Seconds to sleep between requests (leagues and pages). |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One frame with `TRANSACTION_SNAPSHOT_SCHEMA`'s columns, long over league.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a league slug is not one ESPN snapshots know (before any request). The host answering HTTP 400 / 422 also raises `ValueError`, and ends the snapshot. |
| `AssetFetchError` | Every request failed (the last error is raised; when only some fail, one warning names them and the rest are kept). `NoDataError` when it was a 404. |

**Example**

```python
from sportsdataverse.espn_snapshots import espn_transactions_snapshot
df = espn_transactions_snapshot()
```

### pregame_state_as_of {#pregame_state_as_of}

`pregame_state_as_of(snapshots: 'Any', t: 'datetime | pl.Expr') -> 'Any'`

Keep the snapshot rows that were known at decision time `t`.

A snapshot table stores each observed state as an interval: `valid_from` is the first
capture that showed it, `valid_to` the first capture that no longer did (null while it
is still current). A state is known at `t` iff `valid_from <= t < valid_to`, with a
null `valid_to` read as open-ended. A row whose `valid_from` is after `t` is never
returned, so a model that reads only this function's output cannot see a starter or an
injury published after its decision time. The intervals already carry their end, so this
is a filter, not an as-of join.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `snapshots` | `Any` |  | A polars `DataFrame` or `LazyFrame` with timezone-aware `valid_from` and `valid_to` datetime columns (any zone; compared as UTC instants), such as the `nhl_pregame_snapshots` release. |
| `t` | `datetime \| Expr` |  | The decision time. A timezone-aware `datetime` applies one time to every row; a `pl.Expr` gives each row its own, for example puck drop minus three hours after a join to the schedule. The expression must also be timezone-aware. |

**Returns**

The rows of `snapshots` valid at `t`, with the input's columns and frame type.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If `valid_from` or `valid_to` is missing, or `t` is a naive `datetime` (a naive time compared with a UTC column is a silent offset bug). A naive `valid_from` / `valid_to` column or `pl.Expr` raises polars' own error. |

**Example**

```python
from datetime import datetime, timedelta, timezone
import polars as pl
from sportsdataverse.espn_snapshots import pregame_state_as_of
from sportsdataverse.nhl import load_nhl_pregame_snapshots

snapshots = load_nhl_pregame_snapshots(seasons=2027)
t = datetime(2026, 11, 26, 0, 0, tzinfo=timezone.utc) - timedelta(hours=3)
known = pregame_state_as_of(snapshots, t)

# Each game's own lead, puck drop minus three hours

known = pregame_state_as_of(snapshots, pl.col("start_time_utc") - pl.duration(hours=3))
```

### xfl_pbp {#xfl_pbp}

`xfl_pbp(game_id: 'Union[str, int]', *, return_as_pandas: 'bool' = False) -> "Union[pl.DataFrame, 'pd.DataFrame']"`

Enriched XFL play-by-play (EP/EPA/WP/WPA/CP/CPOE).

Fetches the ESPN game summary, unrolls its drives into an nflverse-shape
frame, and scores it with the same parity-validated NFL EP/WP pipeline
used league-wide (see
`sportsdataverse.football.spring_football_ep_wp`).

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `game_id` | `Union[str, int]` |  | ESPN XFL event id. |
| `return_as_pandas` | `bool` | `False` | When `True`, return a `pandas.DataFrame`. |

**Returns**

One row per play with `ep`/`epa`/`wp`/`wpa`/`cp`/`cpoe` and the other `enrich_nfl_pbp` output columns. Zero rows for a game ESPN has no play-by-play for.

| col_name | type | description |
|---|---|---|
| `defteam` | String |  |
| `defteam_score` | Int64 |  |
| `defteam_timeouts_remaining` | Int64 |  |
| `dome` | Int64 |  |
| `down` | Int64 |  |
| `game_half` | String |  |
| `game_id` | String |  |
| `game_seconds_remaining` | Float64 |  |
| `half_seconds_remaining` | Float64 |  |
| `home` | Int64 |  |
| `home_team` | String |  |
| `outdoors` | Int64 |  |
| `play_id` | String |  |
| `posteam` | String |  |
| `posteam_score` | Int64 |  |
| `posteam_timeouts_remaining` | Int64 |  |
| `receive_2h_ko` | Int64 |  |
| `retractable` | Int64 |  |
| `roof` | String |  |
| `score_differential` | Int64 |  |
| `season` | Int64 |  |
| `spread_line` | Float64 |  |
| `yardline_100` | Int64 |  |
| `ydstogo` | Int64 |  |
| `air_yards` | Float64 |  |
| `kickoff_attempt` | Int64 |  |
| `play_type` | String |  |
| `qtr` | Int64 |  |
| `ep` | Float64 |  |
| `td_prob` | Float64 |  |
| `opp_td_prob` | Float64 |  |
| `fg_prob` | Float64 |  |
| `opp_fg_prob` | Float64 |  |
| `safety_prob` | Float64 |  |
| `opp_safety_prob` | Float64 |  |
| `no_score_prob` | Float64 |  |
| `epa` | Float64 |  |
| `qb_epa` | Float64 |  |
| `air_epa` | Float64 |  |
| `yac_epa` | Float64 |  |
| `comp_air_epa` | Float64 |  |
| `comp_yac_epa` | Float64 |  |
| `total_home_comp_air_epa` | Float64 |  |
| `total_away_comp_air_epa` | Float64 |  |
| `total_home_comp_yac_epa` | Float64 |  |
| `total_away_comp_yac_epa` | Float64 |  |
| `total_home_raw_air_epa` | Float64 |  |
| `total_away_raw_air_epa` | Float64 |  |
| `total_home_raw_yac_epa` | Float64 |  |
| `total_away_raw_yac_epa` | Float64 |  |
| `posteam_spread` | Float64 |  |
| `elapsed_share` | Float64 |  |
| `spread_time` | Float64 |  |
| `Diff_Time_Ratio` | Float64 |  |
| `wp` | Float64 |  |
| `vegas_wp` | Float64 |  |
| `home_wp` | Float64 |  |
| `away_wp` | Float64 |  |
| `def_wp` | Float64 |  |
| `vegas_home_wpa` | Float64 |  |
| `vegas_wpa` | Float64 |  |
| `wpa` | Float64 |  |
| `air_wpa` | Float64 |  |
| `yac_wpa` | Float64 |  |
| `comp_air_wpa` | Float64 |  |
| `comp_yac_wpa` | Float64 |  |
| `total_home_comp_air_wpa` | Float64 |  |
| `total_away_comp_air_wpa` | Float64 |  |
| `total_home_comp_yac_wpa` | Float64 |  |
| `total_away_comp_yac_wpa` | Float64 |  |
| `total_home_raw_air_wpa` | Float64 |  |
| `total_away_raw_air_wpa` | Float64 |  |
| `total_home_raw_yac_wpa` | Float64 |  |
| `total_away_raw_yac_wpa` | Float64 |  |
| `cp` | Float64 |  |
| `cpoe` | Float64 |  |
| `xpass` | Float64 |  |
| `pass_oe` | Float64 |  |
| `xyac_epa` | Float64 |  |
| `xyac_mean_yardage` | Float64 |  |
| `xyac_median_yardage` | Float64 |  |
| `xyac_success` | Float64 |  |
| `xyac_fd` | Float64 |  |
| `home_opening_kickoff` | Float64 |  |
| `go_wp` | Float64 |  |
| `first_down_prob` | Float64 |  |
| `wp_succeed` | Float64 |  |
| `wp_fail` | Float64 |  |
| `fg_make_prob` | Float64 |  |
| `make_fg_wp` | Float64 |  |
| `miss_fg_wp` | Float64 |  |
| `fg_wp` | Float64 |  |
| `punt_wp` | Float64 |  |
| `go_boost` | Float64 |  |
| `go_wp_diff` | Float64 |  |
| `punt_wp_diff` | Float64 |  |
| `fg_wp_diff` | Float64 |  |
| `fourth_down_recommendation` | String |  |

**Example**

```python
from sportsdataverse.football.xfl import xfl_pbp

df = xfl_pbp("401517780")
print(df.select("play_id", "epa", "wp").head())
```

### yahoo_injuries_snapshot {#yahoo_injuries_snapshot}

`yahoo_injuries_snapshot(leagues: 'Union[str, Sequence[str]]' = ('nfl',), *, as_of_date: 'Optional[date]' = None, request_delay: 'float' = 1.5, return_as_pandas: 'bool' = False) -> 'Any'`

Fetch Yahoo's league injury report for one or more leagues (one request each).

Measured on 2026-12-15 for `nfl` only (32 teams, 459 players); other leagues use the same
persisted query with Yahoo's league key and are unverified.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `leagues` | `Union[str, Sequence[str]]` | `('nfl',)` | One league slug or a sequence; defaults to `("nfl",)`. |
| `as_of_date` | `Optional[date]` | `None` | Observation date stamped on every row; defaults to today (UTC). |
| `request_delay` | `float` | `1.5` | Seconds to sleep between league requests. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One frame with `YAHOO_INJURY_SNAPSHOT_SCHEMA`'s columns, long over league.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a league slug has no Yahoo league key (before any request). The host answering HTTP 400 / 422 also raises `ValueError`, and ends the snapshot. |
| `AssetFetchError` | Every request failed (the last error is raised; when only some fail, one warning names them and the rest are kept). `NoDataError` when it was a 404. |

**Example**

```python
from sportsdataverse.espn_snapshots import yahoo_injuries_snapshot
df = yahoo_injuries_snapshot("nfl")
```

### yahoo_odds_snapshot {#yahoo_odds_snapshot}

`yahoo_odds_snapshot(leagues: 'Union[str, Sequence[str]]' = ('nfl', 'nba'), *, as_of_date: 'Optional[date]' = None, request_delay: 'float' = 1.5, return_as_pandas: 'bool' = False) -> 'Any'`

Fetch Yahoo's playbook game odds for one or more leagues (one request each).

With no date argument Yahoo serves its current slate: on 2026-12-15 `nfl` returned the
15 games of the week just played (all `FINAL`, 90 bets) and `nba` the 2 games that
night (`PREGAME`). Other leagues are unverified.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `leagues` | `Union[str, Sequence[str]]` | `('nfl', 'nba')` | One league slug or a sequence; defaults to `("nfl", "nba")`. |
| `as_of_date` | `Optional[date]` | `None` | Observation date stamped on every row; defaults to today (UTC). |
| `request_delay` | `float` | `1.5` | Seconds to sleep between league requests. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One frame with `YAHOO_ODDS_SNAPSHOT_SCHEMA`'s columns, long over league.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a league slug has no Yahoo league key (before any request). The host answering HTTP 400 / 422 also raises `ValueError`, and ends the snapshot. |
| `AssetFetchError` | Every request failed (the last error is raised; when only some fail, one warning names them and the rest are kept). `NoDataError` when it was a 404. |

**Example**

```python
from sportsdataverse.espn_snapshots import yahoo_odds_snapshot
df = yahoo_odds_snapshot("nba")
```

### yahoo_transactions_snapshot {#yahoo_transactions_snapshot}

`yahoo_transactions_snapshot(league: 'str', yahoo_team_ids: 'Union[str, Sequence[str]]', *, as_of_date: 'Optional[date]' = None, request_delay: 'float' = 1.5, return_as_pandas: 'bool' = False) -> 'Any'`

Fetch Yahoo's per-team transaction pages for the given teams.

Yahoo has no league-level transaction feed: each team is one request (NFL 32, ~186 KB and
the whole season each), sequential and `request_delay` apart. The ESPN league feed
(`espn_transactions_snapshot`) is one request per league, so this is the costlier
second source; the caller decides whether to run it daily.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `league` | `str` |  | League slug (`nfl`, `nba`, ...). |
| `yahoo_team_ids` | `Union[str, Sequence[str]]` |  | One Yahoo team id (`nfl.t.22`) or a sequence of them. |
| `as_of_date` | `Optional[date]` | `None` | Observation date stamped on every row; defaults to today (UTC). |
| `request_delay` | `float` | `1.5` | Seconds to sleep between team requests. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One frame with `YAHOO_TRANSACTION_SNAPSHOT_SCHEMA`'s columns, long over team.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If the league slug has no Yahoo league key (before any request). The host answering HTTP 400 / 422 also raises `ValueError`, and ends the snapshot. |
| `AssetFetchError` | Every request failed (the last error is raised; when only some fail, one warning names them and the rest are kept). `NoDataError` when it was a 404. |

**Example**

```python
from sportsdataverse.espn_snapshots import yahoo_transactions_snapshot
df = yahoo_transactions_snapshot("nfl", [f"nfl.t.{n}" for n in range(1, 35) if n not in (31, 32)])
```

---
title: "Package — additional Python functions — Yahoo Sports Shangrila"
sidebar_label: "Yahoo Sports Shangrila"
sidebar_position: 10
description: "Package — additional Python functions — Yahoo Sports Shangrila — function reference in sdv-py, the SportsDataverse Python package."
---
# Package — additional Python functions — Yahoo Sports Shangrila

### yahoo_injuries_snapshot {#yahoo_injuries_snapshot}

`yahoo_injuries_snapshot(leagues: 'str | Sequence[str]' = ('nfl',), *, as_of_date: 'date | None' = None, request_delay: 'float' = 1.5, return_as_pandas: 'bool' = False) -> 'Any'`

Fetch Yahoo's league injury report for one or more leagues (one request each).

Measured on 2026-12-15 for `nfl` only (32 teams, 459 players); other leagues use the same
persisted query with Yahoo's league key and are unverified.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `leagues` | `str \| Sequence[str]` | `('nfl',)` | One league slug or a sequence; defaults to `("nfl",)`. |
| `as_of_date` | `date \| None` | `None` | Observation date stamped on every row; defaults to today (UTC). |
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
from sportsdataverse.yahoo_snapshots import yahoo_injuries_snapshot
df = yahoo_injuries_snapshot("nfl")
```

### yahoo_odds_snapshot {#yahoo_odds_snapshot}

`yahoo_odds_snapshot(leagues: 'str | Sequence[str]' = ('nfl', 'nba'), *, as_of_date: 'date | None' = None, request_delay: 'float' = 1.5, return_as_pandas: 'bool' = False) -> 'Any'`

Fetch Yahoo's playbook game odds for one or more leagues (one request each).

With no date argument Yahoo serves its current slate: on 2026-12-15 `nfl` returned the
15 games of the week just played (all `FINAL`, 90 bets) and `nba` the 2 games that
night (`PREGAME`). Other leagues are unverified.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `leagues` | `str \| Sequence[str]` | `('nfl', 'nba')` | One league slug or a sequence; defaults to `("nfl", "nba")`. |
| `as_of_date` | `date \| None` | `None` | Observation date stamped on every row; defaults to today (UTC). |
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
from sportsdataverse.yahoo_snapshots import yahoo_odds_snapshot
df = yahoo_odds_snapshot("nba")
```

### yahoo_transactions_snapshot {#yahoo_transactions_snapshot}

`yahoo_transactions_snapshot(league: 'str', yahoo_team_ids: 'str | Sequence[str]', *, as_of_date: 'date | None' = None, request_delay: 'float' = 1.5, return_as_pandas: 'bool' = False) -> 'Any'`

Fetch Yahoo's per-team transaction pages for the given teams.

Yahoo has no league-level transaction feed: each team is one request (NFL 32, ~186 KB and
the whole season each), sequential and `request_delay` apart. The ESPN league feed
(`espn_transactions_snapshot`) is one request per league, so this is the costlier
second source; the caller decides whether to run it daily.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `league` | `str` |  | League slug (`nfl`, `nba`, ...). |
| `yahoo_team_ids` | `str \| Sequence[str]` |  | One Yahoo team id (`nfl.t.22`) or a sequence of them. |
| `as_of_date` | `date \| None` | `None` | Observation date stamped on every row; defaults to today (UTC). |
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
from sportsdataverse.yahoo_snapshots import yahoo_transactions_snapshot
df = yahoo_transactions_snapshot("nfl", [f"nfl.t.{n}" for n in range(1, 35) if n not in (31, 32)])
```

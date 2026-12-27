---
title: "Package — additional Python functions — ESPN"
sidebar_label: "ESPN"
sidebar_position: 1
description: "Package — additional Python functions — ESPN — function reference in sdv-py, the SportsDataverse Python package."
---
# Package — additional Python functions — ESPN

### espn_coaches_snapshot {#espn_coaches_snapshot}

`espn_coaches_snapshot(league: 'str', *, season: 'int | None' = None, as_of_date: 'date | None' = None, request_delay: 'float | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Fetch a season's head coaches: the Core v2 list, then each coach's `$ref` in turn.

The list is `$ref`-only, so a league costs one request per coach plus the list (NFL 33,
MBB 382 on 2026-12-15). The dereferences run **sequentially**, `request_delay` apart,
because Core v2 answers aggressive polling with 403. A coach whose fetch fails for any
reason (an HTTP 400 included) is skipped and the rest are kept; one
`CoachesSkippedWarning` carries the `coaches_skipped` count and the failed refs.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `league` | `str` |  | League slug; see `ESPN_COACH_LEAGUES`. |
| `season` | `int \| None` | `None` | Season to list; defaults to the season ESPN's league object calls current (one extra request). |
| `as_of_date` | `date \| None` | `None` | Observation date stamped on every row; defaults to today (UTC). |
| `request_delay` | `float \| None` | `None` | Seconds between Core v2 requests; defaults to the `SDV_PY_ESPN_CORE_DELAY` environment variable, else 0.5. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One frame with `COACH_SNAPSHOT_SCHEMA`'s columns.

| col_name | type | description |
|---|---|---|
| `as_of_date` | Date | Date assigned to this snapshot. Defaults to the UTC date of collection. |
| `league` | String | League slug used to select the ESPN feed. |
| `season` | Int64 | Season year requested for the coaching roster. |
| `coach_id` | Int64 | ESPN identifier for the coach. |
| `first_name` | String | Coach’s given name. |
| `last_name` | String | Coach’s family name. |
| `team_id` | Int64 | ESPN team identifier from the coach’s team reference. |
| `experience` | Int64 | Years of experience reported by ESPN for the coach. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If the league slug is not one ESPN snapshots know (before any request), or the season lookup or the coach list answered HTTP 400 / 422, or every dereference did (the last error). |
| `AssetFetchError` | The season lookup or the coach list failed, the league object had no `season.year`, or every dereference failed (the last error is raised). `NoDataError` when it was a 404 or an empty answer. |

**Example**

```python
from sportsdataverse.espn_daily_snapshots import espn_coaches_snapshot
df = espn_coaches_snapshot("nfl")
```

### espn_depthcharts_snapshot {#espn_depthcharts_snapshot}

`espn_depthcharts_snapshot(league: 'str', *, team_ids: 'Sequence[str | int] | None' = None, as_of_date: 'date | None' = None, request_delay: 'float' = 1.5, return_as_pandas: 'bool' = False) -> 'Any'`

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
| `team_ids` | `Sequence[str \| int] \| None` | `None` | Teams to fetch. Defaults to every team from `espn_{league}_teams()` (one extra request). |
| `as_of_date` | `date \| None` | `None` | Observation date stamped on every row; defaults to today (UTC). |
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

`espn_event_odds_snapshot(leagues: 'str | Sequence[str]' = ('nfl', 'nba', 'wnba', 'nhl', 'mlb', 'cfb', 'mbb', 'wbb'), *, start_date: 'date | None' = None, days: 'int' = 7, as_of_date: 'date | None' = None, request_delay: 'float' = 1.5, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Fetch the scoreboard odds for `start_date` .. `start_date + days` in each league.

ESPN rejected the `dates=YYYYMMDD-YYYYMMDD` range with HTTP 400 for every league on
2026-12-15, so each date is one request: `len(leagues) * (days + 1)` requests in all
(64 for all eight leagues at the default), sequential and `request_delay` apart. The
default eight-day window reaches the next NFL game week in season. An event listed on two dates is
kept once per provider.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `leagues` | `str \| Sequence[str]` | `('nfl', 'nba', 'wnba', 'nhl', 'mlb', 'cfb', 'mbb', 'wbb')` | One league slug or a sequence; defaults to `ESPN_EVENT_ODDS_LEAGUES`. |
| `start_date` | `date \| None` | `None` | First scoreboard date; defaults to today in US Eastern time, the zone ESPN files scoreboard dates on. |
| `days` | `int` | `7` | Days after `start_date` to include. |
| `as_of_date` | `date \| None` | `None` | Observation date stamped on every row; defaults to today (UTC). |
| `request_delay` | `float` | `1.5` | Seconds to sleep between requests. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One frame with `EVENT_ODDS_SNAPSHOT_SCHEMA`'s columns, long over league.

| col_name | type | description |
|---|---|---|
| `as_of_date` | Date | Date assigned to this snapshot. Defaults to the UTC date of collection. |
| `league` | String | League slug used to select the ESPN feed. |
| `event_id` | Int64 | ESPN identifier for the game. |
| `event_date` | Datetime | Scheduled game time in UTC. |
| `status_state` | String | ESPN game state at collection, such as pre, in or post. |
| `provider_id` | Int64 | ESPN identifier for the sportsbook quoting this price. |
| `provider_name` | String | Sportsbook name as displayed by ESPN. |
| `details` | String | Provider’s short description of the betting line. |
| `spread` | Float64 | Spread from the provider’s summary line, with a pick’em recorded as zero. |
| `over_under` | Float64 | Provider’s summary line for the combined score. |
| `home_team_id` | Int64 | ESPN identifier for the home team on the odds record. |
| `away_team_id` | Int64 | ESPN identifier for the away team on the odds record. |
| `home_favorite` | Boolean | Whether the provider flags the home team as favored. Null when the flag is absent. |
| `away_favorite` | Boolean | Whether the provider flags the away team as favored. Null when the flag is absent. |
| `home_moneyline_open` | Int64 | Opening American price for the home team to win outright. |
| `home_moneyline_close` | Int64 | Closing American price for the home team to win outright. |
| `away_moneyline_open` | Int64 | Opening American price for the away team to win outright. |
| `away_moneyline_close` | Int64 | Closing American price for the away team to win outright. |
| `home_spread_open` | Float64 | Opening handicap for the home team, in scoring units. |
| `home_spread_close` | Float64 | Closing handicap for the home team, in scoring units. |
| `home_spread_odds_open` | Int64 | Opening American price for the home team to cover the spread. |
| `home_spread_odds_close` | Int64 | Closing American price for the home team to cover the spread. |
| `away_spread_odds_open` | Int64 | Opening American price for the away team to cover the spread. |
| `away_spread_odds_close` | Int64 | Closing American price for the away team to cover the spread. |
| `total_open` | Float64 | Opening combined score line quoted on the over side of the market. |
| `total_close` | Float64 | Closing combined score line quoted on the over side of the market. |
| `over_odds_open` | Int64 | Opening American price for the combined score to finish over the total. |
| `over_odds_close` | Int64 | Closing American price for the combined score to finish over the total. |
| `under_odds_open` | Int64 | Opening American price for the combined score to finish under the total. |
| `under_odds_close` | Int64 | Closing American price for the combined score to finish under the total. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a league slug is not one ESPN snapshots know, or `days` is negative (before any request). Also the last error when no request succeeded and it was an HTTP 400 / 422. |
| `AssetFetchError` | Every request failed (the last error is raised; when only some fail, one warning names them and the rest are kept). `NoDataError` when it was a 404. |

**Example**

```python
from sportsdataverse.espn_daily_snapshots import espn_event_odds_snapshot
df = espn_event_odds_snapshot("nfl")
```

### espn_futures_snapshot {#espn_futures_snapshot}

`espn_futures_snapshot(leagues: 'str | Sequence[str]' = ('nfl', 'nba', 'wnba', 'nhl', 'mlb', 'cfb', 'mbb', 'wbb'), *, season: 'int | None' = None, as_of_date: 'date | None' = None, request_delay: 'float | None' = None, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Fetch the Core v2 futures markets for one or more leagues.

Markets come inline, so a league costs one request, plus one for its current season when
`season` is not given. Requests are sequential, `request_delay` apart.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `leagues` | `str \| Sequence[str]` | `('nfl', 'nba', 'wnba', 'nhl', 'mlb', 'cfb', 'mbb', 'wbb')` | One league slug or a sequence; defaults to `ESPN_FUTURES_LEAGUES`. |
| `season` | `int \| None` | `None` | Season for every league; defaults to each league's current season. |
| `as_of_date` | `date \| None` | `None` | Observation date stamped on every row; defaults to today (UTC). |
| `request_delay` | `float \| None` | `None` | Seconds between Core v2 requests; defaults to the `SDV_PY_ESPN_CORE_DELAY` environment variable, else 0.5. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One frame with `FUTURES_SNAPSHOT_SCHEMA`'s columns, long over league.

| col_name | type | description |
|---|---|---|
| `as_of_date` | Date | Date assigned to this snapshot. Defaults to the UTC date of collection. |
| `league` | String | League slug used to select the ESPN feed. |
| `season` | Int64 | Season year requested for the futures market. |
| `future_id` | Int64 | ESPN identifier for the futures market. |
| `future_name` | String | Market title, such as the name of a championship winner market. |
| `provider_id` | Int64 | ESPN identifier for the sportsbook quoting this price. |
| `provider_name` | String | Sportsbook name as displayed by ESPN. |
| `athlete_id` | Int64 | ESPN athlete identifier for a player selection, when supplied. |
| `team_id` | Int64 | ESPN team identifier for a team selection, when supplied. |
| `value` | String | Original sportsbook quote retained as text, including prices that cannot be parsed. |
| `odds_american` | Int64 | Signed American price parsed from the quote. Even money is 100 and an invalid price is null. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a league slug is not one ESPN snapshots know (before any request). Also the last error when no request succeeded and it was an HTTP 400 / 422. |
| `AssetFetchError` | Every request failed (the last error is raised; when only some fail, one warning names them and the rest are kept). `NoDataError` when it was a 404. |

**Example**

```python
from sportsdataverse.espn_daily_snapshots import espn_futures_snapshot
df = espn_futures_snapshot(["nfl", "nba"])
```

### espn_injuries_snapshot {#espn_injuries_snapshot}

`espn_injuries_snapshot(leagues: 'str | Sequence[str]' = ('nfl', 'nba', 'wnba', 'nhl', 'mlb', 'cfb', 'mbb', 'wbb'), *, as_of_date: 'date | None' = None, request_delay: 'float' = 1.5, return_as_pandas: 'bool' = False) -> 'Any'`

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
| `leagues` | `str \| Sequence[str]` | `('nfl', 'nba', 'wnba', 'nhl', 'mlb', 'cfb', 'mbb', 'wbb')` | One league slug or a sequence of them; defaults to `ESPN_INJURY_LEAGUES`. |
| `as_of_date` | `date \| None` | `None` | Observation date stamped on every row; defaults to today (UTC). |
| `request_delay` | `float` | `1.5` | Seconds to sleep between league requests. |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One frame with `INJURY_SNAPSHOT_SCHEMA`'s columns, long over league.

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a league slug has no `espn_{league}_injuries` wrapper (before any request). |

**Example**

```python
df = espn_injuries_snapshot("nfl")

# Every league that reports injuries

df = espn_injuries_snapshot(["nfl", "nba", "nhl", "mlb", "wnba", "cfb"])
```

### espn_transactions_snapshot {#espn_transactions_snapshot}

`espn_transactions_snapshot(leagues: 'str | Sequence[str]' = ('nfl', 'nba', 'wnba', 'nhl', 'mlb'), *, as_of_date: 'date | None' = None, since_date: 'date | None' = None, max_pages: 'int' = 20, request_delay: 'float' = 1.5, return_as_pandas: 'bool' = False) -> 'pl.DataFrame | pd.DataFrame'`

Fetch the league `transactions` feed (500 rows a page) for one or more leagues.

Usually one request per league: page 1 spans weeks (NFL 40 days on 2026-12-15). While a
page's oldest row is not yet older than `since_date` and the feed's `pageIndex` is below
its `pageCount`, the next page is read too, up to `max_pages`, so a snapshot reads back
to `since_date` (after an outage, pass the last day collected) or warns that it could not.
ESPN files the feed by calendar year, so the default request ends at January 1. An older
`since_date` reads the earlier years too, and every January snapshot also reads the newest
page of the year before, where late-December moves are. Requests (leagues and pages) are
sequential, `request_delay` apart.
A failed later page keeps the pages already read, with a warning. Pages that overlap are
deduped on `transaction_key` and `description`.

**Parameters**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `leagues` | `str \| Sequence[str]` | `('nfl', 'nba', 'wnba', 'nhl', 'mlb')` | One league slug or a sequence; defaults to `ESPN_TRANSACTION_LEAGUES`. |
| `as_of_date` | `date \| None` | `None` | Observation date stamped on every row; defaults to today (UTC). |
| `since_date` | `date \| None` | `None` | Oldest transaction date the snapshot must reach; defaults to the day before `as_of_date`. |
| `max_pages` | `int` | `20` | Most pages read per league, all years together (a hard cap; NFL had 6 for 2026 on 2026-12-15). |
| `request_delay` | `float` | `1.5` | Seconds to sleep between requests (leagues and pages). |
| `return_as_pandas` | `bool` | `False` | Return a pandas DataFrame instead of polars. |

**Returns**

One frame with `TRANSACTION_SNAPSHOT_SCHEMA`'s columns, long over league.

| col_name | type | description |
|---|---|---|
| `as_of_date` | Date | Date assigned to this snapshot. Defaults to the UTC date of collection. |
| `league` | String | League slug used to select the ESPN feed. |
| `season` | Int64 | Season year on the ESPN transactions feed. |
| `transaction_date` | Datetime | Time of the reported move in UTC. |
| `team_id` | Int64 | ESPN identifier for the team making the move. |
| `team_abbreviation` | String | Short code for the team in the transaction report. |
| `team_display_name` | String | Full team name shown on the transaction. |
| `description` | String | ESPN’s text describing the roster move. |
| `transaction_key` | String | Deduplication key based on the reported timestamp and team ID, with a team tag when the ID is missing. |

**Raises**

| Exception | Description |
|---|---|
| `ValueError` | If a league slug is not one ESPN snapshots know, or `max_pages` is below 1 (before any request). Also the last error when no request succeeded and it was an HTTP 400 / 422. |
| `AssetFetchError` | Every request failed (the last error is raised; when only some fail, one warning names them and the rest are kept). `NoDataError` when it was a 404. |

**Example**

```python
from sportsdataverse.espn_daily_snapshots import espn_transactions_snapshot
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
| `defteam` | String | ESPN team id of the defending team on the play, as a string. |
| `defteam_score` | Int64 | Defending team's score before the play, taken from the previous play's running score (0 on the first play). |
| `defteam_timeouts_remaining` | Int64 | Defending team's timeouts remaining. ESPN's spring-football summary does not track timeouts, so this is always 3. |
| `dome` | Int64 | Dome-stadium flag fed to the models. Always 0 here because roof type is unknown. |
| `down` | Int64 | Down at the start of the play (1-4). Null for kickoffs and non-play markers, which ESPN reports as down 0. |
| `game_half` | String | Half of the game: "Half1" for periods 1-2, "Half2" for periods 3-4, and "OT" after that. |
| `game_id` | String | ESPN event id of the game, as a string. |
| `game_seconds_remaining` | Float64 | Seconds left in regulation at the play, computed from the period and the game clock. Set to 0 in overtime periods. |
| `half_seconds_remaining` | Float64 | Seconds left in the current half at the play, computed from the period and the game clock. Set to 0 in overtime periods. |
| `home` | Int64 | 1 when the possession team is the home team, otherwise 0. |
| `home_team` | String | ESPN team id of the home competitor, as a string. |
| `outdoors` | Int64 | Open-air stadium flag fed to the models. Always 0 here because roof type is unknown. |
| `play_id` | String | ESPN play id, as a string. |
| `posteam` | String | ESPN team id of the team with possession on the play, as a string. |
| `posteam_score` | Int64 | Possession team's score before the play, taken from the previous play's running score (0 on the first play). |
| `posteam_timeouts_remaining` | Int64 | Possession team's timeouts remaining. ESPN's spring-football summary does not track timeouts, so this is always 3. |
| `receive_2h_ko` | Int64 | 1 when the play is in the first half and the possession team receives the second-half kickoff; 0 otherwise, including every second-half play. |
| `retractable` | Int64 | Retractable-roof flag fed to the models. Always 1 here, the default when roof type is unknown. |
| `roof` | String | Stadium roof type. Always null here because ESPN's spring-football summary does not provide it. |
| `score_differential` | Int64 | Possession team's score minus the defending team's score before the play. |
| `season` | Int64 | Season year of the game, from the summary header. |
| `spread_line` | Float64 | Pregame point spread. Always null here because no betting line is available. |
| `yardline_100` | Int64 | Yards from the possession team to the opponent's end zone at the start of the play. |
| `ydstogo` | Int64 | Yards needed for a first down at the start of the play. |
| `air_yards` | Float64 | Air yards of the pass. Always null because ESPN's spring-football play data carries no air-yards value. |
| `kickoff_attempt` | Int64 | 1 when ESPN labels the play "Kickoff", otherwise 0. |
| `play_type` | String | Play type in nflverse vocabulary (run, pass, punt, field_goal, kickoff, no_play), mapped from ESPN's play label. Null for unmapped markers such as timeouts. |
| `qtr` | Int64 | Period number of the play; 5 and above are overtime. |
| `ep` | Float64 | Expected points for the possession team at the start of the play, from the ported NFL model. |
| `td_prob` | Float64 | Predicted probability of the possession team scoring a TD next. 'Next' in this context means the next score in the same game half. |
| `opp_td_prob` | Float64 | Predicted probability of the defense scoring a TD next. 'Next' in this context means the next score in the same game half. |
| `fg_prob` | Float64 | Predicted probability of the possession team scoring a FG next. 'Next' in this context means the next score in the same game half. |
| `opp_fg_prob` | Float64 | Predicted probability of the defense scoring a FG next. 'Next' in this context means the next score in the same game half. |
| `safety_prob` | Float64 | Predicted probability of the possession team scoring a safety next. 'Next' in this context means the next score in the same game half. |
| `opp_safety_prob` | Float64 | Predicted probability of the defense scoring a safety next. 'Next' in this context means the next score in the same game half. |
| `no_score_prob` | Float64 | Predicted probability of no score occurring for the rest of the half based on the expected points model. |
| `epa` | Float64 | Expected points added by the play, from the possession team's perspective. |
| `qb_epa` | Float64 | Gives QB credit for EPA for up to the point where a receiver lost a fumble after a completed catch and makes EPA work more like passing yards on plays with fumbles. |
| `air_epa` | Float64 | EPA from the air yards alone. For completions this represents the actual value provided through the air. For incompletions this represents the hypothetical value that could've been added through the air if the pass was completed. Always null here because no air yards are published for this league. |
| `yac_epa` | Float64 | EPA from the yards after catch alone. For completions this represents the actual value provided after the catch. For incompletions this represents the difference between the hypothetical air_epa and the play's raw observed EPA (how much the incomplete pass cost the possession team). Always null here because no air yards are published for this league. |
| `comp_air_epa` | Float64 | EPA from the air yards alone only for completions. Always null here because no air yards are published for this league. |
| `comp_yac_epa` | Float64 | EPA from the yards after catch alone only for completions. Always null here because no air yards are published for this league. |
| `total_home_comp_air_epa` | Float64 | Cumulative total completions air EPA for the home team in the game so far. Always null here because no air yards are published for this league. |
| `total_away_comp_air_epa` | Float64 | Cumulative total completions air EPA for the away team in the game so far. Always null here because no air yards are published for this league. |
| `total_home_comp_yac_epa` | Float64 | Cumulative total completions yac EPA for the home team in the game so far. Always null here because no air yards are published for this league. |
| `total_away_comp_yac_epa` | Float64 | Cumulative total completions yac EPA for the away team in the game so far. Always null here because no air yards are published for this league. |
| `total_home_raw_air_epa` | Float64 | Cumulative total raw air EPA for the home team in the game so far. Always null here because no air yards are published for this league. |
| `total_away_raw_air_epa` | Float64 | Cumulative total raw air EPA for the away team in the game so far. Always null here because no air yards are published for this league. |
| `total_home_raw_yac_epa` | Float64 | Cumulative total raw yac EPA for the home team in the game so far. Always null here because no air yards are published for this league. |
| `total_away_raw_yac_epa` | Float64 | Cumulative total raw yac EPA for the away team in the game so far. Always null here because no air yards are published for this league. |
| `posteam_spread` | Float64 | Point spread from the possession team's side. Always null here because no betting line is available. |
| `elapsed_share` | Float64 | Share of regulation elapsed at the snap, (3600 - game_seconds_remaining) / 3600 clipped to [0, 1]. |
| `spread_time` | Float64 | Win-probability model feature, posteam_spread * exp(-4 * elapsed_share). Always 0 here because no betting line is available. |
| `Diff_Time_Ratio` | Float64 | Win-probability model feature, score_differential divided by exp(-4 * elapsed_share), so a lead weighs more as the game runs down. |
| `wp` | Float64 | Possession team's modeled win probability at the start of the play, null in overtime. |
| `vegas_wp` | Float64 | Possession team's win probability at the start of the play from the model version that takes the pregame point spread as an input, null in overtime. |
| `home_wp` | Float64 | Estimated win probability for the home team. |
| `away_wp` | Float64 | Estimated win probability for the away team. |
| `def_wp` | Float64 | Estimated win probability for the defense. |
| `vegas_home_wpa` | Float64 | Win probability added (WPA) for the home team. No betting line is available for this league, so it comes from the model without a spread. |
| `vegas_wpa` | Float64 | Win probability added (WPA) for the possession team. No betting line is available for this league, so it comes from the model without a spread and equals wpa. |
| `wpa` | Float64 | Win probability added by the play, from the possession team's perspective. |
| `air_wpa` | Float64 | WPA through the air (same logic as air_epa). Always null here because no air yards are published for this league. |
| `yac_wpa` | Float64 | WPA from yards after the catch (same logic as yac_epa). Always null here because no air yards are published for this league. |
| `comp_air_wpa` | Float64 | The air_wpa for completions only. Always null here because no air yards are published for this league. |
| `comp_yac_wpa` | Float64 | The yac_wpa for completions only. Always null here because no air yards are published for this league. |
| `total_home_comp_air_wpa` | Float64 | Cumulative total completions air WPA for the home team in the game so far. Always null here because no air yards are published for this league. |
| `total_away_comp_air_wpa` | Float64 | Cumulative total completions air WPA for the away team in the game so far. Always null here because no air yards are published for this league. |
| `total_home_comp_yac_wpa` | Float64 | Cumulative total completions yac WPA for the home team in the game so far. Always null here because no air yards are published for this league. |
| `total_away_comp_yac_wpa` | Float64 | Cumulative total completions yac WPA for the away team in the game so far. Always null here because no air yards are published for this league. |
| `total_home_raw_air_wpa` | Float64 | Cumulative total raw air WPA for the home team in the game so far. Always null here because no air yards are published for this league. |
| `total_away_raw_air_wpa` | Float64 | Cumulative total raw air WPA for the away team in the game so far. Always null here because no air yards are published for this league. |
| `total_home_raw_yac_wpa` | Float64 | Cumulative total raw yac WPA for the home team in the game so far. Always null here because no air yards are published for this league. |
| `total_away_raw_yac_wpa` | Float64 | Cumulative total raw yac WPA for the away team in the game so far. Always null here because no air yards are published for this league. |
| `cp` | Float64 | Modeled completion probability of the pass. Null here because the model needs air yards, which ESPN does not provide. |
| `cpoe` | Float64 | Completion percentage over expected on the pass (completion minus cp). Null here because cp is unavailable. |
| `xpass` | Float64 | Probability of dropback scaled from 0 to 1. |
| `pass_oe` | Float64 | Dropback percent over expected on a given play scaled from 0 to 100. |
| `xyac_epa` | Float64 | Expected value of EPA gained after the catch, starting from where the catch was made. Zero yards after the catch would be listed as zero EPA. Always null here because no air yards are published for this league. |
| `xyac_mean_yardage` | Float64 | Average expected yards after the catch based on where the ball was caught. Always null here because no air yards are published for this league. |
| `xyac_median_yardage` | Float64 | Median expected yards after the catch based on where the ball was caught. Always null here because no air yards are published for this league. |
| `xyac_success` | Float64 | Probability play earns positive EPA (relative to where play started) based on where ball was caught. Always null here because no air yards are published for this league. |
| `xyac_fd` | Float64 | Probability play earns a first down based on where the ball was caught. Always null here because no air yards are published for this league. |
| `home_opening_kickoff` | Float64 | 1 if the home team received the opening kickoff, taken here as the home team being the possession team on the game's first play that has one, else 0. |
| `go_wp` | Float64 | Possession team's estimated win probability if it goes for it on fourth down. |
| `first_down_prob` | Float64 | Estimated probability of converting when going for it on fourth down, always null here. |
| `wp_succeed` | Float64 | Fourth downs only. Possession team's win probability if going for it converts. Always null here because there is no betting total to score fourth downs with. |
| `wp_fail` | Float64 | Fourth downs only. Possession team's win probability if going for it fails to convert. Always null here because there is no betting total to score fourth downs with. |
| `fg_make_prob` | Float64 | Fourth downs only. Probability a field-goal attempt from this spot is good, from the bundled fg_model. Always null here because there is no betting total to score fourth downs with. |
| `make_fg_wp` | Float64 | Fourth downs only. Possession team's win probability if the field goal is good. Always null here because there is no betting total to score fourth downs with. |
| `miss_fg_wp` | Float64 | Fourth downs only. Possession team's win probability if the field goal is missed. Always null here because there is no betting total to score fourth downs with. |
| `fg_wp` | Float64 | Possession team's estimated win probability if it attempts a field goal on fourth down. |
| `punt_wp` | Float64 | Possession team's estimated win probability if it punts on fourth down. |
| `go_boost` | Float64 | Win probability advantage of going for it on fourth down over the better kicking option, always null here. |
| `go_wp_diff` | Float64 | Fourth downs only. go_wp minus the recommended option's win probability; 0 when going for it is recommended, negative otherwise. Always null here because there is no betting total to score fourth downs with. |
| `punt_wp_diff` | Float64 | Fourth downs only. punt_wp minus the recommended option's win probability; 0 when punting is recommended, negative otherwise. Always null here because there is no betting total to score fourth downs with. |
| `fg_wp_diff` | Float64 | Fourth downs only. fg_wp minus the recommended option's win probability; 0 when kicking is recommended, negative otherwise. Always null here because there is no betting total to score fourth downs with. |
| `fourth_down_recommendation` | String | Recommended fourth-down decision from the fourth-down model, always null here. |

**Example**

```python
from sportsdataverse.football.xfl import xfl_pbp

df = xfl_pbp("401517780")
print(df.select("play_id", "epa", "wp").head())
```

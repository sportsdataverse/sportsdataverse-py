---
title: "MyFantasyLeague — MyFantasyLeague developer API (api.myfantasyleague.com; public leagues, no key) — Other"
sidebar_label: "Other"
sidebar_position: 2
description: "MyFantasyLeague — MyFantasyLeague developer API (api.myfantasyleague.com; public leagues, no key) — Other — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# MyFantasyLeague — MyFantasyLeague developer API (api.myfantasyleague.com; public leagues, no key) — Other

**See also** (this API family):

- [MyFantasyLeague developer program](https://api.myfantasyleague.com/2026/api_info?STATE=details) — the API reference and its rules

## mfl_league

A fantasy league and its settings: size, weeks, rosters, starting lineup and waivers.

**Endpoint URL:** `GET https://api.myfantasyleague.com/{season}/export`

**Valid URL:** [https://api.myfantasyleague.com/2020/export?JSON=1&TYPE=league&L=54040](https://api.myfantasyleague.com/2020/export?JSON=1&TYPE=league&L=54040)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). A league keeps its id but its data is per season. |
| `L` | `league_id` |  | `Y` |  | MyFantasyLeague league id. The league must be public. |

### Returns {#mfl_league-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `league_id` | String | MyFantasyLeague id of the league, as text. |
| `name` | String | Name of the league. |
| `franchises` | Int64 | Number of franchises in the league. |
| `head_to_head` | Boolean | True for a league with head-to-head games. |
| `start_week` | Int64 | First week of the league's season. |
| `last_regular_season_week` | Int64 | Last week before the playoffs. |
| `end_week` | Int64 | Last week of the league's season. |
| `roster_size` | Int64 | Most players on an active roster. |
| `taxi_squad` | Int64 | Places on the taxi squad. |
| `injured_reserve` | Int64 | Places on injured reserve. |
| `starters` | String | Starting lineup by position, such as QB 1, RB 1-6. |
| `best_lineup` | Boolean | True when the site picks the best lineup after the games. |
| `copies_per_player` | Int64 | How many franchises may own the same player. |
| `waiver_type` | String | Kind of waivers, such as BBID for blind bids. |
| `uses_salaries` | Boolean | True for a league with player salaries. |
| `score_decimals` | Int64 | Decimals the league scores to. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mfl_league-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has no such league, or nothing of what was asked for (an auction in a league that drafts). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The request is wrong (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a private league, a rate limit, a server error, or an answer that is not JSON. |

### Example {#mfl_league-example}

```python
mfl_league(league_id='54040', season=2020)
```

## mfl_franchises

A league's franchises, with division, waiver order and blind bid money left.

**Endpoint URL:** `GET https://api.myfantasyleague.com/{season}/export`

**Valid URL:** [https://api.myfantasyleague.com/2020/export?JSON=1&TYPE=league&L=54040](https://api.myfantasyleague.com/2020/export?JSON=1&TYPE=league&L=54040)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). A league keeps its id but its data is per season. |
| `L` | `league_id` |  | `Y` |  | MyFantasyLeague league id. The league must be public. |

### Returns {#mfl_franchises-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `league_id` | String | MyFantasyLeague id of the league, as text. |
| `franchise_id` | String | Id of the franchise in the league, text with leading zeros. |
| `franchise_name` | String | Name of the franchise. |
| `division_id` | String | Id of the franchise's division; null in a league without divisions. |
| `division_name` | String | Name of the franchise's division; null in a league without divisions. |
| `waiver_order` | Int64 | Place of the franchise in the waiver order. |
| `blind_bid_balance` | Float64 | Money the franchise has left for blind bids. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mfl_franchises-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has no such league, or nothing of what was asked for (an auction in a league that drafts). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The request is wrong (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a private league, a rate limit, a server error, or an answer that is not JSON. |

### Example {#mfl_franchises-example}

```python
mfl_franchises(league_id='54040', season=2020)
```

## mfl_rules

A league's scoring rules by position. `mfl_all_rules()` explains each event.

**Endpoint URL:** `GET https://api.myfantasyleague.com/{season}/export`

**Valid URL:** [https://api.myfantasyleague.com/2020/export?JSON=1&TYPE=rules&L=54040](https://api.myfantasyleague.com/2020/export?JSON=1&TYPE=rules&L=54040)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). A league keeps its id but its data is per season. |
| `L` | `league_id` |  | `Y` |  | MyFantasyLeague league id. The league must be public. |

### Returns {#mfl_rules-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `league_id` | String | MyFantasyLeague id of the league, as text. |
| `positions` | String | Positions the rule is for, separated by a bar. |
| `event` | String | Abbreviation of what is scored, explained by mfl_all_rules(). |
| `points` | String | Points for the event as the site writes them: *6 is six for each one. |
| `range` | String | Range of values the rule applies to, such as 0-10. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mfl_rules-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has no such league, or nothing of what was asked for (an auction in a league that drafts). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The request is wrong (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a private league, a rate limit, a server error, or an answer that is not JSON. |

### Example {#mfl_rules-example}

```python
mfl_rules(league_id='54040', season=2020)
```

## mfl_all_rules

Every scoring rule the site has, with what it counts.

**Endpoint URL:** `GET https://api.myfantasyleague.com/{season}/export`

**Valid URL:** [https://api.myfantasyleague.com/2026/export?JSON=1&TYPE=allRules](https://api.myfantasyleague.com/2026/export?JSON=1&TYPE=allRules)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). |

### Returns {#mfl_all_rules-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `event` | String | Abbreviation of what is scored, explained by mfl_all_rules(). |
| `name` | String | Short name of the scoring rule. |
| `description` | String | What the rule counts. |
| `for_players` | Boolean | True when the rule can score players. |
| `for_teams` | Boolean | True when the rule can score team positions. |
| `for_coaches` | Boolean | True when the rule can score coaches. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mfl_all_rules-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has no such league, or nothing of what was asked for (an auction in a league that drafts). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The request is wrong (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a private league, a rate limit, a server error, or an answer that is not JSON. |

### Example {#mfl_all_rules-example}

```python
mfl_all_rules(season=2026)
```

## mfl_rosters

Every franchise's players, with status and, in a salary league, salary and contract.

**Endpoint URL:** `GET https://api.myfantasyleague.com/{season}/export`

**Valid URL:** [https://api.myfantasyleague.com/2020/export?JSON=1&TYPE=rosters&L=54040&W=3](https://api.myfantasyleague.com/2020/export?JSON=1&TYPE=rosters&L=54040&W=3)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). A league keeps its id but its data is per season. |
| `L` | `league_id` |  | `Y` |  | MyFantasyLeague league id. The league must be public. |
| `W` | `week` |  |  | `Y` | Week; omitted, the current one. |
| `FRANCHISE` | `franchise_id` |  |  | `Y` | Only this franchise, such as 0001. |

### Returns {#mfl_rosters-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `league_id` | String | MyFantasyLeague id of the league, as text. |
| `week` | Int64 | Week of the season. |
| `franchise_id` | String | Id of the franchise in the league, text with leading zeros. |
| `player_id` | String | MyFantasyLeague id of the player, text with leading zeros. |
| `status` | String | Where the player is: ROSTER, INJURED_RESERVE or TAXI_SQUAD. |
| `acquired` | String | How the franchise got the player, a draft pick such as 3.04 where drafted. |
| `salary` | Float64 | Salary of the player; null in a league without salaries. |
| `contract_year` | String | Year of the contract, as the league counts it; null in a league without contracts. |
| `contract_status` | String | Status of the contract, in the league's own terms. |
| `contract_info` | String | Note on the contract, in the league's own terms. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mfl_rosters-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has no such league, or nothing of what was asked for (an auction in a league that drafts). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The request is wrong (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a private league, a rate limit, a server error, or an answer that is not JSON. |

### Example {#mfl_rosters-example}

```python
mfl_rosters(league_id='54040', season=2020, week=3)
```

## mfl_free_agents

The players no franchise of a league has.

**Endpoint URL:** `GET https://api.myfantasyleague.com/{season}/export`

**Valid URL:** [https://api.myfantasyleague.com/2020/export?JSON=1&TYPE=freeAgents&L=54040&POSITION=TE](https://api.myfantasyleague.com/2020/export?JSON=1&TYPE=freeAgents&L=54040&POSITION=TE)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). A league keeps its id but its data is per season. |
| `L` | `league_id` |  | `Y` |  | MyFantasyLeague league id. The league must be public. |
| `POSITION` | `position` |  |  | `Y` | Position: ``QB``, ``RB``, ``WR``, ``TE``, ``PK`` or ``Def``. |

### Returns {#mfl_free_agents-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `league_id` | String | MyFantasyLeague id of the league, as text. |
| `player_id` | String | MyFantasyLeague id of the player, text with leading zeros. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mfl_free_agents-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has no such league, or nothing of what was asked for (an auction in a league that drafts). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The request is wrong (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a private league, a rate limit, a server error, or an answer that is not JSON. |

### Example {#mfl_free_agents-example}

```python
mfl_free_agents(league_id='54040', position='TE', season=2020)
```

## mfl_schedule

The fantasy schedule, one row per franchise per game, with scores and results.

**Endpoint URL:** `GET https://api.myfantasyleague.com/{season}/export`

**Valid URL:** [https://api.myfantasyleague.com/2020/export?JSON=1&TYPE=schedule&L=54040&W=3](https://api.myfantasyleague.com/2020/export?JSON=1&TYPE=schedule&L=54040&W=3)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). A league keeps its id but its data is per season. |
| `L` | `league_id` |  | `Y` |  | MyFantasyLeague league id. The league must be public. |
| `W` | `week` |  |  | `Y` | Week; omitted, the whole season. |
| `F` | `franchise_id` |  |  | `Y` | Only this franchise, such as 0001. |

### Returns {#mfl_schedule-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `league_id` | String | MyFantasyLeague id of the league, as text. |
| `week` | Int64 | Week of the season. |
| `franchise_id` | String | Id of the franchise in the league, text with leading zeros. |
| `opponent_id` | String | Id of the franchise on the other side; null for a franchise without an opponent that week. |
| `is_home` | Boolean | True for the home franchise. |
| `score` | Float64 | Points the franchise scored. |
| `result` | String | W, L or T; null before the game is over and for a franchise without an opponent. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mfl_schedule-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has no such league, or nothing of what was asked for (an auction in a league that drafts). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The request is wrong (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a private league, a rate limit, a server error, or an answer that is not JSON. |

### Example {#mfl_schedule-example}

```python
mfl_schedule(league_id='54040', season=2020, week=3)
```

## mfl_standings

The standings of a league. A column the league does not show is null.

**Endpoint URL:** `GET https://api.myfantasyleague.com/{season}/export`

**Valid URL:** [https://api.myfantasyleague.com/2020/export?ALL=1&JSON=1&TYPE=leagueStandings&L=54040](https://api.myfantasyleague.com/2020/export?ALL=1&JSON=1&TYPE=leagueStandings&L=54040)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). A league keeps its id but its data is per season. |
| `L` | `league_id` |  | `Y` |  | MyFantasyLeague league id. The league must be public. |

### Returns {#mfl_standings-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `league_id` | String | MyFantasyLeague id of the league, as text. |
| `place` | Int64 | Place in the order of the standings, from 1. |
| `franchise_id` | String | Id of the franchise in the league, text with leading zeros. |
| `franchise_name` | String | Name of the franchise. |
| `wins` | Int64 | Head-to-head wins of the franchise. |
| `losses` | Int64 | Head-to-head losses of the franchise. |
| `ties` | Int64 | Head-to-head ties of the franchise. |
| `win_percentage` | Float64 | Share of games won, from 0 to 1. |
| `streak` | String | Current streak, such as W3. |
| `points_for` | Float64 | Points the franchise has scored. |
| `average_points_for` | Float64 | Points the franchise has scored per week. |
| `points_against` | Float64 | Points scored against the franchise. |
| `average_points_against` | Float64 | Points scored against the franchise per week. |
| `all_play_percentage` | Float64 | Share won, from 0 to 1, had the franchise played every other one each week. |
| `power_rank` | Float64 | The site's power rank number; higher is better. |
| `victory_points` | Float64 | Victory points of the franchise, in a league that uses them. |
| `blind_bid_balance` | Float64 | Money the franchise has left for blind bids. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mfl_standings-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has no such league, or nothing of what was asked for (an auction in a league that drafts). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The request is wrong (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a private league, a rate limit, a server error, or an answer that is not JSON. |

### Example {#mfl_standings-example}

```python
mfl_standings(league_id='54040', season=2020)
```

## mfl_weekly_results

A week's games: score, best possible score, and the ids of starters and bench.

**Endpoint URL:** `GET https://api.myfantasyleague.com/{season}/export`

**Valid URL:** [https://api.myfantasyleague.com/2020/export?JSON=1&TYPE=weeklyResults&L=54040&W=3](https://api.myfantasyleague.com/2020/export?JSON=1&TYPE=weeklyResults&L=54040&W=3)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). A league keeps its id but its data is per season. |
| `L` | `league_id` |  | `Y` |  | MyFantasyLeague league id. The league must be public. |
| `W` | `week` |  |  | `Y` | Week; omitted, the current one. |

### Returns {#mfl_weekly_results-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `league_id` | String | MyFantasyLeague id of the league, as text. |
| `week` | Int64 | Week of the season. |
| `regular_season` | Boolean | True for a regular season game. |
| `franchise_id` | String | Id of the franchise in the league, text with leading zeros. |
| `opponent_id` | String | Id of the franchise on the other side; null for a franchise without an opponent that week. |
| `is_home` | Boolean | True for the home franchise. |
| `score` | Float64 | Points the franchise scored. |
| `best_score` | Float64 | Points the best lineup would have scored. |
| `result` | String | W, L or T; null before the game is over and for a franchise without an opponent. |
| `starters` | List | Player ids of the starters. |
| `bench` | List | Player ids of the players who did not start. |
| `best_lineup` | List | Player ids of the lineup that would have scored most. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mfl_weekly_results-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has no such league, or nothing of what was asked for (an auction in a league that drafts). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The request is wrong (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a private league, a rate limit, a server error, or an answer that is not JSON. |

### Example {#mfl_weekly_results-example}

```python
mfl_weekly_results(league_id='54040', season=2020, week=3)
```

## mfl_weekly_players

The points of every rostered player in a week, and whether the player started.

**Endpoint URL:** `GET https://api.myfantasyleague.com/{season}/export`

**Valid URL:** [https://api.myfantasyleague.com/2020/export?JSON=1&TYPE=weeklyResults&L=54040&W=3](https://api.myfantasyleague.com/2020/export?JSON=1&TYPE=weeklyResults&L=54040&W=3)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). A league keeps its id but its data is per season. |
| `L` | `league_id` |  | `Y` |  | MyFantasyLeague league id. The league must be public. |
| `W` | `week` |  |  | `Y` | Week; omitted, the current one. |

### Returns {#mfl_weekly_players-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `league_id` | String | MyFantasyLeague id of the league, as text. |
| `week` | Int64 | Week of the season. |
| `franchise_id` | String | Id of the franchise in the league, text with leading zeros. |
| `player_id` | String | MyFantasyLeague id of the player, text with leading zeros. |
| `status` | String | starter or nonstarter. |
| `score` | Float64 | Fantasy points of the player in the week. |
| `in_best_lineup` | Boolean | True when the player belongs to the lineup that would have scored most. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mfl_weekly_players-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has no such league, or nothing of what was asked for (an auction in a league that drafts). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The request is wrong (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a private league, a rate limit, a server error, or an answer that is not JSON. |

### Example {#mfl_weekly_players-example}

```python
mfl_weekly_players(league_id='54040', season=2020, week=3)
```

## mfl_live_scoring

A week's scores as they stand, with players and seconds left.

**Endpoint URL:** `GET https://api.myfantasyleague.com/{season}/export`

**Valid URL:** [https://api.myfantasyleague.com/2020/export?JSON=1&TYPE=liveScoring&L=54040&W=3](https://api.myfantasyleague.com/2020/export?JSON=1&TYPE=liveScoring&L=54040&W=3)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). A league keeps its id but its data is per season. |
| `L` | `league_id` |  | `Y` |  | MyFantasyLeague league id. The league must be public. |
| `W` | `week` |  |  | `Y` | Week; omitted, the current one. |

### Returns {#mfl_live_scoring-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `league_id` | String | MyFantasyLeague id of the league, as text. |
| `week` | Int64 | Week of the season. |
| `franchise_id` | String | Id of the franchise in the league, text with leading zeros. |
| `opponent_id` | String | Id of the franchise on the other side; null for a franchise without an opponent that week. |
| `is_home` | Boolean | True for the home franchise. |
| `score` | Float64 | Points the franchise scored. |
| `seconds_remaining` | Int64 | Seconds of NFL games left for the franchise's starters. |
| `players_yet_to_play` | Int64 | Starters whose NFL game has not begun. |
| `players_playing` | Int64 | Starters whose NFL game is on. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mfl_live_scoring-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has no such league, or nothing of what was asked for (an auction in a league that drafts). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The request is wrong (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a private league, a rate limit, a server error, or an answer that is not JSON. |

### Example {#mfl_live_scoring-example}

```python
mfl_live_scoring(league_id='54040', season=2020, week=3)
```

## mfl_projected_scores

Players' projected fantasy points for a week, from FantasySharks' projections under the league's rules.

**Endpoint URL:** `GET https://api.myfantasyleague.com/{season}/export`

**Valid URL:** [https://api.myfantasyleague.com/2020/export?JSON=1&TYPE=projectedScores&L=54040&W=3&COUNT=5](https://api.myfantasyleague.com/2020/export?JSON=1&TYPE=projectedScores&L=54040&W=3&COUNT=5)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). A league keeps its id but its data is per season. |
| `L` | `league_id` |  | `Y` |  | MyFantasyLeague league id. The league must be public. |
| `W` | `week` |  |  | `Y` | Week; omitted, the current one. |
| `PLAYERS` | `player_id` |  |  | `Y` | MyFantasyLeague player id, or several separated by commas. |
| `POSITION` | `position` |  |  | `Y` | Position: ``QB``, ``RB``, ``WR``, ``TE``, ``PK`` or ``Def``. |
| `STATUS` | `status` |  |  | `Y` | ``freeagent`` for only the players no franchise has. |
| `COUNT` | `limit` |  |  | `Y` | About how many players to return; the site can send one more. |

### Returns {#mfl_projected_scores-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `league_id` | String | MyFantasyLeague id of the league, as text. |
| `week` | Int64 | Week of the season. |
| `player_id` | String | MyFantasyLeague id of the player, text with leading zeros. |
| `score` | Float64 | Projected fantasy points of the player. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mfl_projected_scores-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has no such league, or nothing of what was asked for (an auction in a league that drafts). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The request is wrong (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a private league, a rate limit, a server error, or an answer that is not JSON. |

### Example {#mfl_projected_scores-example}

```python
mfl_projected_scores(league_id='54040', limit=5, season=2020, week=3)
```

## mfl_draft_results

A league's draft: round, pick, franchise, player and time. An auction league has none.

**Endpoint URL:** `GET https://api.myfantasyleague.com/{season}/export`

**Valid URL:** [https://api.myfantasyleague.com/2020/export?JSON=1&TYPE=draftResults&L=54040](https://api.myfantasyleague.com/2020/export?JSON=1&TYPE=draftResults&L=54040)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). A league keeps its id but its data is per season. |
| `L` | `league_id` |  | `Y` |  | MyFantasyLeague league id. The league must be public. |

### Returns {#mfl_draft_results-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `league_id` | String | MyFantasyLeague id of the league, as text. |
| `unit` | String | Part of the league the draft is for, LEAGUE when there is one draft. |
| `round` | Int64 | Round of the draft. |
| `pick` | Int64 | Pick in the round, from 1. |
| `overall` | Int64 | Pick in the whole draft, from 1. |
| `franchise_id` | String | Id of the franchise in the league, text with leading zeros. |
| `player_id` | String | MyFantasyLeague id of the player, text with leading zeros. |
| `picked_at` | Datetime | When the pick was made, UTC. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mfl_draft_results-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has no such league, or nothing of what was asked for (an auction in a league that drafts). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The request is wrong (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a private league, a rate limit, a server error, or an answer that is not JSON. |

### Example {#mfl_draft_results-example}

```python
mfl_draft_results(league_id='54040', season=2020)
```

## mfl_future_draft_picks

The picks each franchise holds in coming drafts, and whose they were.

**Endpoint URL:** `GET https://api.myfantasyleague.com/{season}/export`

**Valid URL:** [https://api.myfantasyleague.com/2020/export?JSON=1&TYPE=futureDraftPicks&L=54040](https://api.myfantasyleague.com/2020/export?JSON=1&TYPE=futureDraftPicks&L=54040)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). A league keeps its id but its data is per season. |
| `L` | `league_id` |  | `Y` |  | MyFantasyLeague league id. The league must be public. |

### Returns {#mfl_future_draft_picks-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `league_id` | String | MyFantasyLeague id of the league, as text. |
| `franchise_id` | String | Id of the franchise in the league, text with leading zeros. |
| `draft_season` | Int64 | Season of the draft the pick is in. |
| `round` | Int64 | Round of the draft. |
| `original_franchise_id` | String | Id of the franchise the pick first belonged to. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mfl_future_draft_picks-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has no such league, or nothing of what was asked for (an auction in a league that drafts). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The request is wrong (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a private league, a rate limit, a server error, or an answer that is not JSON. |

### Example {#mfl_future_draft_picks-example}

```python
mfl_future_draft_picks(league_id='54040', season=2020)
```

## mfl_transactions

A league's moves: free agents, waivers and blind bids, trades, injured reserve and taxi squad.

**Endpoint URL:** `GET https://api.myfantasyleague.com/{season}/export`

**Valid URL:** [https://api.myfantasyleague.com/2020/export?JSON=1&TYPE=transactions&L=54040&W=3](https://api.myfantasyleague.com/2020/export?JSON=1&TYPE=transactions&L=54040&W=3)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). A league keeps its id but its data is per season. |
| `L` | `league_id` |  | `Y` |  | MyFantasyLeague league id. The league must be public. |
| `W` | `week` |  |  | `Y` | Week; omitted, the current one. |
| `TRANS_TYPE` | `transaction_type` |  |  | `Y` | Types separated by commas, such as ``TRADE,FREE_AGENT,BBID_WAIVER,IR,TAXI``, or ``*`` for every type. |
| `FRANCHISE` | `franchise_id` |  |  | `Y` | Only this franchise, such as 0001. |
| `DAYS` | `days` |  |  | `Y` | Only the last so many days. |
| `COUNT` | `limit` |  |  | `Y` | Most transactions to return. |

### Returns {#mfl_transactions-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `league_id` | String | MyFantasyLeague id of the league, as text. |
| `timestamp` | Datetime | When the transaction was made, UTC. |
| `type` | String | Kind of transaction, such as FREE_AGENT, BBID_WAIVER, TRADE, IR or TAXI. |
| `franchise_id` | String | Id of the franchise in the league, text with leading zeros. |
| `added` | List | Player ids added; null for a kind that adds none, auction bids included. |
| `dropped` | List | Player ids dropped; null for a kind that drops none. |
| `bid` | Float64 | Amount bid: the winning blind bid of a waiver, or an auction's opening, later or winning bid; null for another kind. |
| `bid_player_id` | String | Player an auction bid is for; null for another kind. |
| `trade_partner_id` | String | Id of the other franchise in a trade. |
| `gave_up` | List | Ids of the players and picks franchise_id gave in a trade; a pick starts with DP or FP. |
| `received` | List | Ids of the players and picks franchise_id got in a trade; a pick starts with DP or FP. |
| `activated` | List | Player ids taken off injured reserve. |
| `deactivated` | List | Player ids put on injured reserve. |
| `promoted` | List | Player ids moved up from the taxi squad. |
| `demoted` | List | Player ids moved down to the taxi squad. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mfl_transactions-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has no such league, or nothing of what was asked for (an auction in a league that drafts). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The request is wrong (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a private league, a rate limit, a server error, or an answer that is not JSON. |

### Example {#mfl_transactions-example}

```python
mfl_transactions(league_id='54040', season=2020, week=3)
```

## mfl_trade_bait

What each franchise offers for trade, and what it wants.

**Endpoint URL:** `GET https://api.myfantasyleague.com/{season}/export`

**Valid URL:** [https://api.myfantasyleague.com/2020/export?INCLUDE_DRAFT_PICKS=1&JSON=1&TYPE=tradeBait&L=54040](https://api.myfantasyleague.com/2020/export?INCLUDE_DRAFT_PICKS=1&JSON=1&TYPE=tradeBait&L=54040)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). A league keeps its id but its data is per season. |
| `L` | `league_id` |  | `Y` |  | MyFantasyLeague league id. The league must be public. |

### Returns {#mfl_trade_bait-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `league_id` | String | MyFantasyLeague id of the league, as text. |
| `franchise_id` | String | Id of the franchise in the league, text with leading zeros. |
| `offered` | List | Ids of the players and picks on offer; a pick starts with DP or FP. |
| `wanted` | String | What the franchise wants for them, in its own words. |
| `updated_at` | Datetime | When the franchise last changed its offer, UTC. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mfl_trade_bait-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has no such league, or nothing of what was asked for (an auction in a league that drafts). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The request is wrong (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a private league, a rate limit, a server error, or an answer that is not JSON. |

### Example {#mfl_trade_bait-example}

```python
mfl_trade_bait(league_id='54040', season=2020)
```

## mfl_playoff_brackets

A league's playoff brackets.

**Endpoint URL:** `GET https://api.myfantasyleague.com/{season}/export`

**Valid URL:** [https://api.myfantasyleague.com/2020/export?JSON=1&TYPE=playoffBrackets&L=54040](https://api.myfantasyleague.com/2020/export?JSON=1&TYPE=playoffBrackets&L=54040)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). A league keeps its id but its data is per season. |
| `L` | `league_id` |  | `Y` |  | MyFantasyLeague league id. The league must be public. |

### Returns {#mfl_playoff_brackets-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `league_id` | String | MyFantasyLeague id of the league, as text. |
| `bracket_id` | Int64 | Id of the bracket in the league. |
| `name` | String | Name the league gave the bracket. |
| `winner_title` | String | Title the league gives the bracket's winner. |
| `teams` | Int64 | Franchises in the bracket. |
| `start_week` | Int64 | Week the bracket starts in. |
| `start_week_games` | Int64 | Games of the bracket in its first week. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mfl_playoff_brackets-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has no such league, or nothing of what was asked for (an auction in a league that drafts). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The request is wrong (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a private league, a rate limit, a server error, or an answer that is not JSON. |

### Example {#mfl_playoff_brackets-example}

```python
mfl_playoff_brackets(league_id='54040', season=2020)
```

## mfl_playoff_bracket

The games of one playoff bracket.

**Endpoint URL:** `GET https://api.myfantasyleague.com/{season}/export`

**Valid URL:** [https://api.myfantasyleague.com/2020/export?JSON=1&TYPE=playoffBracket&L=37920&BRACKET_ID=1](https://api.myfantasyleague.com/2020/export?JSON=1&TYPE=playoffBracket&L=37920&BRACKET_ID=1)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). A league keeps its id but its data is per season. |
| `L` | `league_id` |  | `Y` |  | MyFantasyLeague league id. The league must be public. |
| `BRACKET_ID` | `bracket_id` |  | `Y` |  | Bracket id from ``mfl_playoff_brackets()``. |

### Returns {#mfl_playoff_bracket-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `league_id` | String | MyFantasyLeague id of the league, as text. |
| `bracket_id` | Int64 | Id of the bracket in the league. |
| `week` | Int64 | Week of the season. |
| `game_id` | Int64 | Number of the game in the bracket. |
| `home_seed` | Int64 | Seed of the home franchise in the bracket. |
| `home_franchise_id` | String | Id of the home franchise; null before it is known. |
| `home_points` | Float64 | Points of the home franchise in the game. |
| `home_winner_of_game` | Int64 | Game of the bracket whose winner is the home franchise. |
| `home_loser_of_game` | Int64 | Game of the bracket whose loser is the home franchise. |
| `away_seed` | Int64 | Seed of the away franchise in the bracket. |
| `away_franchise_id` | String | Id of the away franchise; null before it is known. |
| `away_points` | Float64 | Points of the away franchise in the game. |
| `away_winner_of_game` | Int64 | Game of the bracket whose winner is the away franchise. |
| `away_loser_of_game` | Int64 | Game of the bracket whose loser is the away franchise. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mfl_playoff_bracket-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has no such league, or nothing of what was asked for (an auction in a league that drafts). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The request is wrong (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a private league, a rate limit, a server error, or an answer that is not JSON. |

### Example {#mfl_playoff_bracket-example}

```python
mfl_playoff_bracket(bracket_id=1, league_id='37920', season=2020)
```

## mfl_points_allowed

Fantasy points each NFL team has allowed by position, under the league's rules.

**Endpoint URL:** `GET https://api.myfantasyleague.com/{season}/export`

**Valid URL:** [https://api.myfantasyleague.com/2020/export?JSON=1&TYPE=pointsAllowed&L=54040](https://api.myfantasyleague.com/2020/export?JSON=1&TYPE=pointsAllowed&L=54040)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). A league keeps its id but its data is per season. |
| `L` | `league_id` |  | `Y` |  | MyFantasyLeague league id. The league must be public. |

### Returns {#mfl_points_allowed-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `league_id` | String | MyFantasyLeague id of the league, as text. |
| `nfl_team` | String | MyFantasyLeague code of the NFL team. |
| `position` | String | Position the points were allowed to. |
| `points` | Float64 | Fantasy points the team has allowed to the position. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mfl_points_allowed-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has no such league, or nothing of what was asked for (an auction in a league that drafts). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The request is wrong (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a private league, a rate limit, a server error, or an answer that is not JSON. |

### Example {#mfl_points_allowed-example}

```python
mfl_points_allowed(league_id='54040', season=2020)
```

## mfl_adp

Average draft position across the site's drafts.

**Endpoint URL:** `GET https://api.myfantasyleague.com/{season}/export`

**Valid URL:** [https://api.myfantasyleague.com/2026/export?JSON=1&TYPE=adp&PERIOD=AUG15](https://api.myfantasyleague.com/2026/export?JSON=1&TYPE=adp&PERIOD=AUG15)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). |
| `PERIOD` | `period` |  |  | `Y` | Only drafts started after this point: ``ALL``, ``RECENT``, ``DRAFT``, ``JUNE``, ``JULY``, ``AUG1``, ``AUG15``, ``START``, ``MID`` or ``PLAYOFF``. Not for a past season. |
| `FCOUNT` | `franchises` |  |  | `Y` | Only leagues of this size: 8 (or fewer), 10, 12, 14 or 16 (or more). |
| `IS_PPR` | `is_ppr` |  |  | `Y` | 1 for only leagues with points per reception, 0 for only those without. |
| `IS_KEEPER` | `league_types` |  |  | `Y` | Letters of the league types to count: N redraft, K keeper, R rookie-only drafts. |
| `IS_MOCK` | `is_mock` |  |  | `Y` | 1 for only mock drafts, 0 for none. |
| `CUTOFF` | `cutoff` |  |  | `Y` | Only players picked in at least this percentage of the drafts. |

### Returns {#mfl_adp-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `rank` | Int64 | Rank by average pick, from 1. |
| `player_id` | String | MyFantasyLeague id of the player, text with leading zeros. |
| `average_pick` | Float64 | Average pick the player is taken at. |
| `earliest_pick` | Int64 | Earliest pick the player was taken at. |
| `latest_pick` | Int64 | Latest pick the player was taken at. |
| `drafts_selected_in` | Int64 | Drafts the player was taken in. |
| `percent_selected` | Float64 | Percentage of the drafts or auctions the player was taken in. |
| `drafts` | Int64 | Drafts the averages come from. |
| `updated_at` | Datetime | When the figures were last worked out, UTC. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mfl_adp-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has no such league, or nothing of what was asked for (an auction in a league that drafts). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The request is wrong (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a private league, a rate limit, a server error, or an answer that is not JSON. |

### Example {#mfl_adp-example}

```python
mfl_adp(period='AUG15', season=2026)
```

## mfl_aav

Average auction value across the site's auctions, on a scale of 1,000 dollars a league.

**Endpoint URL:** `GET https://api.myfantasyleague.com/{season}/export`

**Valid URL:** [https://api.myfantasyleague.com/2026/export?JSON=1&TYPE=aav&PERIOD=AUG15](https://api.myfantasyleague.com/2026/export?JSON=1&TYPE=aav&PERIOD=AUG15)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). |
| `PERIOD` | `period` |  |  | `Y` | Only auctions started after this point: ``ALL``, ``RECENT``, ``DRAFT``, ``JUNE``, ``JULY``, ``AUG1``, ``AUG15``, ``START``, ``MID`` or ``PLAYOFF``. Not for a past season. |
| `IS_PPR` | `is_ppr` |  |  | `Y` | 1 for only leagues with points per reception, 0 for only those without. |
| `IS_KEEPER` | `league_types` |  |  | `Y` | Letters of the league types to count: N redraft, K keeper, R rookie-only drafts. |

### Returns {#mfl_aav-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `rank` | Int64 | Rank by average value, from 1. |
| `player_id` | String | MyFantasyLeague id of the player, text with leading zeros. |
| `average_value` | Float64 | Average price in an auction, for a league with 1,000 dollars in all. |
| `lowest_value` | Float64 | Lowest price paid for the player. |
| `highest_value` | Float64 | Highest price paid for the player. |
| `percent_selected` | Float64 | Percentage of the drafts or auctions the player was taken in. |
| `auctions` | Int64 | Auctions the averages come from. |
| `updated_at` | Datetime | When the figures were last worked out, UTC. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mfl_aav-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has no such league, or nothing of what was asked for (an auction in a league that drafts). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The request is wrong (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a private league, a rate limit, a server error, or an answer that is not JSON. |

### Example {#mfl_aav-example}

```python
mfl_aav(period='AUG15', season=2026)
```

## mfl_top_adds

The players added in most leagues this week.

**Endpoint URL:** `GET https://api.myfantasyleague.com/{season}/export`

**Valid URL:** [https://api.myfantasyleague.com/2026/export?JSON=1&TYPE=topAdds&COUNT=5](https://api.myfantasyleague.com/2026/export?JSON=1&TYPE=topAdds&COUNT=5)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). |
| `COUNT` | `limit` |  |  | `Y` | About how many players to return; the site can send one more. |

### Returns {#mfl_top_adds-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `player_id` | String | MyFantasyLeague id of the player, text with leading zeros. |
| `percent` | Float64 | Percentage of leagues. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mfl_top_adds-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has no such league, or nothing of what was asked for (an auction in a league that drafts). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The request is wrong (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a private league, a rate limit, a server error, or an answer that is not JSON. |

### Example {#mfl_top_adds-example}

```python
mfl_top_adds(limit=5, season=2026)
```

## mfl_top_drops

The players dropped in most leagues this week.

**Endpoint URL:** `GET https://api.myfantasyleague.com/{season}/export`

**Valid URL:** [https://api.myfantasyleague.com/2026/export?JSON=1&TYPE=topDrops&COUNT=5](https://api.myfantasyleague.com/2026/export?JSON=1&TYPE=topDrops&COUNT=5)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). |
| `COUNT` | `limit` |  |  | `Y` | About how many players to return; the site can send one more. |

### Returns {#mfl_top_drops-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `player_id` | String | MyFantasyLeague id of the player, text with leading zeros. |
| `percent` | Float64 | Percentage of leagues. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mfl_top_drops-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has no such league, or nothing of what was asked for (an auction in a league that drafts). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The request is wrong (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a private league, a rate limit, a server error, or an answer that is not JSON. |

### Example {#mfl_top_drops-example}

```python
mfl_top_drops(limit=5, season=2026)
```

## mfl_top_starters

The players started in most leagues this week.

**Endpoint URL:** `GET https://api.myfantasyleague.com/{season}/export`

**Valid URL:** [https://api.myfantasyleague.com/2026/export?JSON=1&TYPE=topStarters&COUNT=5](https://api.myfantasyleague.com/2026/export?JSON=1&TYPE=topStarters&COUNT=5)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). |
| `COUNT` | `limit` |  |  | `Y` | About how many players to return; the site can send one more. |

### Returns {#mfl_top_starters-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `player_id` | String | MyFantasyLeague id of the player, text with leading zeros. |
| `percent` | Float64 | Percentage of leagues. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mfl_top_starters-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has no such league, or nothing of what was asked for (an auction in a league that drafts). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The request is wrong (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a private league, a rate limit, a server error, or an answer that is not JSON. |

### Example {#mfl_top_starters-example}

```python
mfl_top_starters(limit=5, season=2026)
```

## mfl_top_trades

The players traded in most leagues this week.

**Endpoint URL:** `GET https://api.myfantasyleague.com/{season}/export`

**Valid URL:** [https://api.myfantasyleague.com/2026/export?JSON=1&TYPE=topTrades&COUNT=5](https://api.myfantasyleague.com/2026/export?JSON=1&TYPE=topTrades&COUNT=5)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). |
| `COUNT` | `limit` |  |  | `Y` | About how many players to return; the site can send one more. |

### Returns {#mfl_top_trades-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `player_id` | String | MyFantasyLeague id of the player, text with leading zeros. |
| `percent` | Float64 | Percentage of leagues. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mfl_top_trades-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has no such league, or nothing of what was asked for (an auction in a league that drafts). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The request is wrong (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a private league, a rate limit, a server error, or an answer that is not JSON. |

### Example {#mfl_top_trades-example}

```python
mfl_top_trades(limit=5, season=2026)
```

## mfl_top_owns

The players on a roster in most leagues.

**Endpoint URL:** `GET https://api.myfantasyleague.com/{season}/export`

**Valid URL:** [https://api.myfantasyleague.com/2026/export?JSON=1&TYPE=topOwns&COUNT=5](https://api.myfantasyleague.com/2026/export?JSON=1&TYPE=topOwns&COUNT=5)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). |
| `COUNT` | `limit` |  |  | `Y` | About how many players to return; the site can send one more. |

### Returns {#mfl_top_owns-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `player_id` | String | MyFantasyLeague id of the player, text with leading zeros. |
| `percent` | Float64 | Percentage of leagues. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mfl_top_owns-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has no such league, or nothing of what was asked for (an auction in a league that drafts). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The request is wrong (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a private league, a rate limit, a server error, or an answer that is not JSON. |

### Example {#mfl_top_owns-example}

```python
mfl_top_owns(limit=5, season=2026)
```

## mfl_injuries

The NFL injury report: status, injury and expected return.

**Endpoint URL:** `GET https://api.myfantasyleague.com/{season}/export`

**Valid URL:** [https://api.myfantasyleague.com/2026/export?JSON=1&TYPE=injuries&W=10](https://api.myfantasyleague.com/2026/export?JSON=1&TYPE=injuries&W=10)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). |
| `W` | `week` |  |  | `Y` | Week; omitted, the latest. |

### Returns {#mfl_injuries-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `week` | Int64 | Week of the season. |
| `player_id` | String | MyFantasyLeague id of the player, text with leading zeros. |
| `status` | String | Status on the injury report, such as Questionable or Out. |
| `details` | String | Injury, or another reason, such as Knee. |
| `expected_return` | Date | Date the player is expected back. |
| `updated_at` | Datetime | When the injury report was last updated, UTC. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mfl_injuries-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has no such league, or nothing of what was asked for (an auction in a league that drafts). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The request is wrong (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a private league, a rate limit, a server error, or an answer that is not JSON. |

### Example {#mfl_injuries-example}

```python
mfl_injuries(season=2026, week=10)
```

## mfl_nfl_schedule

The NFL schedule with kickoff, scores and point spreads.

**Endpoint URL:** `GET https://api.myfantasyleague.com/{season}/export`

**Valid URL:** [https://api.myfantasyleague.com/2026/export?JSON=1&TYPE=nflSchedule&W=3](https://api.myfantasyleague.com/2026/export?JSON=1&TYPE=nflSchedule&W=3)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). |
| `W` | `week` |  |  | `Y` | Week, or ``ALL`` for the season; omitted, the current week. |

### Returns {#mfl_nfl_schedule-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `week` | Int64 | Week of the season. |
| `kickoff` | Datetime | Kickoff of the game, UTC. |
| `home_team` | String | MyFantasyLeague code of the home NFL team. |
| `home_score` | Int64 | Points of the home NFL team. |
| `home_spread` | Float64 | Point spread of the home NFL team; negative for the favorite. |
| `away_team` | String | MyFantasyLeague code of the away NFL team. |
| `away_score` | Int64 | Points of the away NFL team. |
| `away_spread` | Float64 | Point spread of the away NFL team; negative for the favorite. |
| `seconds_remaining` | Int64 | Seconds left in the game; 0 once it is over. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mfl_nfl_schedule-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has no such league, or nothing of what was asked for (an auction in a league that drafts). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The request is wrong (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a private league, a rate limit, a server error, or an answer that is not JSON. |

### Example {#mfl_nfl_schedule-example}

```python
mfl_nfl_schedule(season=2026, week=3)
```

## mfl_nfl_bye_weeks

Each NFL team's bye week.

**Endpoint URL:** `GET https://api.myfantasyleague.com/{season}/export`

**Valid URL:** [https://api.myfantasyleague.com/2026/export?JSON=1&TYPE=nflByeWeeks](https://api.myfantasyleague.com/2026/export?JSON=1&TYPE=nflByeWeeks)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). |
| `W` | `week` |  |  | `Y` | Only the teams with their bye in this week. |

### Returns {#mfl_nfl_bye_weeks-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `team` | String | MyFantasyLeague code of the NFL team. |
| `bye_week` | Int64 | Week the team does not play. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mfl_nfl_bye_weeks-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has no such league, or nothing of what was asked for (an auction in a league that drafts). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The request is wrong (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a private league, a rate limit, a server error, or an answer that is not JSON. |

### Example {#mfl_nfl_bye_weeks-example}

```python
mfl_nfl_bye_weeks(season=2026)
```

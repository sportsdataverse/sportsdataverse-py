---
title: "MyFantasyLeague — MyFantasyLeague developer API (api.myfantasyleague.com; public leagues, no key) — Player"
sidebar_label: "Player"
sidebar_position: 1
description: "MyFantasyLeague — MyFantasyLeague developer API (api.myfantasyleague.com; public leagues, no key) — Player — function reference in sdv-py, the SportsDataverse Python package."
toc_max_heading_level: 2
---
# MyFantasyLeague — MyFantasyLeague developer API (api.myfantasyleague.com; public leagues, no key) — Player

**See also** (this API family):

- [MyFantasyLeague developer program](https://api.myfantasyleague.com/2026/api_info?STATE=details) — the API reference and its rules

## mfl_player_scores

Players' fantasy points in a week or the season so far, under the league's rules.

**Endpoint URL:** `GET https://api.myfantasyleague.com/{season}/export`

**Valid URL:** [https://api.myfantasyleague.com/2020/export?JSON=1&TYPE=playerScores&L=54040&W=3&COUNT=5](https://api.myfantasyleague.com/2020/export?JSON=1&TYPE=playerScores&L=54040&W=3&COUNT=5)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). A league keeps its id but its data is per season. |
| `L` | `league_id` |  | `Y` |  | MyFantasyLeague league id. The league must be public. |
| `W` | `week` |  |  | `Y` | Week, ``YTD`` for the season so far, or ``AVG`` for the weekly average; omitted, the current week. |
| `PLAYERS` | `player_id` |  |  | `Y` | MyFantasyLeague player id, or several separated by commas. |
| `POSITION` | `position` |  |  | `Y` | Position: ``QB``, ``RB``, ``WR``, ``TE``, ``PK`` or ``Def``. |
| `STATUS` | `status` |  |  | `Y` | ``freeagent`` for only the players no franchise has. |
| `COUNT` | `limit` |  |  | `Y` | About how many players to return; the site can send one more. |

### Returns {#mfl_player_scores-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `league_id` | String | MyFantasyLeague id of the league, as text. |
| `week` | String | Week, or YTD for the season so far. |
| `player_id` | String | MyFantasyLeague id of the player, text with leading zeros. |
| `score` | Float64 | Fantasy points of the player. |
| `available` | Boolean | True for a player no franchise has. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mfl_player_scores-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has no such league, or nothing of what was asked for (an auction in a league that drafts). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The request is wrong (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a private league, a rate limit, a server error, or an answer that is not JSON. |

### Example {#mfl_player_scores-example}

```python
mfl_player_scores(league_id='54040', limit=5, season=2020, week=3)
```

## mfl_player_roster_status

Where a player is in a league: franchise, and starting, benched, injured reserve or taxi squad.

**Endpoint URL:** `GET https://api.myfantasyleague.com/{season}/export`

**Valid URL:** [https://api.myfantasyleague.com/2020/export?JSON=1&TYPE=playerRosterStatus&L=54040&P=13189%2C12620&W=3](https://api.myfantasyleague.com/2020/export?JSON=1&TYPE=playerRosterStatus&L=54040&P=13189%2C12620&W=3)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). A league keeps its id but its data is per season. |
| `L` | `league_id` |  | `Y` |  | MyFantasyLeague league id. The league must be public. |
| `P` | `player_id` |  | `Y` |  | MyFantasyLeague player id, or several separated by commas. |
| `W` | `week` |  |  | `Y` | Week; omitted, the current one. |

### Returns {#mfl_player_roster_status-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `league_id` | String | MyFantasyLeague id of the league, as text. |
| `player_id` | String | MyFantasyLeague id of the player, text with leading zeros. |
| `franchise_id` | String | Id of the franchise in the league, text with leading zeros. |
| `status` | String | R rostered, S starter, NS not starting, IR injured reserve, TS taxi squad. |
| `is_free_agent` | Boolean | True for a player no franchise has. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mfl_player_roster_status-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has no such league, or nothing of what was asked for (an auction in a league that drafts). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The request is wrong (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a private league, a rate limit, a server error, or an answer that is not JSON. |

### Example {#mfl_player_roster_status-example}

```python
mfl_player_roster_status(league_id='54040', player_id='13189,12620', season=2020, week=3)
```

## mfl_players

MyFantasyLeague's players. Changes once a day at most, so fetch the whole list once and keep it.

**Endpoint URL:** `GET https://api.myfantasyleague.com/{season}/export`

**Valid URL:** [https://api.myfantasyleague.com/2026/export?JSON=1&TYPE=players&DETAILS=1&PLAYERS=13189%2C0531%2C14836](https://api.myfantasyleague.com/2026/export?JSON=1&TYPE=players&DETAILS=1&PLAYERS=13189%2C0531%2C14836)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). |
| `DETAILS` | `details` |  |  | `Y` | 1 adds size, birth date, draft, college and the player's ids at other sites. |
| `PLAYERS` | `player_id` |  |  | `Y` | MyFantasyLeague player id, or several separated by commas. |

### Returns {#mfl_players-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `player_id` | String | MyFantasyLeague id of the player, text with leading zeros. |
| `name` | String | Name of the player, family name first. |
| `position` | String | Position of the player. |
| `team` | String | MyFantasyLeague code of the player's NFL team; FA for a free agent. |
| `is_rookie` | Boolean | True for a player in the first season. |
| `jersey` | String | Jersey number of the player. |
| `birth_date` | Date | Date of birth of the player. |
| `height` | Int64 | Height of the player in inches. |
| `weight` | Int64 | Weight of the player in pounds. |
| `college` | String | College the player went to. |
| `draft_year` | Int64 | Year the player was drafted. |
| `draft_round` | Int64 | NFL draft round the player was taken in. |
| `draft_pick` | Int64 | Pick in that round of the NFL draft. |
| `draft_team` | String | Code of the NFL team that drafted the player. |
| `espn_id` | Int64 | ESPN id of the player. |
| `cbs_id` | Int64 | CBS Sports id of the player. |
| `stats_id` | Int64 | STATS id of the player. |
| `stats_global_id` | Int64 | STATS global id of the player; null where the site has none. |
| `rotowire_id` | Int64 | RotoWire id of the player. |
| `rotoworld_id` | Int64 | Rotoworld id of the player. |
| `fleaflicker_id` | Int64 | Fleaflicker id of the player. |
| `sportradar_id` | String | Sportradar id of the player, a UUID. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mfl_players-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has no such league, or nothing of what was asked for (an auction in a league that drafts). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The request is wrong (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a private league, a rate limit, a server error, or an answer that is not JSON. |

### Example {#mfl_players-example}

```python
mfl_players(player_id='13189,0531,14836', season=2026)
```

## mfl_player_ranks

FantasySharks' player rankings, this week's and last week's.

**Endpoint URL:** `GET https://api.myfantasyleague.com/{season}/export`

**Valid URL:** [https://api.myfantasyleague.com/2026/export?JSON=1&TYPE=playerRanks&POS=TE](https://api.myfantasyleague.com/2026/export?JSON=1&TYPE=playerRanks&POS=TE)

| API Parameter | Python | Pattern | Required | Nullable | Description |
|---|---|:---:|:---:|:---:|---|
| `season` | `season` |  | `Y` |  | Season (YYYY). |
| `POS` | `position` |  |  | `Y` | Position; omitted, all. |

### Returns {#mfl_player_ranks-returns}

**`return_parsed=True`** (default) — a tidy `polars.DataFrame` with the columns below; pass `return_as_pandas=True` for a `pandas.DataFrame`.

| col_name | type | description |
|---|---|---|
| `season` | Int64 | Season year, such as 2026. |
| `position` | String | Position of the player. |
| `rank` | Int64 | Rank of the player this week. |
| `player_id` | String | MyFantasyLeague id of the player, text with leading zeros. |
| `last_week_rank` | Int64 | Rank of the player last week. |
| `change` | Int64 | Places gained since last week; null for a player who is new to the list. |

**`return_parsed=False`** — the raw JSON `Dict` payload, unparsed.

### Raises {#mfl_player_ranks-raises}

| Exception | Description |
|---|---|
| `NoDataError` | The host answered 404 -- the requested resource does not exist. The site has no such league, or nothing of what was asked for (an auction in a league that drafts). |
| `ValueError` | The host answered 400 / 422 -- the request is wrong; retrying cannot help. The request is wrong (HTTP 400 or 422). |
| `AssetFetchError` | The fetch failed (a non-2xx answer or a connection failure after retries, e.g. 401/403/429/5xx, or an empty or unreadable 200 body) -- the answer is unknown, not empty. Any other failed fetch: a private league, a rate limit, a server error, or an answer that is not JSON. |

### Example {#mfl_player_ranks-example}

```python
mfl_player_ranks(position='TE', season=2026)
```
